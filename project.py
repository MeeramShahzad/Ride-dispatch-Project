"""Distributed Ride-Hailing Dispatch System (COMP-460L)
  python -m streamlit run project.py          GUI (has a Start button for the system)
  mpiexec -n 4 python -u project.py server    start the system by hand
  python project.py client | rpc | race       terminal chat, RPC client, race demo
"""
import base64, json, os, queue, random, socket, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
from socketserver import ThreadingMixIn
from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer

# ============ OpenMP zone engine (C++) ============
ENGINE_CPP = r'''
#include <cstdio>
#include <vector>
#include <omp.h>
int main() {
    int n, nd;
    if (scanf("%d %d", &n, &nd) != 2 || nd < 1) return 1;
    std::vector<int> drivers(nd), trip(n), drv(n), thr(n);
    std::vector<double> km(n), fare(n);
    for (int &d : drivers) if (scanf("%d", &d) != 1) return 1;
    for (int i = 0; i < n; i++) if (scanf("%d %lf", &trip[i], &km[i]) != 2) return 1;
    double base = 150, total = 0, topFare = -1;
    int surgeCount = 0, topTrip = 0, topDriver = 0, team = 1, d = 0;
    bool surge = n > nd;
    // PDC: OpenMP parallel region. num_threads, if, private, firstprivate, shared clauses
    #pragma omp parallel num_threads(4) if(n > 10) private(d) firstprivate(base) shared(trip, km, fare, drv, thr, drivers)
    {
        // PDC: single - only one thread records the team size
        #pragma omp single
        team = omp_get_num_threads();
        // PDC: parallel for splits the rides; reduction adds the fares safely
        #pragma omp for reduction(+:total) nowait
        for (int i = 0; i < n; i++) {
            d = (trip[0] + i) % nd;
            drv[i] = drivers[d];
            thr[i] = omp_get_thread_num();
            fare[i] = (int)(base + 40 * km[i] * (surge ? 1.5 : 1.0) + 0.5);
            total += fare[i];
            if (surge) {
                // PDC: atomic - safe update of one counter (higher-price rides)
                #pragma omp atomic
                surgeCount++;
            }
            // PDC: critical - one thread at a time updates the highest fare record
            #pragma omp critical
            if (fare[i] > topFare || (fare[i] == topFare && trip[i] < topTrip)) {
                topFare = fare[i]; topTrip = trip[i]; topDriver = drv[i];
            }
        }
        // PDC: barrier - all threads finish before the zone reports
        #pragma omp barrier
    }
    printf("{\"threads\":%d,\"total\":%.0f,\"surge\":%d,\"top\":[%d,%d,%.0f],\"rows\":[", team, total, surgeCount, topTrip, topDriver, topFare);
    for (int i = 0; i < n; i++)
        printf("%s[%d,%d,%.0f,%d]", i ? "," : "", trip[i], drv[i], fare[i], thr[i]);
    printf("]}");
}
'''

RACE_CPP = r'''
#include <cstdio>
#include <omp.h>
int main() {
    // PDC: RACE CONDITION demo - threads update this without protection
    volatile long long racy = 0;
    long long fixed = 0;
    #pragma omp parallel for num_threads(4)
    for (int i = 0; i < 1000000; i++) racy = racy + 850;
    // PDC: the fix using reduction
    #pragma omp parallel for num_threads(4) reduction(+:fixed)
    for (int i = 0; i < 1000000; i++) fixed += 850;
    printf("850000000 %lld %lld", (long long)racy, fixed);
}
'''

# ============ Data and helpers ============
HERE = os.path.dirname(os.path.abspath(__file__))
TASK, REPORT, STATS, STOP, RING, PATROL, SOS, WORK, FREE = range(1, 10)
CHAT_PORT, RPC_PORT = 5000, 8000
RATES = {"USD": 0.0036, "EUR": 0.0033, "GBP": 0.0028, "SAR": 0.0135, "AED": 0.0132}

def load(name, data):
    path = os.path.join(HERE, name)
    if not os.path.exists(path):
        with open(path, "w") as f:
            json.dump(data, f, indent=1)
    with open(path) as f:
        return json.load(f)

# name: (area, x km, y km) on a simplified, approximate town map
PLACES = {"Haripur Bus Stand": (1, 2, 3), "Main Bazaar": (1, 3, 4), "DHQ Hospital": (1, 2, 5), "Sikandarpur": (1, 4, 2),
          "Khalabat Township": (2, 9, 8), "TIP Colony": (2, 11, 6), "Hattar Industrial Estate": (2, 12, 2), "Kot Najibullah": (2, 10, 4),
          "PAF-IAST Campus": (3, 7, 11), "Mang": (3, 5, 10), "Jab Stop": (3, 8, 12), "Pandak": (3, 3, 11)}
AREA = {1: "Haripur City", 2: "Hattar and Khalabat", 3: "PAF-IAST and Mang"}
FIRST = ["Ali", "Bilal", "Usman", "Hamza", "Adnan", "Faisal", "Imran", "Kashif", "Naveed", "Sajid"]
LAST = ["Khan", "Awan", "Tanoli", "Abbasi", "Shah"]
CARS = ["White Suzuki Alto", "Silver Toyota Corolla", "Black Honda City", "Grey Suzuki Cultus"]

def km_between(a, b):
    return round(max(1.5, ((PLACES[a][1] - PLACES[b][1]) ** 2 + (PLACES[a][2] - PLACES[b][2]) ** 2) ** .5 * 1.3), 1)

STANDS = {1: "Haripur Bus Stand", 2: "Khalabat Township", 3: "Jab Stop"}   # where free drivers wait

def driver_place(d):
    """Where a driver is waiting right now (sample positions)."""
    spots = [n for n in PLACES if PLACES[n][0] == d // 100]
    return spots[d % len(spots)]

def driver_card(code):
    n = int(code[2:])
    return {"name": f"{FIRST[n % 10]} {LAST[(n // 100 + n) % 5]}", "car": CARS[n % 4],
            "plate": f"HR-{1000 + n * 7}", "eta": 3 + n % 8}

def make_rides():
    r, out = random.Random(7), []
    for i in range(1, 61):
        z = 1 if i <= 30 else 2 if i <= 52 else 3
        a = r.choice([p for p in PLACES if PLACES[p][0] == z])
        b = r.choice([p for p in PLACES if p != a])
        out.append({"trip": i, "zone": z, "rider": f"Customer {i}", "pickup": a, "drop": b, "distance": km_between(a, b)})
    return out

saved = load("rides.json", make_rides())
if "pickup" not in saved[0]:                      # replace sample data from an older version
    os.remove(os.path.join(HERE, "rides.json"))
    saved = load("rides.json", make_rides())
RIDES = {r["trip"]: r for r in saved}
DRIVERS = load("drivers.json", [
    {"id": z * 100 + i, "zone": z, "available": i <= n}
    for z, n in ((1, 20), (2, 15), (3, 10)) for i in range(1, n + 3)])

def zone_drivers(z):
    return [d["id"] for d in DRIVERS if d["zone"] == z and d["available"]]

def build(code, name):
    src = os.path.join(HERE, name + ".cpp")
    exe = os.path.join(HERE, name + (".exe" if os.name == "nt" else ".out"))
    with open(src, "w") as f:
        f.write(code)
    static = ["-static"] if os.name == "nt" else []
    subprocess.run(["g++", "-O2", "-fopenmp", *static, src, "-o", exe], check=True)
    return exe

# ============ Zone workers (MPI ranks 1-3) ============
def run_engine(zone, rides, ids):
    text = f"{len(rides)} {len(ids)} " + " ".join(map(str, ids)) + " "
    text += " ".join(f"{r['trip']} {r['distance']}" for r in rides)
    exe = os.path.join(HERE, "zone_engine" + (".exe" if os.name == "nt" else ".out"))
    # PDC: Python zone process hands the rides to the OpenMP program
    res = json.loads(subprocess.run([exe], input=text, capture_output=True, text=True, check=True).stdout)
    surge = int(len(rides) > len(ids))
    report = [{"trip": t, "driver": f"D-{d}", "fare": f, "surge": surge, "zone": zone, "thread": h}
              for t, d, f, h in res.pop("rows")]
    res["top"][1] = f"D-{res['top'][1]}"
    return report, dict(res, zone=zone, n=len(rides))

def worker(comm):
    rank, status = comm.Get_rank(), MPI.Status()
    while True:
        # PDC: receive with wildcards; status tells the sender and tag
        data = comm.recv(source=MPI.ANY_SOURCE, tag=MPI.ANY_TAG, status=status)
        tag = status.Get_tag()
        if tag == STOP:
            print(f"Zone {rank} shutting down", flush=True)
            return
        if tag == PATROL:                                   # ring: add my count, pass it on
            # PDC: ring - add my driver count and pass it to the next rank
            comm.send(data + [[rank, len(zone_drivers(rank))]], dest=(rank + 1) % 4, tag=PATROL)
        elif tag == SOS:                                    # my nearest free driver
            free = [d for d in zone_drivers(rank) if f"D-{d}" not in data["busy"]]
            reply, at = {"driver": "", "km": 0, "eta": 999}, ""
            if free:
                best = min(free, key=lambda d: km_between(data["where"].get(f"D-{d}", driver_place(d)), data["pickup"]))
                at = data["where"].get(f"D-{best}", driver_place(best))
                km = km_between(at, data["pickup"])
                reply = {"driver": f"D-{best}", "km": km, "eta": round(km * 2)}
            comm.send(dict(reply, at=at), dest=0, tag=10 + rank)
        elif tag == FREE:                                   # ride paid: call my driver to the stand
            comm.send(STANDS[rank], dest=0, tag=FREE)
        elif tag == WORK:                                   # partial sum of one slice
            comm.send(sum(230 + i % 180 * 4 for i in data), dest=0, tag=WORK)
        else:
            try:
                report, stats = run_engine(rank, *data)
            except Exception as e:
                print("Engine error:", e, flush=True)
                report, stats = [], {"zone": rank, "n": len(data[0]), "threads": 0, "total": 0, "surge": 0, "top": [0, "-", 0]}
            print(f"Zone {rank}: batch={stats['n']} threads={stats['threads']}", flush=True)
            # PDC: point-to-point send; two messages with different tags
            comm.send(report, dest=0, tag=REPORT)
            comm.send(stats, dest=0, tag=STATS)

# ============ Master (rank 0) ============
store, info = {}, {"riders": 0, "batch": {}, "log": [], "ring": []}
lock, jobs = threading.Lock(), queue.Queue()

def say(*text):
    with lock:
        print(*text, flush=True)

def reference(rides, free):
    """Sequential answer used to verify the parallel one."""
    rows = []
    for z in (1, 2, 3):
        group = [r for r in rides if r["zone"] == z]
        s = len(group) > len(free[z])
        rows += [(int(150 + 40 * r["distance"] * (1.5 if s else 1.0) + 0.5), r["trip"], int(s)) for r in group]
    top = min(rows, key=lambda x: (-x[0], x[1]))
    return sum(x[0] for x in rows), sum(x[2] for x in rows), [top[1], top[0]]

def dispatch(comm, ids):
    # PDC: MPI.Wtime measures the time
    start, status = MPI.Wtime(), MPI.Status()
    rides = sorted((RIDES[i] for i in ids), key=lambda r: (r["zone"], r["trip"]))
    log, offset, sent = [], 0, 0
    taken = busy_drivers()
    free = {z: [d for d in zone_drivers(z) if f"D-{d}" not in taken] or zone_drivers(z) for z in (1, 2, 3)}
    for z in (1, 2, 3):
        count = sum(r["zone"] == z for r in rides)
        if count:                                           # send only this zone's slice
            # PDC: partial list sending - each zone gets only its slice, with a tag
            comm.send((rides[offset:offset + count], free[z]), dest=z, tag=TASK)
            log.append(f"Master sent rides[{offset}:{offset + count}] to zone {z}, tag {TASK}")
            offset, sent = offset + count, sent + 1
    reports, stats = [], []
    for _ in range(2 * sent):                               # any sender, any tag
        # PDC: receive with wildcards; status tells the sender and tag
        msg = comm.recv(source=MPI.ANY_SOURCE, tag=MPI.ANY_TAG, status=status)
        log.append(f"Master received from zone {status.Get_source()}, tag {status.Get_tag()}")
        if status.Get_tag() == REPORT:
            reports.extend(msg)
        else:
            stats.append(msg)
    total, surge = sum(s["total"] for s in stats), sum(s["surge"] for s in stats)
    top = min((s["top"] for s in stats), key=lambda t: (-t[2], t[0]))
    with lock:
        store.update({r["trip"]: {**RIDES[r["trip"]], **r} for r in reports})
        info["log"] = log
        info["batch"] = {"zones": sorted(stats, key=lambda s: s["zone"]), "total": total, "surge": surge,
                         "top": top, "ids": [r["trip"] for r in rides], "ms": round((MPI.Wtime() - start) * 1000, 1),
                         "verified": (total, surge, [top[0], top[2]]) == reference(rides, free)}
    say(f"Batch of {len(rides)}: PKR {total}, surge {surge}")

def sos(comm, data):
    start, status, out = MPI.Wtime(), MPI.Status(), []
    for z in (1, 2, 3):
        comm.send(data, dest=z, tag=SOS)
    for _ in range(3):
        # PDC: receive with wildcards; status tells the sender and tag
        msg = comm.recv(source=MPI.ANY_SOURCE, tag=MPI.ANY_TAG, status=status)
        out.append(dict(msg, zone=status.Get_source(), tag=status.Get_tag(), ms=round((MPI.Wtime() - start) * 1000)))
    return out

def speed(comm, n):
    out = []
    for workers in (1, 2, 3):
        start, chunk = MPI.Wtime(), n // workers
        for i in range(workers):
            # PDC: data decomposition - split the work between ranks
            comm.send(range(n)[i * chunk: n if i == workers - 1 else (i + 1) * chunk], dest=i + 1, tag=WORK)
        # PDC: partial sums collected at rank 0
        total = sum(comm.recv(source=i + 1, tag=WORK) for i in range(workers))
        out.append({"zones": workers, "ms": round((MPI.Wtime() - start) * 1000, 1), "total": float(total)})
    return out

# ============ Chat server and XML-RPC ============
# PDC: producer-consumer - threads queue jobs for the one MPI thread
def submit(kind, arg=None):
    done, box = threading.Event(), []
    jobs.put((kind, arg, done, box))
    done.wait(120)
    return box[0] if box else True

def describe(r):
    d = driver_card(r["driver"])
    return (f"Trip {r['trip']} -> Driver {r['driver']}, Fare PKR {r['fare']} | {r['pickup']} to {r['drop']} | "
            f"{d['name']}, {d['car']}, {d['plate']} | Arrives in {d['eta']} minutes")

def chat_reply(line):
    p = line.split()
    cmd, rest = (p[0].lower(), line.split(None, 1)[1].strip() if len(p) > 1 else "") if p else ("", "")
    if cmd == "ride" and rest.isdecimal() and int(rest) in RIDES:
        t = int(rest)
        if t not in store:
            submit("ride", [t])
        return describe(store[t]) if t in store else "Dispatch failed"
    if cmd in ("book", "price") and ">" in rest:
        a, b = [next((n for n in PLACES if n.lower() == x.strip().lower()), None) for x in rest.split(">", 1)]
        if not a or not b or a == b:
            return "Choose two different places. Type places to see them."
        if cmd == "price":
            return f"{a} to {b} | {km_between(a, b)} km | About PKR {int(150 + 40 * km_between(a, b) + .5)}"
        r = book("Chat customer", a, b)
        return r.get("error") or describe(r)
    if cmd == "emergency":
        a = next((n for n in PLACES if n.lower() == rest.lower()), None)
        out = emergency("Chat customer", a, "DHQ Hospital") if a else {"error": "Type: emergency Mang"}
        if "error" in out:
            return out["error"]
        r, d = out["ride"], driver_card(out["ride"]["driver"])
        return (f"EMERGENCY trip {r['trip']} | {d['name']}, {d['plate']} arrives in {out['eta']} minutes | "
                f"{a} to DHQ Hospital | Fare PKR {r['fare']}")
    if cmd == "pay" and rest.isdecimal():
        out = pay(int(rest), "Cash")
        if "error" in out:
            return out["error"]
        note = f"now free at {out['stand']}" if out["stand"] else "still has another ride"
        return f"Paid PKR {out['fare']} | Driver {out['driver']} is {note}"
    if cmd == "status" and rest.isdecimal():
        return describe(store[int(rest)]) if int(rest) in store else "That trip is not booked yet."
    if cmd == "places":
        return " | ".join(f"{AREA[z]}: " + ", ".join(n for n in PLACES if PLACES[n][0] == z) for z in AREA)
    if cmd == "drivers":
        return " | ".join(f"{AREA[z]}: {len(zone_drivers(z))} drivers on duty" for z in AREA)
    if cmd in ("help", "hello", "hi"):
        return ("You can type: | ride 42 | book PAF-IAST Campus > Mang | price Mang > Main Bazaar | "
                "emergency Mang | status 42 | pay 42 | places | drivers | bye")
    return "Sorry, I did not understand. Type help."

def handle(conn, addr):
    with lock:
        # PDC: threading.Lock protects shared data
        info["riders"] += 1
    say("Rider connected", addr[1])
    try:
        with conn, conn.makefile("r", encoding="utf-8") as lines:
            for line in lines:
                p = line.split()
                if p == ["bye"]:
                    conn.sendall(b"Goodbye\n")
                    break
                reply = chat_reply(line.strip())
                say(addr[1], reply)
                conn.sendall((reply + "\n").encode())
    finally:
        with lock:
            info["riders"] -= 1
        say("Rider left", addr[1])

def book(rider, pickup, drop):
    """A new customer booking: give it a number, send it to the right zone, return the result."""
    if pickup not in PLACES or drop not in PLACES or pickup == drop:
        return {"error": "choose two different places"}
    with lock:
        t = max(max(RIDES), 100) + 1
        RIDES[t] = {"trip": t, "zone": PLACES[pickup][0], "rider": rider or "Guest", "pickup": pickup,
                    "drop": drop, "distance": km_between(pickup, drop)}
    submit("ride", [t])
    with lock:
        return store.get(t, {"error": "no driver could be assigned"})

def book_many(rows):
    """Many riders at once: the master dispatches them as one batch."""
    ids = []
    with lock:
        for rider, pickup, drop in rows:
            t = max(max(RIDES), 100) + 1
            RIDES[t] = {"trip": t, "zone": PLACES[pickup][0], "rider": rider, "pickup": pickup,
                        "drop": drop, "distance": km_between(pickup, drop)}
            ids.append(t)
    submit("ride", ids)
    with lock:
        return {"rows": [store[t] for t in ids if t in store], "batch": info["batch"], "log": info["log"]}

sos_lock, pay_lock, where = threading.Lock(), threading.Lock(), {}

def busy_drivers():
    """A driver is busy while any of his rides is unpaid."""
    with lock:
        return {r["driver"] for r in store.values() if not r.get("paid")}

def emergency(rider, pickup, drop):
    """Ask every zone for its nearest free driver and send the one who arrives first."""
    if pickup not in PLACES or drop not in PLACES or pickup == drop:
        return {"error": "choose two different places"}
    # PDC: mutual exclusion - one driver cannot get two emergencies
    with sos_lock:                                          # one driver cannot be given twice
        replies = submit("sos", {"pickup": pickup, "busy": list(busy_drivers()), "where": dict(where)})
        best = min((r for r in replies if r["driver"]), key=lambda r: r["eta"], default=None)
        if not best:
            return {"error": "all drivers are busy"}
        return save_emergency(rider, pickup, drop, best, replies)

def save_emergency(rider, pickup, drop, best, replies):
    km = km_between(pickup, drop)
    with lock:
        t = max(max(RIDES), 100) + 1
        RIDES[t] = {"trip": t, "zone": PLACES[pickup][0], "rider": rider or "Guest", "pickup": pickup,
                    "drop": drop, "distance": km}
        store[t] = dict(RIDES[t], driver=best["driver"], fare=int(150 + 40 * km + .5) + 10,
                        surge=0, thread=0, emergency=True)
        return {"ride": store[t], "replies": replies, "eta": best["eta"]}

def pay(trip, method):
    """Take payment once, then call the driver to the waiting stand."""
    # PDC: mutual exclusion - one ride cannot be paid twice
    with pay_lock:                                          # stops the same ride being paid twice
        with lock:
            r = store.get(int(trip))
            if not r or r.get("paid"):
                return {"error": "not booked, or already paid"}
            r["paid"] = method
    d = r["driver"]
    if d in busy_drivers():
        return {"driver": d, "stand": "", "fare": r["fare"]}
    where[d] = submit("free", int(d[2:]) // 100)
    return {"driver": d, "stand": where[d], "fare": r["fare"]}

def driver_board():
    with lock:
        trip_of = {r["driver"]: t for t, r in store.items() if not r.get("paid")}
    return [{"zone": z, "driver": f"D-{d}", "trip": trip_of.get(f"D-{d}", 0),
             "place": where.get(f"D-{d}", driver_place(d))} for z in (1, 2, 3) for d in zone_drivers(z)]

def get_fare(t):
    with lock:
        return store.get(int(t), {"error": "trip not dispatched yet"})

def get_trips():
    with lock:
        return [store[t] for t in sorted(store)]

def get_zone_load(z):
    rows = [r for r in get_trips() if r["zone"] == int(z)]
    return {"zone": int(z), "requests": len(rows), "total_fare": sum(r["fare"] for r in rows),
            "surge_count": sum(r["surge"] for r in rows)}

def convert_currency(amount):
    return {k: round(amount * v, 2) for k, v in RATES.items()}

def get_info():
    with lock:
        return dict(info)

def rush(a, b, c):
    ids = [t for z, n in zip((1, 2, 3), (a, b, c)) for t in [i for i in RIDES if RIDES[i]["zone"] == z][:n]]
    return submit("ride", ids) if ids else False

def shutdown():
    def wait():                                             # let riders finish first
        while info["riders"]:
            time.sleep(0.2)
        jobs.put(("stop", None, threading.Event(), []))
    threading.Thread(target=wait, daemon=True).start()
    return True

# PDC: multithreaded RPC server - one thread per request
class Server(ThreadingMixIn, SimpleXMLRPCServer):
    daemon_threads = True

def master(comm):                                           # only this thread uses MPI
    # PDC: TCP socket server
    chat = socket.create_server(("127.0.0.1", CHAT_PORT))
    def accept():
        while True:
            # PDC: multi-client server - one thread per rider
            threading.Thread(target=handle, args=chat.accept(), daemon=True).start()
    threading.Thread(target=accept, daemon=True).start()
    # PDC: XML-RPC server - remote procedure calls
    rpc = Server(("127.0.0.1", RPC_PORT), allow_none=True, logRequests=False)
    for f in (emergency, pay, driver_board, book_many, book, get_fare, get_trips, get_zone_load, convert_currency, get_info, rush, shutdown):
        rpc.register_function(f)
    for name in ("patrol", "speed"):
        rpc.register_function(lambda arg=None, k=name: submit(k, arg), name)
    threading.Thread(target=rpc.serve_forever, daemon=True).start()
    say(f"Ready. Chat :{CHAT_PORT}  RPC :{RPC_PORT}  ring {info['ring']}")
    while True:
        try:
            kind, arg, done, box = jobs.get(timeout=0.5)
        except queue.Empty:
            continue
        # PDC: clean shutdown - stop message goes to every zone
        if kind == "stop":
            break
        if kind == "ride":
            dispatch(comm, set(arg))
        elif kind == "patrol":
            comm.send([], dest=1, tag=PATROL)
            box.append(comm.recv(source=3, tag=PATROL))
        elif kind == "free":
            # PDC: request and reply between master and one zone after payment
            comm.send(arg, dest=arg, tag=FREE)
            box.append(comm.recv(source=arg, tag=FREE))
        elif kind == "sos":
            box.append(sos(comm, arg))
        else:
            box.append(speed(comm, min(int(arg), 6_000_000)))
        done.set()
    for z in (1, 2, 3):
        comm.send(None, dest=z, tag=STOP)
    time.sleep(0.5)

def server():
    global MPI
    from mpi4py import MPI
    # PDC: MPI communicator; each process has a rank (0 = master, 1-3 = zones)
    comm = MPI.COMM_WORLD
    rank = comm.Get_rank()
    if comm.Get_size() != 4:
        raise SystemExit("Run with: mpiexec -n 4 python -u project.py server")
    if rank == 0:
        try:
            build(ENGINE_CPP, "zone_engine")
        except Exception as e:
            print("Compile failed. Is g++ on PATH?", e, flush=True)
            comm.Abort(1)
    # PDC: MPI barrier - zones wait until the master has compiled the engine
    comm.Barrier()
    if rank == 0:                                           # start-up ring check
        # PDC: ring communication
        comm.send([0], dest=1, tag=RING)
        info["ring"] = comm.recv(source=3, tag=RING) + [0]
        master(comm)
    else:
        token = comm.recv(source=rank - 1, tag=RING)
        comm.send(token + [rank], dest=(rank + 1) % 4, tag=RING)
        worker(comm)

# ============ Terminal clients ============
def chat_client():
    with socket.create_connection(("127.0.0.1", CHAT_PORT)) as s, s.makefile("r") as f:
        cmd = ""
        while cmd != "bye":
            cmd = input("rider> ").strip()
            if cmd:
                s.sendall((cmd + "\n").encode())
                print(f.readline().strip())

def api():
    return ServerProxy(f"http://127.0.0.1:{RPC_PORT}", allow_none=True)

def rpc_client():
    calls = {"fare": api().get_fare, "zone": api().get_zone_load, "convert": api().convert_currency}
    print("Commands: fare <trip> | zone <1-3> | convert <pkr> | shutdown | quit")
    while True:
        p = input("rpc> ").split()
        if p in (["quit"], ["shutdown"]):
            if p == ["shutdown"]:
                api().shutdown()
            return
        if len(p) == 2 and p[0] in calls and p[1].isdecimal():
            print(calls[p[0]](int(p[1])))

# ============ GUI (plain and step by step) ============
def chat_send(cmd):
    """One persistent TCP connection per browser session."""
    s = st.session_state
    if "sock" not in s:
        sock = socket.create_connection(("127.0.0.1", CHAT_PORT), timeout=60)
        s.sock, s.file = sock, sock.makefile("r", encoding="utf-8")
    s.sock.sendall((cmd + "\n").encode())
    reply = s.file.readline().strip()
    if cmd == "bye" or not reply:
        s.file.close()
        s.sock.close()
        del s.sock, s.file
    return reply or "Connection closed. Send again to reconnect."

def quick_ride(t):
    with socket.create_connection(("127.0.0.1", CHAT_PORT), timeout=60) as s, s.makefile("r") as f:
        s.sendall(f"ride {t}\nbye\n".encode())
        return f.readline().strip()

def place_map(pickup, drop):
    """Large colour map with the car driving from pickup to drop."""
    colour = {1: "#2563eb", 2: "#16a34a", 3: "#ea580c"}
    tint = {1: "#dbeafe", 2: "#dcfce7", 3: "#ffedd5"}
    xy = {n: (v[1] * 82 - 60, 700 - v[2] * 52) for n, v in PLACES.items()}
    s = ("<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 1000 650' font-family='Arial' font-weight='700'>"
         "<rect width='1000' height='650' rx='24' fill='#f1f5e9'/>")
    for z, (cx, cy, rx, ry) in {1: (180, 500, 180, 130), 2: (810, 440, 180, 210), 3: (400, 130, 260, 115)}.items():
        s += (f"<ellipse cx='{cx}' cy='{cy}' rx='{rx}' ry='{ry}' fill='{tint[z]}'/>"
              f"<text x='{cx}' y='{cy + ry - 12}' text-anchor='middle' font-size='22' fill='{colour[z]}'>{AREA[z]}</text>")
    road = "M" + "L".join(f"{xy[n][0]} {xy[n][1]}" for n in ("Haripur Bus Stand", "Main Bazaar", "Mang",
           "PAF-IAST Campus", "Khalabat Township", "TIP Colony", "Kot Najibullah", "Main Bazaar"))
    for w, c in ((22, "#94a3b8"), (16, "#ffffff")):
        s += f"<path d='{road}' fill='none' stroke='{c}' stroke-width='{w}' stroke-linejoin='round'/>"
    (a, b), (c, d) = xy[pickup], xy[drop]
    path = f"M{a} {b}L{c} {d}"
    s += f"<path d='{path}' stroke='#c4b5fd' stroke-width='18' stroke-linecap='round'/>"
    s += f"<path d='{path}' stroke='#6d28d9' stroke-width='7' stroke-dasharray='16 10'/>"
    for n, (x, y) in xy.items():
        big = n in (pickup, drop)
        ty = y + 36 if n in ("Haripur Bus Stand", "Sikandarpur", "Kot Najibullah") else y - 20
        s += (f"<circle cx='{x}' cy='{y}' r='{16 if big else 10}' fill='{colour[PLACES[n][0]]}' stroke='#fff' stroke-width='4'/>"
              f"<text x='{x}' y='{ty}' text-anchor='middle' font-size='{22 if big else 17}' fill='#0f172a' "
              f"stroke='#fff' stroke-width='5' paint-order='stroke'>{n}</text>")
    for (x, y), tag, c in ((xy[pickup], "PICK UP", "#16a34a"), (xy[drop], "DROP", "#dc2626")):
        s += (f"<rect x='{x + 16}' y='{y - 14}' width='92' height='28' rx='14' fill='{c}'/>"
              f"<text x='{x + 62}' y='{y + 6}' text-anchor='middle' font-size='16' fill='#fff'>{tag}</text>")
    s += (f"<text x='-28' y='18' font-size='54'>🚕<animateMotion dur='5s' repeatCount='indefinite' path='{path}'/></text>"
          f"<rect x='720' y='20' width='260' height='52' rx='26' fill='#0f172a'/><text x='850' y='54' text-anchor='middle' "
          f"font-size='24' fill='#fff'>{km_between(pickup, drop)} km trip</text></svg>")
    st.markdown(f"<img style='width:100%' src='data:image/svg+xml;base64,{base64.b64encode(s.encode()).decode()}'>",
                unsafe_allow_html=True)

def price(km):
    return int(150 + 40 * km + .5)


def track(r):
    d = driver_card(r["driver"])
    bar = st.progress(0)
    for i in range(1, 101):
        text = (f"{d['name']} is coming to {r['pickup']}" if i < 40 else
                f"On the way to {r['drop']}" if i < 100 else f"Arrived. Please pay PKR {r['fare']:,}")
        bar.progress(i, text=text)
        time.sleep(0.07)



def page_chat():
    st.subheader("Rider chat")
    s = st.session_state
    s.setdefault("chat", [])
    send = None
    with st.container(border=True):
        st.write("**Book without typing**")
        a, b = st.columns(2)
        pickup = a.selectbox("From", list(PLACES), index=8, key="c_from")
        drop = b.selectbox("To", list(PLACES), index=0, key="c_to")
        a, b = st.columns(2)
        if a.button("Ask the price", width="stretch"):
            send = f"price {pickup} > {drop}"
        if b.button("Book this ride", type="primary", width="stretch"):
            send = f"book {pickup} > {drop}"
    for col, (label, cmd) in zip(st.columns(4), (("Help", "help"), ("Places", "places"),
                                                 ("Drivers", "drivers"), ("End chat", "bye"))):
        if col.button(label, width="stretch"):
            send = cmd
    a, b = st.columns(2)
    if a.button("Test: 3 customers message together", width="stretch"):
        # PDC: thread pool - 3 riders send at the same time
        with ThreadPoolExecutor(3) as pool:
            for t, reply in zip((5, 33, 55), pool.map(quick_ride, (5, 33, 55))):
                s.chat += [("user", f"Customer {t}: ride {t}"), ("assistant", reply)]
    if b.button("Clear screen", width="stretch"):
        s.chat = []
    msg = st.chat_input("Type a message, for example: ride 42") or send
    if msg:
        s.chat += [("user", msg), ("assistant", chat_send(msg.strip()))]
    for who, text in s.chat[-10:]:
        st.chat_message(who).markdown(text.replace(" | ", "  \n"))


def page_proof():
    st.subheader("Inside the system: live proof for the demo")
    info_, batch = api().get_info(), api().get_info()["batch"]
    m = st.columns(4)
    m[0].metric("Processes", 4)
    m[1].metric("Bookings in last batch", len(batch.get("ids", [])))
    m[2].metric("Dispatch time", f"{batch.get('ms', 0)} ms")
    m[3].metric("Answer checked", "Correct" if batch.get("verified") else "Not yet")
    msgs, threads, speed, race, map_ = st.tabs(["Messages", "Threads", "Speed", "Race condition", "Concepts used"])
    with msgs:
        dot = ('digraph{rankdir=LR; nodesep=.5; node[shape=box,style="rounded,filled",fontsize=18,fontname=Arial];'
               'edge[fontsize=14,penwidth=2]; O[label="Office\\nrank 0",fillcolor=gold];')
        colours = {1: "#2563eb", 2: "#16a34a", 3: "#ea580c"}
        for line in info_["log"]:
            if " sent " in line:
                part, z = line.split()[2], int(line.split()[5].strip(","))
                dot += (f'Z{z}[label="{AREA[z]}\\nrank {z}",fillcolor="#eef2ff"];'
                        f'O->Z{z}[label="{part} tag 1",color="{colours[z]}"];'
                        f'Z{z}->O[label="tags 2, 3",style=dashed,color="{colours[z]}"];')
        st.graphviz_chart(dot + "}", width="stretch")
        st.write("Start-up ring: " + " → ".join(f"rank {r}" for r in info_["ring"]))
        st.write("Messages in the order they really happened:")
        st.code("\n".join(info_["log"]) or "Book a ride first.", language=None)
    with threads:
        if not batch:
            st.info("Book a ride first.")
        trips = {t["trip"]: t for t in api().get_trips()}
        for z_ in batch.get("zones", []):
            z, n = z_["zone"], z_["threads"]
            st.write(f"**{AREA[z]}**: {z_['n']} bookings, {n} thread(s)")
            done = [sum(trips[i]["zone"] == z and trips[i]["thread"] == k for i in batch["ids"]) for k in range(n)]
            st.bar_chart({"Thread": [f"Thread {k}" for k in range(n)], "Bookings": done}, x="Thread", y="Bookings",
                         horizontal=True, height=90 + 45 * n)
    with speed:
        size = st.select_slider("Rides to price", [1_000_000, 3_000_000, 6_000_000], 3_000_000)
        if st.button("Run speed test", type="primary"):
            data = api().speed(size)
            for col, r in zip(st.columns(3), data):
                col.metric(f"{r['zones']} process(es)", f"{r['ms']} ms",
                           f"{data[0]['ms'] / max(r['ms'], .1):.2f}x speed", delta_color="off")
            st.bar_chart({"Processes": [str(r["zones"]) for r in data], "Milliseconds": [r["ms"] for r in data]},
                         x="Processes", y="Milliseconds")
    with race:
        if st.button("Run 8 times with 4 threads", type="primary"):
            exe, rows = build(RACE_CPP, "race_demo"), []
            for _ in range(8):
                out = subprocess.run([exe], capture_output=True, text=True, check=True).stdout
                rows.append(list(map(int, out.split())))
            st.line_chart({"Unprotected": [r[1] for r in rows], "With reduction": [r[2] for r in rows]})
            lost = sum(r[0] - r[1] for r in rows)
            st.error(f"Money lost without protection in 8 runs: PKR {lost:,}")
            st.success(f"With reduction every run gave PKR {rows[0][0]:,}")
    with map_:
        st.table([{"Idea": a, "Where it works here": b} for a, b in (
            ("Partial list sending", "Office sends each area only its slice"),
            ("Any source, any tag", "Office accepts replies in any order"),
            ("Ring", "Start-up check and driver count"), ("Partial sums", "Speed test and company total"),
            ("OpenMP threads", "Fare calculation in each area"), ("Sockets and lock", "Message booking"),
            ("XML-RPC", "Receipts, area earnings, currency"))])

TITLE = "Distributed Ride-Hailing Dispatch System"
STEPS = ["Riders send requests", "Master sorts by zone", "Zones match drivers", "Zones report back", "Riders get replies"]

def workflow(step):
    """The proposal workflow, with the current step in yellow."""
    parts = [("R", "Riders"), ("M", "Master\\n(rank 0)"), ("Z", "Zone 1, 2, 3\\n(ranks 1-3)"),
             ("B", "Master collects"), ("A", "Replies")]
    dot = 'digraph{rankdir=LR; node[shape=box,style="rounded,filled",fontsize=16,fontname=Arial];'
    for i, (k, label) in enumerate(parts, 1):
        dot += f'{k}[label="{i}. {label}",fillcolor="{"gold" if i == step else "white"}"];'
    st.graphviz_chart(dot + 'R->M[label="chat"];M->Z[label="MPI"];Z->B[label="MPI"];B->A;}', width="stretch")

def add_requests(n, zone=None):
    q = st.session_state.queue
    for _ in range(n):
        pickup = random.choice([x for x in PLACES if zone in (None, PLACES[x][0])])
        q.append([f"Rider {len(q) + 1}", pickup, random.choice([x for x in PLACES if x != pickup])])

def zone_columns(render):
    for z, col in zip((1, 2, 3), st.columns(3)):
        with col.container(border=True):
            st.markdown(f"### Zone {z}")
            st.caption(f"{AREA[z]}. Process rank {z}. {len(zone_drivers(z))} drivers.")
            render(z)

def page_dispatch():
    s = st.session_state
    s.setdefault("queue", [])
    s.setdefault("step", 1)
    step = s.step
    workflow(step)
    st.header(f"Step {step} of 5: {STEPS[step - 1]}")
    if step == 1:
        st.write("Add ride requests. The **pickup place decides the zone**.")
        a, b, c = st.columns(3)
        name = a.text_input("Rider name", "Kiran")
        pickup = b.selectbox("Pickup", list(PLACES), index=8, format_func=lambda x: f"{x} (Zone {PLACES[x][0]})")
        drop = c.selectbox("Drop", list(PLACES), index=0)
        a, b, c = st.columns(3)
        if a.button("Add this request", type="primary", width="stretch") and pickup != drop:
            s.queue.append([name or "Guest", pickup, drop])
        if b.button("Add 12 random requests", width="stretch"):
            add_requests(12)
        if c.button("Add 25 in Zone 1 (rush)", width="stretch"):
            add_requests(25, 1)
        if s.queue:
            st.dataframe([{"Rider": r, "Pickup": p, "Drop": d, "Goes to": f"Zone {PLACES[p][0]}"} for r, p, d in s.queue],
                         hide_index=True, width="stretch")
            place_map(s.queue[-1][1], s.queue[-1][2])
        else:
            st.info("No requests yet.")
    else:
        rows, batch = s.result["rows"], s.result["batch"]
        stats = {z["zone"]: z for z in batch["zones"]}
    if step == 2:
        st.write("The master reads each pickup place and puts the request in that zone's list. "
                 "It then **sends only that part of the list** to that zone.")
        def waiting(z):
            mine = [r for r in rows if r["zone"] == z]
            st.metric("Requests received", len(mine))
            for r in mine:
                st.write(f"{r['rider']}: {r['pickup']}")
        zone_columns(waiting)
        st.code("\n".join(x for x in s.result["log"] if " sent " in x), language=None)
    elif step == 3:
        st.write("Inside each zone, threads share the list. Each thread gives a driver to a rider and works out the fare.")
        def matching(z):
            if z not in stats:
                st.write("No requests, so this zone rests.")
                return
            st.metric("Threads working", stats[z]["threads"])
            for k in range(stats[z]["threads"]):
                st.markdown(f"**Thread {k}**")
                for r in rows:
                    if r["zone"] == z and r["thread"] == k:
                        st.write(f"{r['rider']} → {driver_card(r['driver'])['name']} ({r['driver']}), PKR {r['fare']}")
        zone_columns(matching)
    elif step == 4:
        st.write("All threads finish (barrier). Each zone sends two messages to the master: the rides and the totals.")
        def report(z):
            if z not in stats:
                st.write("Nothing to report.")
                return
            x = stats[z]
            st.metric("Total fare (reduction)", f"PKR {x['total']:,}")
            st.metric("Higher-price rides (atomic)", x["surge"])
            st.metric("Highest fare (critical)", f"PKR {x['top'][2]}")
            if x["surge"]:
                st.warning("More riders than drivers, so the distance charge is 1.5 times. Some drivers take a second ride.")
        zone_columns(report)
        st.code("\n".join(x for x in s.result["log"] if "received" in x), language=None)
        st.success(f"Master's grand total: PKR {batch['total']:,}. "
                   + ("Matches the one-by-one check." if batch["verified"] else "Check failed."))
    elif step == 5:
        st.write("The master saves every result and answers each rider.")
        for r in rows[:30]:
            d = driver_card(r["driver"])
            st.chat_message("assistant").write(
                f"**{r['rider']}**: {d['name']} ({d['car']}, {d['plate']}) is coming to {r['pickup']}. Fare PKR {r['fare']:,}.")
        if len(rows) > 30:
            st.caption(f"{len(rows) - 30} more replies are in Ride records.")
    st.divider()
    back, _, nxt = st.columns([1, 2, 1])
    if step > 1 and back.button("Back", width="stretch"):
        s.step -= 1
        st.rerun()
    if step < 5 and nxt.button("Send to master" if step == 1 else "Next step", type="primary",
                               width="stretch", disabled=not s.queue):
        if step == 1:
            s.result = api().book_many(s.queue)
        s.step += 1
        st.rerun()
    if step == 5 and nxt.button("Start new requests", type="primary", width="stretch"):
        s.queue, s.step = [], 1
        st.rerun()

def page_records():
    st.header("Ride records (read through XML-RPC)")
    def load_box(z):
        x = api().get_zone_load(z)
        st.metric("Requests", x["requests"])
        st.metric("Total fare", f"PKR {x['total_fare']:,}")
        st.metric("Higher-price rides", x["surge_count"])
    zone_columns(load_box)
    trips = api().get_trips()
    if not trips:
        st.info("No rides yet. Use the Dispatch page first.")
        return
    n = st.selectbox("Find a ride by number", [t["trip"] for t in trips][::-1],
                     format_func=lambda t: f"{t}: {api().get_fare(t)['rider']}")
    r = api().get_fare(n)
    d = driver_card(r["driver"])
    a, b, c = st.columns(3)
    a.metric("Driver", d["name"], f"{d['car']}, {d['plate']}", delta_color="off")
    b.metric("Fare", f"PKR {r['fare']:,}")
    cur = c.selectbox("Currency", list(RATES))
    c.metric("Converted", f"{cur} {api().convert_currency(r['fare'])[cur]}")
    place_map(r["pickup"], r["drop"])
    if st.button("Track this ride", type="primary"):
        track(r)

def page_drivers():
    st.header("Zones and drivers")
    zone_columns(lambda z: st.write(", ".join(x for x in PLACES if PLACES[x][0] == z)))
    a, b = st.columns(2)
    if a.button("Count drivers (ring)", width="stretch"):
        data = api().patrol()
        st.write("Master → " + " → ".join(f"Zone {z} adds {n}" for z, n in data) + " → Master")
        st.success(f"{sum(n for _, n in data)} drivers on duty.")
def page_emergency():
    st.header("🚨 Emergency ride")
    st.write("The master asks **all three zones at once** for their nearest free driver and sends whoever "
             "can arrive first. Emergency fare is the normal fare **plus PKR 10**.")
    a, b, c = st.columns(3)
    name = a.text_input("Patient or rider name", "Sara")
    pickup = b.selectbox("Where are you?", list(PLACES), index=8)
    drop = c.selectbox("Where to go?", list(PLACES), index=list(PLACES).index("DHQ Hospital"))
    if st.button("🚨 Call emergency ride", type="primary", width="stretch"):
        st.session_state.sos = api().emergency(name, pickup, drop)
    out = st.session_state.get("sos")
    if not out:
        return
    if "error" in out:
        st.error(out["error"])
        return
    r, d = out["ride"], driver_card(out["ride"]["driver"])
    st.error(f"**{d['name']}** ({d['car']}, {d['plate']}) reaches {r['pickup']} in **{out['eta']} minutes** "
             f"to take {r['rider']} to {r['drop']}.")
    st.metric("Emergency fare", f"PKR {r['fare']:,}", "includes PKR 10 emergency charge", delta_color="off")
    st.subheader("Replies from the zones, in the order they arrived")
    st.table([{"Arrived": i + 1, "From zone": x["zone"], "Tag": x["tag"],
               "Driver": driver_card(x["driver"])["name"] if x["driver"] else "None free",
               "Waiting at": x["at"], "Minutes away": str(x["eta"]) if x["driver"] else "-",
               "Chosen": "YES" if x["driver"] == r["driver"] else ""} for i, x in enumerate(out["replies"])])
    place_map(r["pickup"], r["drop"])
    a, b = st.columns(2)
    if a.button("Track the driver", width="stretch"):
        track(r)
    if b.button("Pay cash and free the driver", width="stretch"):
        api().pay(r["trip"], "Cash")
        del st.session_state.sos
        st.rerun()

def page_payment():
    st.header("Payment and free drivers")
    note = st.session_state.pop("paid_note", None)
    if note:
        st.success(note)
    unpaid = [t for t in api().get_trips() if not t.get("paid")]
    if unpaid:
        trips = {t["trip"]: t for t in unpaid}
        n = st.selectbox("Ride to pay", list(trips), format_func=lambda t:
                         f"{t}: {trips[t]['rider']}, {trips[t]['drop']}, PKR {trips[t]['fare']}")
        method = st.radio("Payment method (simulated)", ["Cash", "Card", "Mobile wallet"], horizontal=True)
        a, b = st.columns(2)
        if a.button("Pay this ride", type="primary", width="stretch"):
            out = api().pay(n, method)
            st.session_state.paid_note = out.get("error") or (
                f"PKR {out['fare']} paid. Driver {out['driver']} " +
                (f"went to {out['stand']} and is free." if out["stand"] else "still has another ride."))
            st.rerun()
        if b.button("Pay all rides", width="stretch"):
            for t in trips:
                api().pay(t, method)
            st.rerun()
    else:
        st.info("No unpaid rides. All drivers are free.")
    board = api().driver_board()
    def column(z):
        mine = [d for d in board if d["zone"] == z]
        st.metric("Free drivers", f"{sum(not d['trip'] for d in mine)} of {len(mine)}")
        st.dataframe([{"Driver": driver_card(d["driver"])["name"], "ID": d["driver"],
                       "Status": f"On trip {d['trip']}" if d["trip"] else "Free",
                       "Place": "" if d["trip"] else d["place"]} for d in mine], hide_index=True, width="stretch")
    zone_columns(column)

def gui():
    global st
    import streamlit as st
    st.set_page_config(page_title=TITLE, page_icon="🚕", layout="wide")
    st.markdown("""<style>html{font-size:19px}.block-container{max-width:1200px;padding-top:2.5rem}
.stButton button{min-height:3rem}</style>""", unsafe_allow_html=True)
    st.title("🚕 " + TITLE)
    try:
        api().get_info()
    except OSError:
        st.warning("The system is off.")
        if st.button("Start system", type="primary"):
            # PDC: process creation - start 4 MPI processes (oversubscribe allows a small cloud machine)
            os.environ.update(OMPI_MCA_rmaps_base_oversubscribe="1", PRTE_MCA_rmaps_default_mapping_policy=":oversubscribe")
            subprocess.Popen(["mpiexec", "-n", "4", sys.executable, "-u", os.path.abspath(__file__), "server"])
            with st.spinner("Starting"):
                for _ in range(60):
                    time.sleep(1)
                    try:
                        api().get_info()
                        break
                    except OSError:
                        pass
                else:
                    st.error("Could not start. Read the error in the terminal.")
                    return
            st.rerun()
        return
    pages = {"1. Dispatch workflow": page_dispatch, "2. Emergency ride": page_emergency, "3. Rider chat": page_chat, "4. Ride records": page_records, "Payment and free drivers": page_payment,
             "5. Zones and drivers": page_drivers, "6. Under the hood": page_proof}
    choice = st.sidebar.radio("Menu", list(pages))
    if os.name == "nt" and st.sidebar.button("Shut down system"):
        if "sock" in st.session_state:
            chat_send("bye")
        api().shutdown()
        st.warning("The system is stopping.")
        return
    pages[choice]()

if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "gui"
    if mode == "race":
        out = subprocess.run([build(RACE_CPP, "race_demo")], capture_output=True, text=True).stdout.split()
        print("Expected {}  Racy {}  Reduction {}".format(*out))
    else:
        {"server": server, "client": chat_client, "rpc": rpc_client}.get(mode, gui)()