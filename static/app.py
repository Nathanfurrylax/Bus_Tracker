import csv, io, math, os, threading, time, zipfile
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, request, send_from_directory
from google.transit import gtfs_realtime_pb2

# Variable d'environnement à définir sur Render : GTFS_RT_URL (l'URL temps réel avec votre apiKey)
RT_URL = os.environ["GTFS_RT_URL"]
STATIC_URL = os.environ.get(
    "GTFS_URL", "https://www.data.gouv.fr/api/1/datasets/r/19990c8d-e56f-4a13-afbb-795cddd1a6da")
TZ = ZoneInfo("Europe/Paris")
app = Flask(__name__, static_folder="static")
D = {"ready": False}
RT = {"t": 0, "d": {}}


def secs(s):
    h, m, x = s.split(":")
    return int(h) * 3600 + int(m) * 60 + int(x)


def rows(z, name):
    if name not in z.namelist():
        return []
    return csv.DictReader(io.TextIOWrapper(z.open(name), "utf-8-sig"))


def load():
    z = zipfile.ZipFile(io.BytesIO(requests.get(STATIC_URL, timeout=180).content))
    stops = {r["stop_id"]: (r["stop_name"], float(r["stop_lat"]), float(r["stop_lon"]))
             for r in rows(z, "stops.txt") if r.get("stop_lat")}
    routes = {r["route_id"]: r.get("route_short_name") or r.get("route_long_name", "") for r in rows(z, "routes.txt")}
    trips = {r["trip_id"]: (routes.get(r["route_id"], "?"), r["service_id"], r.get("trip_headsign", ""))
             for r in rows(z, "trips.txt")}
    cal = {r["service_id"]: r for r in rows(z, "calendar.txt")}
    exc = {(r["service_id"], r["date"]): r["exception_type"] for r in rows(z, "calendar_dates.txt")}
    st = {}
    for r in rows(z, "stop_times.txt"):
        a, d = r["arrival_time"].strip(), r["departure_time"].strip()
        if not (a or d):
            continue
        st.setdefault(r["trip_id"], []).append(
            (int(r["stop_sequence"]), r["stop_id"], secs(a or d), secs(d or a)))
    by_stop = {}
    for t, l in st.items():
        l.sort()
        for i, x in enumerate(l):
            by_stop.setdefault(x[1], []).append((x[3], t, i))
    for l in by_stop.values():
        l.sort()
    D.update(stops=stops, trips=trips, cal=cal, exc=exc, st=st, by_stop=by_stop, ready=True)


def active(service, d):
    ds = d.strftime("%Y%m%d")
    e = D["exc"].get((service, ds))
    if e:
        return e == "1"
    c = D["cal"].get(service)
    return bool(c and c["start_date"] <= ds <= c["end_date"] and c[d.strftime("%A").lower()] == "1")


def realtime():
    """Retards par trajet : {trip_id: [(stop_sequence, retard_s), ...]} (cache 20 s)."""
    if time.time() - RT["t"] < 20:
        return RT["d"]
    try:
        f = gtfs_realtime_pb2.FeedMessage()
        f.ParseFromString(requests.get(RT_URL, timeout=15).content)
        midnight = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        out = {}
        for e in f.entity:
            if not e.HasField("trip_update"):
                continue
            tu, tid, l = e.trip_update, e.trip_update.trip.trip_id, []
            for u in tu.stop_time_update:
                ev = u.departure if u.HasField("departure") else u.arrival
                if ev.HasField("delay"):
                    l.append((u.stop_sequence, ev.delay))
                elif ev.time:
                    sched = next((x[3] for x in D["st"].get(tid, []) if x[0] == u.stop_sequence), None)
                    if sched is not None:
                        l.append((u.stop_sequence, int(ev.time - midnight - sched)))
            out[tid] = sorted(l)
        RT.update(t=time.time(), d=out)
    except Exception as ex:
        print("GTFS-RT indisponible :", ex)
        RT["t"] = time.time() - 10  # on réessaie bientôt
    return RT["d"]


def delay(rtd, tid, seq):
    d = 0
    for s, v in rtd.get(tid, []):
        if s > seq:
            break
        d = v
    return d


def hav(a, b, c, d):
    r = math.pi / 180
    h = math.sin((c - a) * r / 2) ** 2 + math.cos(a * r) * math.cos(c * r) * math.sin((d - b) * r / 2) ** 2
    return 12742000 * math.asin(math.sqrt(h))


@app.get("/api/stops")
def api_stops():
    if not D["ready"]:
        return jsonify(error="Données en cours de chargement, réessayez dans une minute."), 503
    q = request.args.get("q", "").lower().strip()
    lat, lon = request.args.get("lat", type=float), request.args.get("lon", type=float)
    res = []
    for sid, (name, la, lo) in D["stops"].items():
        if q and q not in name.lower():
            continue
        res.append({"id": sid, "name": name, "lat": la, "lon": lo,
                    "dist": round(hav(lat, lon, la, lo)) if lat is not None else None})
    res.sort(key=lambda s: (s["dist"] is None, s["dist"] or 0, s["name"]))
    return jsonify(res[:15])


@app.get("/api/plan")
def api_plan():
    if not D["ready"]:
        return jsonify(error="Données en cours de chargement, réessayez dans une minute."), 503
    now = datetime.now(TZ)
    n = now.hour * 3600 + now.minute * 60 + now.second
    board = request.args["board"]
    want = {x.strip().lower() for x in request.args.get("routes", "").split(",") if x.strip()}
    dlat, dlon = request.args.get("dlat", type=float), request.args.get("dlon", type=float)
    speed = request.args.get("speed", 4.8, type=float) * 1000 / 3600  # m/s
    radius = request.args.get("radius", 800, type=float)
    horizon = request.args.get("horizon", 180, type=int) * 60
    rtd, cache, out = realtime(), {}, []
    for sched, tid, i in D["by_stop"].get(board, []):
        line, svc, head = D["trips"][tid]
        if want and line.lower() not in want:
            continue
        seq = D["st"][tid][i][0]
        dl = delay(rtd, tid, seq)
        if not n - 60 <= sched + dl <= n + horizon:
            continue
        if svc not in cache:
            cache[svc] = active(svc, now)
        if not cache[svc]:
            continue
        o = {"line": line, "head": head, "sched": sched, "dep": sched + dl, "delay": dl, "rt": tid in rtd}
        if dlat is not None:
            best = None
            for s in D["st"][tid][i + 1:]:
                name, la, lo = D["stops"].get(s[1], (None, 0, 0))
                dist = hav(la, lo, dlat, dlon) if name else 1e9
                if dist <= radius:
                    arr = s[2] + delay(rtd, tid, s[0])
                    walk = dist * 1.3 / speed
                    if best is None or arr + walk < best["final"]:
                        best = {"alight": name, "arr": arr, "walk": round(walk), "final": round(arr + walk)}
            if not best:
                continue
            o.update(best)
        out.append(o)
    out.sort(key=lambda o: o["dep"])
    return jsonify(now=n, options=out[:12])


@app.get("/api/status")
def api_status():
    return jsonify(ready=D["ready"], realtime_trips=len(RT["d"]))


@app.get("/")
def index():
    return send_from_directory("static", "index.html")


threading.Thread(target=load, daemon=True).start()
