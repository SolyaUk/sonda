#!/usr/bin/env python3
"""
geo_watch.py - is a node where the databases say it is? Checked by ping (v1.0, 2026-12-24)

No answer comes back faster than light travels in fiber: 1 ms means that a node is
at most 102 km away from the probe. So a short answer proves a place, and an answer
that is too short for the place in the database disproves it. A long answer proves
nothing: detours are common, even inside one city. That is why only the shortest
answers count, never the average, and a crooked route cannot make up a wrong place:
in the worst case the place stays unproven.

For every address of a validator, and again every RECHECK_DAYS:
  1. probes of different networks near the place that SONDA shows now;
  2. if they are not close (NEAR_MS), one probe in each big hub of the world;
  3. then probes in the cities inside the circle that the shortest answer leaves,
     again and again, until probes of two networks in one city are close;
  4. for a new place, probes in the cities around it: the closest one gives the name.
A probe may itself be recorded in a wrong place. So a city counts as proven only when
the answers of all other probes allow it, and probes caught twice are not asked again.

Verdicts:
  confirmed   the place is proven, and it is the one that SONDA shows
  moved       the place is proven, and it is another one
  unclear     the node answers, but no place could be proven: nothing changes
  silent      no answer to ping, nor from the gossip port over TCP

How exact it is: an answer in t ms leaves a circle of t * 102 km, 200 km at NEAR_MS.
Real routes are not straight, so in practice it is the city or its surroundings;
districts and neighbour cities stay as the databases have them ("Offenbach" and
"Frankfurt am Main" are one place here). The published rtt_ms tells the circle.

Probes: Globalping (globalping.io), a public network, 250 tests an hour without an
account. The first round over 1,200 addresses takes about two days.

Run by run_sonda.py, one thread for all clusters. Writes <data_dir>/watch/geo.json,
read by the analyzer on every cycle.

By hand, for one address (prints the verdict and the shortest answers, writes nothing):
  python3 geo_watch.py --ip 64.130.37.11 --at 50.11,8.68 [--port 8001]
"""

import argparse
import json
import logging
import math
import os
import random
import threading
import time
from collections import Counter, deque
from datetime import datetime, timezone

import requests

logger = logging.getLogger("geo_watch")

FORMAT = 1
API = "https://api.globalping.io/v1"
AGENT = "SONDA (https://sonda.network)"
KM_PER_MS = 102.0      # light in fiber, there and back
NEAR_MS = 2.0          # an answer within this proves the city, when a second network says the same
NEAR_KM = 60           # one place: a city with its suburbs and the data centers around it
SURE_MS = 0.5          # a new place with a longer answer: the cities around it are asked too, the closest one gives the name
MARGIN_KM = 20         # databases give the center of a city, not the building
PACKETS = 6            # per probe; the shortest answer counts
FIRST, SPREAD = 4, 8   # probes in the first step; cities in every later one
STEPS = 7
TESTS_PER_HOUR = 230   # one probe is one test
RECHECK_DAYS = 7
KEEP_DAYS = 60         # a proven place that later checks could not prove again
DISTRUST = 2           # a probe with this many impossible answers is recorded in a wrong place
PROBES_S = 6 * 3600    # how often to read the list of probes
NODES_S = 900          # and the list of nodes
REPORT_S = 6 * 3600    # corrected locations go to the debug bot, at most one message in this time
HUBS = [("DE", "Frankfurt"), ("GB", "London"), ("PL", "Warsaw"), ("FI", "Helsinki"), ("US", "New York"), ("US", "Chicago"), ("US", "Dallas"),
        ("US", "Los Angeles"), ("BR", "Sao Paulo"), ("SG", "Singapore"), ("JP", "Tokyo"), ("HK", "Hong Kong"), ("AU", "Sydney"),
        ("ZA", "Johannesburg"), ("IN", "Mumbai"), ("AE", "Dubai")]


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")


def km(a, b):
    p = math.pi / 180
    x = math.sin((b[0] - a[0]) * p / 2) ** 2 + math.cos(a[0] * p) * math.cos(b[0] * p) * math.sin((b[1] - a[1]) * p / 2) ** 2
    return 12742 * math.asin(min(1, math.sqrt(x)))


# ---------------------------------------------------------------------------
# where to ask and what the answers mean: no network, no files
# ---------------------------------------------------------------------------

class Map:
    """Cities with probes: {(country, state, city): {"at": (lat, lon), "nets": {asn: in a data center}}}."""

    def __init__(self, probes, distrusted=()):
        self.cities = {}
        for p in probes:
            loc = p["location"]
            city = (loc["country"], loc.get("state") or "", loc["city"])
            if (city, loc["asn"]) in distrusted:
                continue
            c = self.cities.setdefault(city, {"at": (loc["latitude"], loc["longitude"]), "nets": {}})
            c["nets"][loc["asn"]] = c["nets"].get(loc["asn"], False) or "datacenter-network" in (p.get("tags") or [])

    def around(self, at, radius):
        """Cities inside the circle, those with the most networks first."""
        near = [k for k, c in self.cities.items() if km(at, c["at"]) <= radius]
        return sorted(near, key=lambda k: -len(self.cities[k]["nets"]))

    def networks(self, city, n, skip=()):
        """n probes of this city in different networks, data centers before homes: [(city, asn)]."""
        nets = [a for a in self.cities[city]["nets"] if a not in skip]
        random.shuffle(nets)
        nets.sort(key=lambda a: not self.cities[city]["nets"][a])
        return [(city, a) for a in nets[:n]]

    def hubs(self):
        out = []
        for country, name in HUBS:
            same = [c for c in self.cities if (c[0], c[2]) == (country, name)]
            if same:
                out += self.networks(max(same, key=lambda c: len(self.cities[c]["nets"])), 1)
        return out

    def impossible(self, answers, place):
        """Probes whose answers are too short for a node in this place."""
        return {p for p, ms in answers.items() if km(self.cities[p[0]]["at"], place) > ms * KM_PER_MS + MARGIN_KM}


def first_probes(world, at):
    """FIRST probes of different networks near the place: the closest cities, a few networks from each."""
    picks, nets = [], set()
    cities = sorted(world.around(at, NEAR_KM), key=lambda k: km(at, world.cities[k]["at"]))
    for share in (2, FIRST):
        for city in cities:
            for p in world.networks(city, share, nets):
                if len(picks) < FIRST:
                    picks.append(p); nets.add(p[1])
    return picks


def next_probes(world, answers, asked):
    """Where to ask next: more networks of the city that is close, else cities inside the circle around the shortest answer.

    Places that contradict the fewest answers go first: this narrows the circle, and a probe
    recorded in a wrong place does not lead astray.
    """
    against = lambda city: len(world.impossible(answers, world.cities[city]["at"]))
    times = Counter(c for c, _ in asked)      # a city that answered over a detour gets another chance, after the new ones
    for (city, _), ms in sorted(answers.items(), key=lambda x: (against(x[0][0]), x[1])):
        if ms <= NEAR_MS:
            picks = world.networks(city, FIRST, {a for c, a in asked if c == city})
        else:
            picks, places = [], []
            for c in sorted(world.around(world.cities[city]["at"], ms * KM_PER_MS), key=lambda c: (against(c), times[c])):
                at = world.cities[c]["at"]
                if len(picks) < SPREAD and all(km(at, p) > NEAR_KM for p in places):
                    new = world.networks(c, 1, {a for x, a in asked if x == c})
                    picks += new; places += [at] if new else []
        if picks:
            return picks
    return []


def judge(world, at, answers):
    """(verdict, city, facts) from all answers {(city, asn): ms}; verdict None = ask more."""
    best = None
    for city in {c for (c, _), ms in answers.items() if ms <= NEAR_MS}:
        here = world.cities[city]["at"]
        close = {asn for (c, asn), ms in answers.items() if ms <= NEAR_MS and km(world.cities[c]["at"], here) <= NEAR_KM}
        against = len(world.impossible(answers, here))
        ms = min(t for (c, _), t in answers.items() if c == city)
        if best is None or (len(close) - 2 * against, -ms) > best[0]:
            best = (len(close) - 2 * against, -ms), city, len(close), against
    if not best:
        return None, None, {}
    (_, ms), city, close, against = best
    facts = {"rtt_ms": round(-ms, 2), "networks": close}
    if close < 2 or close <= 2 * against:
        return None, city, facts
    if at and km(at, world.cities[city]["at"]) <= NEAR_KM:
        return "confirmed", city, facts
    if not at or len({asn for _, asn in world.impossible(answers, at)}) >= 2:
        return "moved", city, facts
    return None, city, facts                  # too far for the same place, too close to be disproved: shorter answers may tell


class GeoCheck:
    """The whole check of one address. ping(ip, picks, port) -> {(city, asn): ms} is given from outside, so tests need no network."""

    def __init__(self, world, ping):
        self.world, self.ping = world, ping
        self.answers = {}

    def run(self, ip, at=None, port=None):
        answers, asked, tcp, tests = self.answers, set(), None, 0
        hubs = self.world.hubs()
        picks = (at and first_probes(self.world, at)) or hubs
        verdict, city, facts, refined = None, None, {}, False
        for _ in range(STEPS):
            if not picks:
                break
            got = self.ping(ip, picks, tcp); tests += len(picks)
            if not got and not answers and port and tcp is None:   # many nodes drop ping but listen on the gossip port
                tcp = port
                got = self.ping(ip, picks, tcp); tests += len(picks)
            asked |= set(picks)
            answers.update({p: ms for p, ms in got.items() if p[0] in self.world.cities})
            verdict, city, facts = judge(self.world, at, answers)
            if verdict == "moved" and facts["rtt_ms"] > SURE_MS and not refined:
                refined = True
                picks = [p for c in self.world.around(self.world.cities[city]["at"], NEAR_KM)
                         for p in self.world.networks(c, 1, {a for x, a in asked if x == c})][:SPREAD]
                continue
            if verdict or (not answers and len(asked) >= FIRST):
                break
            if min(answers.values(), default=1e9) > NEAR_MS and any(p not in asked for p in hubs):
                picks = [p for p in hubs if p not in asked]
            else:
                picks = next_probes(self.world, answers, asked)
        return {"verdict": verdict or ("unclear" if answers else "silent"), "city": city if verdict else None, "tests": tests, **(facts if verdict else {})}


def name_place(world, city, known):
    """The proven city as SONDA calls it, {"city", "region", "country_code", "latitude", "longitude"}.

    known: Counter of (city, region, country, lat, lon) over all published nodes. The same name first
    ("Frankfurt" is "Frankfurt am Main" there), then the most common place around the probe.
    """
    here = world.cities[city]["at"]
    near = [(n, p) for p, n in known.items() if p[2] == city[0] and km(here, p[3:]) <= NEAR_KM / 2]
    same = [x for x in near if x[1][0].lower().startswith(city[2].lower())]
    if near:
        name, region, country, lat, lon = max(same or near)[1]
    else:
        name, region, country, (lat, lon) = city[2], city[1], city[0], here
    return {"city": name, "region": region, "country_code": country, "latitude": lat, "longitude": lon}


# ---------------------------------------------------------------------------
# Globalping
# ---------------------------------------------------------------------------

class Stopped(Exception):
    pass


class Globalping:
    """Pings from chosen probes, inside the hourly limit."""

    def __init__(self, stop, token=None):
        self.stop, self.spent = stop, deque()
        self.headers = {"User-Agent": AGENT, **({"Authorization": f"Bearer {token}"} if token else {})}
        self.per_hour = TESTS_PER_HOUR * (2 if token else 1)

    def wait(self, seconds):
        if self.stop.wait(max(0.0, seconds)):
            raise Stopped()

    def probes(self):
        r = requests.get(f"{API}/probes", headers=self.headers, timeout=60)
        r.raise_for_status()
        return r.json()

    def ping(self, ip, picks, port=None):
        body = {"type": "ping", "target": ip,
                "locations": [{"country": c, **({"state": s} if s else {}), "city": n, "asn": a, "limit": 1} for (c, s, n), a in picks],
                "measurementOptions": {"packets": PACKETS, **({"protocol": "TCP", "port": port} if port else {})}}
        while True:
            now = time.time()
            while self.spent and self.spent[0][0] < now - 3600:
                self.spent.popleft()
            over = sum(n for _, n in self.spent) + len(picks) - self.per_hour
            if over <= 0:
                break
            for ts, n in self.spent:          # wait until enough of the earlier tests are an hour old
                over -= n
                if over <= 0:
                    self.wait(ts + 3601 - now)
                    break
        r = requests.post(f"{API}/measurements", json=body, headers=self.headers, timeout=30)
        if r.status_code in (400, 422):       # an address that may not be asked, or none of these probes is online now
            return {}
        if r.status_code == 429:              # somebody else uses the limit of this address too
            self.wait(min(3600, max(60, int(r.headers.get("X-RateLimit-Reset") or 600))))
            r = requests.post(f"{API}/measurements", json=body, headers=self.headers, timeout=30)
        r.raise_for_status()
        doc = r.json()
        self.spent.append((time.time(), int(doc.get("probesCount") or len(picks))))
        deadline = time.time() + 60
        while time.time() < deadline:
            self.wait(1.5)
            r = requests.get(f"{API}/measurements/{doc['id']}", headers=self.headers, timeout=30)
            if r.status_code == 429:
                self.wait(5)
                continue
            r.raise_for_status()
            got = r.json()
            if got["status"] != "in-progress":
                return self.read(got)
        raise RuntimeError(f"measurement {doc['id']} did not end")

    @staticmethod
    def read(doc):
        out = {}
        for r in doc.get("results") or []:
            p, ms = r["probe"], ((r["result"].get("stats") or {}).get("min"))
            if ms is not None:
                key = (p["country"], p.get("state") or "", p["city"]), p["asn"]
                out[key] = min(ms, out.get(key, ms))
        return out


# ---------------------------------------------------------------------------
# thread
# ---------------------------------------------------------------------------

class GeoWatch(threading.Thread):
    """Goes over the addresses of all clusters, one after another. Never raises, never blocks the shutdown."""

    def __init__(self, clusters, data_dir, stop, api=None, report=None):
        super().__init__(name="geo", daemon=True)
        self.clusters, self.data_dir, self.stop, self.report = clusters, data_dir, stop, report
        self.api = api or Globalping(stop)
        self.path = os.path.join(data_dir, "watch", "geo.json")
        self.world, self.world_ts, self.nodes, self.known, self.nodes_ts = None, 0, {}, Counter(), 0
        self.addresses, self.distrusted = {}, Counter()     # ip -> what is known, (city, asn) -> impossible answers
        self.corrected, self.reported = [], time.time()
        self.load()

    # files

    def load(self):
        try:
            with open(self.path) as f:
                doc = json.load(f)
            if doc.get("format") == FORMAT:
                self.addresses = doc["addresses"]
                self.distrusted = Counter({((c, s, n), a): k for c, s, n, a, k in doc["distrusted"]})
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"{self.path} is unreadable, starting over: {e}")

    def save(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path + ".tmp", "w") as f:
            json.dump({"format": FORMAT, "updated": iso(time.time()), "addresses": self.addresses,
                       "distrusted": [[*c, a, k] for (c, a), k in self.distrusted.items()]}, f, separators=(",", ":"))
        os.replace(self.path + ".tmp", self.path)

    def read_nodes(self):
        """{ip: {"name", "cluster", "stake", "at", "city", "country_code", "port"}} from the published files, and the names of places."""
        nodes, known = {}, Counter()
        for rank, cluster in enumerate(self.clusters):
            for kind in ("validators", "rpc"):
                try:
                    with open(os.path.join(self.data_dir, "current", cluster, f"{kind}.json")) as f:
                        records = json.load(f)["records"]
                except FileNotFoundError:
                    continue
                for r in records:
                    ip, g = r.get("ip_address"), r.get("geolocation") or {}
                    if not ip:
                        continue
                    at = (g["latitude"], g["longitude"]) if g.get("latitude") is not None and g.get("longitude") is not None else None
                    if at and g.get("city") and g.get("country_code"):
                        known[(g["city"], g.get("region") or "", g["country_code"], *at)] += 1
                    node = {"name": r.get("name") or r.get("identity_pubkey", "")[:8], "cluster": cluster, "at": at, "port": r.get("gossip_port"),
                            "city": g.get("city"), "country_code": g.get("country_code"),
                            "order": (kind == "rpc", rank, -(r.get("activated_stake_lamports") or 0))}
                    if ip not in nodes or node["order"] < nodes[ip]["order"]:
                        nodes[ip] = node
        return nodes, known

    # the work

    def refresh(self):
        now = time.time()
        if now - self.nodes_ts >= NODES_S:
            nodes, known = self.read_nodes()
            if nodes:
                self.nodes, self.known = nodes, known
                gone = [ip for ip, a in self.addresses.items() if ip not in nodes and now - a["tried_ts"] > KEEP_DAYS * 86400]
                for ip in gone:
                    del self.addresses[ip]
            self.nodes_ts = now
        if self.world is None or now - self.world_ts >= PROBES_S:
            try:
                self.world = Map(self.api.probes(), {p for p, k in self.distrusted.items() if k >= DISTRUST})
                self.world_ts = now
            except Exception as e:
                if self.world is None:
                    raise
                logger.warning(f"list of probes: {type(e).__name__}, the old one stays")
                self.world_ts = now - PROBES_S + 600

    def due(self):
        """Addresses to check now, the most important first: new ones by stake, then those checked longest ago."""
        old = time.time() - RECHECK_DAYS * 86400
        tried = lambda ip: self.addresses[ip]["tried_ts"] if ip in self.addresses else 0
        return sorted((ip for ip in self.nodes if tried(ip) < old), key=lambda ip: (tried(ip), self.nodes[ip]["order"]))

    def check(self, ip):
        node, now = self.nodes[ip], time.time()
        check = GeoCheck(self.world, self.api.ping)
        res = check.run(ip, node["at"], node["port"])
        old, day = self.addresses.get(ip) or {}, iso(now)[:10]
        if res["city"] is None:               # an earlier proof holds for a while
            keep = old if old.get("place") and now - old["ts"] < KEEP_DAYS * 86400 else {}
            self.addresses[ip] = {**keep, "tried": day, "tried_ts": int(now), "tried_verdict": res["verdict"]}
            return res
        place = name_place(self.world, res["city"], self.known)
        if res["verdict"] == "confirmed":     # the name that is shown already, it may be a suburb
            place = {"city": node["city"], "country_code": node["country_code"], "latitude": node["at"][0], "longitude": node["at"][1]}
        else:
            self.corrected.append(f"{node['name']} ({node['cluster']}, {ip}): {node['city'] or 'unknown'}, {node['country_code'] or '??'} -> "
                                  f"{place['city']}, {place['country_code']}, {res['rtt_ms']} ms")
            logger.info("location corrected: " + self.corrected[-1])
        self.addresses[ip] = {"verdict": res["verdict"], "place": place, "rtt_ms": res["rtt_ms"], "networks": res["networks"],
                              "checked": day, "ts": int(now), "tried": day, "tried_ts": int(now), "tried_verdict": res["verdict"]}
        for p in self.world.impossible(check.answers, self.world.cities[res["city"]]["at"]):
            self.distrusted[p] += 1
            if self.distrusted[p] == DISTRUST:
                logger.info(f"probe {p} is not where it is recorded, not asked any more")
                self.world.cities[p[0]]["nets"].pop(p[1], None)
        return res

    def send_report(self, done):
        if self.report and self.corrected and (done or time.time() - self.reported >= REPORT_S):
            proven = sum(1 for ip in self.nodes if (self.addresses.get(ip) or {}).get("place"))
            tried = sum(1 for ip in self.nodes if ip in self.addresses)
            more = [f"and {len(self.corrected) - 20} more"] if len(self.corrected) > 20 else []
            self.report("\n".join([f"Locations corrected by ping: {len(self.corrected)}", *self.corrected[:20], *more,
                                   f"Proven {proven} of {len(self.nodes)} addresses, checked {tried}"]))
            self.corrected, self.reported = [], time.time()

    def run(self):
        failures = 0
        logger.info(f"geo watch started, {len(self.addresses)} addresses known")
        while not self.stop.is_set():
            try:
                self.refresh()
                todo = self.due()
                if todo:
                    self.check(todo[0])
                    self.save()
                self.send_report(done=not todo)
                failures = 0
                self.stop.wait(1 if todo else 600)
            except Stopped:
                break
            except Exception as e:
                failures += 1
                if failures in (1, 5) or failures % 100 == 0:
                    logger.warning(f"geo watch, {failures} failures in a row: {type(e).__name__}: {str(e)[:200]}")
                self.stop.wait(min(1800, 30 * failures))


def main():
    ap = argparse.ArgumentParser(description="Where is this address? Nothing is written")
    ap.add_argument("--ip", required=True)
    ap.add_argument("--at", help="the place to check, lat,lon")
    ap.add_argument("--port", type=int, help="gossip port, asked over TCP when ping gets no answer")
    args = ap.parse_args()
    api = Globalping(threading.Event())
    check = GeoCheck(Map(api.probes()), api.ping)
    res = check.run(args.ip, tuple(float(x) for x in args.at.split(",")) if args.at else None, args.port)
    print(json.dumps(res))
    for (city, asn), ms in sorted(check.answers.items(), key=lambda x: x[1])[:12]:
        print(f"  {ms:8.2f} ms  AS{asn:<7} {', '.join(x for x in reversed(city) if x)}")


if __name__ == "__main__":
    main()
