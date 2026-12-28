#!/usr/bin/env python3
"""
geo_watch.py - is a node where the databases say it is? Checked by ping (v1.3, 2026-12-28)

No answer comes back faster than light travels in fiber: 1 ms means that a node is
at most 102 km away from the probe. So a short answer proves a place, and an answer
that is too short for the place in the database disproves it. A long answer proves
nothing: detours are common, even inside one city. That is why only the shortest
answers count, never the average, and a crooked route cannot make up a wrong place:
in the worst case the place stays unproven.

For every address of a validator, of the server on which it waits, and of an RPC node, and again every RECHECK_DAYS:
  1. probes of different networks near the place that SONDA shows now, or those that
     were close to another node of the same provider in the same city;
  2. if they are not close (NEAR_MS), more networks there, then one probe in each big
     hub of the world;
  3. then probes in the cities inside the circle that the shortest answer leaves,
     again and again, until probes of two networks in one city are close;
  4. for a new place, probes in the cities around it: the closest one gives the name.
Some cities have probes of FEW networks, and only one of them on a short route. When
its answer is within SURE_MS, the databases name the same city and the whole search
finds no closer place, that is accepted too, with "networks": 1.
A probe may itself be recorded in a wrong place. So a city counts as proven only when
the answers of the other probes allow it (with just two witnesses, one probe on every
continent is asked as well), and probes caught twice are not asked again.

Verdicts:
  confirmed   the place is proven, and it is the one that SONDA shows
  moved       the place is proven, and it is another one
  unclear     the node answers, but no place could be proven: nothing changes
  silent      no answer to ping, nor from the gossip port over TCP
For the last two, what the routers right before the node say is kept as "route", see geo_route.py, and where a cloud
says that it keeps the address as "region", see cloud_regions.py.

How exact it is: an answer in t ms leaves a circle of t * 102 km, 200 km at NEAR_MS.
Real routes are not straight, so in practice it is the city or its surroundings;
districts and neighbour cities stay as the databases have them ("Offenbach" and
"Frankfurt am Main" are one place here). The published rtt_ms and the city of the
probe, "from", tell the circle.

Probes: Globalping (globalping.io), a public network, 250 tests an hour without an
account. The first round over 1,300 addresses takes about two days.

Run by run_sonda.py, one thread for all clusters. Writes <data_dir>/watch/geo.json,
read by the analyzer on every cycle.

By hand, for one address (prints the verdict, the shortest answers and the last routers, writes nothing):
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

import geo_route
from cloud_regions import Regions

logger = logging.getLogger("geo_watch")

FORMAT = 1
API = "https://api.globalping.io/v1"
AGENT = "SONDA (https://sonda.network)"
KM_PER_MS = 102.0      # light in fiber, there and back
NEAR_MS = 2.0          # an answer within this proves the city, when a second network says the same
NEAR_KM = 60           # one place: a city with its suburbs and the data centers around it
DETOUR_MS = 10.0       # the shortest of the first answers: more networks of the same place are asked before the rest of the world
SURE_MS = 0.5          # a new place with a longer answer: the cities around it are asked too, the closest one gives the name
FEW = 3                # networks in a city where two witnesses may be too much to ask
MARGIN_KM = 20         # databases give the center of a city, not the building
PACKETS = 6            # per probe; the shortest answer counts
TRACES, TRACE_PACKETS = 7, 8   # probes that trace the route when ping proves nothing, and packets to every router
TRACES_NEXT = 3                # so many of them are those with the shortest answers outside the city
FIRST, SPREAD = 4, 8   # probes in the first step; cities in every later one
STEPS = 8
TESTS_PER_HOUR = 230   # one probe is one test
RECHECK_DAYS = 7
RETRY_DAYS = 3         # the node answers, but the place is not proven: other probes may have better routes
KEEP_DAYS = 60         # a proven place that later checks could not prove again
DISTRUST = 2           # a probe with this many impossible answers is recorded in a wrong place
PROBES_S = 6 * 3600    # how often to read the list of probes
NODES_S = 900          # and the list of nodes
REPORT_S = 6 * 3600    # corrected locations go to the debug bot, at most one message in this time
HUBS = [("DE", "Frankfurt"), ("GB", "London"), ("PL", "Warsaw"), ("FI", "Helsinki"), ("US", "New York"), ("US", "Chicago"), ("US", "Dallas"),
        ("US", "Los Angeles"), ("BR", "Sao Paulo"), ("SG", "Singapore"), ("JP", "Tokyo"), ("HK", "Hong Kong"), ("AU", "Sydney"),
        ("ZA", "Johannesburg"), ("IN", "Mumbai"), ("AE", "Dubai")]
CONTROL = [("DE", "Frankfurt"), ("US", "New York"), ("US", "Los Angeles"), ("SG", "Singapore"), ("BR", "Sao Paulo")]   # one per continent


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

    def has(self, probe):
        return probe[0] in self.cities and probe[1] in self.cities[probe[0]]["nets"]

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

    def hubs(self, names=HUBS):
        """One probe in each of these cities."""
        out = []
        for country, name in names:
            same = [c for c in self.cities if (c[0], c[2]) == (country, name)]
            if same:
                out += self.networks(max(same, key=lambda c: len(self.cities[c]["nets"])), 1)
        return out

    def impossible(self, answers, place):
        """Probes whose answers are too short for a node in this place."""
        return {p for p, ms in answers.items() if km(self.cities[p[0]]["at"], place) > ms * KM_PER_MS + MARGIN_KM}


def near_probes(world, at, n, skip=()):
    """n probes of different networks near the place: data centers before homes, the closest cities before those around."""
    found = {}
    for city in world.around(at, NEAR_KM):
        for asn, center in world.cities[city]["nets"].items():
            if asn not in skip:
                rank = not center, km(at, world.cities[city]["at"]) > NEAR_KM / 2, random.random()
                if asn not in found or rank < found[asn][0]:
                    found[asn] = rank, (city, asn)
    return [p for _, p in sorted(found.values())[:n]]


def next_probes(world, answers, asked):
    """Where to ask next: more networks of the city that is close, else cities inside the circle around the shortest answer.

    Places that contradict the fewest answers go first: this narrows the circle, and a probe
    recorded in a wrong place does not lead astray.
    """
    against = lambda city: len(world.impossible(answers, world.cities[city]["at"]))
    times = Counter(c for c, _ in asked)
    turn = lambda c: (against(c), (times[c] + 1) / len(world.cities[c]["nets"]) ** 0.5)     # large cities more often: an answer may have come over a detour
    for (city, _), ms in sorted(answers.items(), key=lambda x: (against(x[0][0]), x[1])):
        if ms <= NEAR_MS:
            picks = world.networks(city, FIRST, {a for c, a in asked if c == city})
        else:
            picks, places = [], []
            for c in sorted(world.around(world.cities[city]["at"], ms * KM_PER_MS), key=turn):
                at = world.cities[c]["at"]
                if len(picks) < SPREAD and all(km(at, p) > NEAR_KM for p in places):
                    new = world.networks(c, 1, {a for x, a in asked if x == c})
                    picks += new; places += [at] if new else []
        if picks:
            return picks
    return []


def trace_probes(world, at, answers):
    """Who traces the route to a node that ping could not prove: two networks next to the place that SONDA shows, those with the shortest
    answers elsewhere, and others from far away: they see the end of the route from another side."""
    picks = near_probes(world, at, 2)
    def add(probes, n):
        for p in probes:
            if n and world.has(p) and p[1] not in {a for _, a in picks} and km(world.cities[p[0]]["at"], at) > NEAR_KM:
                picks.append(p)
                n -= 1
    add([p for p, _ in sorted(answers.items(), key=lambda x: x[1])], TRACES_NEXT)
    add(world.hubs(CONTROL), TRACES - len(picks))
    return picks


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


def alone(world, at, answers):
    """A city with FEW networks: one probe is right next to the node, the databases name the same city, and nothing contradicts it."""
    (city, _), ms = min(answers.items(), key=lambda x: x[1])
    here = world.cities[city]["at"]
    if ms <= SURE_MS and km(at, here) <= NEAR_KM and not world.impossible(answers, here):
        return "confirmed", city, {"rtt_ms": round(ms, 2), "networks": 1}
    return None, None, {}


class GeoCheck:
    """The whole check of one address. ping(ip, picks, port) -> {(city, asn): ms} is given from outside, so tests need no network."""

    def __init__(self, world, ping):
        self.world, self.ping = world, ping
        self.answers = {}

    def run(self, ip, at=None, port=None, first=(), searched=False):
        """first: probes that were close to a neighbour; they save tests, the proof stays the same.
        searched: the whole search around that neighbour has found one network and no closer place."""
        answers, asked, tcp, tests = self.answers, set(), None, 0
        hubs, home = self.world.hubs(), near_probes(self.world, at, FIRST) if at else []
        few = at and len(near_probes(self.world, at, FEW + 1)) <= FEW
        picks = [p for p in first if self.world.has(p)] or home or hubs
        verdict, city, facts, refined, controlled, again = None, None, {}, False, False, False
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
            if verdict and facts["networks"] < 3 and not controlled:
                # only two witnesses: both may be recorded in a wrong place, and then a probe near the real one gives them away
                controlled = True
                picks = [p for p in self.world.hubs(CONTROL) if p[0] not in {c for c, _ in asked}]
                if picks:
                    continue
            if verdict == "moved" and facts["rtt_ms"] > SURE_MS and not refined:
                refined = True
                picks = [p for c in self.world.around(self.world.cities[city]["at"], NEAR_KM)
                         for p in self.world.networks(c, 1, {a for x, a in asked if x == c})][:SPREAD]
                continue
            if searched and few and answers and not verdict:
                verdict, city, facts = alone(self.world, at, answers)
            if verdict or (not answers and len(asked) >= FIRST):
                break
            picks, best = [], min(answers.values(), default=1e9)
            if best > NEAR_MS or few:         # nothing close yet: the place itself, more networks there if it may be a detour, then the hubs
                picks = [p for p in home if p not in asked]
                if not picks and at and not again and best <= DETOUR_MS and not self.world.impossible(answers, at):
                    again = True
                    picks = near_probes(self.world, at, SPREAD, {a for _, a in asked})
                picks = picks or [p for p in hubs if p not in asked]
            picks = picks or next_probes(self.world, answers, asked)
        if few and answers and not verdict:   # some cities have too few probes for two witnesses
            verdict, city, facts = alone(self.world, at, answers)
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
    """Pings and traces from chosen probes, inside the hourly limit."""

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
        doc = self.measure("ping", ip, picks, {"packets": PACKETS, **({"protocol": "TCP", "port": port} if port else {})})
        return self.read(doc) if doc else {}

    def trace(self, ip, picks):
        """[{"at": (lat, lon) of the probe, "network", "ms": answer of the node or None, "hops": [(router name, ms), ...]}] for geo_route.py"""
        doc = self.measure("mtr", ip, picks, {"packets": TRACE_PACKETS, "protocol": "ICMP"})
        return self.read_traces(doc, ip) if doc else []

    def measure(self, kind, ip, picks, options):
        body = {"type": kind, "target": ip, "measurementOptions": options,
                "locations": [{"country": c, **({"state": s} if s else {}), "city": n, "asn": a, "limit": 1} for (c, s, n), a in picks]}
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
        for left in (2, 1, 0):                # a lost answer must not throw away the tests already made for this address
            try:
                r = requests.post(f"{API}/measurements", json=body, headers=self.headers, timeout=30)
            except requests.RequestException:
                if not left:
                    raise
                self.wait(10)
                continue
            if r.status_code in (400, 422):   # an address that may not be asked, or none of these probes is online now
                return None
            if r.status_code < 400 or not left:
                break
            limit = r.status_code == 429      # somebody else uses the limit of this address too
            self.wait(min(3600, max(60, int(r.headers.get("X-RateLimit-Reset") or 600))) if limit else 10)
        r.raise_for_status()
        doc = r.json()
        self.spent.append((time.time(), int(doc.get("probesCount") or len(picks))))
        deadline = time.time() + 90
        while time.time() < deadline:
            self.wait(1.5)
            try:
                r = requests.get(f"{API}/measurements/{doc['id']}", headers=self.headers, timeout=30)
                got = r.json() if r.status_code == 200 else None
            except (requests.RequestException, ValueError):
                got = None
            if got is None:
                self.wait(5)
            elif got["status"] != "in-progress":
                return got
        raise RuntimeError(f"measurement {doc['id']} did not end")

    @staticmethod
    def read_traces(doc, ip):
        out = []
        for r in doc.get("results") or []:
            p, hops = r["probe"], [(h.get("resolvedAddress"), h.get("resolvedHostname"), (h.get("stats") or {}).get("min")) for h in r["result"].get("hops") or []]
            node = [ms for address, _, ms in hops if address == ip and ms is not None]
            named = [(name, ms) for address, name, ms in hops if address != ip and ms is not None and name and name != address and "." in name]
            out.append({"at": (p["latitude"], p["longitude"]), "network": p["asn"], "ms": min(node) if node else None, "hops": named})
        return out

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

    def __init__(self, clusters, data_dir, stop, api=None, report=None, regions=None):
        super().__init__(name="geo", daemon=True)
        self.clusters, self.data_dir, self.stop, self.report = clusters, data_dir, stop, report
        self.api = api or Globalping(stop)
        self.path = os.path.join(data_dir, "watch", "geo.json")
        self.world, self.world_ts, self.nodes, self.known, self.nodes_ts = None, 0, {}, Counter(), 0
        self.addresses, self.distrusted = {}, Counter()     # ip -> what is known, (city, asn) -> impossible answers
        self.close = {}                                     # (provider, city in the databases) -> probes close to a node there, networks that proved it
        self.corrected, self.reported = [], time.time()
        self.names, self.regions = geo_route.Names(), regions or Regions()
        self.load()

    # files

    def load(self):
        try:
            with open(self.path) as f:
                doc = json.load(f)
            if doc.get("format") == FORMAT:
                self.addresses = doc["addresses"]
                self.distrusted = Counter({((c, s, n), a): k for c, s, n, a, k in doc["distrusted"]})
                self.close = {(asn, city): ([((c, s, n), a) for c, s, n, a in probes], k) for asn, city, probes, k in doc.get("close") or []}
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"{self.path} is unreadable, starting over: {e}")

    def save(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path + ".tmp", "w") as f:
            json.dump({"format": FORMAT, "updated": iso(time.time()), "addresses": self.addresses,
                       "distrusted": [[*c, a, k] for (c, a), k in self.distrusted.items()],
                       "close": [[*key, [[*c, a] for c, a in probes], k] for key, (probes, k) in self.close.items()]}, f, separators=(",", ":"))
        os.replace(self.path + ".tmp", self.path)

    def read_nodes(self):
        """{ip: {"name", "cluster", "stake", "at", "city", "country_code", "port"}} from the published files, and the names of places."""
        nodes, known = {}, Counter()
        for rank, cluster in enumerate(self.clusters):
            for kind, path in enumerate((("current", cluster, "validators.json"), ("epochs", cluster, "second_nodes.json"), ("current", cluster, "rpc.json"))):
                try:                          # the second ones: servers on which a validator waits, see second_server.py
                    with open(os.path.join(self.data_dir, *path)) as f:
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
                            "city": g.get("city"), "country_code": g.get("country_code"), "asn": g.get("asn"), "provider": g.get("provider"),
                            "order": (kind, rank, -(r.get("activated_stake_lamports") or 0))}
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
        self.regions.refresh()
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
        now, known = time.time(), self.addresses
        def tried(ip):
            a = known.get(ip)
            if a is None or ("place" not in a and "route_ts" not in a):         # not proven by ping before v1.2, which has other ways
                return 0
            return 1 if "place" in a and "from" not in a else a["tried_ts"]     # 1: proven by v1.0
        days = lambda ip: RETRY_DAYS if known.get(ip, {}).get("tried_verdict") == "unclear" else RECHECK_DAYS
        return sorted((ip for ip in self.nodes if tried(ip) < now - days(ip) * 86400), key=lambda ip: (tried(ip), self.nodes[ip]["order"]))

    def check(self, ip):
        node, now, before = self.nodes[ip], time.time(), self.addresses.get(ip) or {}
        if before and "place" not in before and "route_ts" not in before and now - before["tried_ts"] < RETRY_DAYS * 86400:
            self.addresses[ip] = {**before, **self.other_ways(ip, {}, before)}      # ping has just tried, before v1.2
            return {"verdict": before["tried_verdict"], "city": None}
        check = GeoCheck(self.world, self.api.ping)
        first, networks = self.close.get((node["asn"], node["city"])) or ((), 0)
        res = check.run(ip, node["at"], node["port"], first, searched=networks == 1)
        old, day = self.addresses.get(ip) or {}, iso(now)[:10]
        if res["city"] is None:               # an earlier proof holds for a while
            keep = old if old.get("place") and now - old["ts"] < KEEP_DAYS * 86400 else {}
            if not keep:
                keep = self.other_ways(ip, check.answers, old)
            self.addresses[ip] = {**keep, "tried": day, "tried_ts": int(now), "tried_verdict": res["verdict"]}
            return res
        place = name_place(self.world, res["city"], self.known)
        if res["verdict"] == "confirmed":     # the name that is shown already, it may be a suburb
            place = {"city": node["city"], "country_code": node["country_code"], "latitude": node["at"][0], "longitude": node["at"][1]}
        else:
            self.corrected.append(f"{node['name']} ({node['cluster']}, {ip}): {node['city'] or 'unknown'}, {node['country_code'] or '??'} -> "
                                  f"{place['city']}, {place['country_code']}, {res['rtt_ms']} ms")
            logger.info("location corrected: " + self.corrected[-1])
        self.addresses[ip] = {"verdict": res["verdict"], "place": place, "rtt_ms": res["rtt_ms"], "from": res["city"][2],
                              "networks": res["networks"], "checked": day, "ts": int(now), "tried": day, "tried_ts": int(now), "tried_verdict": res["verdict"]}
        best = {}
        for p, ms in sorted(check.answers.items(), key=lambda x: x[1]):
            if ms <= NEAR_MS and len(best) < FIRST:
                best.setdefault(p[1], p)
        self.close[(node["asn"], node["city"])] = [*best.values(), *self.world.networks(res["city"], FIRST - len(best), best)], res["networks"]
        for p in self.world.impossible(check.answers, self.world.cities[res["city"]]["at"]):
            self.distrusted[p] += 1
            if self.distrusted[p] == DISTRUST:
                logger.info(f"probe {p} is not where it is recorded, not asked any more")
                self.world.cities[p[0]]["nets"].pop(p[1], None)
        return res

    def other_ways(self, ip, answers, old):
        """For an address that ping could not prove: what its cloud says, otherwise the routers before it."""
        region = self.regions.of(ip)
        return {"region": region, "route_ts": int(time.time())} if region else self.routers(ip, answers, old)

    def routers(self, ip, answers, old):
        """{"route", "route_ts"}, see geo_route.py. An earlier answer holds for a while."""
        node, now = self.nodes[ip], time.time()
        before = {"route": old["route"]} if old.get("route") and now - old["route"]["ts"] < KEEP_DAYS * 86400 else {}
        if not node["at"]:
            return {**before, "route_ts": int(now)}
        try:
            traces = self.api.trace(ip, trace_probes(self.world, node["at"], answers))
            said = geo_route.judge(self.names, traces, (node["country_code"], node["city"], *node["at"]), geo_route.own_words(node["provider"], node["asn"]))
        except Stopped:
            raise
        except Exception as e:                # the pings before it are worth keeping, and the next address must not wait for this one
            logger.warning(f"route to {ip}: {type(e).__name__}: {str(e)[:200]}")
            said = None
        if said:
            country, city, lat, lon = said["place"]
            before = {"route": {"place": {"city": city, "country_code": country, "latitude": lat, "longitude": lon}, "heard": said["heard"], "router": said["router"],
                                "rtt_ms": said["rtt_ms"], "networks": said["networks"], "checked": iso(now)[:10], "ts": int(now)}}
            if not said["same"]:
                self.corrected.append(f"{node['name']} ({node['cluster']}, {ip}): {node['city'] or 'unknown'}, {node['country_code'] or '??'} -> {city}, {country}, "
                                      f"by its router {said['router']}")
        return {**before, "route_ts": int(now)}

    def send_report(self, done):
        if self.report and self.corrected and (done or time.time() - self.reported >= REPORT_S):
            proven = sum(1 for ip in self.nodes if (self.addresses.get(ip) or {}).get("place"))
            others = sum(1 for ip in self.nodes if {"route", "region"} & set(self.addresses.get(ip) or ()))
            tried = sum(1 for ip in self.nodes if ip in self.addresses)
            more = [f"and {len(self.corrected) - 20} more"] if len(self.corrected) > 20 else []
            self.report("\n".join([f"Locations corrected: {len(self.corrected)}", *self.corrected[:20], *more,
                                   f"Proven {proven} of {len(self.nodes)} addresses, {others} more by their routers or their cloud, checked {tried}"]))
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
    api, at = Globalping(threading.Event()), tuple(float(x) for x in args.at.split(",")) if args.at else None
    world, regions = Map(api.probes()), Regions()
    check = GeoCheck(world, api.ping)
    res = check.run(args.ip, at, args.port)
    print(json.dumps(res))
    for (city, asn), ms in sorted(check.answers.items(), key=lambda x: x[1])[:12]:
        print(f"  {ms:8.2f} ms  AS{asn:<7} {', '.join(x for x in reversed(city) if x)}")
    regions.refresh()
    print("cloud:", json.dumps(regions.of(args.ip), ensure_ascii=False))
    if at:
        names, traces = geo_route.Names(), api.trace(args.ip, trace_probes(world, at, check.answers))
        print("routers:", json.dumps(geo_route.judge(names, traces), ensure_ascii=False))
        for t in traces:
            print(f"  from {t['at']}, node {t['ms']} ms, before it {t['hops'][-3:]}, says {geo_route.says(names, t)}")


if __name__ == "__main__":
    main()
