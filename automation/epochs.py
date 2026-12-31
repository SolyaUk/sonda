#!/usr/bin/env python3
"""
epochs.py - how a cluster has changed from epoch to epoch (v1.11, 2026-12-28)

Reads timeseries.db (epoch_snapshots: one picture of all validators at the start of
every epoch, since April 2026; ip_changes, node_changes) and writes for one cluster
  <data_dir>/epochs/<cluster>/trends.json   per epoch: validators, stake by continent, country, provider, city
                                            and client, concentration, adoption of DoubleZero, BAM, Rakurai
  <data_dir>/epochs/<cluster>/moves.json    where every validator was, when it moved and with how much stake;
                                            every place with its coordinates (cities.json)
  <data_dir>/epochs/<cluster>/record.json   time offline and changes of commission; the analyzer puts the
                                            short form of it on every validator
  <data_dir>/epochs/mainnet-beta/departures.json   when validators left a provider in a hurry, see departures.py
  <data_dir>/epochs/<cluster>/outages.json  moments when many validators of one provider went dark together,
                                            and how steady every place is
  <data_dir>/epochs/mainnet-beta/week.json  what has changed in the last seven days, and in every week since
                                            our first snapshot: weeks/<year>-W<nn>.json, see weeks.py
  <data_dir>/epochs/mainnet-beta/timeline/<vote>.json   what has happened to a validator, one line for each event;
                                            the same as a feed: feeds/<vote>.xml, see timeline.py
All of them go to R2 under epochs/<cluster>/. Everything is computed again from the database on
every run, so a better method also improves the past.

With --archive it also keeps the last full snapshot of a finished epoch, for good:
  epochs/<cluster>/<first 8 characters of the genesis hash>/epoch-<N>.json.gz
  epochs/<cluster>/index.json               the list, with sizes and sha256

What counts as a move:
  * the place is provider + country + city, a city with its suburbs is one place (metros.yaml);
  * the address must have changed. The same address in another place means that a database
    or a measurement has corrected itself: one validator at one address is one server, and one
    place is used for all of its time, the first of these that is known: proven by ping, proven
    for its neighbours, what its routers say, the only site of the provider in that country (proven_places.py), the
    last word of the databases about this server;
  * at least SETTLED epochs in the new place and in the old one. A validator that is back
    within AWAY epochs was not moved but switched to its spare server.

Not in gossip: a validator that votes at the start of an epoch while nobody in gossip has its identity keeps the
place and the client of the last epoch in which it was there, for LAST_SEEN epochs. Mostly the identity is being
changed, see identities.py: from April to December 2026 the validator was back in the same place 34 times out of
36, and the other two had moved with the new identity. lines.last_known_stake_pct says how much of the stake has
such a place.

Shared fate (trends.json): the share of stake at the provider or in the country of a
validator, everything that would go dark together with it, as an average over stake.
Its change from epoch to epoch is split exactly into three parts: validators that moved,
stake that was delegated somewhere else, validators that came and left.

The middle of the stake (trends.json): centre, [latitude, longitude], is the point under which the
stake would balance if every city were a weight on the globe, the way economists find the center of
the world economy. half_km is the radius of the circle around Frankfurt that has half of the stake.

Time offline (record.json): how long a validator with stake was delinquent in the
snapshots that the service takes every minute (every five on testnet and devnet). The
time in which the service itself was not running is left out.

Common outages (outages.json): validators of one provider that were delinquent at the same
moment, after they had gone dark within three minutes of each other. At least three of them and
a third of all that the provider has in the city, or at least seven at the provider. Moments when
the rest of the network was hit as well do not count, nor do nodes that stay off for more than a
day: somebody has given them up. That they went dark together is what we see; why they did, the
provider or an operator with several servers, we do not. An outage that began while the service
itself was not running is completed from the vote credits on the chain, by hand: "chain" in the
event, from outages_chain.json, see outage_from_credits.py. "announced" is what the provider itself
said about it on its status page, by hand in announced.json and since 26 December 2026 by provider_notices.py; "status_pages" says where we
have looked, so null at one of these providers means that there is no notice.

Places (outages.json) also say who came and who went in 90 days, as the difference between the
two ends: validators = validators_90d_ago + came_90d - left_90d (now in another place)
- quit_90d (no longer in the set); null while the record is shorter than that. "before" is what the
vote credits say about the place between December 2024 and May 2026, when nobody watched it by the
minute: past_outages.json, mainnet, see past_outages.py. "since_2024" is both times together, and an outage
counted from the chain is in it for every city that it reached: only a place without events there has had none.

halts.json: times when a cluster made no blocks, and the days on which it began again with a new
genesis. Until December 2026 they were found in our snapshots by hand (halts_past.json): the counter
of skipped slots stood still, or the cluster did not answer at all, and the epoch lasted longer by
that time. Since then the analyzer writes them down when it sees every RPC node stand still. On mainnet
"skipped" are the times when it was alive and yet skipped at least 5% of its blocks, see skipped_slots.py.

endpoints.json: when block engines, BAM nodes, entrypoints and other public endpoints did not answer,
see endpoint_history.py.

providers/<slug>.json, providers/axis.json: every hosting provider epoch by epoch, see provider_series.py.

releases.json, mainnet: how fast the stake moves to a new release, and how ready it was for every feature that was
switched on, see release_history.py.

doublezero_feeds.json, mainnet: how many send to every feed of DoubleZero and how many take it, see doublezero_feeds.py.

Run by run_sonda.py after the first cycle and at the start of every epoch. By hand:
  python3 epochs.py --config config.yaml --cluster mainnet-beta [--no-upload] [--archive SNAPSHOT]
"""

import argparse
import gzip
import hashlib
import json
import logging
import os
import sqlite3
import statistics
import subprocess
import sys
import time
from bisect import bisect_right
from collections import Counter, defaultdict, namedtuple
from datetime import datetime, timezone
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
import after_move
import datasets
import departures
import doublezero_feeds
import endpoint_history
import host_feeds
import proven_places
import provider_series
import release_history
import second_server
import series_upload
import skipped_slots
import stake_sources
import survival
import timeline
import unheard
import update_cost
import upgrades
import validator_age
import weeks

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("epochs")

FORMAT = 1
SETTLED = 2            # epochs in a place before it counts
AWAY = 2               # a stay that short between two stays in the same place is a switch to a spare server
LAST_SEEN = 10         # epochs: so long a validator that votes and is not in gossip keeps its last known place; the longest time was four
# a country, provider, city or client gets its own line when it ever had this much; every continent has one
MIN_STAKE_PCT, MIN_VALIDATORS = 0.5, 3
# clients before 2026-09-15 (v3.12) had other names, those before 2026-05-31 came from Trillium
OLD_CLIENTS = {"JitoLabs": "Jito", "Jito_Labs": "Jito", "AgaveBam": "JitoBAM", "Jito_BAM": "JitoBAM", "Harmonic": "HarmonicAgave",
               "FD_Harmonic": "HarmonicFrankendancer", "Harmonic_Major": "HarmonicFiredancer", "SolanaLabs": "Agave"}
OLD_CLIENTS_CODES = {"HarmonicMajor": "HarmonicFiredancer", "HarmonicFiredancer": "FireBAM"}
CODES_FIXED = "2026-09-15T12"
PAUSE = 600            # seconds without a snapshot: the service was not running
WATCHED_DAYS = 7       # no verdict about a validator that was watched for a shorter time
DAY = 86400
# common outages, see above
TOGETHER = 180         # seconds between two validators that go dark together, at least three snapshots
SAME_EVENT = 3600      # waves at one provider that are closer than this belong to one event
CITY_MIN, CITY_PCT, PROVIDER_MIN = 3, 33, 7
HALTS_SINCE = "2026-04-24"        # the first snapshot
IN_A_ROW_S = 900                  # looks that follow one another: a minute apart on mainnet, five on testnet and devnet
ALPENGLOW = {"mainnet-beta": 1064}           # from this epoch votes are paid in another way, see validator_series.py
PLACES_DAYS, PLACES_MIN_DAYS = 90, 30      # steadiness of a place: over how long, and who has been there long enough to be asked
FRANKFURT = 50.116, 8.684                  # center of the circles of half_km
PINGED_SINCE = "2026-12-23"                # who was still there on that day has answered to ping, or could have

Row = namedtuple("Row", "identity ip place stake client delinquent commission mev")


def client_name(name, ts):
    """The name that this client has today."""
    name = (name or "Unknown").split("(")[0].strip() or "Unknown"
    if ts < CODES_FIXED:
        name = OLD_CLIENTS_CODES.get(name, name)
    return OLD_CLIENTS.get(name, name)


class Names:
    """Provider and city of one recorded validator. Since 2026-12-25 they are recorded, before that only the name of the network was."""

    def __init__(self, analyzer, scripts):
        self.dc = analyzer.load_dc_overrides(None)
        self.metros = analyzer.Metros()
        self.city = analyzer.normalize_city
        with open(Path(scripts) / "network_names.yaml") as f:
            self.networks = (yaml.safe_load(f) or {})["networks"]

    def place(self, v):
        """(provider, country, city) or None when the validator was not in gossip."""
        if not v.get("country") or v["country"] == "??":
            return None
        provider = v.get("provider")
        if not provider:
            asn = f"AS{self.networks[v['asn']]}" if v["asn"] in self.networks else None
            for key in (f"{asn}_{v['city']}", f"{asn}_{self.city(v['city'])}", asn):
                provider = provider or (self.dc.get(key) or {}).get("display_name")
        return provider or v["asn"] or "Unknown", v["country"], v.get("metro") or self.metros.of(v["city"], v["country"])


def address_log(conn, cluster):
    """{identity: ([ts], [address before], [address since])} from the changes, and the addresses of today."""
    log = defaultdict(list)
    for ts, identity, old, new in conn.execute("SELECT ts, identity, old_ip, new_ip FROM ip_changes WHERE cluster=?", (cluster,)):
        log[identity].append((ts, old, new))
    for ts, identity, ip in conn.execute("SELECT ts, identity, ip FROM new_entities WHERE cluster=?", (cluster,)):
        if ip:
            log[identity].append((ts, None, ip))
    now = {i: json.loads(s).get("ip_address") for i, s in conn.execute("SELECT identity, state_json FROM current_state WHERE cluster=?", (cluster,))}
    first = conn.execute("SELECT MIN(ts) FROM ip_changes WHERE cluster=?", (cluster,)).fetchone()[0] or "9999"
    return {i: tuple(zip(*sorted(rows, key=lambda r: r[0]))) for i, rows in log.items()}, now, first


def address_at(log, now, first, identity, ts):
    """The address of this identity at that time, None when it is not known."""
    if ts < first:                            # nothing was recorded yet
        return None
    if identity not in log:
        return now.get(identity)
    times, old, new = log[identity]
    k = bisect_right(times, ts)
    return new[k - 1] if k else old[0]


def proven(names, analyzer, scripts, watched):
    """proven_places.Places with all that has ever been proven: geo_watch.py for every cluster, geo_measured.yaml by hand."""
    places = proven_places.Places(names.metros, names.dc)
    try:
        addresses = json.loads(Path(watched).read_text(encoding="utf-8"))["addresses"]
    except (OSError, ValueError, KeyError):
        addresses = {}
    by_hand = [(str(net.network_address), e) for net, e in analyzer.load_measured_locations(Path(scripts) / "geo_measured.yaml")]
    for address, p in [*((a, x["place"]) for a, x in addresses.items() if x.get("place")), *by_hand]:
        places.add(address, p["country_code"], p["city"], p.get("latitude"), p.get("longitude"))
    for address, x in addresses.items():      # the routers before it or its cloud say so: true for the address itself, not for its neighbours
        p = (x.get("route") or {}).get("heard") and x["route"]["place"] or (x.get("region") or {}).get("place")
        if p and not x.get("place") and not places.neighbours(address):
            places.add(address, p["country_code"], p["city"], p["latitude"], p["longitude"], witness=False)
    return places


class Cluster:
    """All recorded epochs of the current chain of one cluster."""

    carried = ()                              # the years before our own record do not have it

    def __init__(self, conn, cluster, names, places=None, before=None):
        """places: proven() above; before: {vote: [[first epoch, last epoch, address], ...]} for the time when we did not write addresses down."""
        self.cluster = cluster
        places = places or proven_places.Places(names.metros, names.dc)
        row = conn.execute("SELECT genesis_hash FROM cluster_state WHERE cluster=?", (cluster,)).fetchone()
        self.genesis = row[0] if row else None
        self.epochs, self.dates, self.snaps = [], [], []
        for epoch, ts, raw in conn.execute("SELECT epoch, ts, snapshot_json FROM epoch_snapshots WHERE cluster=? AND genesis=? ORDER BY epoch",
                                           (cluster, self.genesis)):
            self.epochs.append(epoch); self.dates.append(ts); self.snaps.append(json.loads(raw))
        log, now, first = address_log(conn, cluster)
        self.rows = []                        # per epoch: {vote: Row}, stake in % of all
        self.seen = {}                        # {vote: (epoch, Row, what was recorded)}, the last time in gossip
        self.carried = []                     # per epoch: who has the place of an epoch before, because it was not in gossip
        for epoch, ts, snap in zip(self.epochs, self.dates, self.snaps):
            rows, carried = {}, set()
            for v in snap["validator_locations"]:
                place = names.place(v)
                ip = (v.get("ip") or address_at(log, now, first, v["id"], ts)
                      or next((x for a, b, x in (before or {}).get(v["vote"], ()) if a <= epoch <= b), None)) if place else None
                if ip and v.get("measured"):
                    places.add(ip, *place[1:])
                if v["vote"] and (v["vote"] not in rows or rows[v["vote"]].place is None):
                    row = Row(v["id"], ip, place, v["stake_pct"] or 0, client_name(v["client"], ts), bool(v.get("delinquent")),
                              v.get("commission"), v.get("mev_commission"))
                    hidden, last = v.get("role") == "validator-hidden", self.seen.get(v["vote"])
                    if hidden and last and epoch - last[0] <= LAST_SEEN and (not place or not ip):
                        row = row._replace(ip=last[1].ip, place=last[1].place, client=last[1].client)
                        v.update({k: last[2].get(k) for k in ("client", "version", "feature_set")})          # for release_history.py
                    if hidden and row.place:
                        carried.add(v["vote"])
                    elif place:
                        self.seen[v["vote"]] = epoch, row, v
                    rows[v["vote"]] = row
            self.rows.append(rows)
            self.carried.append(carried)
        servers = defaultdict(list)           # (validator, address): positions of the epochs; without an address every epoch for itself
        for i, rows in enumerate(self.rows):
            for vote, r in rows.items():
                if r.place:
                    servers[vote, r.ip or i].append(i)
        for (vote, _), at in servers.items():
            last = self.rows[at[-1]][vote]
            here = last.place[0], *places.then(last.ip, *last.place, at[-1] == len(self.rows) - 1 or self.dates[at[-1]] >= PINGED_SINCE)
            for i in at:
                self.rows[i][vote] = self.rows[i][vote]._replace(place=here)
        self.settle()

    def settle(self):
        """Where everybody stood and until when, from the rows of all epochs."""
        self.runs = {vote: self.stays(vote) for vote in dict.fromkeys(v for rows in self.rows for v in rows)}
        self.homes = [{} for _ in self.epochs]     # per epoch: {vote: place}, short switches to a spare server left out
        for vote, runs in self.runs.items():
            for (a, b, place, _), after in zip(runs, runs[1:] + [[len(self.epochs)]]):
                for i in range(a, after[0]):
                    if vote in self.rows[i] and self.rows[i][vote].place:
                        self.homes[i][vote] = place

    # moves

    def stays(self, vote):
        """[[first, last, place]] in positions of self.epochs, short switches to a spare server left out."""
        runs, last_ip = [], None
        for i, rows in enumerate(self.rows):
            if vote not in rows or rows[vote].place is None:
                continue
            ip, place = rows[vote].ip, rows[vote].place
            if runs and (runs[-1][2] == place or (ip and ip == last_ip)):
                runs[-1][1] = i; runs[-1][3] += 1
            else:
                runs.append([i, i, place, 1])
            last_ip = ip or last_ip
        changed = True
        while changed:
            changed = False
            for k in range(1, len(runs) - 1):
                a, b, c = runs[k - 1:k + 2]
                if b[3] <= AWAY and a[2] == c[2]:
                    runs[k - 1:k + 2] = [[a[0], c[1], a[2], a[3] + c[3]]]
                elif b[3] < SETTLED:          # seen there once, on the way to somewhere else
                    runs[k - 1:k + 2] = [a, c]
                else:
                    continue
                changed = True
                break
        return runs

    def moves(self, before=None):
        """before: past("stays"). returns: it had been in that place earlier, also before our own first snapshot. Every second move is one of these:
        many validators have two servers and stay on each of them for weeks, see second_server.py"""
        places, index, earlier = [], {}, {}
        if before:
            known = [tuple(p[k] for k in ("provider", "country_code", "city")) for p in before["places"]]
            earlier = {vote: {known[k] for _, _, k in stays} for vote, stays in before["stays"].items()}
        def number(place):
            if place not in index:
                index[place] = len(places)
                places.append(dict(zip(("provider", "country_code", "city"), place)))
            return index[place]
        stays, moves = {}, []
        for vote, runs in self.runs.items():
            if not runs:
                continue
            here = runs[-1][1] == len(self.rows) - 1
            stays[vote] = [[self.epochs[a], None if here and k == len(runs) - 1 else self.epochs[b], number(place)]
                           for k, (a, b, place, _) in enumerate(runs)]
            for (a, b) in zip(runs, runs[1:]):
                if a[3] >= SETTLED and b[3] >= SETTLED:
                    r = self.rows[b[0]][vote]
                    moves.append({"epoch": self.epochs[b[0]], "vote": vote, "identity": r.identity, "from": number(a[2]), "to": number(b[2]),
                                  "stake_pct": round(r.stake, 3), "returns": b[2] in earlier.get(vote, ()) or any(r[2] == b[2] for r in runs[:runs.index(a)])})
        moves.sort(key=lambda m: (-m["epoch"], -m["stake_pct"]))
        return {"meta": self.meta(), "epochs": self.epochs, "dates": [d[:10] for d in self.dates], "places": places, "moves": moves, "stays": stays}

    # trends

    def middle(self, spots, calc):
        """The point where the stake balances, and how far around Frankfurt half of it stands. spots: {(country, city): (lat, lon)}"""
        line = {"centre": [], "half_km": []}
        far = {place: calc.distance_km(FRANKFURT, at) for place, at in spots.items()}
        for rows, homes in zip(self.rows, self.homes):
            by = Counter()
            for vote, place in homes.items():
                if place[1:] in spots:
                    by[place[1:]] += rows[vote].stake
            half, reached, km = sum(by.values()) / 2, 0, None
            for place in sorted(by, key=far.get) if half else ():
                reached, km = reached + by[place], round(far[place])
                if reached >= half:
                    break
            centre = calc.middle_of((*spots[place], stake) for place, stake in by.items())
            line["centre"].append(centre and [round(x, 2) for x in centre]); line["half_km"].append(km)
        return line

    def trends(self, calc, spots=None):
        by = {k: {"stake": [], "validators": []} for k in ("continent", "country", "provider", "city", "client")}
        line = defaultdict(list)
        for snap, rows, homes, carried in zip(self.snaps, self.rows, self.homes, self.carried or [()] * len(self.rows)):
            stake, count = {k: Counter() for k in by}, {k: Counter() for k in by}
            for vote, r in rows.items():
                pct, keys, place = r.stake, {"client": r.client}, homes.get(vote)
                if place:
                    keys.update(provider=place[0], country=place[1], continent=calc.continent_from_code(place[1]) or "??", **({"city": f"{place[2]}, {place[1]}"} if place[2] else {}))
                for k, name in keys.items():
                    stake[k][name] += pct; count[k][name] += 1
            for k in by:
                by[k]["stake"].append(stake[k]); by[k]["validators"].append(count[k])
            located = sum(stake["country"].values())
            shares = {k: [100 * s / located for s in stake[k].values()] if located else [] for k in ("country", "provider", "city")}
            shares["validator"] = [r.stake for r in rows.values()]
            for k, sh in shares.items():
                line[f"nakamoto_{k}"].append(calc.calc_nakamoto(sh) if sh else None)
                line[f"superminority_{k}_20"].append(calc.calc_nakamoto(sh, 20) if sh else None)
                line[f"superminority_{k}_40"].append(calc.calc_nakamoto(sh, 40) if sh else None)
                line[f"hhi_{k}"].append(round(calc.calc_hhi(sh)) if sh else None)
            get = lambda part, key: (snap.get(part) or {}).get(key)
            line["validators"].append(get("validators", "active"))
            line["stake_sol"].append(round((get("stake", "total_active_lamports") or 0) / 1e9) or None)
            line["delinquent_stake_pct"].append(get("stake", "delinquent_stake_percent"))
            line["located_stake_pct"].append(round(located, 2))
            line["last_known_stake_pct"].append(round(sum(rows[vote].stake for vote in carried), 2))
            for part, name in (("doublezero", "dz"), ("bam", "bam"), ("rakurai", "rakurai")):
                line[f"{name}_stake_pct"].append(get(part, "stake_percent"))
                line[f"{name}_validators"].append(get(part, "validators"))
        line.update(self.fate(calc))
        if spots:
            line.update(self.middle(spots, calc))
        groups = {}
        for k, d in by.items():
            top = Counter()
            for s, n in zip(d["stake"], d["validators"]):
                for name in n:
                    if k == "continent" or s[name] >= MIN_STAKE_PCT or n[name] >= MIN_VALIDATORS:
                        top[name] = max(top[name], s[name])
            groups[k] = {name: {"stake_pct": [round(s[name], 2) for s in d["stake"]], "validators": [n[name] for n in d["validators"]]}
                         for name, _ in top.most_common()}
        return {"meta": self.meta(), "epochs": self.epochs, "dates": [d[:10] for d in self.dates], "lines": dict(line), "by": groups}

    def fate(self, calc):
        """Shared fate of the cluster at the start of every epoch, and what has changed it since the epoch before, in points."""
        def number(state):
            return calc.shared_fate([(s, p[0], p[1]) for p, s in state.values()])
        line, before = defaultdict(list), None
        for snap, rows, homes in zip(self.snaps, self.rows, self.homes):
            sol = ((snap.get("stake") or {}).get("total_active_lamports") or 0) / 1e9 or 1
            state = {v: (homes[v], r.stake * sol / 100) for v, r in rows.items() if v in homes and r.stake}
            each, net = number(state)
            stake = sum(s for _, s in state.values())
            line["shared_fate"].append(round(100 * net, 3) if net is not None else None)
            line["spreading_stake_pct"].append(round(100 * sum(s for (_, s), x in zip(state.values(), each) if x < net) / stake, 2) if stake else None)
            parts = [None] * 3
            if before and net is not None:
                moved = {v: (state[v][0] if v in state else p, s) for v, (p, s) in before.items()}                        # new places, old stake
                given = {v: (p, state[v][1] if v in state else s) for v, (p, s) in moved.items()}                         # and the new stake
                steps = [number(x)[1] for x in (before, moved, given)] + [net]
                parts = [round(100 * (b - a), 4) for a, b in zip(steps, steps[1:])]
            for name, x in zip(("moves", "stake", "sets"), parts):
                line[f"shared_fate_{name}"].append(x)
            before = state
        return line

    def shared(self, calc):
        """{vote: [(epoch, per cent of all stake that shares its provider or country, at its provider, in its country, place), ...]} for timeline.py"""
        out = defaultdict(list)
        for epoch, rows, homes in zip(self.epochs, self.rows, self.homes):
            state = {v: (homes[v], r.stake) for v, r in rows.items() if v in homes and r.stake}
            each, provider, country = calc.shared_fate([(s, p[0], p[1]) for p, s in state.values()])[0], Counter(), Counter()
            for p, s in state.values():
                provider[p[0]] += s; country[p[1]] += s
            whole = sum(country.values())
            for (vote, (p, _)), x in zip(state.items(), each):
                out[vote].append((epoch, 100 * x, 100 * provider[p[0]] / whole, 100 * country[p[1]] / whole, p))
        return out

    def record(self, up, chain):
        """Time offline and changes of commission of everybody in the current set."""
        validators = {}
        for vote, r in self.rows[-1].items():
            uptime, outages = up.of(vote) if r.stake else (None, [])
            history = commissions(chain.get(vote), [(e, rows[vote]) for e, rows in zip(self.epochs, self.rows) if vote in rows])
            validators[vote] = {"uptime": uptime, "outages": outages[-50:], **history}
        return {"meta": self.meta(), "not_seen": [[round(a), round((b - a) / 60)] for a, b in up.pauses], "validators": validators}

    def meta(self):
        return {"cluster": self.cluster, "genesis": self.genesis, "format": FORMAT, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "from_epoch": self.epochs[0], "to_epoch": self.epochs[-1], "to_date": self.dates[-1][:10],
                "missing": [e for a, b in zip(self.epochs, self.epochs[1:]) for e in range(a + 1, b)]}


class Uptime:
    """How long a vote account was delinquent, from the changes that timeseries.py has written down."""

    def __init__(self, conn, cluster):
        name, stamp = cluster.cluster, lambda t: datetime.fromisoformat(t).timestamp()
        self.rows, self.starts = cluster.rows, [stamp(t) for t in cluster.dates]
        self.changes = defaultdict(lambda: ([], []))          # identity -> ([time], [delinquent since then])
        for identity, t, new in conn.execute("SELECT identity, ts, new_value FROM node_changes WHERE cluster=? AND field='delinquent' ORDER BY ts", (name,)):
            self.changes[identity][0].append(stamp(t)); self.changes[identity][1].append(str(new).lower() == "true")
        self.born = defaultdict(list)         # identity -> [time], whenever it came, for the first time or again
        for i, t in conn.execute("SELECT identity, ts FROM new_entities WHERE cluster=? ORDER BY ts", (name,)):
            self.born[i].append(stamp(t))
        cycles = [stamp(t) for (t,) in conn.execute("SELECT ts FROM cluster_metrics WHERE cluster=? ORDER BY ts", (name,))]
        self.first, self.now = (cycles[0], cycles[-1]) if cycles else (0, 0)
        # changes older than this were deleted in summer 2026, so nothing can be said about the time before
        kept = conn.execute("SELECT MIN(ts) FROM node_changes WHERE cluster=?", (name,)).fetchone()[0]
        self.first = max(self.first, stamp(kept)) if kept else self.now
        self.pauses = [(a, b) for a, b in zip(cycles, cycles[1:]) if b - a > PAUSE and b > self.first]
        self.known = {}                       # vote -> answer of dark()

    def state(self, identity, t, unknown):
        """Was this identity delinquent at that time? unknown = the answer when nothing was ever written down about it."""
        times, states = self.changes.get(identity) or ((), ())
        k = bisect_right(times, t)
        return states[k - 1] if k else not states[0] if states else unknown

    def spans(self, identity, a, b, off):
        """[(from, to)] in which this identity was delinquent between a and b; off = its state at a."""
        times, states = self.changes.get(identity) or ((), ())
        out, since = [], a
        for k in range(bisect_right(times, a), len(times)):
            t, new = times[k], states[k]
            if t >= b:
                break
            if new and not off:
                since = t
            elif off and not new:
                out.append((since, t))
            off = new
        return out + [(since, b)] if off else out

    def lost(self, a, b):
        """Seconds between a and b in which the service itself was not running."""
        return sum(max(0, min(b, y) - max(a, x)) for x, y in self.pauses)

    def dark(self, vote):
        """([(from, to)] in the set and with stake, [[from, to]] delinquent in that time). The snapshot at the start of an epoch says who the
        identity was and whether it was delinquent, so a change that was not written down costs one epoch at most."""
        if vote in self.known:
            return self.known[vote]
        seen, off = [], []
        for k, (start, rows) in enumerate(zip(self.starts, self.rows)):
            end = self.starts[k + 1] if k + 1 < len(self.starts) else self.now
            here, there = rows.get(vote), self.rows[k + 1].get(vote) if k + 1 < len(self.rows) else rows.get(vote)
            a = max(start, self.first)
            if not here or not there or not here.stake or a >= end:
                continue
            came = self.born.get(there.identity) or [end]
            cut = end if here.identity == there.identity else next((t for t in reversed(came) if a < t < end), min(max(came[0], a), end))
            seen.append((a, end))
            off += self.spans(here.identity, a, cut, here.delinquent if a == start else self.state(here.identity, a, here.delinquent))
            if cut < end:                     # the account got another identity in this epoch
                off += self.spans(there.identity, cut, end, self.state(there.identity, cut, there.delinquent))
        merged = []
        for a, b in off:
            if merged and a <= merged[-1][1] + 1:
                merged[-1][1] = b
            else:
                merged.append([a, b])
        self.known[vote] = seen, merged
        return seen, merged

    def of(self, vote):
        """(short form for the validator's record, [[start, minutes]])."""
        (seen, merged), lost = self.dark(vote), self.lost
        if not seen:
            return None, []
        inside = lambda spans, since: [(max(a, since), b) for a, b in spans if b > since]
        length = lambda spans: sum(b - a - lost(a, b) for a, b in spans)
        def window(days):
            part = inside(merged, self.now - days * DAY)
            return round(length(part) / 60), len(part)
        if length(seen) < WATCHED_DAYS * DAY:
            return None, [[round(a), max(1, round((b - a) / 60))] for a, b in merged]
        d30, d90, d180, watched = window(30), window(90), window(180), length(inside(seen, self.now - 90 * DAY))
        outages = [[round(a), max(1, round((b - a - lost(a, b)) / 60))] for a, b in merged]
        return {
            "since": datetime.fromtimestamp(seen[0][0], timezone.utc).strftime("%Y-%m-%d"),
            "as_of": datetime.fromtimestamp(self.now, timezone.utc).isoformat(timespec="minutes"),
            "online_90d_pct": round(100 - 100 * length(inside(merged, self.now - 90 * DAY)) / watched, 3) if watched else None,
            "offline_90d_min": d90[0], "outages_90d": d90[1], "offline_30d_min": d30[0], "outages_30d": d30[1], "offline_180d_min": d180[0], "outages_180d": d180[1],
            "offline_min": round(length(merged) / 60), "outages": len(merged), "last_outage": outages[-1] if outages else None,
        }, outages


def chain_outages(cluster):
    """Outages counted from vote credits, see outage_from_credits.py."""
    try:
        return [e for e in json.loads((Path(__file__).resolve().parent / "outages_chain.json").read_text()) if e["cluster"] == cluster]
    except Exception as e:
        logger.warning(f"No outages_chain.json ({type(e).__name__})")
        return []


def notices():
    """announced.json: where we have looked, and what providers said about common outages on their status pages."""
    try:
        return json.loads((Path(__file__).resolve().parent / "announced.json").read_text())
    except Exception as e:
        logger.warning(f"No announced.json ({type(e).__name__})")
        return {"status_pages": {}, "notices": []}


def own_words(event, said):
    """What the provider itself wrote about a common outage, or None. said: notices of this provider, as provider_notices.py keeps them.
    Work that was going on at this place, or a trouble that the page speaks of from two hours after the beginning at the latest."""
    at = lambda text: datetime.fromisoformat(text).timestamp()
    towns, start = {(c["country_code"], c["city"]) for c in event["cities"]}, event["start"]
    for n in sorted(said, key=lambda n: abs(at(n["from"]) - start)):
        begin, end, there = at(n["from"]), at(n["to"]) if n["to"] else start, {(c["country_code"], c["city"]) for c in n["cities"]}
        if n["part"] == "service" or (there and not there & towns):
            continue
        if (begin - 900 <= start <= end + 900) if n["kind"] == "maintenance" else (begin - 7200 <= start <= max(end, begin)):
            return {k: n[k] for k in ("title", "kind", "from", "to", "url")}
    return None


def said_by(data_dir):
    """{provider: {id: notice}} of all time, with what notices_by_hand.json knows better, see provider_notices.py"""
    seen = series_upload.remembered(Path(data_dir) / "notices" / "seen.json")
    by_hand = json.loads((Path(__file__).resolve().parent / "notices_by_hand.json").read_text(encoding="utf-8"))
    return {provider: {i: {**n, **{k: v for k, v in (by_hand.get(i) or {}).items() if k in n}} for i, n in rows.items()} for provider, rows in seen.items()}


def in_a_hurry(conn, cluster, names, seen):
    """(departures.json, the operators that move together: for network_events.py, never published), see departures.py"""
    snapshots = [(ts, s["validator_locations"]) for ts, s in zip(cluster.dates, cluster.snaps)]
    events, operators = departures.history(*departures.of_database(conn, cluster.cluster, names, snapshots))
    at, by_hand = (lambda text: datetime.fromisoformat(text).timestamp()), notices()["notices"]
    for e in events:
        said = [n for n in [*(seen.get(e["provider"]) or {}).values(), *(n for n in by_hand if n["provider"] == e["provider"])]
                if n["kind"] == "incident" and at(n["from"]) - 2 * 3600 <= e["end"] and (not n["to"] or at(n["to"]) >= e["start"])]
        first = min(said, key=lambda n: abs(at(n["from"]) - e["start"]), default=None)
        e["notice"] = first and {k: first[k] for k in ("title", "from", "to", "url")}
    return {"meta": cluster.meta(), "events": sorted(events, key=lambda e: -e["start"])}, operators.as_json()


def by_hand(name):
    return json.loads((Path(__file__).resolve().parent / name).read_text())


def halts(cluster, data_dir):
    """[halts, the newest first], [times of a new genesis]."""
    past = by_hand("halts_past.json").get(cluster) or {"halts": [], "genesis": []}
    path = Path(data_dir) / "halts" / f"{cluster}.json"
    seen = json.loads(path.read_text()) if path.exists() else []
    known = [(h["start"], h["end"]) for h in past["halts"]]
    new = [h for h in seen if not any(a < h["end"] and h["start"] < b for a, b in known)]
    return {"since": HALTS_SINCE, "halts": sorted(past["halts"] + new, key=lambda h: -h["start"]), "genesis": sorted(past["genesis"], reverse=True)}


def pairs_by_epoch(cluster, data_dir, kept):
    """unheard.json: which servers do not hear each other, from which epoch to which, and what that costs in every epoch, see
    unheard.py. kept: the file so far. None before the first epoch that vote_watch.py has seen to its end"""
    watch, same = Path(data_dir) / "watch", lambda doc: (doc or {}).get("genesis") == cluster.genesis
    watched = series_upload.remembered(watch / f"{cluster.cluster}_votes.json")
    seen = {ep["epoch"]: ep for ep in (watched.get("previous"), watched.get("now")) if ep and same(watched)}
    doc = {k: kept[k] for k in ("epochs", "lines", "pairs")} if same(kept.get("meta")) else {"epochs": []}
    for epoch, rows in zip(cluster.epochs[:-1], cluster.rows):
        if epoch > (doc["epochs"] or [0])[-1] and epoch >= cluster.epochs[-1] - 60:
            ep = seen.get(epoch) or series_upload.remembered(watch / "votes" / cluster.cluster / f"{cluster.genesis[:8]}_{epoch}.json")
            leads = {vote: r.stake / 100 for vote, r in rows.items() if r.stake}
            doc = unheard.remember(doc, epoch, *unheard.of_epoch(ep, watched.get("lamports_per_vote") or {}, leads)[1:])
    return {"meta": cluster.meta(), "fields": ["leader", "validator", "first_epoch", "last_epoch", "epochs"], **doc} if doc["epochs"] else None


def offline_days(conn, cluster, events):
    """How much of the stake was offline at the worst moment of every day, in two looks in a row, for halts.json: {"typical_pct": at any
    moment, "ordinary_day_pct": at the worst moment of the day in the middle, "days": [[day, share, when], ...]}.
    events: of outages.json, for what has happened while SONDA itself was off the network"""
    days, shares, then = {}, [], None
    for ts, share in conn.execute("SELECT ts, delinquent_stake_pct FROM cluster_metrics WHERE cluster=? AND delinquent_stake_pct IS NOT NULL ORDER BY ts", (cluster,)):
        at = datetime.fromisoformat(ts).timestamp()
        shares.append(share)
        if then and at - then[0] <= IN_A_ROW_S and min(share, then[1]) > days.get(ts[:10], (-1,))[0]:
            days[ts[:10]] = (min(share, then[1]), round(then[0]))
        then = (at, share)
    for e in events:
        e = e.get("chain") or e
        day = f"{datetime.fromtimestamp(e['start'], timezone.utc):%Y-%m-%d}"
        if day in days and e["stake_pct"] > days[day][0]:
            days[day] = (e["stake_pct"], e["start"])
    if not days:
        return None
    return {"typical_pct": round(statistics.median(shares), 2), "ordinary_day_pct": round(statistics.median(x for x, _ in days.values()), 2),
            "days": [[day, round(x, 2), at] for day, (x, at) in sorted(days.items())]}


def common_outages(cluster, up, seen=None):
    """outages.json: {"events": [...], "places": [...]}, see the top of this file. seen: {provider: {id: notice}} of provider_notices.py"""
    dark, staked = {}, [{v for v, r in rows.items() if r.stake} for rows in cluster.rows]
    rows, position = [], lambda t: max(0, bisect_right(up.starts, t) - 1)
    for vote in cluster.runs:
        dark[vote] = up.dark(vote)
        for a, b in dark[vote][1]:
            k = position(a); place = cluster.homes[k].get(vote)
            if place and b - a <= DAY:
                rows.append((a, b, vote, place, k))
    rows.sort()
    there = [Counter(p for v, p in homes.items() if v in s) for homes, s in zip(cluster.homes, staked)]      # validators per place and epoch
    of_provider = [Counter() for _ in there]
    for k, places in enumerate(there):
        for (provider, _, _), n in places.items():
            of_provider[k][provider] += n
    by_provider = defaultdict(list)
    for r in rows:
        by_provider[r[3][0]].append(r)
    starts = [r[0] for r in rows]

    def elsewhere(provider, t):
        """Share of all other validators that went dark in the minutes before t and are still dark."""
        k, near = position(t), rows[bisect_right(starts, t - 2 * TOGETHER):bisect_right(starts, t)]
        others = sum(there[k].values()) - of_provider[k][provider]
        return len({r[2] for r in near if r[1] > t and r[3][0] != provider}) / others if others else 0

    def moment(wave):
        """The validators of this wave that were dark at one moment, if they are enough for a common outage."""
        best = {}
        for t in sorted({r[0] for r in wave}):
            now = {r[2]: r for r in wave if r[0] <= t < r[1]}
            if len(now) > len(best):
                best, at = now, t
        if len(best) < CITY_MIN:
            return None
        k, provider = position(at), wave[0][3][0]
        cities = Counter(r[3] for r in best.values())
        full = {p for p, n in cities.items() if n >= CITY_MIN and 100 * n >= CITY_PCT * there[k][p]}
        wide = len(best) >= PROVIDER_MIN
        if not wide:
            best = {v: r for v, r in best.items() if r[3] in full}
        if not best or 3 * elsewhere(provider, at) > len(best) / of_provider[k][provider]:
            return None
        return len(best), [r for r in wave if wide or r[3] in full]

    events = []
    for provider, rs in by_provider.items():
        waves = []
        for r in rs:
            if waves and r[0] - waves[-1][-1][0] <= TOGETHER:
                waves[-1].append(r)
            else:
                waves.append([r])
        found = []
        for wave in waves:
            hit = moment(wave) if len(wave) >= CITY_MIN else None
            if hit and found and wave[0][0] - max(r[1] for r in found[-1][1]) <= SAME_EVENT:
                found[-1] = max(found[-1][0], hit[0]), found[-1][1] + hit[1]
            elif hit:
                found.append(hit)
        for peak, part in found:
            k, start, votes = position(part[0][0]), part[0][0], defaultdict(float)
            for a, b, vote, _, _ in part:
                votes[vote] += b - a - up.lost(a, b)
            cities = defaultdict(set)
            for r in part:
                cities[r[3]].add(r[2])
            blind = next((round((y - x) / 60) for x, y in up.pauses if -60 <= start - y <= 2 * TOGETHER), None)
            minutes = sorted(votes.values())
            events.append({
                "start": round(start), "minutes": max(1, round(minutes[len(minutes) // 2] / 60)), "provider": provider,
                "validators": len(votes), "together": peak, "of": of_provider[k][provider],
                "stake_pct": round(sum(cluster.rows[k][v].stake for v in votes if v in cluster.rows[k]), 2),
                "cities": [{"city": p[2], "country_code": p[1], "validators": len(vs), "of": there[k][p]} for p, vs in sorted(cities.items(), key=lambda x: -len(x[1]))],
                "blind_before_min": blind,        # we did not see how it began
                "votes": sorted(votes, key=lambda v: -votes[v])})
    events.sort(key=lambda e: -e["start"])

    for entry in chain_outages(cluster.cluster):
        for e in events:
            if e["provider"] == entry["provider"] and abs(e["start"] - entry["start"]) <= SAME_EVENT:
                e["chain"] = {k: x for k, x in entry.items() if k not in ("cluster", "provider")}
    mainnet, before_us = cluster.cluster == "mainnet-beta", {}
    told = notices() if mainnet else {"status_pages": {}, "notices": []}
    for e in events:
        said = next((n for n in told["notices"] if n["provider"] == e["provider"] and abs(e["start"] - n.get("start", 0)) <= SAME_EVENT), None)
        e["announced"] = {k: said[k] for k in ("title", "kind", "from", "to", "url")} if said else own_words(e, ((seen or {}).get(e["provider"]) or {}).values())
    if mainnet:
        try:
            before_us = {(p["provider"], p["country_code"], p["city"]): {k: p[k] for k in ("days", "events", "minutes_of_votes")} for p in past("outages")["places"]}
        except Exception as e:
            logger.warning(f"No past/outages.json.gz ({type(e).__name__})")

    # how steady a place is: minutes offline of the validator in the middle, so that one bad server does not speak for all
    since, watched, off = up.now - PLACES_DAYS * DAY, defaultdict(float), defaultdict(float)
    for k, start in enumerate(up.starts):
        a, b = max(start, since, up.first), up.starts[k + 1] if k + 1 < len(up.starts) else up.now
        if b > a:
            for vote, place in cluster.homes[k].items():
                if vote in staked[k]:
                    watched[place, vote] += b - a - up.lost(a, b)
    for a, b, vote, place, _ in rows:
        a = max(a, since)
        if b > a:
            off[place, vote] += b - a - up.lost(a, b)
    minutes = defaultdict(list)
    for (place, vote), seconds in watched.items():
        if seconds >= PLACES_MIN_DAYS * DAY:
            minutes[place].append(off[place, vote] / seconds * PLACES_DAYS * 1440)
    places, last, share = [], len(there) - 1, Counter()       # share of stake per provider, country and both
    for vote, place in cluster.homes[last].items():
        for key in (place[0], None), (None, place[1]), place[:2]:
            share[key] += cluster.rows[last][vote].stake
    located = sum(x for (provider, _), x in share.items() if provider is None) or 1
    at = lambda k: {v: p for v, p in cluster.homes[k].items() if v in staked[k]}
    before, now = at(position(since)), at(last)               # who stood where 90 days ago and today
    came = Counter(p for v, p in now.items() if before.get(v) != p)
    left = Counter(p for v, p in before.items() if now.get(v, p) != p)
    gone = Counter(p for v, p in before.items() if v not in now)
    for place, n in there[last].most_common():
        mine = [e for e in events if e["provider"] == place[0] and any((c["country_code"], c["city"]) == place[1:] for c in e["cities"])]
        reached = [e for e in events if e["provider"] == place[0]
                   and any((c["country_code"], c["city"]) == place[1:] for c in [*e["cities"], *(e.get("chain") or {}).get("cities", [])])]
        earlier, m = before_us.get(place), sorted(minutes[place])
        places.append({"provider": place[0], "country_code": place[1], "city": place[2], "validators": n,
                       "stake_pct": round(sum(cluster.rows[last][v].stake for v, p in cluster.homes[last].items() if p == place), 2),
                       # what shares the fate of a validator in this place, see shared_fate() in the analyzer
                       "shared_fate_pct": round(100 * (share[place[0], None] + share[None, place[1]] - share[place[:2]]) / located, 2),
                       "watched": len(m), "offline_90d_min": round((m[(len(m) - 1) // 2] + m[len(m) // 2]) / 2) if m else None,
                       "never_offline_90d": sum(x == 0 for x in m), "events": len(mine), "events_90d": sum(e["start"] >= since for e in mine),
                       "before": earlier,
                       "since_2024": earlier and {"days": earlier["days"] + round((up.now - up.first) / DAY), "events": earlier["events"] + len(reached)},
                       **{key: value if up.starts[0] <= since else None for key, value in (
                           ("validators_90d_ago", sum(p == place for p in before.values())), ("came_90d", came[place]),
                           ("left_90d", left[place]), ("quit_90d", gone[place]))}})
    return {"meta": cluster.meta(), "since": datetime.fromtimestamp(up.first, timezone.utc).strftime("%Y-%m-%d"),
            "not_seen": [[round(a), round((b - a) / 60)] for a, b in up.pauses], "status_pages": told["status_pages"], "events": events, "places": places}


# Commission. Mainnet: ValidatorHistory accounts of Jito keep one value per epoch for up to 512 epochs. pools_fetch.py reads
# them once an epoch and keeps the changes in commissions.json; here only those of new validators are read. The epochs
# after that, and all other clusters, come from our own snapshots.

def read_chain(path, votes, urls, age):
    """{vote: age.commission_rows()}, kept in a file; only accounts that are not in it are read."""
    try:
        with open(path) as f:
            known = json.load(f)
    except (FileNotFoundError, ValueError):
        known = {}
    left = [v for v in votes if v not in known]
    if not left:
        return known
    for url in sorted(filter(None, urls), key=lambda u: "key" in u.lower()):          # nodes without an API key are asked first
        refused, i = 0, 0
        while i < len(left) and refused < 4:
            try:
                got = age.fetch_vh_accounts(url, left[i:i + 10])
            except Exception as e:            # the text of the error can contain the key
                refused += 1
                logger.warning(f"commission history: {type(e).__name__}, {len(left) - i} accounts left")
                time.sleep(3 * refused)
                continue
            known.update({v: age.commission_rows(raw) for v, raw in got.items() if raw})
            refused, i = 0, i + 10
            time.sleep(0.3)
        left = left[i:]
        if not left:
            break
    save(path, known)                         # what is missing is asked again at the next epoch
    return known


def commissions(chain, own):
    """What the commission was and when it changed. chain: rows of read_chain(), own: [(epoch, Row)] of our snapshots."""
    # the epoch in which the accounts were read was not over, from there on our own snapshots count. They are taken when an epoch
    # begins, so what is new in them has happened in the epoch before, and that is the one that the chain names
    last = chain[-1][0] - 1 if chain else -1
    own = [(e - 1, r) for e, r in own] if chain else own
    known = [r for r in chain or [] if r[0] <= last]
    known += [[last] + known[-1][1:]] if known else []
    whole = lambda x: None if x is None else int(x) if x == int(x) else x
    percent = lambda x: None if x is None else whole(x / 100)
    series = {"commission": [(e, v) for e, v, _ in known] + [(e, whole(r.commission)) for e, r in own if e > last],
              "mev_commission": [(e, percent(m)) for e, _, m in known] + [(e, percent(r.mev)) for e, r in own if e > last]}
    out, short = {}, {"from_epoch": None}
    for name, rows in series.items():
        spans = validator_age.stretches(rows)
        top = max((v for _, _, v in spans), default=None)
        if name == "mev_commission":
            spans = validator_age.without_slips(spans)
        # the chain keeps whole percents, so 2 there and 2.5 in the first snapshot after it is not a change
        changes = [[e, a, b] for (_, e0, a), (e, _, b) in zip(spans, spans[1:]) if not (e0 <= last < e and abs(a - b) < 1)]
        raised = [c for c in changes if c[2] > c[1]]
        out[name] = changes
        prefix = "mev_" if name.startswith("mev") else ""
        if not prefix:
            short.update(from_epoch=spans[0][0] if spans else None, changes=len(changes))
        short.update({f"{prefix}max": top, f"{prefix}last_raise": raised[-1] if raised else None})
    return {"commission_record": short if short["from_epoch"] is not None else None, **out}


def archive(snapshot, out, cluster, upload):
    """Compress the last snapshot of an epoch and put it on the list. What could not be uploaded is tried again next time."""
    with open(snapshot, "rb") as f:
        raw = f.read()
    snap = json.loads(raw)
    genesis, epoch = snap.get("genesis_hash") or "unknown", snap["epoch"]
    name = f"{genesis[:8]}/epoch-{epoch}.json.gz"
    packed = gzip.compress(raw, 9, mtime=0)
    (out / name).parent.mkdir(parents=True, exist_ok=True)
    (out / name).write_bytes(packed)
    try:
        with open(out / "archive.json") as f:
            rows = json.load(f)
    except FileNotFoundError:
        rows = []
    rows = [r for r in rows if r["file"] != name] + [{
        "file": name, "genesis": genesis, "epoch": epoch, "timestamp": snap.get("timestamp"), "slot": snap.get("slot"),
        "epoch_completed_percent": round(snap.get("epoch_completed_percent") or 0, 2), "analyzer_version": snap.get("analyzer_version"),
        "records": len(snap.get("records") or []), "bytes": len(packed), "sha256": hashlib.sha256(packed).hexdigest(), "uploaded": False}]
    for r in rows:
        if upload and not r["uploaded"]:
            r["uploaded"] = upload(out / r["file"], r["file"])
    save(out / "archive.json", rows)          # the working copy, with the marks
    save(out / "index.json", {"cluster": cluster, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                              "epochs": [{k: v for k, v in r.items() if k != "uploaded"} for r in rows if r["uploaded"] or not upload]})
    logger.info(f"{cluster}: epoch {epoch} archived, {len(packed) // 1024} KB, {len(rows)} in the archive")
    return upload(out / "index.json", "index.json") if upload else True


def atlas(current=None, before=None):
    """{(country, city): (latitude, longitude)}: cities.json (December 2026), and a city that is not there takes them from the
    validators that stand in it now (current) or from what we wrote the last time (before)."""
    known = {}

    def rows(path, key):
        try:
            return json.loads(Path(path).read_text(encoding="utf-8"))[key]
        except (TypeError, OSError, ValueError, KeyError):
            return []

    def add(country, city, lat, lon):
        if lat is not None and lon is not None:
            known[country, city] = round(lat, 2), round(lon, 2)

    for p in rows(before, "places"):
        add(p["country_code"], p["city"], p.get("lat"), p.get("lon"))
    for r in rows(current, "records"):
        g = r.get("geolocation") or {}
        add(g.get("country_code"), g.get("metro") or g.get("city"), g.get("latitude"), g.get("longitude"))
    for country, cities in json.loads(Path(__file__).with_name("cities.json").read_text(encoding="utf-8")).items():
        for city, at in cities.items():
            add(country, city, *at)
    return known


def here_since(cluster, moves, before=None):
    """{vote: [address, provider, country code, city, date, exact]}: since when everybody in the current set has been where it is.
    before: past("stays"), what came before our own first snapshot. exact: False = it was there already when the record began."""
    day, out = dict(zip(moves["epochs"], moves["dates"])), {}
    place = lambda doc, k: tuple(doc["places"][k][x] for x in ("provider", "country_code", "city"))
    for vote, stays in moves["stays"].items():
        start, end, k = stays[-1]
        if end is not None or vote not in cluster.rows[-1]:
            continue
        date, exact, old = day[start], start != moves["epochs"][0], ((before or {}).get("stays") or {}).get(vote)
        if not exact and old:
            first, last, j = old[-1]
            if last is None and place(before, j) == place(moves, k):
                date, exact = before["dates"][before["epochs"].index(first)], first != before["epochs"][0]
            else:                             # just before our first snapshot it was somewhere else, or nowhere
                exact = True
        out[vote] = [cluster.rows[-1][vote].ip, *place(moves, k), date, exact]
    return out


def last_seen(cluster):
    """{vote: [identity, address, client, version, epoch]} of the current set: under which identity and where its server was in gossip for the last
    time, for identities.py and the analyzer; not published. The client is written as the analyzer names it."""
    return {vote: [v["id"], row.ip, v.get("client"), v.get("version"), epoch] for vote, (epoch, row, v) in cluster.seen.items()
            if vote in cluster.rows[-1] and cluster.epochs[-1] - epoch <= LAST_SEEN}


def on_map(places, spots):
    for p in places:
        p["lat"], p["lon"] = spots.get((p["country_code"], p["city"])) or (None, None)


def rates(cluster):
    """The commission at the start of this epoch and of the one before it, for the analyzer (record.commission_ahead); not published."""
    now, then = cluster.rows[-1], cluster.rows[-2] if len(cluster.epochs) > 1 and cluster.epochs[-2] == cluster.epochs[-1] - 1 else None
    return {"meta": cluster.meta(), "epoch": cluster.epochs[-1], "commission": {
        vote: [then[vote].commission if vote in then else None, row.commission] for vote, row in now.items() if row.commission is not None} if then is not None else {}}


def software(cluster):
    """Which client every validator ran, and under which identity, for source_watch.py; not published. {"names": [...], "stays": {vote:
    [[first epoch, last epoch, number], ...]}, "identities": {vote: [[first epoch, last epoch, identity], ...]}}. Who is not in gossip still
    runs under the identity of before, whatever the vote account says."""
    names, stays, who = {}, {}, {}
    for epoch, rows, carried in zip(cluster.epochs, cluster.rows, cluster.carried):
        for vote, row in rows.items():
            mine = who.setdefault(vote, [])
            if mine and (mine[-1][2] == row.identity or vote in carried):
                mine[-1][1] = epoch
            else:
                mine.append([epoch, epoch, row.identity])
            k, spans = names.setdefault(row.client, len(names)), stays.setdefault(vote, [])
            if spans and spans[-1][2] == k:
                spans[-1][1] = epoch
            else:
                spans.append([epoch, epoch, k])
    return {"names": list(names), "stays": stays, "identities": who}


def survivors(cluster, analyzer, data_dir):
    """Who is still there some months later, see survival.py."""
    before = past("stays")
    dates = {**dict(zip(before["epochs"], before["dates"])), **{e: d[:10] for e, d in zip(cluster.epochs, cluster.dates)}}
    sol = [((snap.get("stake") or {}).get("total_active_lamports") or 0) / 1e11 for snap in cluster.snaps]          # of one percent
    voted = {e: {vote: r.stake * one for vote, r in rows.items() if not r.delinquent} for e, rows, one in zip(cluster.epochs, cluster.rows, sol) if one}
    at = {e: i for i, e in enumerate(cluster.epochs)}
    try:
        with gzip.open(Path(data_dir) / "series" / "kept.json.gz", "rt") as f:           # written by validator_series.py
            then = survival.from_docs(json.load(f)["docs"])
    except FileNotFoundError:
        then = None
    return {"meta": {**cluster.meta(), "source": "chain", "from_epoch": before["epochs"][0]},
            **survival.build(voted, dates, lambda vote, epoch: cluster.homes[at[epoch]].get(vote), analyzer.continent_from_code, past("survival"), then)}


def past(name):
    """A result of past_from_chain.py, past_from_records.py or past_outages.py, mainnet before our own first snapshot, or of what_followed.py.
    addresses: {vote: [[first epoch, last epoch, address], ...]} until we wrote them down ourselves, 25 May 2026."""
    with gzip.open(Path(__file__).with_name("past") / f"{name}.json.gz", "rt") as f:
        return json.load(f)


def connections(conn, cluster, up):
    """{identity: [(time, connected to DoubleZero), ...]} for timeline.py, from the first time that we looked to the last one"""
    out = defaultdict(list)
    changes = [(i, ts, (old, new)) for i, ts, old, new in conn.execute("SELECT identity, ts, old_value, new_value FROM node_changes WHERE cluster=? AND field='dz_connected' ORDER BY ts", (cluster.cluster,))]
    for identity, ts, (old, new) in timeline.together_only(changes):
        on = lambda x: str(x).lower() == "true"
        out[identity] = out[identity] or [(up.first, on(old))]
        out[identity].append((datetime.fromisoformat(ts).timestamp(), on(new)))
    return {identity: rows + [(up.now, None)] for identity, rows in out.items()}


def told(conn, cluster, trends, moves, record, outages, data_dir, out, analyzer, up):
    """({vote: document}, {vote: feed}): what has happened to every validator, see timeline.py."""
    before, current = past("stays"), Path(data_dir) / "current" / cluster.cluster
    dates = {**dict(zip(before["epochs"], before["dates"])), **dict(zip(trends["epochs"], trends["dates"]))}
    states = defaultdict(list)
    for identity, ts, new in conn.execute("SELECT identity, ts, new_value FROM node_changes WHERE cluster=? AND field='sfdp_state' ORDER BY ts", (cluster.cluster,)):
        states[identity].append((ts, json.loads(new) if new else None))
    votes = set(cluster.rows[-1])
    given = stake_sources.of_foundation(stake_sources.read(Path(data_dir) / "stake_sources"), votes)
    try:
        notes = json.loads((out / "timeline_notes.json").read_text())
    except FileNotFoundError:                 # a file that cannot be read stays as it is, and no timeline is written until it is repaired
        notes = {}
    own = ()
    try:
        now, metrics = json.loads((current / "validators.json").read_text()), json.loads((current / "network_summary.json").read_text())["metrics"]
        today, said = now["meta"]["timestamp"][:10], series_upload.remembered(Path(data_dir) / "notices" / "notices.json").get("notices") or ()
        notes = timeline.noted(notes, today, now["meta"]["epoch"], timeline.of_today(now["records"], metrics, said, today))
        save(out / "timeline_notes.json", notes)
        own = {r["vote_account"] for r in now["records"] if (x := r.get("second_server")) and x["kind"] != "maybe" and x["runs_on"] in ("main", "second")}
    except (OSError, ValueError, KeyError) as e:
        logger.warning(f"{cluster.cluster}: no new warnings in the timeline: {type(e).__name__}")
    events = timeline.build(cluster, dates, after_move.chains(before, moves), record, outages, past("outages"), states, given, notes,
                            {code: name for code, (name, _) in analyzer.COUNTRY_INFO.items()}, cluster.shared(analyzer), connections(conn, cluster, up), own)
    docs = timeline.documents(events, weeks.names(current / "cards.json"))
    return docs, {vote: timeline.feed(doc, dates) for vote, doc in docs.items()}


def save(path, doc):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(f"{path}.tmp", "w") as f:
        json.dump(doc, f, separators=(",", ":"), ensure_ascii=False)
    os.replace(f"{path}.tmp", path)


def main():
    ap = argparse.ArgumentParser(description="Trends and moves of one cluster, epoch by epoch")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", required=True)
    ap.add_argument("--no-upload", action="store_true")
    ap.add_argument("--archive", metavar="SNAPSHOT", help="also keep this snapshot, the last one of a finished epoch")
    args = ap.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    paths = config["paths"]
    out = Path(paths["data_dir"]) / "epochs" / args.cluster

    def upload(path, name):
        r = subprocess.run([sys.executable, str(Path(__file__).with_name("r2_upload.py")), "--config", args.config,
                            "--file", str(path), "--key", f"epochs/{args.cluster}/{name}"], capture_output=True, timeout=120, text=True)
        if r.returncode:
            logger.warning(f"{args.cluster}: {name} was not uploaded: {(r.stderr or r.stdout).strip()[-200:]}")
        return r.returncode == 0

    if args.archive:
        archive(args.archive, out, args.cluster, None if args.no_upload else upload)

    sys.path.insert(0, paths["sonda_scripts"])
    import solana_analyzer as analyzer

    conn = sqlite3.connect(f"file:{Path(paths['data_dir']) / 'timeseries.db'}?mode=ro", uri=True, timeout=60)
    names = Names(analyzer, paths["sonda_scripts"])
    cluster = Cluster(conn, args.cluster, names, proven(names, analyzer, paths["sonda_scripts"], Path(paths["data_dir"]) / "watch" / "geo.json"),
                      past("addresses") if args.cluster == "mainnet-beta" else None)
    if not cluster.epochs:
        logger.info(f"{args.cluster}: no epochs recorded yet")
        return
    spots = atlas(Path(paths["data_dir"]) / "current" / args.cluster / "validators.json", out / "moves.json")
    trends, moves = cluster.trends(analyzer, spots), cluster.moves(past("stays") if args.cluster == "mainnet-beta" else None)
    save(out / "since.json", {"meta": cluster.meta(),             # for the analyzer, geolocation.since; not published
                              "validators": here_since(cluster, moves, past("stays") if args.cluster == "mainnet-beta" else None)})
    save(out / "last_seen.json", {"meta": cluster.meta(), "validators": last_seen(cluster)})
    try:
        known = {vote: spans for vote, spans in software(cluster)["identities"].items() if vote in cluster.rows[-1]}
        save(out / "second_server.json", {"meta": cluster.meta(), "written": round(time.time()),                 # with addresses: not published
                                          "validators": second_server.of_database(conn, args.cluster, known, time.time())})
    except Exception as e:
        logger.warning(f"{args.cluster}: nothing about second servers: {type(e).__name__}: {e}")
    on_map(moves["places"], spots)
    chain = {}
    if args.cluster == "mainnet-beta":
        save(out / "software.json", software(cluster))
        save(out / "rates.json", rates(cluster))
        mine = (config.get("clusters") or {}).get(args.cluster) or {}
        chain = read_chain(out / "commissions.json", list(cluster.rows[-1]), mine.get("rpc_urls") or [mine.get("rpc_url")], validator_age)
    up = Uptime(conn, cluster)
    seen = said_by(paths["data_dir"])
    record, outages = cluster.record(up, chain), common_outages(cluster, up, seen)
    docs = {"trends.json": trends, "moves.json": moves, "record.json": record, "outages.json": outages,
            "halts.json": {"meta": cluster.meta(), **halts(args.cluster, paths["data_dir"])}}
    try:
        docs["halts.json"]["offline"] = offline_days(conn, args.cluster, outages["events"])
    except Exception as e:
        logger.warning(f"{args.cluster}: nothing about the stake that was offline: {type(e).__name__}: {e}")
    try:
        if doc := pairs_by_epoch(cluster, paths["data_dir"], series_upload.remembered(out / "unheard.json")):
            docs["unheard.json"] = doc
    except Exception as e:
        logger.warning(f"{args.cluster}: nothing about who does not hear whom: {type(e).__name__}: {e}")
    if args.cluster == "mainnet-beta":                            # without these everything else is still published
        try:
            docs["halts.json"]["skipped"] = skipped_slots.explained(skipped_slots.of_database(conn, args.cluster), by_hand("halts_past.json")[args.cluster]["skipped"])
        except Exception as e:
            logger.warning(f"{args.cluster}: nothing about skipped blocks: {type(e).__name__}: {e}")
        try:
            docs["departures.json"], together = in_a_hurry(conn, cluster, names, seen)
            save(out / "operators.json", together)                # who moves together: for our own counting only
        except Exception as e:
            logger.warning(f"{args.cluster}: nothing about departures: {type(e).__name__}: {e}")
        try:
            found = update_cost.of_database(conn, args.cluster, {r.identity: vote for vote, r in cluster.rows[-1].items() if not r.delinquent}, up)
            if found:
                docs["updates.json"] = {"meta": cluster.meta(), **found}
        except Exception as e:
            logger.warning(f"{args.cluster}: nothing about updates: {type(e).__name__}: {e}")
    for name, doc in docs.items():
        save(out / name, doc)
    logger.info(f"{args.cluster}: epochs {cluster.epochs[0]}..{cluster.epochs[-1]}, {len(moves['moves'])} moves, {len(outages['events'])} common outages, shared fate {trends['lines']['shared_fate'][-1]}%")
    done = args.no_upload or all([upload(out / name, name) for name in docs])

    try:
        rewards = {}
        if args.cluster == "mainnet-beta":    # written by validator_series.py, once an epoch
            for vote, (first, line) in series_upload.remembered(Path(paths["data_dir"]) / "series" / "performance.json").items():
                rewards[vote] = {first + k: x for k, x in enumerate(line) if x is not None}
        files, axis = provider_series.build(cluster, up, rewards, ALPENGLOW.get(args.cluster))
        if args.cluster == "mainnet-beta":
            provider_series.prepend(files, axis, past("providers"))
        if args.no_upload:
            for name, doc in {**files, "axis": axis}.items():
                save(out / "providers" / f"{name}.json", doc)
        else:
            sent, failed = series_upload.send({**files, "axis": axis}, f"epochs/{args.cluster}/providers/", out / "providers_uploaded.json", config)
            logger.info(f"{args.cluster}: providers, {sent} of {len(files) + 1} files" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
    except Exception as e:
        logger.warning(f"{args.cluster}: no files of providers: {type(e).__name__}: {e}")

    if args.cluster == "mainnet-beta":
        try:
            save(out / "survival.json", survivors(cluster, analyzer, paths["data_dir"]))
            args.no_upload or upload(out / "survival.json", "survival.json")
        except Exception as e:
            logger.warning(f"{args.cluster}: nothing about who is still there: {type(e).__name__}: {e}")
        try:
            if doc := doublezero_feeds.build(out, series_upload.remembered(out / "doublezero_feeds.json")):
                save(out / "doublezero_feeds.json", doc)
                args.no_upload or upload(out / "doublezero_feeds.json", "doublezero_feeds.json")
        except Exception as e:
            logger.warning(f"{args.cluster}: nothing about the feeds of DoubleZero: {type(e).__name__}: {e}")

    if args.cluster == "mainnet-beta" and not args.no_upload:       # they never change, so this uploads them once
        try:
            stays = past("stays")
            on_map(stays["places"], spots)
            sent, failed = series_upload.send({"past": past("trends"), "past_stays": stays, "past_voted": past("voted"), "past_outages": past("outages"),
                                               "past_2021": past("since_2021"), "what_followed": past("what_followed")}, "epochs/mainnet-beta/", out / "past_uploaded.json", config)
            logger.info(f"{args.cluster}: the years before, {sent} files" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
        except Exception as e:
            logger.warning(f"{args.cluster}: no past: {type(e).__name__}")

    if args.cluster == "mainnet-beta":
        try:
            plan, gates = upgrades.load(paths["data_dir"]), analyzer.APICache().get("feature_gates", f"{args.cluster}:{(cluster.genesis or '')[:8]}", 10**9)
            if plan and gates:                # upgrades.py and the analyzer have been there
                doc = release_history.build(cluster, past("versions"), plan, gates["gates"], client_name)
                save(out / "releases.json", doc)
                if not args.no_upload:
                    upload(out / "releases.json", "releases.json")
                logger.info(f"{args.cluster}: {len(doc['releases'])} releases, {len(doc['opened'])} gates opened, {doc['opened_below_95']} of them with less than 95% of the stake ready")
        except Exception as e:
            logger.warning(f"{args.cluster}: no history of releases: {type(e).__name__}: {e}")
        try:
            opened = json.loads((out / "releases.json").read_text())["opened"] if (out / "releases.json").exists() else ()
            known = weeks.names(Path(paths["data_dir"]) / "current" / args.cluster / "cards.json")
            every = weeks.Weeks(cluster, trends, moves, record, outages, opened, known)
            last, done_weeks = every.rolling(), every.finished()
            files = {**({"week": last} if last else {}), **{f"weeks/{name}": doc for name, doc in done_weeks.items()}, "weeks/index": weeks.index(done_weeks)}
            if args.no_upload:
                for name, doc in files.items():
                    save(out / f"{name}.json", doc)
            else:
                sent, failed = series_upload.send(files, f"epochs/{args.cluster}/", out / "weeks_uploaded.json", config)
                logger.info(f"{args.cluster}: {len(done_weeks)} weeks, {sent} files" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
        except Exception as e:
            logger.warning(f"{args.cluster}: no weeks: {type(e).__name__}: {e}")
        try:
            stories, feeds = told(conn, cluster, trends, moves, record, outages, paths["data_dir"], out, analyzer, up)
            if args.no_upload:
                for name, doc in stories.items():
                    save(out / "timeline" / f"{name}.json", doc)
                (out / "feeds").mkdir(exist_ok=True)
                for name, text in feeds.items():
                    (out / "feeds" / f"{name}.xml").write_text(text, encoding="utf-8")
            else:
                sent, failed = series_upload.send(stories, f"epochs/{args.cluster}/timeline/", out / "timeline_uploaded.json", config)
                more, bad = series_upload.send(feeds, "feeds/", out / "feeds_uploaded.json", config, "xml")
                logger.info(f"{args.cluster}: timelines of {len(stories)} validators, {sent} files and {more} feeds" + (f", {len(failed + bad)} not uploaded ({(failed + bad)[0]})" if failed + bad else ""))
        except Exception as e:
            logger.warning(f"{args.cluster}: no timelines: {type(e).__name__}: {e}")
        try:
            said = series_upload.remembered(Path(paths["data_dir"]) / "notices" / "notices.json").get("notices") or ()
            hosts = host_feeds.feeds(cluster, weeks.names(Path(paths["data_dir"]) / "current" / args.cluster / "cards.json"), outages["events"],
                                     docs.get("departures.json", {}).get("events") or (), said, past("voted")["voted"])
            if args.no_upload:
                (out / "feeds" / "host").mkdir(parents=True, exist_ok=True)
                for name, text in hosts.items():
                    (out / "feeds" / "host" / f"{name}.xml").write_text(text, encoding="utf-8")
            else:
                sent, failed = series_upload.send(hosts, "feeds/host/", out / "host_feeds_uploaded.json", config, "xml")
                logger.info(f"{args.cluster}: feeds of {len(hosts)} providers, {sent} files" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
        except Exception as e:
            logger.warning(f"{args.cluster}: no feeds of providers: {type(e).__name__}: {e}")
        try:
            tables = datasets.documents(paths["data_dir"], past, spots, trends, moves, record, outages)
            if args.no_upload:
                files, index = datasets.build(tables)
                (out / "datasets").mkdir(exist_ok=True)
                for name, text in files.items():
                    (out / "datasets" / f"{name}.csv").write_text(text, encoding="utf-8")
                save(out / "datasets" / "index.json", index)
            else:
                sent, failed = datasets.publish(tables, config, out / "datasets_uploaded.json")
                logger.info(f"{args.cluster}: tables for everybody, {sent} files" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
        except Exception as e:
            logger.warning(f"{args.cluster}: no tables: {type(e).__name__}: {e}")

    # last, because the first run takes minutes on mainnet; without it everything else is still published
    try:
        answers = endpoint_history.history(conn, args.cluster, up, out / "endpoints_state.json", cluster.meta())
        save(out / "endpoints.json", answers)
        if not args.no_upload:
            upload(out / "endpoints.json", "endpoints.json")
        logger.info(f"{args.cluster}: {len(answers['endpoints'])} endpoints, {sum(bool(e['down_since']) for e in answers['endpoints'])} do not answer now")
    except Exception as e:
        logger.warning(f"{args.cluster}: no endpoint history: {type(e).__name__}: {e}")
    if not done:
        sys.exit(1)


if __name__ == "__main__":
    main()
