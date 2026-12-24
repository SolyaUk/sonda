#!/usr/bin/env python3
"""
epochs.py - how a cluster has changed from epoch to epoch (v1.1, 2026-12-25)

Reads timeseries.db (epoch_snapshots: one picture of all validators at the start of
every epoch, since April 2026; ip_changes, node_changes) and writes for one cluster
  <data_dir>/epochs/<cluster>/trends.json   per epoch: validators, stake by country, provider, city
                                            and client, concentration, adoption of DoubleZero, BAM, Rakurai
  <data_dir>/epochs/<cluster>/moves.json    where every validator was, when it moved and with how much stake
  <data_dir>/epochs/<cluster>/record.json   time offline and changes of commission; the analyzer puts the
                                            short form of it on every validator
All of them go to R2 under epochs/<cluster>/. Everything is computed again from the database on
every run, so a better method also improves the past.

With --archive it also keeps the last full snapshot of a finished epoch, for good:
  epochs/<cluster>/<first 8 characters of the genesis hash>/epoch-<N>.json.gz
  epochs/<cluster>/index.json               the list, with sizes and sha256

What counts as a move:
  * the place is provider + country + city, a city with its suburbs is one place (metros.yaml);
  * the address must have changed. The same address in another place means that a database
    or a measurement has corrected itself: the last known place of an address, a proven one
    first, is used for all the time that the address was in use;
  * at least SETTLED epochs in the new place and in the old one. A validator that is back
    within AWAY epochs was not moved but switched to its spare server.

Shared fate (trends.json): the share of stake at the provider or in the country of a
validator, everything that would go dark together with it, as an average over stake.
Its change from epoch to epoch is split exactly into three parts: validators that moved,
stake that was delegated somewhere else, validators that came and left.

Time offline (record.json): how long a validator with stake was delinquent in the
snapshots that the service takes every minute (every five on testnet and devnet). The
time in which the service itself was not running is left out.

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
import subprocess
import sys
import time
from bisect import bisect_right
from collections import Counter, defaultdict, namedtuple
from datetime import datetime, timezone
from pathlib import Path

import yaml

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("epochs")

FORMAT = 1
SETTLED = 2            # epochs in a place before it counts
AWAY = 2               # a stay that short between two stays in the same place is a switch to a spare server
# a country, provider, city or client gets its own line when it ever had this much
MIN_STAKE_PCT, MIN_VALIDATORS = 0.5, 3
# clients before 2026-09-15 (v3.12) had other names, those before 2026-05-31 came from Trillium
OLD_CLIENTS = {"JitoLabs": "Jito", "Jito_Labs": "Jito", "AgaveBam": "JitoBAM", "Jito_BAM": "JitoBAM", "Harmonic": "HarmonicAgave",
               "FD_Harmonic": "HarmonicFrankendancer", "Harmonic_Major": "HarmonicFiredancer", "SolanaLabs": "Agave"}
OLD_CLIENTS_CODES = {"HarmonicMajor": "HarmonicFiredancer", "HarmonicFiredancer": "FireBAM"}
CODES_FIXED = "2026-09-15T12"
PAUSE = 600            # seconds without a snapshot: the service was not running
WATCHED_DAYS = 7       # no verdict about a validator that was watched for a shorter time
DAY = 86400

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


class Cluster:
    """All recorded epochs of the current chain of one cluster."""

    def __init__(self, conn, cluster, names):
        self.cluster = cluster
        row = conn.execute("SELECT genesis_hash FROM cluster_state WHERE cluster=?", (cluster,)).fetchone()
        self.genesis = row[0] if row else None
        self.epochs, self.dates, self.snaps = [], [], []
        for epoch, ts, raw in conn.execute("SELECT epoch, ts, snapshot_json FROM epoch_snapshots WHERE cluster=? AND genesis=? ORDER BY epoch",
                                           (cluster, self.genesis)):
            self.epochs.append(epoch); self.dates.append(ts); self.snaps.append(json.loads(raw))
        log, now, first = address_log(conn, cluster)
        self.rows = []                        # per epoch: {vote: Row}, stake in % of all
        known = {}                            # address -> (proven, place), the last word wins
        for ts, snap in zip(self.dates, self.snaps):
            rows = {}
            for v in snap["validator_locations"]:
                place = names.place(v)
                ip = (v.get("ip") or address_at(log, now, first, v["id"], ts)) if place else None
                proven = bool(v.get("measured"))
                if ip and (proven or not known.get(ip, (False,))[0]):
                    known[ip] = proven, place
                if v["vote"] and (v["vote"] not in rows or rows[v["vote"]].place is None):
                    rows[v["vote"]] = Row(v["id"], ip, place, v["stake_pct"] or 0, client_name(v["client"], ts), bool(v.get("delinquent")),
                                          v.get("commission"), v.get("mev_commission"))
            self.rows.append(rows)
        for rows in self.rows:
            for vote, r in rows.items():
                if r.ip in known:
                    rows[vote] = r._replace(place=known[r.ip][1])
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

    def moves(self):
        places, index = [], {}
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
                                  "stake_pct": round(r.stake, 3), "returns": any(r[2] == b[2] for r in runs[:runs.index(a)])})
        moves.sort(key=lambda m: (-m["epoch"], -m["stake_pct"]))
        return {"meta": self.meta(), "epochs": self.epochs, "dates": [d[:10] for d in self.dates], "places": places, "moves": moves, "stays": stays}

    # trends

    def trends(self, calc):
        by = {k: {"stake": [], "validators": []} for k in ("country", "provider", "city", "client")}
        line = defaultdict(list)
        for snap, rows, homes in zip(self.snaps, self.rows, self.homes):
            stake, count = {k: Counter() for k in by}, {k: Counter() for k in by}
            for vote, r in rows.items():
                pct, keys, place = r.stake, {"client": r.client}, homes.get(vote)
                if place:
                    keys.update(provider=place[0], country=place[1], city=f"{place[2]}, {place[1]}")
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
            for part, name in (("doublezero", "dz"), ("bam", "bam"), ("rakurai", "rakurai")):
                line[f"{name}_stake_pct"].append(get(part, "stake_percent"))
                line[f"{name}_validators"].append(get(part, "validators"))
        line.update(self.fate(calc))
        groups = {}
        for k, d in by.items():
            top = Counter()
            for s, n in zip(d["stake"], d["validators"]):
                for name in n:
                    if s[name] >= MIN_STAKE_PCT or n[name] >= MIN_VALIDATORS:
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

    def record(self, conn, chain):
        """Time offline and changes of commission of everybody in the current set."""
        up = Uptime(conn, self)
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
        self.born = {i: stamp(t) for i, t in conn.execute("SELECT identity, MIN(ts) FROM new_entities WHERE cluster=? GROUP BY identity", (name,))}
        cycles = [stamp(t) for (t,) in conn.execute("SELECT ts FROM cluster_metrics WHERE cluster=? ORDER BY ts", (name,))]
        self.first, self.now = (cycles[0], cycles[-1]) if cycles else (0, 0)
        # changes older than this were deleted in summer 2026, so nothing can be said about the time before
        kept = conn.execute("SELECT MIN(ts) FROM node_changes WHERE cluster=?", (name,)).fetchone()[0]
        self.first = max(self.first, stamp(kept)) if kept else self.now
        self.pauses = [(a, b) for a, b in zip(cycles, cycles[1:]) if b - a > PAUSE and b > self.first]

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

    def of(self, vote):
        """(short form for the validator's record, [[start, minutes]]). Only time in the set and with stake counts. The snapshot at the
        start of an epoch says who the identity was and whether it was delinquent, so a change that was not written down costs one epoch at most."""
        seen, off = [], []
        for k, (start, rows) in enumerate(zip(self.starts, self.rows)):
            end = self.starts[k + 1] if k + 1 < len(self.starts) else self.now
            here, there = rows.get(vote), self.rows[k + 1].get(vote) if k + 1 < len(self.rows) else rows.get(vote)
            a = max(start, self.first)
            if not here or not there or not here.stake or a >= end:
                continue
            cut = end if here.identity == there.identity else min(max(self.born.get(there.identity, end), a), end)
            seen.append((a, end))
            off += self.spans(here.identity, a, cut, here.delinquent if a == start else self.state(here.identity, a, here.delinquent))
            if cut < end:                     # the account got another identity in this epoch
                off += self.spans(there.identity, cut, end, self.state(there.identity, cut, there.delinquent))
        if not seen:
            return None, []
        merged = []
        for a, b in off:
            if merged and a <= merged[-1][1] + 1:
                merged[-1][1] = b
            else:
                merged.append([a, b])
        lost = lambda a, b: sum(max(0, min(b, y) - max(a, x)) for x, y in self.pauses)
        inside = lambda spans, since: [(max(a, since), b) for a, b in spans if b > since]
        length = lambda spans: sum(b - a - lost(a, b) for a, b in spans)
        def window(days):
            part = inside(merged, self.now - days * DAY)
            return round(length(part) / 60), len(part)
        if length(seen) < WATCHED_DAYS * DAY:
            return None, [[round(a), max(1, round((b - a) / 60))] for a, b in merged]
        d30, d90, watched = window(30), window(90), length(inside(seen, self.now - 90 * DAY))
        outages = [[round(a), max(1, round((b - a - lost(a, b)) / 60))] for a, b in merged]
        return {
            "since": datetime.fromtimestamp(seen[0][0], timezone.utc).strftime("%Y-%m-%d"),
            "as_of": datetime.fromtimestamp(self.now, timezone.utc).isoformat(timespec="minutes"),
            "online_90d_pct": round(100 - 100 * length(inside(merged, self.now - 90 * DAY)) / watched, 3) if watched else None,
            "offline_90d_min": d90[0], "outages_90d": d90[1], "offline_30d_min": d30[0], "outages_30d": d30[1],
            "offline_min": round(length(merged) / 60), "outages": len(merged), "last_outage": outages[-1] if outages else None,
        }, outages


# Commission. Mainnet: ValidatorHistory accounts of Jito keep one value per epoch for up to 512 epochs. They are read once
# for every validator; the epochs after that, and all other clusters, come from our own snapshots.

ENTRY, RING, ENTRIES = 128, 320, 512


def chain_commissions(raw):
    """[[epoch, commission, MEV commission in basis points]] from a ValidatorHistory account: the first epoch of every value and
    the last epoch of all. Values that were never set are None."""
    out = []
    for o in range(RING, min(len(raw), RING + ENTRY * ENTRIES), ENTRY):
        e = raw[o:o + ENTRY]
        epoch, mev, own = int.from_bytes(e[8:10], "little"), int.from_bytes(e[10:12], "little"), e[16]
        if epoch != 65535:
            out.append([epoch, None if own == 255 else own, None if mev == 65535 else mev])
    out.sort()
    return [r for k, r in enumerate(out) if k in (0, len(out) - 1) or r[1:] != out[k - 1][1:]]


def read_chain(path, votes, urls, age):
    """{vote: [[epoch, commission, MEV commission]]}, kept in a file; only accounts that are not in it are read."""
    try:
        with open(path) as f:
            known = json.load(f)
    except (FileNotFoundError, ValueError):
        known = {}
    left = [v for v in votes if v not in known]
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
            known.update({v: chain_commissions(raw) for v, raw in got.items() if raw})
            refused, i = 0, i + 10
            time.sleep(0.3)
        left = left[i:]
        if not left:
            break
    save(path, known)                         # what is missing is asked again at the next epoch
    return known


def commissions(chain, own):
    """What the commission was and when it changed. chain: rows of read_chain(), own: [(epoch, Row)] of our snapshots."""
    series = {"commission": [], "mev_commission": []}
    last = chain[-1][0] if chain else -1
    for epoch, value, mev in chain or []:
        series["commission"].append((epoch, value)); series["mev_commission"].append((epoch, None if mev is None else mev / 100))
    for epoch, r in own:
        if epoch > last:
            series["commission"].append((epoch, r.commission)); series["mev_commission"].append((epoch, None if r.mev is None else r.mev / 100))
    out, short = {}, {"from_epoch": None}
    for name, rows in series.items():
        rows = [(e, int(v) if v == int(v) else v) for e, v in rows if v is not None]
        # the chain keeps whole percents, so 2 there and 2.5 in the first snapshot after it is not a change
        changes = [[e, a, b] for (e0, a), (e, b) in zip(rows, rows[1:]) if a != b and not (e0 <= last < e and abs(a - b) < 1)]
        raised = [c for c in changes if c[2] > c[1]]
        out[name] = changes
        prefix = "mev_" if name.startswith("mev") else ""
        if not prefix:
            short.update(from_epoch=rows[0][0] if rows else None, changes=len(changes))
        short.update({f"{prefix}max": max((v for _, v in rows), default=None), f"{prefix}last_raise": raised[-1] if raised else None})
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
    cluster = Cluster(conn, args.cluster, Names(analyzer, paths["sonda_scripts"]))
    if not cluster.epochs:
        logger.info(f"{args.cluster}: no epochs recorded yet")
        return
    trends, moves = cluster.trends(analyzer), cluster.moves()
    chain = {}
    if args.cluster == "mainnet-beta":
        import validator_age
        mine = (config.get("clusters") or {}).get(args.cluster) or {}
        chain = read_chain(out / "commission_chain.json", list(cluster.rows[-1]), mine.get("rpc_urls") or [mine.get("rpc_url")], validator_age)
    record = cluster.record(conn, chain)
    conn.close()
    docs = {"trends.json": trends, "moves.json": moves, "record.json": record}
    for name, doc in docs.items():
        save(out / name, doc)
    logger.info(f"{args.cluster}: epochs {cluster.epochs[0]}..{cluster.epochs[-1]}, {len(moves['moves'])} moves, shared fate {trends['lines']['shared_fate'][-1]}%")
    if not args.no_upload and not all([upload(out / name, name) for name in docs]):
        sys.exit(1)


if __name__ == "__main__":
    main()
