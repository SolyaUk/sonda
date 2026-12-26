#!/usr/bin/env python3
"""
pace_watch.py - how fast the chain runs, and what the way between its leaders costs (v1.0, 2026-12-26)

A leader makes four blocks, then the next one takes over. Under Alpenglow it may begin when the block before its own is
certified, that is signed by validators with 60% of the stake, and three quarters of the stake stand in Europe. So for a leader
in Tokyo the signatures have half the world to travel, and everybody waits. How long is that? The chain is its own stopwatch.

One block in two hundred is asked in which second it was made. Between two of them lie fifty turns, and the schedule says who
had them. So every epoch gives 2,160 equations of the form

  seconds = 50 x (a turn in Europe) + turns in America x (so much longer) + turns in Asia x (so much longer) + ...

A reading is only good to a second, but who has which turn is drawn by lot, so the rounding cancels out: after one epoch the
answer is good to 6 milliseconds for a continent. The software of the leaders is in the equations as well, because it differs
from place to place and makes a turn longer or shorter by itself; what is published is the place, on the same software.

First result, epochs 1123 and 1124 of mainnet, 24 to 26 December 2026 (past/pace_*.json.gz): a turn led from North America is
54 ms longer than one led from Europe, from Asia 149 ms. The wait is before the first block of the distant leader, where the
signatures have to come, and it hardly gets shorter when the leader before stands near as well: that one is just as far from
the stake. When "fast leader handover" is switched on (SIMD-0337), a leader begins on a block that is not certified yet, and
most of this should go away. The next epoch will show it.

A thread per cluster, started by run_sonda.py; eight small requests in two minutes. After every epoch it keeps what it has read
in <data_dir>/watch/pace/<cluster>/ and calls itself to count and to publish epochs/<cluster>/pace.json.

By hand:
  python3 pace_watch.py --config config.yaml --cluster mainnet-beta            # count again, print, write nothing
  python3 pace_watch.py --config config.yaml --cluster mainnet-beta --publish
"""

import argparse
import gzip
import json
import logging
import math
import os
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import yaml

from vote_watch import Watch, iso

logger = logging.getLogger("pace_watch")

CLUSTERS = ("mainnet-beta", "testnet")
FORMAT = 1                        # of pace.json: another one means count everything again
POLL_S = 120
STEP, TURN = 200, 4               # slots between two readings; blocks of a turn
AT_ONCE, PAUSE_S = 60, 0.5        # readings in one go, when it has to catch up; public nodes allow four in a second
BEHIND = 64                       # slots; so far back every node knows the block
BACK = 4                          # epochs to read afterwards, at the first start or after a long pause
APART = 3                         # steps: readings that are further apart say nothing
POOL = 10                         # epochs together, for the cities
LEAST_READINGS = 500              # of an epoch
LEAST_PCT, LEAST_LEADERS, ONE_PCT = 0.5, 10, 33      # a place in the tables: so many of the turns, so many leaders, and none of them with more
                                  # than a third of its turns: that would be the speed of one server
SURE = 1.96
HANDOVER = "FExvq8oXh3wk3n4vDzLQUFhYWzbyiyhrKSQDmNfucoBN"          # the feature gate of the fast leader handover
CONTINENTS = {"EU": "EU", "NA": "NA", "AS": "AS"}                      # South America, Africa and Oceania together: "else"


# ---------------------------------------------------------------------------
# The equations
# ---------------------------------------------------------------------------
def software(client):
    """Only so that places are compared on the same one."""
    client = (client or "").lower()
    return "bam" if "bam" in client else "firedancer" if "fire" in client or "franken" in client else "harmonic" if "harmonic" in client else "agave" if client == "agave" else "jito"


def intervals(doc):
    """[(seconds, {leader's number: turns})] between neighbouring readings of an epoch, in order; None where one is missing."""
    known = [(k, t) for k, t in enumerate(doc["clock"]) if t is not None]
    out, per = [], STEP // TURN
    for (a, then), (b, now) in zip(known, known[1:]):
        out.append((now - then, Counter(doc["turns"][a * per:b * per])) if b - a <= APART and b * per <= len(doc["turns"]) else None)
    return out


def equations(docs, name):
    """[(seconds, {column: turns}) or None] of all epochs, name(leader) = its column, None for the place that the others are compared
    with. The column "turn" counts all turns, "epoch ..." those of an epoch, because every epoch has a pace of its own."""
    rows, count = [], Counter()
    for doc in docs:
        for k, turns in Counter(doc["turns"]).items():
            count["software " + software(doc["leaders"][k][4])] += turns
    usual = max(count, key=count.get)                         # the most common one is what the others are compared with
    for doc in docs:
        columns = [(name(leader), "software " + software(leader[4])) for leader in doc["leaders"]]
        for interval in intervals(doc):
            if interval is None:
                rows.append(None)
                continue
            row = Counter({f"epoch {doc['epoch']}": sum(interval[1].values())})
            for leader, turns in interval[1].items():
                place, soft = columns[leader]
                row[soft] += turns
                if place:
                    row[place] += turns
            row.pop(usual, None)
            rows.append((interval[0], row))
        rows.append(None)
    return rows


def solve(rows):
    """({column: how many seconds a turn of it adds}, covariance {(column, column): x}) by least squares. Neighbouring intervals share a
    reading, so their errors hang together: the covariance knows about that (Newey and West, one step)."""
    names = sorted({c for r in rows if r for c in r[1]}, key=str)
    at, n = {c: k for k, c in enumerate(names)}, len(names)
    square, right = [[0.0] * n for _ in names], [0.0] * n
    sparse = [r and (r[0], [(at[c], x) for c, x in r[1].items()]) for r in rows]
    for r in sparse:
        if r:
            for i, x in r[1]:
                right[i] += x * r[0]
                line = square[i]
                for j, y in r[1]:
                    line[j] += x * y
    inverse = invert(square)
    beta = [sum(a * b for a, b in zip(line, right)) for line in inverse]
    middle, before = [[0.0] * n for _ in names], None
    for r in sparse:
        now = None
        if r:
            left = r[0] - sum(beta[i] * x for i, x in r[1])
            now = [(i, x * left) for i, x in r[1]]
            for i, x in now:
                line = middle[i]
                for j, y in now:
                    line[j] += x * y
                for j, y in before or ():
                    line[j] += x * y
                    middle[j][i] += x * y
        before = now
    half = [[sum(a * b for a, b in zip(line, column)) for column in zip(*middle)] for line in inverse]
    spread = [[sum(a * b for a, b in zip(line, column)) for column in inverse] for line in half]         # the inverse is symmetric
    return {c: beta[k] for c, k in at.items()}, {(a, b): spread[i][j] for a, i in at.items() for b, j in at.items()}


def invert(matrix):
    n = len(matrix)
    rows = [list(line) + [float(i == j) for j in range(n)] for i, line in enumerate(matrix)]
    for k in range(n):
        best = max(range(k, n), key=lambda i: abs(rows[i][k]))
        if abs(rows[best][k]) < 1e-9:
            raise ValueError("the equations do not say everything that they are asked")
        rows[k], rows[best] = rows[best], rows[k]
        top = [x / rows[k][k] for x in rows[k]]
        rows[k] = top
        for i in range(n):
            if i != k and rows[i][k]:
                f = rows[i][k]
                rows[i] = [x - f * y for x, y in zip(rows[i], top)]
    return [line[n:] for line in rows]


def shares(docs, name):
    """{column: per cent of the turns that were read}"""
    count = Counter()
    for doc in docs:
        for leader, turns in Counter(doc["turns"][:len(doc["clock"]) * STEP // TURN]).items():
            count[name(doc["leaders"][leader])] += turns
    return {c: 100 * n / sum(count.values()) for c, n in count.items()}


def continent(leader):
    return None if leader[1] in ("EU", None) else CONTINENTS.get(leader[1], "else")


def turn_ms(docs):
    known = [r for doc in docs for r in intervals(doc) if r]
    return 1000 * sum(s for s, _ in known) / sum(sum(t.values()) for _, t in known)


def by_continent(docs):
    """({"NA": (milliseconds that a turn is longer there, error), "AS": ...}, (per cent of the time that the ways cost, error))"""
    beta, spread = solve(equations(docs, continent))
    part, turn = shares(docs, continent), turn_ms(docs)
    places = [c for c in part if c and c in beta]
    cost = sum(part[c] * beta[c] for c in places) * 1000 / turn
    error = math.sqrt(max(0.0, sum(part[a] * part[b] * spread[a, b] for a in places for b in places))) * 1000 / turn
    return {c: (1000 * beta[c], 1000 * math.sqrt(spread[c, c])) for c in places}, (cost, error)


def table(docs, name, describe):
    """Places against the one that has the most turns, on the same software."""
    part, leaders = shares(docs, name), defaultdict(Counter)
    for doc in docs:
        for leader, turns in Counter(doc["turns"]).items():
            leaders[name(doc["leaders"][leader])][doc["leaders"][leader][0]] += turns
    base = max((c for c in part if c), key=part.get)
    known = [c for c in sorted(part, key=lambda c: -part[c]) if c and part[c] >= LEAST_PCT]
    beta, spread = solve(equations(docs, lambda leader: None if name(leader) == base else name(leader) if name(leader) in known else "elsewhere"))
    return [{**describe(c), "leaders": len(leaders[c]), "turns_pct": round(part[c], 1), **bounds(1000 * beta.get(c, 0), 1000 * math.sqrt(spread.get((c, c), 0)))}
            for c in known if len(leaders[c]) >= LEAST_LEADERS and 100 * max(leaders[c].values()) <= ONE_PCT * sum(leaders[c].values())]


def bounds(value, error, digits=0):
    r = lambda x: round(x, digits) if digits else round(x)
    return {"value": r(value), "low": r(value - SURE * error), "high": r(value + SURE * error)}


def row_of(doc):
    """One epoch for the series: [milliseconds, error] for a continent, [per cent, error] for the cost."""
    places, cost = by_continent([doc])
    first = next(t for t in doc["clock"] if t)
    return {"epoch": doc["epoch"], "date": datetime.fromtimestamp(first, timezone.utc).strftime("%Y-%m-%d"), "readings": readings(doc), "slot_ms": round(turn_ms([doc]) / TURN, 2),
            **{c: [round(x) for x in places[c]] if c in places else None for c in ("NA", "AS")}, "cost_pct": [round(x, 2) for x in cost]}


def readings(doc):
    return sum(t is not None for t in doc["clock"])


def build(docs, meta, known=()):
    """pace.json. docs: what was read, the oldest epoch first, at least the last POOL epochs; known: the rows of a former pace.json."""
    docs, rows = [d for d in docs if readings(d) >= LEAST_READINGS], {r["epoch"]: r for r in known}
    if not docs:
        return None
    for d in docs:
        if d["epoch"] not in rows:
            rows[d["epoch"]] = row_of(d)
    last = docs[-POOL:]
    places, cost = by_continent(last)
    part = shares(last, continent)
    return {"meta": meta, "epochs": [rows[e] for e in sorted(rows)],
            "together": {"from_epoch": last[0]["epoch"], "to_epoch": last[-1]["epoch"], "readings": sum(map(readings, last)), "turn_ms": round(turn_ms(last), 1), "cost_pct": bounds(*cost, digits=1),
                         "continents": [{"continent": "EU", "turns_pct": round(part.get(None, 0), 1), "value": 0, "low": 0, "high": 0}]
                         + [{"continent": c, "turns_pct": round(part[c], 1), **bounds(*places[c])} for c in ("NA", "AS") if c in places],
                         "countries": table(last, lambda x: x[2], lambda c: {"country_code": c}),
                         "cities": table(last, lambda x: x[3] and (x[3], x[2]), lambda c: {"city": c[0], "country_code": c[1]})}}


# ---------------------------------------------------------------------------
# The readings
# ---------------------------------------------------------------------------
class PaceWatch(Watch):

    name_ = "pace"
    format_ = 1

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s=POLL_S, persist=True, after=None):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.home, self.shelf, self.after = Path(data_dir) / "current" / cluster, Path(self.dir) / "pace" / cluster, after
        self.result = Path(data_dir) / "epochs" / cluster / "pace.json"
        self.reset()

    def reset(self):
        self.epoch, self.first, self.size, self.clock, self.schedule = None, 0, 0, [], None

    def state(self):
        return None if self.epoch is None else {"epoch": self.epoch, "first": self.first, "size": self.size, "clock": self.clock}

    def restore(self, doc):
        self.epoch, self.first, self.size, self.clock, self.schedule = doc["epoch"], doc["first"], doc["size"], doc["clock"], None

    def step(self):
        if self.result and not self.result.exists() and self.after:       # the epochs in past/ need not wait for the end of this one
            self.after(self.cluster)
        self.result = None
        info = self.rpc("getEpochInfo", [{"commitment": "finalized"}])
        if self.epoch is None or not info["epoch"] - BACK <= self.epoch <= info["epoch"]:
            self.begin(info["epoch"] - BACK, info)
        if self.schedule is None:                                         # after a restart
            self.schedule = self.leaders_of(self.first, self.size)
            if self.schedule is None:                                     # too long ago by now
                self.begin(min(self.epoch + 1, info["epoch"]), info)
        over = self.epoch < info["epoch"]
        self.read(self.size if over else info["slotIndex"] - BEHIND)
        if over and len(self.clock) * STEP >= self.size:
            self.keep()
            self.begin(self.epoch + 1, info)

    def begin(self, epoch, info):
        """The first one from this epoch on that has not been read and still can be: the nodes remember who led in the last four or five
        epochs, and not all of them have the blocks of so long ago. Of the running epoch what is gone stays empty."""
        now, size, start = info["epoch"], info["slotsInEpoch"], info["absoluteSlot"] - info["slotIndex"]
        oldest = self.rpc("getFirstAvailableBlock")
        for e in range(max(0, epoch, now - BACK), now + 1):
            first = start - (now - e) * size
            if e < now and (first < oldest or self.place(e).exists()):
                continue
            schedule = self.leaders_of(first, size)
            if schedule:
                break
        else:
            raise RuntimeError("nobody says who leads in this epoch")
        self.epoch, self.first, self.size, self.schedule = e, first, size, schedule
        self.clock = [None] * max(0, min(size // STEP, math.ceil((oldest + STEP - first) / STEP) if oldest > first else 0))

    def place(self, epoch):
        return self.shelf / f"{self.genesis[:8]}_{epoch}.json.gz"

    def leaders_of(self, slot, size):
        turns, known = [None] * (size // TURN), self.rpc("getLeaderSchedule", [slot, {"commitment": "finalized"}])
        if not known:
            return None
        for who, slots in known.items():
            for s in slots:
                if s % TURN == 0:
                    turns[s // TURN] = who
        return turns

    def read(self, upto):
        for _ in range(AT_ONCE):
            slot = len(self.clock) * STEP
            if slot >= upto or self.stop.is_set():
                return
            try:
                self.clock.append(self.rpc("getBlockTime", [self.first + slot]))
            except RuntimeError as e:
                if not any(word in str(e) for word in ("skipped", "missing", "cleaned up")):
                    raise
                self.clock.append(None)                       # no block in this slot, or nobody has it any more
            self.stop.wait(PAUSE_S)

    def keep(self):
        """The epoch on the shelf, with the places and the software of its leaders as they are known now."""
        with open(self.home / "validators.json", encoding="utf-8") as f:
            records = {r["identity_pubkey"]: r for r in json.load(f)["records"] if r.get("identity_pubkey")}
        who = sorted({w for w in self.schedule if w})
        number = {w: k for k, w in enumerate(who)}
        doc = {"format": self.format_, "cluster": self.cluster, "genesis": self.genesis, "epoch": self.epoch, "first_slot": self.first, "step": STEP,
               "leaders": [leader(w, records.get(w)) for w in who], "turns": [number.get(w, 0) for w in self.schedule], "clock": self.clock}
        self.shelf.mkdir(parents=True, exist_ok=True)
        put(self.place(self.epoch), doc)
        logger.info(f"[{self.cluster}] pace of epoch {self.epoch}: {sum(t is not None for t in self.clock)} readings")
        if self.after:
            self.after(self.cluster)


def leader(identity, record):
    """[identity, continent, country code, city, software]"""
    g = (record or {}).get("geolocation") or {}
    return [identity, g.get("continent_code"), g.get("country_code"), g.get("metro") or g.get("city"), (record or {}).get("client_type")]


def put(path, doc):
    part = Path(f"{path}.tmp")
    part.write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode(), 9, mtime=0))
    os.replace(part, path)


def shelf(data_dir, cluster, known=()):
    """What was read of the chain that runs now: by hand before the service did it, in past/, and since then on the shelf.
    known: epochs that have been counted already; of these only the last ones are read again."""
    files = {}
    for path in [*(Path(__file__).resolve().parent / "past").glob("pace_*.json.gz"), *(Path(data_dir) / "watch" / "pace" / cluster).glob("*.json.gz")]:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            start = f.read(300)
        if f'"cluster":"{cluster}"' in start:
            files[int(start.split('"epoch":')[1].split(",")[0]), start.split('"genesis":"')[1].split('"')[0]] = path
    if not files:
        return []
    genesis = max(files, key=lambda k: files[k].stat().st_mtime if len({g for _, g in files}) > 1 else k)[1]
    epochs = sorted(e for e, g in files if g == genesis)
    out = []
    for e in epochs:
        if e in epochs[-POOL:] or e not in known:
            with gzip.open(files[e, genesis], "rt", encoding="utf-8") as f:
                out.append(json.load(f))
    return out


def count_and_publish(config_path):
    """In a process of its own: the equations take some seconds, and the other threads must not wait for them."""
    def after(cluster):
        r = subprocess.run([sys.executable, os.path.abspath(__file__), "--config", str(config_path), "--cluster", cluster, "--publish"],
                           capture_output=True, text=True, timeout=600)
        if r.returncode:
            logger.warning(f"[{cluster}] pace.json was not made: {(r.stderr or r.stdout).strip().splitlines()[-1:]}")
    return after


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="mainnet-beta")
    ap.add_argument("--publish", action="store_true")
    args = ap.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    data_dir = Path(config["paths"]["data_dir"])
    out = data_dir / "epochs" / args.cluster / "pace.json"
    try:
        before = json.loads(out.read_text())
    except (OSError, ValueError):
        before = {"meta": {}, "epochs": []}
    docs = shelf(data_dir, args.cluster, {r["epoch"] for r in before["epochs"]})
    genesis = docs[-1]["genesis"] if docs else None
    known = before["epochs"] if (before["meta"].get("genesis"), before["meta"].get("format")) == (genesis, FORMAT) else ()
    if before["epochs"] and not known:                         # another chain, or counted in another way
        docs = shelf(data_dir, args.cluster)
    doc = build(docs, {"cluster": args.cluster, "genesis": genesis, "format": FORMAT, "updated": iso(datetime.now(timezone.utc).timestamp()), "fast_leader_handover": HANDOVER}, known)
    if not doc:
        print("nothing has been read yet")
    elif args.publish:
        out.parent.mkdir(parents=True, exist_ok=True)
        part = out.with_suffix(".tmp")
        part.write_text(json.dumps(doc, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
        os.replace(part, out)
        import r2_upload
        r2_upload.upload_file(r2_upload.make_s3_client(config), config["r2"]["bucket"], out, f"epochs/{args.cluster}/pace.json")
    else:
        print(json.dumps(doc, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
