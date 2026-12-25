#!/usr/bin/env python3
"""
past_outages.py - when everybody in one place lost votes together, before SONDA was there (v1.0, 2026-12-25)

A tool for the hand, not a part of the service. Its result, past/outages.json.gz, is published by epochs.py as
epochs/mainnet-beta/past_outages.json.

SONDA has watched the validators by the minute since 25 May 2026. For the time before, the chain knows who did not vote:
between epoch 703 (November 2024, timely vote credits) and epoch 1063 (the last one before Alpenglow) every minute of
absence cost credits. The credits of a validator, compared with its own epochs before and after, tell for how many
minutes its votes are missing, on most days to within half a minute, but not at what time of the epoch.

An event is one epoch in one place (provider and city) in which
  * at least three operators lost votes, and they are at least half of the operators there;
  * it cannot be chance: compared with what the rest of the network lost in that epoch, such a picture would come up less
    than once in a million times.
Operators, not validators: somebody with ten servers in a place restarts them one after another, and in the credits that
looks like an outage of the place. So nodes whose software changes in the same epochs again and again count as one.

announced.json is written by hand: what the provider itself said about that day in that city on its status page. Such a
notice is a second proof, so with it validators are counted, not operators, and one in a thousand is enough. Where we have
looked is in "status_pages". What we see is that votes were missing. Why, the provider says, or it is not known.

  python3 past_outages.py --work DIR [--check]

DIR is the one of past_from_chain.py, with the accounts of the Jito validator history program (they are read when missing).
--check compares the months that we have seen ourselves, counts what the method finds when all places are mixed up, and
writes nothing.
"""

import argparse
import gzip
import json
import logging
import math
import random
import statistics
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import past_from_chain as chain_past
import validator_series

logger = logging.getLogger("past")
HERE = Path(__file__).resolve().parent
LIVE = "https://data.sonda.network/epochs/mainnet-beta/"
CREDITS = 703, 1063               # epochs with timely vote credits
FIRST, OWN = 709, 977             # the first epoch with six usual ones before it, and the first one that we watched by the minute
AROUND, USUAL = 6, 4              # epochs before and after that show what is usual, and how many of them have to be there
LEAST, NOISE = 3.0, 4             # minutes of votes that count as lost: at least so many, and so many times the spread of the epoch
WIDE, FLAT = 1.5, 1.5             # losses are the same when they lie within this factor, or within so many minutes
SPAN, CHANGES, SAME_HANDS = 60, 4, 0.5       # epochs around, changes of software in them, and the share in common that makes one operator
MIN, CHANCE, CHANCE_ANY, CHANCE_TOLD = 3, -6, -7, -3         # powers of ten: the same loss, any loss, both with a notice
GONE = 1440                       # minutes; who is away for longer has been given up


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="minutes")


def chance(k, n, q):
    """Power of ten of the probability that k or more of n are hit when each of them is with probability q."""
    q = min(max(q, 1e-4), 0.999)
    terms = [math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1) + i * math.log(q) + (n - i) * math.log(1 - q) for i in range(k, n + 1)]
    top = max(terms)
    return (top + math.log(sum(math.exp(x - top) for x in terms))) / math.log(10)


def same_loss(losses):
    """(how many, from, to): the most losses that are about the same."""
    best, losses = (0, 0, 0), sorted(losses)
    for k, low in enumerate(losses):
        high = max(low * WIDE, low + FLAT)
        n = sum(x <= high for x in losses[k:])
        best = max(best, (n, low, high), key=lambda b: b[0])
    return best


class Votes:
    """Minutes of votes that every validator lost in every epoch."""

    def __init__(self, accounts, starts):
        self.table = {vote: chain_past.entries(raw) for vote, raw in accounts.items()}
        self.starts, self.lost, self.stake, self.noise = starts, defaultdict(dict), defaultdict(dict), {}
        a, b = CREDITS
        for vote, rows in self.table.items():
            for epoch in range(a, b + 1):
                if epoch in rows and rows[epoch].stake and rows[epoch].credits is not None:
                    self.stake[epoch][vote] = rows[epoch].stake
        share = {}
        for epoch, here in self.stake.items():
            credits = sorted(self.table[v][epoch].credits for v in here)
            top = credits[int(0.995 * (len(credits) - 1))]
            share[epoch] = {v: self.table[v][epoch].credits / top for v in here}
        for epoch in range(a, b + 1):
            minutes = (starts[epoch + 1] - starts[epoch]) / 60
            for vote, x in share[epoch].items():
                usual = [share[e][vote] for e in range(max(a, epoch - AROUND), min(b, epoch + AROUND) + 1) if e != epoch and vote in share[e]]
                if len(usual) >= USUAL:
                    self.lost[epoch][vote] = (statistics.median(usual) - x) * minutes
            all_lost = sorted(self.lost[epoch].values())
            middle, spread = statistics.median(all_lost), all_lost[3 * len(all_lost) // 4] - all_lost[len(all_lost) // 4]
            self.lost[epoch] = {v: x - middle for v, x in self.lost[epoch].items()}      # what the whole network lost is not of the place
            self.noise[epoch] = max(LEAST, NOISE * spread / 1.35)
        self.changed = {}
        for vote, rows in self.table.items():
            known = {e: (x.client, x.version) for e, x in rows.items() if x.version[0] != 255}
            self.changed[vote] = [e for e in known if e + 1 in known and known[e] != known[e + 1]]

    def operators(self, votes, epoch):
        """[[votes of one operator]], as far as the dates of software changes tell. Who changes too rarely to tell counts as one."""
        dates = {v: {e for e in self.changed[v] if abs(e - epoch) <= SPAN} for v in votes}
        told, up = [v for v in votes if len(dates[v]) >= CHANGES], {v: v for v in votes}

        def root(v):
            while up[v] != v:
                v = up[v]
            return v
        for k, a in enumerate(told):
            for b in told[k + 1:]:
                if len(dates[a] & dates[b]) >= SAME_HANDS * len(dates[a] | dates[b]):
                    up[root(b)] = root(a)
        groups = defaultdict(list)
        for v in votes:
            groups[root(v) if v in told else None].append(v)
        return list(groups.values())

    def judge(self, votes, epoch, others, told=False):
        """Who of these validators lost votes together, None when nobody did. others: losses of the rest of the network; told: there
        is a notice of the provider."""
        lost, noise = self.lost[epoch], self.noise[epoch]
        if sum(noise < lost[v] < GONE for v in votes) < MIN:
            return None
        groups = [[v] for v in votes] if told else self.operators(votes, epoch)
        middle = [x for x in (statistics.median(lost[v] for v in g) for g in groups) if noise < x < GONE]
        if len(middle) < MIN or 2 * len(middle) < len(groups):
            return None
        n, low, high = same_loss(middle)
        same = chance(n, len(groups), sum(low <= x <= high for x in others) / len(others)) if n >= MIN else 0
        some = chance(len(middle), len(groups), sum(noise < x < GONE for x in others) / len(others))
        if same > (CHANCE_TOLD if told else CHANCE) and some > (CHANCE_TOLD if told else CHANCE_ANY):
            return None
        return [v for v in votes if noise < lost[v] < GONE]

    def events(self, homes, notices, first, last):
        """([event], {place: [days judged, events, minutes]}). homes: {epoch: {vote: (provider, country, city)}}."""
        out, places = [], defaultdict(lambda: [0, 0, 0.0])
        for epoch in range(first, last + 1):
            here, lost = defaultdict(list), self.lost[epoch]
            for vote in lost:
                if vote in homes[epoch]:
                    here[homes[epoch][vote]].append(vote)
            found = defaultdict(list)
            for place, votes in here.items():
                told = next((n for n in notices if n.get("epoch") == epoch and n["provider"] == place[0] and place[2] in n["cities"]), None)
                if len(votes) < MIN or not told and len(self.operators(votes, epoch)) < MIN:
                    continue
                days = (self.starts[epoch + 1] - self.starts[epoch]) / 86400
                places[place][0] += days
                mine = set(votes)
                hit = self.judge(votes, epoch, [x for v, x in lost.items() if v not in mine], bool(told))
                if hit:
                    minutes = statistics.median(lost[v] for v in hit)
                    places[place][1] += 1; places[place][2] += minutes
                    found[place[0]].append((place, hit, len(votes), minutes, told))
            total = sum(self.stake[epoch].values())
            for provider, parts in found.items():
                parts.sort(key=lambda p: -len(p[1]))
                hit = [v for p in parts for v in p[1]]
                notice = next((p[4] for p in parts if p[4]), None)
                out.append({
                    "epoch": epoch, "from": iso(self.starts[epoch]), "to": iso(self.starts[epoch + 1]), "provider": provider,
                    "minutes_of_votes": round(statistics.median(lost[v] for v in hit), 1), "validators": len(hit), "of": sum(p[2] for p in parts),
                    "stake_pct": round(100 * sum(self.stake[epoch][v] for v in hit) / total, 2),
                    "cities": [{"city": p[2], "country_code": p[1], "validators": len(h), "of": n, "minutes_of_votes": round(m, 1)} for p, h, n, m, _ in parts],
                    "announced": notice and {k: notice[k] for k in ("title", "kind", "from", "to", "url")},
                    "votes": sorted(hit, key=lambda v: -self.stake[epoch][v])})
        return out[::-1], places


def homes_of(first, last, source=LIVE):
    """{epoch: {vote: place}}: until April 2026 from past_from_chain.py, then from our own snapshots."""
    def get(name):
        if not source.startswith("http"):
            return json.loads((Path(source) / name).read_text())
        with urllib.request.urlopen(urllib.request.Request(source + name, headers={"User-Agent": "sonda/1.0"}), timeout=60) as r:
            return json.load(r)
    out = defaultdict(dict)
    past = json.loads(gzip.decompress((HERE / "past" / "stays.json.gz").read_bytes()))
    for doc in past, get("moves.json"):
        places = [(p["provider"], p["country_code"], p["city"]) for p in doc["places"]]
        a, b = max(first, doc["meta"]["from_epoch"]), min(last, doc["meta"]["to_epoch"])
        for vote, stays in doc["stays"].items():
            for since, until, place in stays:
                for epoch in range(max(a, since), min(b, b if until is None else until) + 1):
                    out[epoch][vote] = places[place]
    return out, get("outages.json")["events"]


def check(votes, homes, own):
    """The months that we have seen ourselves, and the same method with all places mixed up."""
    last = CREDITS[1] - USUAL
    found, _ = votes.events(homes, [], OWN, last)
    known = {(e["provider"], epoch) for e in own for epoch in [max(x for x in votes.starts if votes.starts[x] <= e["start"])]}
    for e in found:
        logger.info(f"epoch {e['epoch']} {e['provider']} {[c['city'] for c in e['cities']]}: {e['validators']} of {e['of']}, {e['minutes_of_votes']} min, "
                    + ("seen by the minute too" if (e["provider"], e["epoch"]) in known else "NOT seen by the minute"))
    random.seed(1)
    mixed = {}
    for epoch, here in homes.items():
        who, where = list(here), list(here.values())
        random.shuffle(where)
        mixed[epoch] = dict(zip(who, where))
    logger.info(f"with all places mixed up: {len(votes.events(mixed, [], FIRST, last)[0])} events; as they are: {len(votes.events(homes, [], FIRST, last)[0])}")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path); ap.add_argument("--rpc", default="https://solana-rpc.publicnode.com")
    ap.add_argument("--out", type=Path, default=HERE / "past"); ap.add_argument("--check", action="store_true")
    ap.add_argument("--own", default=LIVE, help="where moves.json and outages.json are: an address or a folder")
    args = ap.parse_args()
    accounts, cluster = chain_past.histories(args.work, args.rpc)
    votes = Votes(accounts, validator_series.epoch_starts(cluster))
    homes, own = homes_of(*CREDITS, args.own)
    if args.check:
        return check(votes, homes, own)
    announced = json.loads((HERE / "announced.json").read_text())
    events, places = votes.events(homes, announced["notices"], FIRST, OWN - 1)
    doc = {"meta": {"cluster": "mainnet-beta", "format": 1, "source": "vote credits", "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "from_epoch": FIRST, "to_epoch": OWN - 1, "from": iso(votes.starts[FIRST]), "to": iso(votes.starts[OWN]), "status_pages": announced["status_pages"]},
           "events": events,
           "places": [{"provider": p[0], "country_code": p[1], "city": p[2], "days": round(d), "events": n, "minutes_of_votes": round(m)}
                      for p, (d, n, m) in sorted(places.items(), key=lambda x: (-x[1][1], -x[1][0]))]}
    body = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode()
    (args.out / "outages.json.gz").write_bytes(gzip.compress(body, 9, mtime=0))
    logger.info(f"{len(events)} events, {sum(bool(e['announced']) for e in events)} announced, {len(places)} places judged, {len(body) // 1024} KB; "
                + ", ".join(f"{p} {n}" for p, n in Counter(e["provider"] for e in events).most_common(8)))


if __name__ == "__main__":
    main()
