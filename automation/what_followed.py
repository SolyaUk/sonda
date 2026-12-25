#!/usr/bin/env python3
"""
what_followed.py - what became of the stake after a decision (v1.0, 2026-12-25)

An operator moves, changes the commission, has a bad night. What does the stake do then? For everything of that kind on
mainnet since May 2024 this compares the stake of the validator 30, 90 and 180 days later with its peers: validators that
had about as much stake in the same epoch (up to BAND times less or more) and did nothing of the kind within 30 epochs.
What happened to all of them alike, a pool that grows, a program that ends, is in both and cancels out.

  own_pct, peers_pct   change of the stake: the case in the middle, and the peer in the middle
  better_than_pct      how many of its peers the validator did better than, on average; 50 = no difference
  low, high            where that number lies with 95% certainty. Cases that went the same way in the same week are drawn
                       together: that may be one operator with seven servers, or one pool with a new idea
  closed_pct           no stake any more; also for the peers

This is what followed, not proof of a cause: who lowers the commission may do other things as well at the same time.

Left out: validators with less than LEAST SOL, stays of less than ten epochs, changes of commission that did not last six,
and those that more than MASS validators made at once: that is a rule of somebody else, not a decision (in August 2024 the
Foundation asked for 5%, and 560 validators lowered theirs from 7 within three epochs). Nobody counts who was gone five
epochs later, neither here nor among the peers. An outage counts when the validator had voted well before and did so again.

Where everybody stood and what they had comes from the files of past_from_chain.py and epochs.py, also for validators that
are closed by now: without them the peers would look better than they were. The result is kept in past/ and is published by
epochs.py as epochs/mainnet-beta/what_followed.json. To make it again:
  what_followed.py --histories histories.pkl --moves moves.json
"""

import argparse
import gzip
import json
import pickle
import random
import statistics
import sys
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict, namedtuple
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "analyzer"))
import after_move                                                         # noqa: E402
from solana_analyzer import continent_from_code                           # noqa: E402

STORE = HERE / "past" / "what_followed.json.gz"
DAY = 86400
DAYS = (30, 90, 180)
LATE = 3                             # days; so much later than asked for may the epoch begin that is looked at
LEAST, BAND, PEERS = 5000, 1.4, 15   # SOL; about the same stake; fewer peers than that say nothing
APART = 30                           # epochs in which a peer has done nothing of the kind
HOLD = 5                             # epochs after which it must still be there
STAY, CALM, GAP = 10, 6, 3           # epochs: a stay, a commission before and after its change; an address that is not known for a while
MASS = 15                            # the same change by more of them within three epochs is a rule of somebody else
FEW = 20                             # cases; with fewer there is no line
WEEK = 5                             # epochs that count as the same time
GOOD, DARK_H, LONGEST = 0.5, 0.5, 6  # points below the middle: votes well; hours; epochs that an outage may touch
DRAWS = 400
CONTINENTS = {"EU": "Europe", "NA": "North America", "AS": "Asia", "SA": "South America", "AF": "Africa", "OC": "Oceania"}
Event = namedtuple("Event", "vote epoch group way")      # group: the line that it belongs to; way: what makes it the same as another one at the same time


class Stakes:
    """The stake of everybody in every epoch."""

    def __init__(self, docs, axis):
        """docs, axis: from validator_series.build()"""
        self.of = {v: {d["from_epoch"] + i: x for i, x in enumerate(d["stake_sol"]) if x} for v, d in docs.items()}
        self.epochs = [axis["from_epoch"] + i for i, t in enumerate(axis["starts"]) if t]
        self.starts = [t for t in axis["starts"] if t]
        self.start = dict(zip(self.epochs, self.starts))
        self.sorted = defaultdict(list)
        for vote, line in self.of.items():
            for epoch, sol in line.items():
                self.sorted[epoch].append((sol, vote))
        for rows in self.sorted.values():
            rows.sort()

    def later(self, epoch, days):
        """The epoch that began so many days after this one, None when it has not come yet"""
        k = bisect_left(self.starts, self.start[epoch] + days * DAY)
        return self.epochs[k] if k < len(self.epochs) and self.starts[k] <= self.start[epoch] + (days + LATE) * DAY else None

    def peers(self, vote, epoch, busy):
        """Validators with about the same stake one epoch before that had nothing of the kind around that time"""
        sol, rows = self.of[vote][epoch - 1], self.sorted[epoch - 1]
        near = rows[bisect_left(rows, (sol / BAND, "")):bisect_right(rows, (sol * BAND, "~"))]
        return [v for _, v in near if v != vote and epoch + HOLD in self.of[v] and not any(abs(e - epoch) <= APART for e in busy.get(v, ()))]

    def grown(self, vote, epoch, end):
        return self.of[vote].get(end, 0) / self.of[vote][epoch - 1]


# ----- what happened -----

def moves(stays):
    """stays: after_move.chains()"""
    land = lambda place: continent_from_code(place[1])
    for vote, chain in stays.items():
        for (first, last, old), (epoch, end, new) in zip(chain, chain[1:]):
            if epoch - last <= GAP and last - first >= STAY and end - epoch >= STAY and land(old) and land(new):
                yield Event(vote, epoch, "move/" + (land(new) if land(old) != land(new) else "same"), new)


def commissions(docs, key, name):
    """key: commission_pct or mev_commission_pct"""
    found = []
    for vote, d in docs.items():
        line = d[key]
        for i in range(CALM, len(line) - CALM + 1):
            old, new = line[i - 1], line[i]
            if None not in (old, new) and old != new and all(x in (old, None) for x in line[i - CALM:i]) and all(x in (new, None) for x in line[i:i + CALM]):
                found.append((vote, d["from_epoch"] + i, old, new))
    at = Counter((e, old, new) for _, e, old, new in found)
    for vote, epoch, old, new in found:
        if sum(at[epoch + k, old, new] for k in (-1, 0, 1)) <= MASS:
            group = ("zero" if new == 0 else "lower") if new < old else "up5" if new <= 5 else "up10" if new <= 10 else "above"
            yield Event(vote, epoch, f"{name}/{group}", (old, new))


def outages(docs, axis, starts, alpenglow):
    """Hours without votes of validators that voted well before and after"""
    for vote, line in after_move.levels(docs, axis, alpenglow).items():
        good = lambda e: line.get(e, -100) > -GOOD
        for epoch in sorted(line):
            if good(epoch) or not all(good(epoch - k) for k in range(1, CALM + 1)):
                continue
            hours, e = 0, epoch
            while e in line and not good(e) and e - epoch < LONGEST and e + 1 in starts:
                hours += -line[e] / 100 * (starts[e + 1] - starts[e]) / 3600
                e += 1
            if hours >= DARK_H and all(good(e + k) for k in range(3)):
                yield Event(vote, epoch, "dark/" + ("2h" if hours < 2 else "6h" if hours < 6 else "24h" if hours < 24 else "longer"), "")


# ----- what followed -----

TITLES = {
    "move/SA": "Moved to South America", "move/AS": "Moved to Asia", "move/NA": "Moved to North America", "move/EU": "Moved to Europe",
    "move/AF": "Moved to Africa", "move/OC": "Moved to Oceania", "move/same": "Moved within the continent",
    "commission/zero": "Lowered the commission to 0%", "commission/lower": "Lowered the commission, not to 0%", "commission/up5": "Raised the commission, to 5% at most",
    "commission/up10": "Raised the commission to more than 5%, 10% at most", "commission/above": "Raised the commission above 10%",
    "mev/zero": "Lowered the commission on MEV to 0%", "mev/lower": "Lowered the commission on MEV, not to 0%", "mev/up5": "Raised the commission on MEV, to 5% at most",
    "mev/up10": "Raised the commission on MEV to more than 5%, 10% at most", "mev/above": "Raised the commission on MEV above 10%",
    "dark/2h": "Did not vote for half an hour to 2 hours", "dark/6h": "Did not vote for 2 to 6 hours", "dark/24h": "Did not vote for 6 to 24 hours", "dark/longer": "Did not vote for more than 24 hours",
}


def certain(cases, rnd):
    """(low, high) of the average rank. cases: [(rank, what was the same at the same time)]"""
    groups = defaultdict(list)
    for rank, same in cases:
        groups[same].append(rank)
    groups, means = list(groups.values()), []
    for _ in range(DRAWS):
        drawn = [x for g in rnd.choices(groups, k=len(groups)) for x in g]
        means.append(sum(drawn) / len(drawn))
    means.sort()
    return means[int(0.025 * DRAWS)], means[int(0.975 * DRAWS)]


def followed(stakes, events, busy, days):
    """One line, None with fewer than FEW cases. busy: {vote: [epochs of all events of the kind]}"""
    own, middle, ranks, gone = [], [], [], []
    for event in events:
        vote, epoch = event.vote, event.epoch
        line = stakes.of.get(vote, {})
        end = stakes.later(epoch, days) if epoch in stakes.start else None
        if not end or end < epoch + HOLD or line.get(epoch - 1, 0) < LEAST or epoch + HOLD not in line:
            continue
        others = sorted(stakes.grown(v, epoch, end) for v in stakes.peers(vote, epoch, busy))
        if len(others) < PEERS:
            continue
        x = stakes.grown(vote, epoch, end)
        own.append(x)
        middle.append(statistics.median(others))
        ranks.append(((bisect_left(others, x) + bisect_right(others, x)) / 2 / len(others), (epoch // WEEK, event.way or vote)))
        gone.append(bisect_right(others, 0) / len(others))
    if len(own) < FEW:
        return None
    low, high = certain(ranks, random.Random(1))
    whole, share = lambda x: round(100 * x) + 0, lambda test: round(100 * sum(map(test, own)) / len(own))
    return {"cases": len(own), "own_pct": whole(statistics.median(own) - 1), "peers_pct": whole(statistics.median(middle) - 1),
            "better_than_pct": whole(sum(r for r, _ in ranks) / len(ranks)), "low": whole(low), "high": whole(high),
            "closed_pct": share(lambda x: x == 0), "peers_closed_pct": whole(sum(gone) / len(gone)), "more_stake_pct": share(lambda x: x > 1)}


def build(docs, axis, stays, alpenglow):
    """The document"""
    stakes = Stakes(docs, axis)
    kinds = {"move": list(moves(stays)), "commission": list(commissions(docs, "commission_pct", "commission")),
             "mev": list(commissions(docs, "mev_commission_pct", "mev")), "dark": list(outages(docs, axis, stakes.start, alpenglow))}
    rows = []
    for kind, events in kinds.items():
        busy = defaultdict(list)
        for e in events:
            busy[e.vote].append(e.epoch)
        for key, title in TITLES.items():
            mine = [e for e in events if e.group == key]
            after = {f"{d}d": followed(stakes, mine, busy, d) for d in DAYS} if len(mine) >= FEW else {}
            if any(after.values()):
                rows.append({"key": key, "title": title, "validators": len({e.vote for e in mine}), "after": after})
    day = lambda epoch: after_move.times(axis)[1][epoch]
    return {"meta": {"cluster": "mainnet-beta", "source": "ValidatorHistory of Jito, places by SONDA", "from": day(stakes.epochs[0]), "to": day(stakes.epochs[-1]),
                     "from_epoch": stakes.epochs[0], "to_epoch": stakes.epochs[-1], "least_stake_sol": LEAST, "peers_within": BAND, "days": list(DAYS)}, "rows": rows}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--histories", required=True, help="the accounts, from past_from_chain.py")
    ap.add_argument("--moves", required=True, help="moves.json of mainnet")
    ap.add_argument("--out", default=str(STORE))
    args = ap.parse_args()
    import steward_rules
    import validator_series
    kept, now, alpenglow = pickle.loads(Path(args.histories).read_bytes()), json.loads(Path(args.moves).read_text()), steward_rules.ALPENGLOW_MIGRATION_EPOCH
    docs, axis = validator_series.build(kept["accounts"], kept["cluster"], alpenglow, now["epochs"][-1] + 1)
    doc = build(docs, axis, after_move.chains(json.loads(gzip.decompress(after_move.STAYS.read_bytes())), now), alpenglow)
    Path(args.out).write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode(), 9, mtime=0))
    for row in doc["rows"]:
        print(f"{row['title']:56s}", " | ".join(f"{k}: {a['cases']} {a['own_pct']:+d}% against {a['peers_pct']:+d}%, better than {a['better_than_pct']} ({a['low']}-{a['high']})" for k, a in row["after"].items() if a))


if __name__ == "__main__":
    main()
