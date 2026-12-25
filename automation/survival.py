#!/usr/bin/env python3
"""
survival.py - which validators are still there some months later (v1.1, 2026-12-25)

In May 2024 mainnet had 1727 validators, in December 2026 it has 650. Who has stopped, and does it depend on the stake or on
the place? For the first epoch of every month this takes everybody who voted in it with at least 1000 SOL and looks who still
votes 90, 180 and 365 days later. epochs.py writes the result, epochs/mainnet-beta/survival.json:

  months     how many validators there were of every size, and how many of them were still there after 90, 180, 365 days
  latest     the last month for which that is known, one for each length; low and high: 95% certainty
  places     were those who stood somewhere more often still there than validators of the same size, on the same day, that
             stood elsewhere? In points of a hundred: +7 means that of a hundred like them seven more were still there. The
             sample are the validators, however many months each of them was in it. When low and high are on one side of zero
             the difference is real, otherwise it can be chance. It says what followed, not why: who goes where few others are
             may be more serious from the beginning, and some stake pools prefer such places
  places_by_year   the same for those who voted in a month of 2024 (from May on) or 2025, after 180 and 365 days: does it hold?

Still there: it voted in one of the epochs around that day, from one before to two after, so a bad day is no end. Stake that
stays with somebody who has stopped does not count.

Until April 2026 the months come from the chain (past/survival.json.gz, made once by hand, see main), with those whose vote
account is closed by now. A few of these are not found, at most ten in an epoch, all in 2025; they are counted, but not in the
comparison of the places: the program that kept the history wrote down the rank of everybody by stake, the ranks that nobody
has are theirs, and they had about as much stake as their neighbours in this list. From epoch 961 on the months come from our
own snapshots, in which nobody is missing.

  survival.py --histories histories.pkl       the file of past_from_chain.py with the accounts
"""

import argparse
import bisect
import gzip
import json
import math
import pickle
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent

DAYS = (90, 180, 365)
SIZES = (1_000, 10_000, 30_000, 60_000, 100_000, 300_000)                # SOL; who has less than the first is a test or a leftover
ALIKE = (1_000, 5_000, 10_000, 20_000, 30_000, 45_000, 60_000, 80_000, 100_000, 150_000, 200_000, 300_000, 500_000)     # to compare places
BEFORE, AFTER = 1, 2                                                     # epochs around the last day in which a vote counts
LEAST = 10                                                               # validators; a place with fewer is not on the list


def size(sol, steps=SIZES):
    """The number of the step, None below the first one."""
    k = bisect.bisect_right(steps, sol) - 1
    return k if k >= 0 else None


def day(text):
    return date(*map(int, text[:10].split("-"))).toordinal()


def months(dates):
    """The first epoch of every month. dates: {epoch: "2024-05-09..."}"""
    first = {}
    for epoch in sorted(dates):
        first.setdefault(dates[epoch][:7], epoch)
    return sorted(first.values())


def end_of(dates, start, days):
    """The first epoch that began so many days later, None when that is still to come."""
    return next((e for e in sorted(dates) if e > start and day(dates[e]) >= day(dates[start]) + days), None)


def still(voted, end):
    """Everybody who voted around this epoch. voted: {epoch: {vote: SOL}}"""
    return set().union(*(voted.get(e, ()) for e in range(end - BEFORE, end + AFTER + 1)))


def counted(stakes):
    n = Counter(size(sol) for sol in stakes)
    return [n[k] for k in range(len(SIZES))]


def share(alive, all_):
    """(percent, low, high): Wilson, which also works for 9 of 9"""
    z, p = 1.96, alive / all_
    middle, half = p + z * z / (2 * all_), z * math.sqrt(p * (1 - p) / all_ + z * z / (4 * all_ * all_))
    return [round(100 * x / (1 + z * z / all_), 1) if i else round(100 * x, 1) for i, x in enumerate((p, middle - half, middle + half))]


# ----- does the place make a difference -----

def difference(cases, name):
    """[points, low, high] or None. cases: [(vote, alike, name of the place, still there)]; alike: what must be the same on both sides"""
    cells = defaultdict(lambda: [0, 0, 0, 0])
    for _, alike, place, alive in cases:
        c = cells[alike]
        k = 0 if place == name else 2
        c[k] += 1
        c[k + 1] += alive
    cells = {alike: (*c, c[0] * c[2] / (c[0] + c[2])) for alike, c in cells.items() if c[0] and c[2]}
    weight = sum(c[4] for c in cells.values())
    if not weight:
        return None
    points = sum((c[1] / c[0] - c[3] / c[2]) * c[4] for c in cells.values()) / weight
    here, there, rate = defaultdict(float), defaultdict(float), 0.0
    for vote, alike, place, alive in cases:
        if alike in cells:
            c = cells[alike]
            if place == name:
                here[vote] += c[4] / c[0] * (alive - c[1] / c[0])
                rate += c[4] / c[0] * alive
            else:
                there[vote] += c[4] / c[2] * (alive - c[3] / c[2])
    if len(here) < LEAST:
        return None
    # when nobody or nearly nobody of a small group has gone, the spread that we see is too small to be true: two of each more
    p = (rate / weight * len(here) + 2) / (len(here) + 4)
    own = max(sum(x * x for x in here.values()) / weight ** 2, p * (1 - p) / (len(here) + 4))
    error = 1.96 * math.sqrt(own + sum(x * x for x in there.values()) / weight ** 2)
    return [round(100 * x, 1) for x in (points, points - error, points + error)]


def places(voted, starts, days, dates, place_of, continent):
    """{"starts", "validators", "continents", "countries", "cities"} or None. place_of(vote, epoch) -> (provider, country code, city) or None"""
    cases, used = [], []
    for start in starts:
        end = end_of(dates, start, days)
        if end is None or start not in voted:
            continue
        used.append(start)
        there = still(voted, end)
        for vote, sol in voted[start].items():
            home, k = place_of(vote, start), size(sol, ALIKE)
            if home and home[1] and k is not None:
                cases.append((vote, (start, k), home, vote in there))
    if not cases:
        return None
    out = {"starts": used, "dates": [dates[e][:10] for e in used], "validators": len({c[0] for c in cases})}
    keys = {"continents": lambda h: {"continent": continent(h[1])}, "countries": lambda h: {"country_code": h[1]}, "cities": lambda h: {"country_code": h[1], "city": h[2]}}
    for part, key in keys.items():
        named = [(vote, alike, tuple(key(home).items()), alive) for vote, alike, home, alive in cases]
        rows = []
        for name in dict.fromkeys(c[2] for c in named):
            inside = [c for c in named if c[2] == name]
            found = difference(named, name) if None not in dict(name).values() else None
            if found:
                rows.append({**dict(name), "validators": len({c[0] for c in inside}), "pct": round(100 * sum(c[3] for c in inside) / len(inside), 1),
                             "difference": found[0], "low": found[1], "high": found[2]})
        out[part] = sorted(rows, key=lambda r: -r["validators"])
    return out


# ----- the document -----

def build(voted, dates, place_of, continent, store=None, stake_then=None):
    """voted: {epoch: {vote: SOL}} of our own snapshots, dates: {epoch: date} of all epochs, store: past/survival.json.gz,
    stake_then(vote, epoch) -> SOL that somebody had who voted in an epoch before our own ones, for the months whose year is not over"""
    own, store = min(voted), store or {"epochs": [], "validators": [], "still_there": {}}
    starts = [e for e in months(dates) if e in store["epochs"] or e in voted]
    line, there = [], {str(d): [] for d in DAYS}
    for start in starts:
        k = store["epochs"].index(start) if start in store["epochs"] and start < own else None
        line.append(store["validators"][k] if k is not None else counted(voted.get(start, {}).values()))
        for days in DAYS:
            known, end = store["still_there"][str(days)][k] if k is not None else None, end_of(dates, start, days)
            if known is None and end is not None and any(e in voted for e in range(end - BEFORE, end + AFTER + 1)):
                alive = still(voted, end)
                known = counted(voted[start][v] for v in alive if v in voted[start]) if k is None else counted(x for x in (stake_then(v, start) for v in alive) if x) if stake_then else None
            there[str(days)].append(known)
    latest = {}
    for days in map(str, DAYS):
        k = next((i for i in range(len(starts) - 1, -1, -1) if there[days][i]), None)
        if k is not None:
            n, alive, end = line[k], there[days][k], end_of(dates, starts[k], int(days))
            latest[days] = {"from": dates[starts[k]][:10], "to": dates[end][:10] if end else None, **dict(zip(("validators", "still_there", "pct", "low", "high"), (sum(n), sum(alive), *share(sum(alive), sum(n))))),
                            "by_size": [{"from_sol": a, "to_sol": b, **(dict(zip(("validators", "still_there", "pct", "low", "high"), (n[i], alive[i], *share(alive[i], n[i])))) if n[i] else {"validators": 0})}
                                        for i, (a, b) in enumerate(zip(SIZES, (*SIZES[1:], None)))]}
    mine = [e for e in starts if e >= own]
    return {"days": list(DAYS), "sizes": list(SIZES), "own_from_epoch": own, "months": {"epochs": starts, "dates": [dates[e][:10] for e in starts], "validators": line, "still_there": there},
            "latest": latest, "places": {str(d): x for d in DAYS if (x := places(voted, mine, d, dates, place_of, continent))}, "places_by_year": store.get("places_by_year", {})}


def from_docs(docs):
    """stake_then() from the documents of validator_series.py, {vote: {"from_epoch", "stake_sol", "performance_pct"}}"""
    def then(vote, epoch):
        d = docs.get(vote)
        i = epoch - d["from_epoch"] if d else -1
        return d["stake_sol"][i] if d and 0 <= i < len(d["stake_sol"]) and d["performance_pct"][i] is not None else None
    return then


def main():
    """past/survival.json.gz from the accounts of past_from_chain.py: the months before our own first snapshot"""
    ap = argparse.ArgumentParser(description=main.__doc__)
    ap.add_argument("--histories", required=True, help="histories.pkl of past_from_chain.py")
    ap.add_argument("--out", type=Path, default=HERE / "past" / "survival.json.gz")
    args = ap.parse_args()
    sys.path.insert(0, str(HERE))
    sys.path.insert(0, str(HERE.parent / "analyzer"))
    import past_from_chain
    import validator_series
    from solana_analyzer import continent_from_code
    with open(args.histories, "rb") as f:
        kept = pickle.load(f)
    begin = validator_series.epoch_starts(kept["cluster"])
    dates = {e: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d") for e, t in begin.items()}
    table, last = {vote: past_from_chain.entries(raw) for vote, raw in kept["accounts"].items()}, max(begin) - 1            # the last epoch was running
    own = json.loads(gzip.decompress((HERE / "past" / "trends.json.gz").read_bytes()))["meta"]["own_from_epoch"]
    starts = [e for e in months(dates) if e < own]
    voted = defaultdict(dict)
    for vote, rows in table.items():
        for epoch, x in rows.items():
            if x.stake and x.credits and epoch <= last:
                voted[epoch][vote] = x.stake / 1e9
    closed = {e: [x / 1e9 for x in past_from_chain.unnamed(rows[e] for rows in table.values() if e in rows and rows[e].stake)] for e in starts}
    doc = {"epochs": starts, "to_epoch": last, "validators": [counted([*voted[e].values(), *closed[e]]) for e in starts], "still_there": {}}
    for days in DAYS:
        ends = [end_of(dates, e, days) for e in starts]
        doc["still_there"][str(days)] = [counted(voted[e][v] for v in still(voted, end) if v in voted[e]) if end and end + AFTER <= last else None for e, end in zip(starts, ends)]
    stood = json.loads(gzip.decompress((HERE / "past" / "stays.json.gz").read_bytes()))
    homes = [(p["provider"], p["country_code"], p["city"]) for p in stood["places"]]
    place_of = lambda vote, epoch: next((homes[k] for a, b, k in stood["stays"].get(vote, ()) if a <= epoch and (b is None or epoch <= b)), None)
    doc["places_by_year"] = {year: {str(days): places(voted, [e for e in starts if dates[e][:4] == year and (end := end_of(dates, e, days)) and end + AFTER <= last],
                                                     days, dates, place_of, continent_from_code) for days in DAYS[1:]} for year in ("2024", "2025")}
    args.out.write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 9, mtime=0))
    print(f"{len(starts)} months, {sum(doc['validators'][0])} validators in {dates[starts[0]]}, {sum(doc['validators'][-1])} in {dates[starts[-1]]}")


if __name__ == "__main__":
    main()
