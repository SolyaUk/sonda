#!/usr/bin/env python3
"""
after_move.py - what a validator earns after it has moved (v1.0, 2026-12-25)

What does it cost to leave Frankfurt? Every move is an experiment: the same validator, another place. For each move on
mainnet since May 2024 this compares what the validator earned by voting (performance_pct of validator_series.py: 100 =
everything that could be earned) in the ten epochs before and in the ten after. Both are taken as the distance to the
middle validator of the same epoch, so a bad week of the whole network does not count as the fault of a place.

Validators that stayed are measured in the same way, in all their windows of the same length that do not overlap. What
happens to them without a move is the measure for the rest: chance, new software, a full disk.

  change    the median of the ten epochs after, minus the median of the ten before, in points of 100
  minutes   what the move itself cost: the rewards that are missing in the epoch in which the new address was seen first
            and in the one before, as time without votes. For those who stayed: two epochs in the middle

Validators that were more than half a point below the middle before are counted apart, as "had_a_problem": whoever has one
often moves because of it and is better off after any change, which says nothing about the place.

Left out: windows with fewer than six known epochs, windows across the start of Alpenglow (epoch 1064, votes are paid in
another way since then), and visits to a spare server, which are too short for a window.

Used by validator_series.py once an epoch. Results:
  epochs/mainnet-beta/after_move.json         the summary: all moves, those who stayed, by the way they went and by place
  epochs/mainnet-beta/after_move_cases.json   every single move, the same three numbers are in the file of the validator

The chain forgets one epoch a day, and nobody lists a validator that is closed, so the moves of the past were compared once,
with nearly everybody, closed or not, and are kept in past/after_move.json.gz. To make that file again, with the files of
past_from_chain.py and epochs.py:
  after_move.py --histories histories.pkl --moves moves.json
"""

import argparse
import gzip
import json
import logging
import os
import pickle
import statistics
import sys
from collections import Counter, defaultdict, namedtuple
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "analyzer"))
from solana_analyzer import continent_from_code                           # noqa: E402

logger = logging.getLogger("pools_fetch")

STORE, STAYS = HERE / "past" / "after_move.json.gz", HERE / "past" / "stays.json.gz"
WINDOW, LEAST, GAP = 10, 6, 3        # epochs to compare, how many of them must be known, how long the address may be unknown
PROBLEM, MUCH = -0.5, 0.5            # points: lower than the first before the move, and from which on a change is worth a word
TIMELY = 703                         # from this epoch until Alpenglow a late vote was worth less than an early one
STEP = 0.005                         # points; those who stayed are kept as counts of such steps
LINE = 20                            # with fewer moves there is no line in a table
BINS = (-1, -0.5, -0.2, -0.1, -0.05, -0.02, 0.02, 0.05, 0.1, 0.2, 0.5, 1)
FIELDS = "vote epoch old new before after minutes"
Case = namedtuple("Case", FIELDS)    # old and new: (provider, country code, city)


# ----- 1. the cases -----

def levels(docs, axis, alpenglow):
    """{vote: {epoch: distance to the middle validator, in points}} from the documents of validator_series.build()"""
    middle = {axis["from_epoch"] + i: x for i, x in enumerate(axis["median_performance_pct"])}
    known = lambda d: enumerate(zip(d["performance_pct"], d["stake_sol"]), d["from_epoch"])
    return {vote: {e: x - middle[e] for e, (x, stake) in known(d) if x is not None and stake and middle.get(e) is not None and abs(e - alpenglow) > 1}
            for vote, d in docs.items()}


def chains(*documents):
    """{vote: [[first epoch, last epoch, place], ...]} from the years before (past/stays.json.gz) and from moves.json"""
    out = defaultdict(list)
    for doc in documents:
        places = [(p["provider"], p["country_code"], p["city"]) for p in doc["places"]]
        for vote, stays in doc["stays"].items():
            for first, last, k in stays:
                last = doc["epochs"][-1] if last is None else last
                if out[vote] and out[vote][-1][2] == places[k]:
                    out[vote][-1][1] = last
                else:
                    out[vote].append([first, last, places[k]])
    return dict(out)


def measure(level, seconds, before, between, after):
    """(median before, median after, minutes without votes in between), None when too little is known"""
    old, new = ([level[e] for e in epochs if e in level] for epochs in (before, after))
    if len(old) < LEAST or len(new) < LEAST:
        return None
    usual, known = statistics.median(old), [e for e in between if e in level and seconds.get(e)]
    minutes = max(0, sum((usual - level[e]) / 100 * seconds[e] / 60 for e in known)) if known else None
    return usual, statistics.median(new), minutes


def cases(level, stays, seconds, alpenglow, since=0):
    """(moves, windows of those who stayed), two lists of Case. The epoch is the first one at the new place; for those who
    stayed one in the middle, and both places are the same."""
    both_rules = lambda first, last: first < alpenglow + 2 and last > alpenglow - 2
    moved, stayed, span = [], [], 2 * WINDOW + 2
    for vote, chain in stays.items():
        own = level.get(vote)
        if not own:
            continue
        for (first, last, old), (epoch, end, new) in zip(chain, chain[1:]):
            before, after = range(max(first + 1, last - WINDOW), last), range(epoch + 1, min(end, epoch + WINDOW) + 1)
            if epoch >= since and epoch - last <= GAP and before and after and not both_rules(before[0], after[-1]):
                found = measure(own, seconds, before, range(last, epoch + 1), after)
                if found:
                    moved.append(Case(vote, epoch, old, new, *found))
        for first, last, place in chain:
            for start in range(first + 1, last - span + 2, span):
                epoch = start + WINDOW + 1
                if epoch >= since and not both_rules(start, start + span - 1):
                    found = measure(own, seconds, range(start, epoch - 1), (epoch - 1, epoch), range(epoch + 1, start + span))
                    if found:
                        stayed.append(Case(vote, epoch, place, place, *found))
    moved.sort(key=lambda c: (c.epoch, c.vote))
    return moved, stayed


# ----- 2. those who stayed are too many to keep one by one -----

def rules_of(epoch, alpenglow):
    """How votes were paid in both windows; "between" when that changed on the way"""
    if epoch >= alpenglow:
        return "alpenglow"
    return "one credit a vote" if epoch + WINDOW < TIMELY else "timely votes" if epoch - WINDOW > TIMELY else "between"


def in_steps(c):
    return round((c.after - c.before) / STEP)


def rough(minutes):
    return round(minutes, 1) if minutes < 100 else round(minutes)


def counted(stayed, alpenglow):
    """{"change": {rules: {"fine" or "problem": {steps: how many}}}, "minutes": {minutes: how many}}"""
    change, minutes = defaultdict(lambda: defaultdict(Counter)), Counter()
    for c in stayed:
        change[rules_of(c.epoch, alpenglow)]["fine" if c.before >= PROBLEM else "problem"][in_steps(c)] += 1
        if c.minutes is not None and c.before >= PROBLEM:
            minutes[rough(c.minutes)] += 1
    return {"change": change, "minutes": minutes}


def together(*tables):
    """Several results of counted() in one, also from a file, where the numbers have become texts"""
    change, minutes = defaultdict(lambda: defaultdict(Counter)), Counter()
    for t in tables:
        for rules, kinds in t["change"].items():
            for kind, counts in kinds.items():
                change[rules][kind].update({int(k): n for k, n in counts.items()})
        minutes.update({float(k): n for k, n in t["minutes"].items()})
    return {"change": change, "minutes": minutes}


# ----- 3. the summary -----

def quantiles(counts, shares):
    """For every share the value that so much of a Counter {value: how many} does not exceed"""
    total, seen, out, left = sum(counts.values()), 0, [], list(shares)
    for value in sorted(counts):
        seen += counts[value]
        while left and seen >= left[0] * total:
            out.append(value)
            left.pop(0)
    return out


def share(counts, test):
    return round(100 * sum(n for x, n in counts.items() if test(x)) / sum(counts.values()), 1)


def changes(counts, least=1):
    """One line of the summary from a Counter of steps, None when there are too few cases"""
    if sum(counts.values()) < least:
        return None
    p10, p25, middle, p75, p90 = (round(x * STEP, 3) + 0.0 for x in quantiles(counts, (0.1, 0.25, 0.5, 0.75, 0.9)))
    return {"cases": sum(counts.values()), "median": middle, "p10": p10, "p25": p25, "p75": p75, "p90": p90,
            "much_worse_pct": share(counts, lambda x: x * STEP < -MUCH), "much_better_pct": share(counts, lambda x: x * STEP > MUCH)}


def shape(counts):
    """How many percent of the changes lie in every bin; the first bin is all below BINS[0], the last one all from BINS[-1] on"""
    place = lambda x: sum(round(x * STEP, 6) >= edge for edge in BINS)
    return [share(counts, lambda x: place(x) == k) for k in range(len(BINS) + 1)] if counts else None


def cost(counts):
    """What a move took, in minutes without votes"""
    if not counts:
        return None
    middle, p75, p90 = quantiles(counts, (0.5, 0.75, 0.9))
    return {"cases": sum(counts.values()), "median": middle, "p75": p75, "p90": p90, "under_1_pct": share(counts, lambda x: x < 1),
            "under_5_pct": share(counts, lambda x: x < 5), "over_60_pct": share(counts, lambda x: x > 60)}


def summary(moved, stayed, dates, alpenglow):
    """moved: all moves, stayed: counted() of those who stayed, dates: {epoch: "2026-12-25"}"""
    steps, minutes = lambda cs: Counter(map(in_steps, cs)), lambda cs: Counter(rough(c.minutes) for c in cs if c.minutes is not None)
    calm = lambda kind: sum((kinds[kind] for kinds in stayed["change"].values()), Counter())
    fine, problem = [c for c in moved if c.before >= PROBLEM], [c for c in moved if c.before < PROBLEM]
    land = lambda place: continent_from_code(place[1]) or "??"
    way = lambda c: (land(c.old) == "EU", land(c.new) == "EU")
    inside, left, came = ([c for c in fine if way(c) == w] for w in ((True, True), (True, False), (False, True)))

    def table(key, names):
        groups = defaultdict(list)
        for c in fine:
            if key(c):
                groups[key(c)].append(c)
        order = sorted(groups, key=lambda k: (-len(groups[k]), k))
        return [{**dict(zip(names, k)), **changes(steps(groups[k]))} for k in order if len(groups[k]) >= LINE]

    periods = []
    for rules, first, last in (("one credit a vote", None, TIMELY - 1), ("timely votes", TIMELY, alpenglow - 1), ("alpenglow", alpenglow, None)):
        now = lambda cs: steps(c for c in cs if rules_of(c.epoch, alpenglow) == rules)
        periods.append({"rules": rules, "from_epoch": first, "to_epoch": last, "moved": changes(now(fine)), "left_europe": changes(now(left), LINE),
                        "stayed": changes(stayed["change"][rules]["fine"])})
    years = defaultdict(list)
    for c in fine:
        years[dates.get(c.epoch, "")[:4]].append(c)
    return {
        "moved": changes(steps(fine)), "stayed": changes(calm("fine")),
        "left_europe": changes(steps(left)), "came_to_europe": changes(steps(came)), "inside_europe": changes(steps(inside)),
        "had_a_problem": {"moved": changes(steps(problem)), "stayed": changes(calm("problem"))},
        "bins": list(BINS), "shape": {"moved": shape(steps(fine)), "left_europe": shape(steps(left)), "stayed": shape(calm("fine"))},
        "by_way": table(lambda c: (land(c.old), land(c.new)), ("from", "to")),
        "to_continent": table(lambda c: (land(c.new),) if land(c.old) != land(c.new) else None, ("continent",)),
        "to_country": table(lambda c: (c.new[1],), ("country_code",)),
        "to_city": table(lambda c: (c.new[2], c.new[1]), ("city", "country_code")),
        "by_rules": periods,
        "minutes": {"moved": cost(minutes(fine)), "stayed": cost(stayed["minutes"]),
                    "by_year": [{"year": int(y), **cost(minutes(cs))} for y, cs in sorted(years.items()) if y and minutes(cs)]},
    }


# ----- 4. the files -----

def packed(moved):
    """{"places", "fields", "rows"}: the moves with numbers for the places"""
    places = {p: k for k, p in enumerate(sorted({p for c in moved for p in (c.old, c.new)}))}
    return {"places": [dict(zip(("provider", "country_code", "city"), p)) for p in places], "fields": FIELDS.split(),
            "rows": [[c.vote, c.epoch, places[c.old], places[c.new], round(c.before, 3) + 0.0, round(c.after, 3) + 0.0,
                      None if c.minutes is None else rough(c.minutes)] for c in moved]}


def unpacked(doc):
    places = [(p["provider"], p["country_code"], p["city"]) for p in doc["places"]]
    return [Case(vote, epoch, places[old], places[new], *rest) for vote, epoch, old, new, *rest in doc["rows"]]


def times(axis):
    """({epoch: seconds that it lasted}, {epoch: day on which it began})"""
    starts = {axis["from_epoch"] + i: t for i, t in enumerate(axis["starts"]) if t}
    return {e: starts[e + 1] - t for e, t in starts.items() if e + 1 in starts}, {e: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d") for e, t in starts.items()}


def build(docs, axis, moves, alpenglow, store=None):
    """(summary, all moves). docs, axis: from validator_series.build(), moves: moves.json, store: the comparisons of the past"""
    store = store or json.loads(gzip.decompress(STORE.read_bytes()))
    seconds, dates = times(axis)
    before = json.loads(gzip.decompress(STAYS.read_bytes()))
    moved, stayed = cases(levels(docs, axis, alpenglow), chains(before, moves), seconds, alpenglow, since=store["to_epoch"] + 1)
    moved = unpacked(store) + moved
    meta = {"cluster": "mainnet-beta", "source": "ValidatorHistory of Jito, places by SONDA", "from_epoch": axis["from_epoch"], "to_epoch": axis["to_epoch"],
            "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "window_epochs": WINDOW, "problem_below": PROBLEM, "much": MUCH, "alpenglow_from_epoch": alpenglow}
    return {"meta": meta, **summary(moved, together(store["stayed"], counted(stayed, alpenglow)), dates, alpenglow)}, {"meta": meta, **packed(moved)}


def publish(docs, axis, alpenglow, config):
    """Uploads both documents and returns {vote: [[epoch, before, after, minutes], ...]} for the files of the validators"""
    import r2_upload
    folder = Path(config["paths"]["data_dir"]) / "epochs" / "mainnet-beta"
    doc, every = build(docs, axis, json.loads((folder / "moves.json").read_text()), alpenglow)
    s3, out = r2_upload.make_s3_client(config), defaultdict(list)
    for name, d in (("after_move", doc), ("after_move_cases", every)):
        path = folder / f"{name}.json"
        part = path.with_suffix(f".{os.getpid()}.part")
        part.write_text(json.dumps(d, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
        part.replace(path)
        if not r2_upload.upload_file(s3, config["r2"]["bucket"], path, f"epochs/mainnet-beta/{name}.json"):
            logger.warning(f"{name}.json was not uploaded")
    for vote, epoch, _, _, *rest in every["rows"]:
        out[vote].append([epoch, *rest])
    logger.info(f"after a move: {len(every['rows'])} moves, middle change {doc['moved']['median']} points, {doc['stayed']['median']} for those who stayed")
    return dict(out)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--histories", required=True, help="the accounts, from past_from_chain.py")
    ap.add_argument("--moves", required=True, help="moves.json of mainnet")
    ap.add_argument("--out", default=str(STORE))
    args = ap.parse_args()
    import steward_rules
    import validator_series
    kept, moves, alpenglow = pickle.loads(Path(args.histories).read_bytes()), json.loads(Path(args.moves).read_text()), steward_rules.ALPENGLOW_MIGRATION_EPOCH
    docs, axis = validator_series.build(kept["accounts"], kept["cluster"], alpenglow, moves["epochs"][-1] + 1)
    last = axis["to_epoch"] - WINDOW                                     # later moves do not have all of their epochs yet
    moved, stayed = cases(levels(docs, axis, alpenglow), chains(json.loads(gzip.decompress(STAYS.read_bytes())), moves), times(axis)[0], alpenglow)
    moved, stayed = [c for c in moved if c.epoch <= last], [c for c in stayed if c.epoch <= last]
    doc = {"to_epoch": last, **packed(moved), "stayed": counted(stayed, alpenglow)}
    Path(args.out).write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode(), 9, mtime=0))
    print(f"{len(moved)} moves and {len(stayed)} windows without one, epochs {axis['from_epoch']} to {last}: {args.out}")


if __name__ == "__main__":
    main()
