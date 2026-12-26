"""
update_cost.py - what an update of its software costs a validator (v1.0, 2026-12-26)

A validator that is started again with a new release does not vote before it has read its ledger and caught up. Whoever has
a second server lets it do that there, and moves the identity over when it is ready. A second server costs as much as the
first one. What it is worth is easy to ask and hard to answer, because nobody writes down how others update.

SONDA has it in its database: every minute the release that a validator runs, its address, and whether it votes.

  an update               it runs a release that it has not run before
  over a spare server     its address changed within half an hour of that
  minutes offline         within an hour before and after; nobody sees less than a minute, because we look once a minute and a
                          validator counts as offline when its last vote is 128 slots old, half a minute today

Mainnet from 25 May to 24 December 2026, the validators that vote today: 9,247 updates, for each of them one in two weeks.

  Four of five went over a spare server, and 96 of 100 of these were not seen offline at all.
  A restart in place took 4.4 minutes in the middle, one in ten longer than 21 minutes. In June it was 6.6, in December 3.2.
  Of 593 validators with four updates or more 353 always go over a spare server, 95 never do.

In votes that is little: 4.4 minutes in two weeks are 0.02% of them. So nobody earns the price of a spare server with updates.

What it is for shows when no update is near. Those who always update over a spare server were offline for more than an hour 0.5
times a year, those who never do 2.4 times. In a common year that is little for both, 11 minutes and two and a half hours in the
middle. But one in ten was offline for more than 7 hours a year with a spare server, and for more than 120 without. Part of it is
care: above 400,000 SOL there is hardly a difference.

epochs.py writes epochs/mainnet-beta/updates.json once an epoch.
"""

import json
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone

NEAR_S = 1800                      # the address changed so close to the update: over a spare server
AROUND_S = 3600                    # offline because of the update: from so long before to so long after it
BACK_S = 3600                      # there and back again within this time: two servers that take turns, not an update
ENOUGH = 4                         # updates of a validator, to say how it always does it
KEPT = 4                           # the last updates of every validator
OF_A_MONTH = 30                    # restarts in place, otherwise the number in the middle says nothing
LONG_MIN = 60                      # an outage that lasts longer than this is counted
SHORT_MIN = 3                      # what is shorter than this can be a switch or a slow fork, and is not an outage
YEAR_S = 365.25 * 86400


def known(version):
    return bool(version) and version[0].isdigit()


def updates(changes, moved):
    """[(time, identity, before, after, minutes offline, over a spare server)] by time. changes: [(time, identity, "version" or
    "delinquent", before, after)] by time, moved: {identity: [time of a new address, ...]}"""
    runs, steps, off, dark = {}, defaultdict(list), {}, defaultdict(list)
    for ts, who, what, old, new in changes:
        if what == "delinquent":
            if new:
                off.setdefault(who, ts)
            elif who in off:
                dark[who].append((off.pop(who), ts))
        else:
            if known(old):
                runs.setdefault(who, old)
            if known(new):                                            # a node that is not in gossip has no version for a while
                if who in runs and runs[who] != new:
                    steps[who].append((ts, runs[who], new))
                runs[who] = new
    for who, ts in off.items():
        dark[who].append((ts, float("inf")))
    out = []
    for who, rows in steps.items():
        had = set()
        for i, (ts, before, after) in enumerate(rows):
            had.add(before)
            back = (i + 1 < len(rows) and rows[i + 1][0] - ts < BACK_S and rows[i + 1][2] == before) or (i and ts - rows[i - 1][0] < BACK_S and rows[i - 1][1] == after)
            if after not in had and not back:
                minutes = sum(min(b, ts + AROUND_S) - max(a, ts - AROUND_S) for a, b in dark[who] if b > ts - AROUND_S and a < ts + AROUND_S) / 60
                out.append((ts, who, before, after, round(minutes, 1), any(abs(x - ts) <= NEAR_S for x in moved.get(who, ()))))
            had.add(after)
    return sorted(out)


def figures(rows):
    """{updates, unseen_pct, minutes, tenth_longest_min} of some updates; minutes: in the middle of those that were seen offline"""
    seen = sorted(r[4] for r in rows if r[4])
    return {"updates": len(rows), "unseen_pct": round(100 * (1 - len(seen) / len(rows)), 1) if rows else None,
            "minutes": round(statistics.median(seen), 1) if seen else None, "tenth_longest_min": seen[int(0.9 * len(seen))] if seen else None}


def ways(rows):
    spare = [r for r in rows if r[5]]
    return {"updates": len(rows), "spare_pct": round(100 * len(spare) / len(rows), 1) if rows else None, "over_a_spare": figures(spare), "in_place": figures([r for r in rows if not r[5]])}


def habit(rows):
    """How a validator updates, or None with too few updates to say so"""
    way = [r[5] for r in rows]
    return None if len(way) < ENOUGH else "always" if all(way) else "sometimes" if any(way) else "never"


def failures(mine, watched):
    """How often they were offline when no update was near, by habit. mine: {identity: its rows of updates()}, watched: {identity: (seconds
    in which we have watched it, [(from, to, seconds offline), ...])}"""
    groups = defaultdict(list)
    for who, rows in mine.items():
        seconds, spans = watched.get(who) or (0, ())
        if (way := habit(rows)) and seconds >= 30 * 86400:
            groups[way].append((seconds / YEAR_S, [n / 60 for a, b, n in spans if n >= SHORT_MIN * 60 and not any(a - AROUND_S < r[0] < b + AROUND_S for r in rows)]))
    out = {}
    for way, each in groups.items():
        years, long = sum(y for y, _ in each), [m for _, xs in each for m in xs if m > LONG_MIN]
        hours = sorted(sum(xs) / 60 / y for y, xs in each)
        out[way] = {"validators": len(each), "long_outages": len(long), "a_year": round(len(long) / years, 2), "had_one_pct": round(100 * sum(max(xs, default=0) > LONG_MIN for _, xs in each) / len(each)),
                    "minutes": round(statistics.median(long)) if long else None, "hours_a_year": round(statistics.median(hours), 2), "tenth_most_hours_a_year": round(hours[int(0.9 * len(hours))], 1)}
    return {"longer_than_min": LONG_MIN, **{way: out.get(way) for way in ("always", "sometimes", "never")}} if out else None


def summary(rows, votes, watched=None):
    """The file without its meta. rows: of updates(), votes: {identity: vote account} of those who vote now, watched: see failures()"""
    rows = [r for r in rows if r[1] in votes]
    if not rows:
        return None
    months, mine = defaultdict(list), defaultdict(list)
    for r in rows:
        months[f"{datetime.fromtimestamp(r[0], timezone.utc):%Y-%m}"].append(r)
        mine[r[1]].append(r)
    habits = Counter(filter(None, map(habit, mine.values())))
    return {"from": round(rows[0][0]), "to": round(rows[-1][0]), "validators": len(mine), "updates_of_a_validator": statistics.median(len(x) for x in mine.values()), "all": ways(rows),
            "over_a_spare": {"of": sum(habits.values()), **{k: habits[k] for k in ("always", "sometimes", "never")}},
            "without_an_update": failures(mine, watched or {}),
            "months": [{"month": m, **ways(x)} for m, x in sorted(months.items()) if sum(not r[5] for r in x) >= OF_A_MONTH],
            "fields": ["time", "before", "after", "minutes", "over_a_spare"],
            "last": {votes[who]: [[round(ts), before, after, minutes, spare] for ts, _, before, after, minutes, spare in reversed(x[-KEPT:])] for who, x in sorted(mine.items())}}


def of_database(conn, cluster, votes, up=None):
    """votes: {identity: vote account} of those who vote now, up: Uptime of epochs.py"""
    at = lambda text: datetime.fromisoformat(text).timestamp()
    value = lambda text: json.loads(text) if text else None
    changes = [(at(ts), who, what, value(old), value(new)) for ts, who, what, old, new in conn.execute(
        "SELECT ts, identity, field, old_value, new_value FROM node_changes WHERE cluster=? AND field IN ('version', 'delinquent') AND role LIKE 'validator%' ORDER BY ts", (cluster,))]
    moved = defaultdict(list)
    for ts, who in conn.execute("SELECT ts, identity FROM ip_changes WHERE cluster=? AND role LIKE 'validator%' ORDER BY ts", (cluster,)):
        moved[who].append(at(ts))
    watched = {}
    for who, vote in votes.items() if up else ():
        seen, off = up.dark(vote)
        watched[who] = sum(b - a - up.lost(a, b) for a, b in seen), [(a, b, b - a - up.lost(a, b)) for a, b in off]
    return summary(updates(changes, moved), votes, watched)
