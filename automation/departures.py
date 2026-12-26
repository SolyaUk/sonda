"""
departures.py - when validators leave a hosting provider in a hurry (v1.0, 2026-12-26)

On 7 December 2026 somebody broke into Latitude.sh, where 15% of Solana's stake stood. At 01:16 UTC the next day the provider
asked its customers to change their passwords. Four hours before that, between 21:11 and 21:39, ten validators of two operators
had gone elsewhere, with 8.75% of all stake. SONDA sees the address of every validator every minute, so others could have
known by 21:22.

An address changes all the time: for a new release an operator switches to a spare server and back, and one of them moves
eighteen validators at once. What is different when they flee, tried on the 27,301 changes of an address on mainnet from
25 May to 24 December 2026:

  - within an hour validators with at least 2% of all stake have gone from one provider, 1% without the largest of them,
  - to at least two others, and hardly anybody (a quarter of their number at most) has come there in this hour;
  - they belong to at least three operators. Who has gone the same way within 20 minutes on two other days is one operator;
  - at least half of all operators that moved in this hour come from there: in the hours after a release everybody moves.

That was so twice in seven months: on 12 August at TeraSwitch, when 88 validators were down and whoever could went to a
spare server, and on 7 December at Latitude.sh. We see that they went, not why.

network_events.py asks judge() every minute and tells the public channel. epochs.py calls history() once an epoch, for
epochs/mainnet-beta/departures.json: every such hour since 25 May 2026, minute by minute, with where they went.
"""

import json
from bisect import bisect_left, bisect_right
from collections import defaultdict, deque
from datetime import datetime

HOUR, DAY = 3600, 86400
SHARE, REST = 2.0, 1.0            # per cent of all stake: all that have gone, and without the largest of them
WAYS, OPERATORS, BACK, OWN = 2, 3, 0.25, 0.5
NEAR_S, DAYS = 1200, 2            # one operator: so close together, on so many other days
QUIET_S, LONGEST_S = 6 * HOUR, 12 * HOUR      # nobody has gone for so long, or it has lasted for so long: this was all
WAVE_S = 1800                     # the wave: the half hour in which the most stake went
FORMAT = 1


class Operators:
    """Who moves together. The names of operators stay out of it: all that is used is how many there are."""

    def __init__(self, pairs=None):
        self.pairs, self.recent = defaultdict(set, {tuple(k.split(" ")): set(days) for k, days in (pairs or {}).items()}), deque()

    def learn(self, ts, who, old, new):
        while self.recent and self.recent[0][0] < ts - NEAR_S:
            self.recent.popleft()
        for _, other, a, b in self.recent:
            if other != who and (a, b) == (old, new):
                self.pairs[min(who, other), max(who, other)].add(int(ts // DAY))
        self.recent.append((ts, who, old, new))

    def count(self, votes, ts):
        """How many operators these validators have, by what was seen before this day."""
        votes, today = sorted(votes), int(ts // DAY)
        root = {v: v for v in votes}

        def find(v):
            while root[v] != v:
                v = root[v]
            return v

        for i, a in enumerate(votes):
            for b in votes[i + 1:]:
                if len(self.pairs.get((a, b), set()) - {today}) >= DAYS:
                    root[find(a)] = find(b)
        return len({find(v) for v in votes})

    def as_json(self):
        return {" ".join(pair): sorted(days) for pair, days in self.pairs.items() if len(days) >= DAYS}


def judge(moves, ts, provider, operators):
    """moves: [(ts, who, from, to, per cent of stake)] of the last hour, the oldest first. Who has left this provider in a hurry: {who: to}, or None"""
    first, last, stake = {}, {}, {}
    for _, who, old, new, share in moves:
        first.setdefault(who, old)
        last[who], stake[who] = new, share
    moved = [who for who in first if first[who] != last[who]]
    gone = {who: last[who] for who in moved if first[who] == provider}
    total = sum(stake[who] for who in gone)
    if total < SHARE or total - max(stake[who] for who in gone) < REST or len(set(gone.values())) < WAYS or sum(last[who] == provider for who in moved) > BACK * len(gone):
        return None
    hands = operators.count(gone, ts)
    return gone if hands >= OPERATORS and hands >= OWN * operators.count(moved, ts) else None


def history(changes, stakes, there):
    """changes: [(ts, who, from, to)] by time; stakes: [(ts, {who: per cent of stake})] at the beginning of every epoch;
    there: [(ts, {who: provider})] at the same moments. Returns ([entry of departures.json], Operators)"""
    begins, operators, window, found, running = [ts for ts, _ in stakes], Operators(), deque(), [], {}
    share = lambda ts, who: stakes[max(0, bisect_right(begins, ts) - 1)][1].get(who, 0)
    for ts, who, old, new in changes:
        operators.learn(ts, who, old, new)
        for provider in [p for p, e in running.items() if ts - e["last"] > QUIET_S or ts - e["noticed"] > LONGEST_S]:
            found.append(running.pop(provider))
        if not share(ts, who):
            continue
        window.append((ts, who, old, new, share(ts, who)))
        while window[0][0] < ts - HOUR:
            window.popleft()
        if old in running:
            running[old]["gone"][who] = (running[old]["gone"].get(who, (ts,))[0], new)
            running[old]["last"] = ts
        elif gone := judge(window, ts, old, operators):
            running[old] = {"provider": old, "noticed": ts, "last": ts, "gone": {w: (t, gone[w]) for t, w, a, _, _ in reversed(window) if a == old and w in gone}}
    return [described(e, changes, share, there, operators) for e in [*found, *running.values()]], operators


def described(event, changes, share, there, operators):
    """One entry of departures.json, with the number of validators at the provider from six hours before to a day after."""
    provider, gone, start = event["provider"], event["gone"], min(t for t, _ in event["gone"].values())
    at, homes = there[max(0, bisect_right([ts for ts, _ in there], start) - 1)]
    homes, stake = dict(homes), lambda votes: round(sum(share(start, w) for w in votes), 2)
    here = lambda: [w for w, p in homes.items() if p == provider and share(start, w)]
    steps, before = [], None
    for ts, who, old, new in changes[bisect_left([c[0] for c in changes], at):]:
        if ts > event["last"] + DAY:
            break
        if before is None and ts >= start:
            before = here()
        if ts >= start - 6 * HOUR:
            if not steps:
                steps.append([round(start - 6 * HOUR), len(here()), stake(here())])
            homes[who] = new
            if provider in (old, new) and share(start, who):
                step = [round(ts), len(here()), stake(here())]
                steps[-1 if steps[-1][0] == step[0] else len(steps):] = [step]
        homes[who] = new
    to, away = defaultdict(list), [w for w in gone if homes.get(w) != provider]
    for who, (_, where) in gone.items():
        to[where].append(who)
    some = lambda votes: {"validators": len(votes), "stake_pct": stake(votes)}
    times = sorted((ts, who) for who, (ts, _) in gone.items())
    wave = max(([(t, who) for t, who in times[i:] if t <= ts + WAVE_S] for i, (ts, _) in enumerate(times)), key=lambda w: stake(who for _, who in w))      # of equal ones the first
    went = [who for _, who in wave]
    return {"provider": provider, "start": round(start), "noticed": round(event["noticed"]), "end": round(event["last"]), "left": {**some(gone), "operators": operators.count(gone, start)},
            "wave": {"from": round(wave[0][0]), "to": round(wave[-1][0]), **some(went), "operators": operators.count(went, start)},
            "away_a_day_later": some(away), "before": some(before), "after": some(here()), "to": [{"provider": p, **some(votes)} for p, votes in sorted(to.items(), key=lambda x: -stake(x[1]))], "steps": steps}


def of_database(conn, cluster, names, snapshots):
    """The changes of address of one cluster since the record began, and who was where. names: epochs.Names, snapshots: [(ts, [record of a validator])] by epoch"""
    provider = lambda asn: (names.dc.get(asn) or {}).get("display_name") or asn
    when = lambda text: datetime.fromisoformat(text).timestamp()
    changes = [(when(ts), who, provider(old), provider(new)) for ts, who, old, new in conn.execute(
        "SELECT ts, identity, old_asn, new_asn FROM ip_changes WHERE cluster=? AND role LIKE 'validator%' AND old_asn IS NOT NULL AND new_asn IS NOT NULL ORDER BY ts", (cluster,))]
    changes = [c for c in changes if c[2] != c[3]]
    stakes = [(when(ts), {v["id"]: v["stake_pct"] for v in rows if v.get("stake_pct")}) for ts, rows in snapshots]
    there = [(when(ts), {v["id"]: place[0] for v in rows if (place := names.place(v))}) for ts, rows in snapshots]
    return changes, stakes, there


def load(path):
    """The operators that epochs.py has learned, for network_events.py"""
    try:
        with open(path, encoding="utf-8") as f:
            return Operators(json.load(f))
    except (OSError, ValueError):
        return Operators()
