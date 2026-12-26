"""
unheard.py - which leader leaves out whose votes (v1.0, 2026-12-26)

Under Alpenglow a validator sends its vote for a slot to everybody, and the leader of the eighth slot after it writes the
votes that have come to him into his block. Only these are paid. So a vote can be lost although everybody else has it: it was
enough that it did not reach this one leader. An operator sees that votes are missing, and has no way to find out where.

It can be read from the same samples of getVoteAccounts from which vote_watch.py counts the missed votes, every 20 seconds:

  1. For every vote in his block the leader is paid as much as the voter. So the credits of a validator that has led between
     two samples have grown by its own votes and by all the votes in its blocks.
  2. Most blocks have all the votes there are. Their leaders get the same sum, to the lamport.
  3. Whoever gets less has left out votes, and the difference is the sum of exactly these. Every validator has its own amount
     per vote, from its stake, and only those come into question whose votes are missing in this interval. Nearly always one
     combination fits, and only one.

First tried on 20 minutes of mainnet on 26 December 2026: 560 turns of four blocks, 512 of them complete, 45 of the others
solved, 3 not. What is behind it is nearly always the same: not a slow block now and then, but a pair of servers that do not
hear each other at all, turn after turn, while both are fine with everybody else.

The proof does not depend on the method. Two servers of one operator in one data centre lost each other's votes, 2.5% and 0.9% of
all, which is just the share of the slots that the other one leads. By the vote rewards of every epoch since October both had lost
as much whenever they stood together, and nothing in the two weeks in which one of them was in another city.

Which blocks a sample has seen: with the newest final slot R the accounts are those after block R + 1.

Pure functions, no network and no clock. vote_watch.py feeds them and keeps the count of the epoch, the analyzer makes
votes.unheard and votes.leaves_out of it for every validator, see report().
"""

from bisect import bisect_left, bisect_right
from collections import Counter

TURN = 4                   # slots in a row that one leader has
EDGE = 2                   # a turn this close to the end of an interval is left out
LONGEST = 300              # slots; in a longer interval most leaders have several turns
ALIKE = 3                  # so many leaders must have got the same sum before it is taken for that of a complete block
NODES = 6000               # steps of the search for one leader; after that nobody can tell
MOST, FEW = 40, 150        # votes that one validator can lose in the turns of one leader; so many possibilities at most are tried three by three
THIN = 0.3                 # a block that lacks more than this share of all votes: too many to be found one by one
MOST_PAIRS = 6000          # of one epoch; beyond that the pairs that were seen once go
REGULAR = 0.5              # a pair that does not work: this share of the votes is lost since the first loss
CHANCE = 0.001             # and it cannot be chance
SLOTS = 432000             # of an epoch
NAMED = 10                 # so many of the others are named on one validator, those that cost most first


class Turns:
    """Who leads when in one epoch."""

    def __init__(self, epoch, first, schedule, nodes):
        """first: the first slot of the epoch, schedule: {identity: [slots, counted from it]}, nodes: {identity: vote account}"""
        self.epoch, self.first, self.owner = epoch, first, {}
        for node, slots in schedule.items():
            for slot in slots:
                if slot % TURN == 0:
                    self.owner[slot // TURN] = nodes.get(node)

    def between(self, first, last):
        """({vote account: whole turns between these two blocks}, those who have a turn that is cut by one end)"""
        whole, cut = Counter(), set()
        for i in range((first - EDGE - self.first) // TURN - 1, (last + EDGE - self.first) // TURN + 1):
            who, slot = self.owner.get(i), self.first + TURN * i
            if slot >= first + EDGE and slot + TURN - 1 <= last - EDGE:
                whole[who] += 1
            elif slot + TURN - 1 >= first - EDGE and slot <= last + EDGE:
                cut.add(who)
        return whole, cut


def solve(missing, measured, guesses=()):
    """[(who, votes)] that make up this many lamports; None when nothing fits, or more than one choice of equally few validators.
    measured: [(who, lamports per vote, votes that it has lost in this interval)], guesses: [(who, lamports per vote, numbers of votes
    to try)] of those of whom that is not known. For a vote of r lamports the leader gets r or r + 1."""
    rows = sorted((c for c in measured if 0 < c[1] <= missing and c[2] > 0), key=lambda c: -c[1])
    found = exact(missing, rows)
    if not found and guesses:
        one = [(k * size, k, who) for who, size, most in rows for k in range(1, most + 1)]
        one = sorted(e for e in one + [(k * size, k, who) for who, size, ks in guesses for k in ks if size > 0] if e[0] <= missing)
        found = few(missing, one)
    return found[0] if found and len(found) == 1 else None


def exact(missing, rows):
    """All combinations of the fewest validators, [] when there is none, None when there is too much to try."""
    rest = [0] * (len(rows) + 1)
    for i in range(len(rows) - 1, -1, -1):
        rest[i] = rest[i + 1] + (rows[i][1] + 1) * rows[i][2]
    found, steps, todo = [], 0, [(0, missing, (), 0)]
    while todo:
        i, left, used, votes = todo.pop()
        steps += 1
        if steps > NODES:
            return None
        if used and 0 <= left <= votes:
            if found and len(used) < len(found[0]):
                found = []
            if not found or len(used) == len(found[0]):
                found.append(list(used))
            continue
        if i == len(rows) or left <= 0 or left > rest[i] or (found and len(used) >= len(found[0])):
            continue
        who, size, most = rows[i]
        for k in range(min(most, left // size) + 1):                  # the last one is looked at first: as many votes as possible
            todo.append((i + 1, left - k * size, used + ((who, k),) if k else used, votes + k))
    return found


def few(missing, one):
    """The same for up to three validators out of many. one: [(lamports, votes, who)], in order."""
    sums = [e[0] for e in one]

    def last(left, votes, before):
        """Everything that fills what is left, by one more validator that comes later in the list."""
        a, b = bisect_left(sums, left - votes - MOST), bisect_right(sums, left)
        return [e for e in one[a:b] if 0 <= left - e[0] <= votes + e[1] and all(e[2] != x[2] and e > x for x in before)]

    found = [[(e[2], e[1])] for e in last(missing, 0, ())]
    if not found:
        found = [[(x[2], x[1]), (e[2], e[1])] for x in one for e in last(missing - x[0], x[1], (x,))]
    if not found and len(one) <= FEW:
        found = [[(x[2], x[1]), (y[2], y[1]), (e[2], e[1])] for i, x in enumerate(one) for y in one[i + 1:] if y[2] != x[2] and x[0] + y[0] <= missing
                 for e in last(missing - x[0] - y[0], x[1] + y[1], (x, y))]
    return found


def interval(turns, first, last, growths, sizes, votes, possible, pairs=None):
    """{leader: (whole turns, share of all votes that is missing in them, [(who, votes)] or None)} for the blocks from first to last,
    {} when nothing can be said. growths: of credits, sizes: lamports per vote, votes: {vote account: accepted votes} of all
    that were measured, possible: how many there were to get. Who has led is not in votes, or only by accident. pairs: of add(), what
    this leader has left out before comes first into question."""
    whole, cut = turns.between(first, last)
    got = {u: growths[u] - possible * sizes[u] for u in whole if u not in cut and u in growths and sizes.get(u)}
    alike = Counter(round(got[u] / whole[u]) for u in got)
    full = max((x for x, n in alike.items() if n >= ALIKE), default=0)          # nobody can get more than all
    if full <= 0:
        return {}
    missers = {v: possible - n for v, n in votes.items() if n < possible}
    unknown = [v for v in {*whole, *cut} if v not in votes and sizes.get(v)]      # they have led as well, so their own votes were not counted
    out = {}
    for u, sum_ in got.items():
        n = whole[u]
        lacks, block = n * full - sum_, full / TURN
        if abs(lacks) <= TURN * n:
            out[u] = (n, 0.0, [])
            continue
        if lacks < 0:                                                 # its own amount per vote is not right
            continue
        skipped = int(lacks / block + 0.02)                            # a slot without a block has no votes at all
        rest = lacks - skipped * block
        if skipped >= TURN * n or rest <= TURN * n:
            out[u] = (n, 0.0, [])
            continue
        share, found = rest / (n * full), None
        if share < THIN:
            most = TURN * n
            before = (pairs or {}).get(u) or {}
            measured = [(v, sizes[v], min(most, k)) for v, k in missers.items() if v != u and sizes.get(v)] + [(v, sizes[v], most) for v in unknown if v != u and v in before]
            guesses = [(v, sizes[v], range(TURN, most + 1, TURN)) for v in unknown if v != u and v not in before]       # they miss whole turns
            found = solve(round(rest), measured, guesses + [(u, sizes[u], range(TURN, 4 * TURN + 1, TURN))])
            if found and any(v == u for v, _ in found):                # votes of its own that others have left out
                share -= sum(k * sizes[v] for v, k in found if v == u) / (n * full)
                found = [(v, k) for v, k in found if v != u]
        out[u] = (n, max(0.0, share), found)
    return out


def add(way, found):
    """Put the result of interval() into the count of an epoch: {"leaders": {leader: [turns, sum of the shares, turns that lack
    something, those of them that were not solved]}, "pairs": {leader: {who: [votes lost, how often, solved turns of the leader before
    the first loss]}}}"""
    leaders, pairs = way.setdefault("leaders", {}), way.setdefault("pairs", {})
    for u, (n, share, lost) in found.items():
        row = leaders.setdefault(u, [0, 0.0, 0, 0])
        for v, k in lost or ():
            pair = pairs.setdefault(u, {}).setdefault(v, [0, 0, row[0] - row[3]])
            pair[0] += k; pair[1] += 1
        row[0] += n; row[1] = round(row[1] + n * share, 6)
        row[2] += n if lost or lost is None else 0
        row[3] += n if lost is None else 0
    if sum(map(len, pairs.values())) > MOST_PAIRS:
        for u in list(pairs):
            pairs[u] = {v: p for v, p in pairs[u].items() if p[1] > 1}
            if not pairs[u]:
                del pairs[u]


def regular(way, missed):
    """[(leader, who, votes lost, of how many)]: the pairs that do not work. missed: {vote account: share of its votes that is lost at all}"""
    out = []
    for u, row in (way.get("pairs") or {}).items():
        turns = way["leaders"][u][0] - way["leaders"][u][3]
        for v, (lost, times, before) in row.items():
            of = TURN * (turns - before)
            if times > 1 and of and lost >= REGULAR * of and max(missed.get(v) or 0, 0.002) ** times < CHANCE:
                out.append((u, v, lost, of))
    return sorted(out, key=lambda x: (-x[2], x[0], x[1]))


def report(way, missed, sizes, leads):
    """({vote account: {"unheard", "leaves_out"}}, figures of the network, [the regular pairs]). way: see add(), missed: see regular(),
    sizes: lamports per vote or {}, leads: {vote account: share of the slots that it leads, which is its share of the stake}
      unheard      {lost_pct, leaders, cost_sol, by: [{vote, lost, of}]}: leaders that do not get its votes; lost_pct: of all its
                   votes, cost_sol: what the voter does not get for them in an epoch. None when there is no such leader
      leaves_out   {turns, pct, validators, cost_sol, whose: [{vote, lost, of}]}: the same from the side of the leader; pct: of all votes
                   by stake, cost_sol: his own part of the reward. None when none of its turns has been looked at"""
    if not (way or {}).get("leaders"):
        return {}, None, []
    pairs, out, all_ = regular(way, missed), {}, sum(sizes.values())
    by, whose = {}, {}
    for u, v, lost, of in pairs:
        by.setdefault(v, []).append((leads.get(u, 0) * min(1.0, lost / of), {"vote": u, "lost": lost, "of": of}))
        whose.setdefault(u, []).append((sizes.get(v, 0), {"vote": v, "lost": lost, "of": of}))
    first = lambda rows: [x for _, x in sorted(rows, key=lambda r: (-r[0], r[1]["vote"]))[:NAMED]]
    sol = lambda share, lamports: round(share * SLOTS * lamports / 1e9, 3) if lamports else None
    for v, rows in by.items():
        share = sum(x for x, _ in rows)
        out.setdefault(v, {})["unheard"] = {"lost_pct": round(100 * share, 3), "leaders": len(rows), "cost_sol": sol(share, sizes.get(v)), "by": first(rows)}
    for u, (turns, share, lacking, unsolved) in way["leaders"].items():
        mean = share / turns
        out.setdefault(u, {})["leaves_out"] = {"turns": turns, "pct": round(100 * mean, 3), "validators": len(whose.get(u, ())),
                                               "cost_sol": sol(mean * leads.get(u, 0), all_), "whose": first(whose.get(u, ()))}
    total = [sum(row[i] for row in way["leaders"].values()) for i in range(4)]
    costs = [r[k]["cost_sol"] for r in out.values() for k in ("unheard", "leaves_out") if (r.get(k) or {}).get("cost_sol")]
    return out, {"turns": total[0], "complete_pct": round(100 * (1 - total[2] / total[0]), 2), "left_out_pct": round(100 * total[1] / total[0], 4),
                 "unsolved_pct": round(100 * total[3] / total[0], 2), "pairs": len(pairs), "validators": len(by), "leaders": len(whose),
                 "cost_sol": round(sum(costs), 2) if all_ else None}, pairs
