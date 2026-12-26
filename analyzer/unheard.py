"""
unheard.py - which leader leaves out whose votes (v1.0, 2026-12-26)

Under Alpenglow a validator sends its vote for a slot to everybody, and the leader of the eighth slot after it writes the
votes that have come to him into his block. Only these are paid. So a vote can be lost although everybody else has it: it was
enough that it did not reach this one leader. Operators call it a vote blackhole. The validator that loses them sees that votes
are missing, but not with whom.

It can be read from the same samples of getVoteAccounts from which vote_watch.py counts the missed votes, every 20 seconds:

  1. For every vote in his block the leader is paid as much as the voter. So the credits of a validator that has led between
     two samples have grown by its own votes and by all the votes in its blocks.
  2. Most blocks have all the votes there are. Their leaders get the same sum, to the lamport.
  3. Whoever gets less has left out votes, and the difference is the sum of exactly these. Every validator has its own amount
     per vote, from its stake, and only those come into question whose votes are missing in this interval. Whoever is not heard
     loses all four votes of a turn, so there is not much to choose from: nearly always one combination fits, and only one.

First tried on 80 minutes of mainnet on 26 December 2026: 5078 turns of four blocks, 4509 of them complete, 548 of the others
solved, 21 not. What is behind it is mostly the same: not a slow block now and then, but a pair of servers that do not hear each
other at all, turn after turn, while both are fine with everybody else. Four of five missing votes belong to 45 such couples of
servers.

Who has it with one server has it with many: in nine couples of ten one of the two has the same trouble with three others or more. So
the count of its partners says on which side to look, see partners().

The proof does not depend on the method. Vortex (vx.tools) reads from the signatures in the blocks who is missing in them, and all 53
pairs that this program has found in 95 minutes of epoch 1125 are in its list for that epoch. And two servers of one operator in one data centre lost each other's votes, 2.5% and 0.9% of
all, which is just the share of the slots that the other one leads. By the vote rewards of every epoch since October both had lost
as much whenever they stood together, and nothing in the two weeks in which one of them was in another city.

Which blocks a sample has seen: with the newest final slot R the accounts are those after block R + 1.

Pure functions, no network and no clock. vote_watch.py feeds them and keeps the count of the epoch, the analyzer makes
votes.unheard and votes.leaves_out of it for every validator, see report().
"""

from collections import Counter

TURN = 4                   # slots in a row that one leader has
EDGE = 2                   # a turn this close to the end of an interval is left out
LONGEST = 300              # slots; in a longer interval most leaders have several turns
ALIKE = 3                  # so many leaders must have got the same sum before it is taken for that of a complete block
NODES, PAIRS = 6000, 300   # steps of one search, and how many pairs of others are tried; after that nobody can tell
TINY = 20                  # lamports per vote: hard to tell from what is rounded, so it is asked last
THIN = 0.3                 # a block that lacks more than this share of all votes: too many to be found one by one
MOST_PAIRS = 6000          # of one epoch; beyond that the pairs that were seen once go
REGULAR = 0.5              # a pair that does not work: this share of the votes is lost since the first loss
CHANCE = 0.001             # and it cannot be chance
SLOTS = 432000             # of an epoch
NAMED = 10                 # so many of the others are named on one validator, those that cost most first
MANY = 3                   # who has it with so many others is the common point of all these pairs
AWAY = 5                   # a small leader does not lead in every epoch: a pair that is seen again after so many is the same trouble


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


def solve(missing, own, measured, usual=(), others=(), turns=1):
    """[(who, votes)] that make up this many lamports, or None when nothing fits or more than one choice does. For a vote of r lamports
    the leader gets r or r + 1.
    own: (leader, lamports per vote): votes of its own can be missing too, others have left them out, measured: [(who, lamports per
    vote, votes that it has lost in this interval)], usual, others: [(who, lamports per vote)] of those for whom that is not known,
    because they have led as well: whom this leader has left out before, and the rest."""
    whole = TURN * turns
    mine, sure = (*own, tuple(range(TURN, 4 * TURN + 1, TURN))), [(v, r, (whole,)) for v, r, lost in measured if lost >= whole] + [(v, r, (whole,)) for v, r in usual]
    large = [x for x in sure if x[1] > TINY]
    found = combinations(missing, [mine, *large])                        # whoever is not heard loses all votes of a turn
    if found == [] and len(large) < len(sure):
        found = combinations(missing, [mine, *sure])
    if found == []:                                                      # one or two of the others
        rest = [(v, r) for v, r in others if r > TINY and whole * r <= missing]
        for few in ([[a] for a in rest], [[a, b] for i, a in enumerate(rest) for b in rest[i + 1:]]):
            if found or len(few) > PAIRS:
                break
            for some in few:
                left = missing - sum(whole * r for _, r in some)
                more = combinations(left, [mine, *large], votes=whole * len(some)) if left >= 0 else []
                if more is None:
                    return None
                found += [[*x, *((v, whole) for v, _ in some)] for x in more]
    if found == []:                                                      # and here and there a single vote
        found = combinations(missing, [(*own, tuple(range(1, 4 * TURN + 1)))] + [(v, r, tuple(range(1, min(whole, lost) + 1))) for v, r, lost in measured if r > TINY]
                             + [(v, r, (whole,)) for v, r in usual if r > TINY])
    if not found:
        return None
    fewest = min(map(len, found))
    best = [x for x in found if len(x) == fewest]
    return best[0] if len(best) == 1 else None


def combinations(missing, rows, votes=0):
    """All the ways to make up this sum, None when there is too much to try. rows: [(who, lamports per vote, numbers of votes to
    choose from)], votes: how many of the others are in it already"""
    rows = sorted((r for r in rows if r[1] > 0), key=lambda r: -r[1])
    rest = [0] * (len(rows) + 1)
    for i in range(len(rows) - 1, -1, -1):
        rest[i] = rest[i + 1] + (rows[i][1] + 1) * max(rows[i][2], default=0)
    found, steps, todo = [], 0, [(0, missing, (), votes)]
    while todo:
        i, left, used, n = todo.pop()
        steps += 1
        if steps > NODES:
            return None
        if 0 <= left <= n:
            found.append(list(used))
            continue
        if i == len(rows) or left <= 0 or left > rest[i] + n:
            continue
        who, size, choice = rows[i]
        todo.append((i + 1, left, used, n))
        todo.extend((i + 1, left - k * size, used + ((who, k),), n + k) for k in choice if k * size <= left)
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
    missers = {v: possible - n for v, n in votes.items() if 0 < n < possible}      # whoever is silent all the time is in nobody's blocks
    unknown = [v for v in {*whole, *cut} if v not in votes and sizes.get(v)]      # they have led as well, so their own votes were not counted
    out, open_ = {}, {}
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
            before = (pairs or {}).get(u) or {}
            measured = [(v, sizes[v], k) for v, k in missers.items() if v != u and sizes.get(v)]
            usual, others = ([(v, sizes[v]) for v in unknown if v != u and (v in before) == known] for known in (True, False))
            found = solve(round(rest), (u, sizes[u]), measured, usual, others, n)
            if found and any(v == u for v, _ in found):                # votes of its own that others have left out
                share -= sum(k * sizes[v] for v, k in found if v == u) / (n * full)
                found = [(v, k) for v, k in found if v != u]
            if found is None:
                open_[u] = rest
        out[u] = (n, max(0.0, share), found)
    if len(open_) == 1:                                               # the last one: is it all that is left?
        (u, rest), = open_.items()
        n, share, _ = out[u]
        left = Counter({v: k for v, k in missers.items() if v != u and sizes.get(v)})
        left.subtract({v: k for _, _, found in out.values() for v, k in found or () if v in left})
        left = [(v, min(k, TURN * n)) for v, k in left.items() if k > 0]
        lost = sum(k * sizes[v] for v, k in left)
        if left and lost - 1 <= rest <= lost + 1 + sum(k for _, k in left):
            out[u] = (n, share, left)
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


def partners(pairs):
    """{vote account: all with whom it has the trouble, in either direction}"""
    out = {}
    for u, v, *_ in pairs:
        out.setdefault(u, set()).add(v)
        out.setdefault(v, set()).add(u)
    return out


def of_epoch(ep, sizes, leads, begun=None):
    """report() for an epoch as vote_watch.py keeps it"""
    missed = {v: x["missed"] / x["seen"] for v, x in ep.get("validators", {}).items() if x["seen"]}
    return report(ep.get("way"), missed, sizes, leads, begun)


def remember(kept, epoch, figures, pairs):
    """Add an epoch that is over to the record, {"epochs": [epoch, ...], "lines": {figure: [value, ...]}, "pairs": [[leader, validator,
    first epoch, last epoch, in how many of them it was seen], ...]}, the newest first. figures and pairs: of report()"""
    kept = {"epochs": [], "lines": {}, "pairs": [], **kept}
    if not figures or (kept["epochs"] and epoch <= kept["epochs"][-1]):
        return kept
    n = len(kept["epochs"])
    lines = {k: [*kept["lines"].get(k, [None] * n), figures.get(k)] for k in ("pairs", "couples", "hub_couples", "hubs", "validators", "leaders", "complete_pct", "left_out_pct", "unsolved_pct", "cost_sol", "turns")}
    rows, open_ = [list(row) for row in kept["pairs"]], {}
    for row in rows:
        if epoch - row[3] <= AWAY + 1:
            open_.setdefault((row[0], row[1]), row)
    for u, v, *_ in pairs:
        if (u, v) in open_:
            open_[u, v][3:] = [epoch, open_[u, v][4] + 1]
        else:
            rows.append([u, v, epoch, epoch, 1])
    return {"epochs": [*kept["epochs"], epoch], "lines": lines, "pairs": sorted(rows, key=lambda r: (-r[3], -r[2], r[0], r[1]))}


def since(kept, epoch):
    """A function that says in which epoch a pair has stopped to hear each other, and whether that is known: (first epoch, False when it
    was there already as the record began). kept: of remember(), epoch: the one that is looked at"""
    if not kept.get("epochs"):
        return lambda u, v: (epoch, False)
    first, rows = kept["epochs"][0], {}
    for u, v, a, b, _ in kept["pairs"]:
        if a <= epoch and epoch - b <= AWAY + 1:
            rows.setdefault((u, v), a)
    return lambda u, v: (rows.get((u, v), epoch), rows.get((u, v), epoch) > first)


def price(pair, sizes, leads):
    """What a pair of regular() costs in an epoch, SOL: the voter and the leader lose the same. None when the size of a vote is not known"""
    u, v, lost, of = pair[:4]
    return round(2 * leads.get(u, 0) * min(1.0, lost / of) * SLOTS * sizes[v] / 1e9, 3) if sizes.get(v) else None


def report(way, missed, sizes, leads, begun=None):
    """({vote account: {"unheard", "leaves_out"}}, figures of the network, [the regular pairs]). way: see add(), missed: see regular(),
    sizes: lamports per vote or {}, leads: {vote account: share of the slots that it leads, which is its share of the stake}
      unheard      {lost_pct, leaders, cost_sol, partners, by: [{vote, lost, of, partners, since_epoch, since_exact}]}: leaders that do not get its votes;
                   lost_pct: of all its votes, cost_sol: what the voter does not get for them in an epoch. None when there is no such leader
      leaves_out   {turns, pct, validators, cost_sol, partners, whose: [the same]}: from the side of the leader; pct: of all votes by stake,
                   cost_sol: his own part of the reward. None when none of its turns has been looked at
      partners     with how many servers it has this trouble, in either direction; in a row of by and whose: the same of the other one
    begun: of since(); without it nothing is said about when it began
    A pair is one direction, the votes of one in the blocks of the other; couples in the figures counts every two servers once.
    hubs: how many servers have it with MANY others or more, hub_couples: how many couples have such a one"""
    if not (way or {}).get("leaders"):
        return {}, None, []
    pairs, out, all_ = regular(way, missed), {}, sum(sizes.values())
    by, whose, others = {}, {}, partners(pairs)
    couples, hubs = {frozenset(p[:2]) for p in pairs}, {x for x, all_of in others.items() if len(all_of) >= MANY}
    for u, v, lost, of in pairs:
        what = {"lost": lost, "of": of, **(dict(zip(("since_epoch", "since_exact"), begun(u, v))) if begun else {})}
        by.setdefault(v, []).append((leads.get(u, 0) * min(1.0, lost / of), {"vote": u, "partners": len(others[u]), **what}))
        whose.setdefault(u, []).append((sizes.get(v, 0), {"vote": v, "partners": len(others[v]), **what}))
    first = lambda rows: [x for _, x in sorted(rows, key=lambda r: (-r[0], r[1]["vote"]))[:NAMED]]
    sol = lambda share, lamports: round(share * SLOTS * lamports / 1e9, 3) if lamports else None
    for v, rows in by.items():
        share = sum(x for x, _ in rows)
        out.setdefault(v, {})["unheard"] = {"lost_pct": round(100 * share, 3), "leaders": len(rows), "cost_sol": sol(share, sizes.get(v)), "partners": len(others[v]), "by": first(rows)}
    for u, (turns, share, lacking, unsolved) in way["leaders"].items():
        mean = share / turns
        out.setdefault(u, {})["leaves_out"] = {"turns": turns, "pct": round(100 * mean, 3), "validators": len(whose.get(u, ())),
                                               "cost_sol": sol(mean * leads.get(u, 0), all_), "partners": len(others.get(u, ())), "whose": first(whose.get(u, ()))}
    total = [sum(row[i] for row in way["leaders"].values()) for i in range(4)]
    costs = [r[k]["cost_sol"] for r in out.values() for k in ("unheard", "leaves_out") if (r.get(k) or {}).get("cost_sol")]
    return out, {"turns": total[0], "complete_pct": round(100 * (1 - total[2] / total[0]), 2), "left_out_pct": round(100 * total[1] / total[0], 4),
                 "unsolved_pct": round(100 * total[3] / total[0], 2), "pairs": len(pairs), "couples": len(couples), "hub_couples": sum(bool(c & hubs) for c in couples), "hubs": len(hubs),
                 "validators": len(by), "leaders": len(whose),
                 "cost_sol": round(sum(costs), 2) if all_ else None}, pairs
