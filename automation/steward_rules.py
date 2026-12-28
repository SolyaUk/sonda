#!/usr/bin/env python3
"""
steward_rules.py - the rules by which the steward of the Jito pool scores validators (v1.3, 2026-12-28)

Once in ten epochs the steward scores the validators of the pool, zeroes everybody who fails one of
its rules and gives a share of the pool to the best of the rest. The scores stay on chain, the reasons
do not, and nobody is told beforehand. This file repeats validator_score() of the program (stakenet,
programs/steward/src/score.rs) on the same accounts: the parameters and the blacklist from the steward
Config, the ValidatorHistory of every validator, the ClusterHistory. So SONDA can tell an operator
  - which rules the validator failed at the last scoring,
  - what the scoring would say if it ran today: the rules, the rank, a place or not,
  - what the next scoring will say if everybody goes on as now (v1.1),
  - the smallest change that gives a place, and in which epoch (v1.1),
  - when the stake of those without a place goes (v1.2). A lost place is not a lost stake: after every
    scoring the program takes back at most unstake_cap_bps of what it spreads itself, from the lowest
    raw score up (decrease_stake_calculation() in delegation.rs), see queue(),
  - who wins a place back before that (v1.3), see saved().

It proves itself. The last scoring is repeated as well and compared with the scores on chain; on
2026-12-24 all 627 came out the same, to the last bit. The queue was compared with what the program did
on 21 December 2026, at the end of epoch 1120: of the 92 decreases that were read back from the chain
every one down to place 135 by raw score was for the score, that one only in part, and none above it. A reason is given only to a validator whose
score came out the same, and the outlook only while at least MATCH_MIN_PCT of them do. When the program
changes its rules, the figures disappear until this file has caught up.

Not repeated, because they are switched off in the parameters: the commission on priority fees (from
epoch 65535 on). If it is ever switched on, the comparison above will show it.
"""

import struct

FIRST_RELIABLE_EPOCH = 520        # VALIDATOR_HISTORY_FIRST_RELIABLE_EPOCH, mainnet
ALPENGLOW_MIGRATION_EPOCH = 1064  # used when the parameter is 0
SLOTS = 432000
RATIO_MAX = 10_000_000            # VOTE_CREDITS_RATIO_MAX
MATCH_MIN_PCT = 98.0
SAYS = 4                          # raise it when check() says something new: then nobody waits six hours for it after an update
TABLES = 4                        # scorings ahead that are always worked out
QUEUE_CYCLES = 12                 # and so many while there is stake waiting to be taken back
DUST = 10**9                      # the program does not move less than the minimum delegation, 1 SOL
SMALL = 100 * 10**9               # who has less than this from the pool has nothing to lose that is worth a word
LINE_EPOCHS = 14                  # so far back goes the history of the last place
AUTHORITY_OK = (2, 3, 255)        # OldJitoLabs, TipRouter, unset

CONFIG_BLACKLIST = 8 + 5 * 32     # discriminator, five pubkeys; one bit per index of ValidatorHistory
CONFIG_BLACKLIST_LEN = 313 * 8
PARAMETERS = {                    # offset inside Parameters (repr(C)), struct format
    "mev_range": (0, "<H"), "credits_range": (2, "<H"), "commission_range": (4, "<H"), "mev_max_bps": (6, "<H"),
    "votes_ratio_min": (8, "<d"), "commission_max": (24, "<B"), "historical_commission_max": (25, "<B"),
    "places": (32, "<I"), "unstake_cap_bps": (36, "<I"), "scoring_every": (72, "<Q"), "stake_min": (80, "<Q"), "bam_epochs_min": (98, "<B"),
    "bam_window": (99, "<B"), "migration_epoch": (100, "<H"), "scoring_progress": (328, "<d"),
}
HISTORY_AT, HISTORY_LEN, ROW = 320, 512, 128
# epoch, MEV commission, credits, commission, upload authority, superminority, leader slots, upload authority of
# priority fees, BAM, reward lamports, stake of the epoch (ValidatorHistoryEntry; all ones = not set)
ROWS = struct.Struct("<8xHHIB9xBB36xI12xBB6xQQ24x")
CLUSTER_AT, CLUSTER_ROW = 280, 256
NONE8, NONE16, NONE32, NONE64 = 2**8 - 1, 2**16 - 1, 2**32 - 1, 2**64 - 1


def read_rules(config):
    at = CONFIG_BLACKLIST + CONFIG_BLACKLIST_LEN
    rules = {k: struct.unpack_from(fmt, config, at + off)[0] for k, (off, fmt) in PARAMETERS.items()}
    rules["migration_epoch"] = rules["migration_epoch"] or ALPENGLOW_MIGRATION_EPOCH
    rules["blacklist"] = config[CONFIG_BLACKLIST:at]
    return rules


def read_cluster(raw):
    """{epoch: (total stake, inflation rewards)} of the ClusterHistory account."""
    out = {}
    for i in range(HISTORY_LEN):
        epoch, stake, rewards = struct.unpack_from("<4xH10xQQ", raw, CLUSTER_AT + CLUSTER_ROW * i)
        if epoch != NONE16:
            out[epoch] = (stake, rewards)
    return out


def read_history(raw):
    """(index, age, {epoch: row}) of a ValidatorHistory account."""
    index, = struct.unpack_from("<I", raw, 44)
    age, = struct.unpack_from("<I", raw, 72)
    rows = {r[0]: r for r in ROWS.iter_unpack(raw[HISTORY_AT:HISTORY_AT + HISTORY_LEN * ROW]) if r[0] != NONE16}
    return index, age, rows


def votes_ratios(rows, cluster, rules, epoch):
    """{epoch: share of the inflation rewards that a validator could have earned} over the window before
    `epoch`. Half of the rewards follow stake, half the leader slots; epochs without the data are left out."""
    out = {}
    for e in range(epoch - rules["credits_range"], epoch):
        now, before, row, last = cluster.get(e), cluster.get(e - 1), rows.get(e), rows.get(e - 1)
        if not now or e <= rules["migration_epoch"]:
            continue
        credits, leader, rewards = (row[2], row[6], row[9]) if row else (NONE32, NONE32, NONE64)
        if rewards == NONE64 and credits != NONE32:
            continue
        if not last or not before or last[10] in (0, NONE64) or before[0] in (0, NONE64) or now[1] in (0, NONE64):
            continue
        by_stake = now[1] * last[10] // before[0]
        by_slots = now[1] * leader // SLOTS if leader <= SLOTS else by_stake
        expected = (by_stake + by_slots) // 2
        if expected > 0:
            out[e] = (0 if rewards == NONE64 else rewards) / expected
    return out


def judge(history, cluster, rules, epoch):
    """What the program would say about a validator in `epoch`: {"raw", "failed", and the figures behind them}."""
    index, age, rows = history
    rows = {e: r for e, r in rows.items() if e <= epoch}
    if not rows:
        return None
    last = rows[max(rows)]
    window = lambda n, end: [rows[e] for e in range(epoch - n, end + 1) if e in rows]
    failed = []

    mev = [r[1] for r in window(rules["mev_range"], epoch) if r[1] != NONE16]
    mev_avg = min(10000, -(-sum(mev) // len(mev))) if mev else 10000
    if (max(mev) if mev else 10000) > rules["mev_max_bps"]:
        failed.append("mev_commission")
    commission = max((r[3] for r in window(rules["commission_range"], epoch) if r[3] != NONE8), default=0)
    if commission > rules["commission_max"]:
        failed.append("commission")
    if max((r[3] for e, r in rows.items() if e >= FIRST_RELIABLE_EPOCH and r[3] != NONE8), default=0) > rules["historical_commission_max"]:
        failed.append("historical_commission")
    ratios = votes_ratios(rows, cluster, rules, epoch)
    if any(x < rules["votes_ratio_min"] for x in ratios.values()):
        failed.append("delinquency")
    ratio = sum(ratios[e] for e in sorted(ratios)) / len(ratios) if ratios else 0.0
    if last[2] != NONE32:
        superminority = last[5] == 1
    else:
        superminority = next((r[5] for r in reversed(window(rules["commission_range"], epoch)) if r[5] in (0, 1)), 0) == 1
    if superminority:
        failed.append("superminority")
    if rules["blacklist"][index // 8] >> (index % 8) & 1:
        failed.append("blacklisted")
    # the current epoch does not count; an epoch without an answer about BAM lowers the minimum by one
    bam = [r[8] for r in window(rules["bam_window"], epoch - 1) if r[8] != NONE8]
    bam_on = sum(b == 1 for b in bam)
    if bam_on < max(0, rules["bam_epochs_min"] - (rules["bam_window"] - len(bam))):
        failed.append("running_bam")
    if last[4] not in AUTHORITY_OK:
        failed.append("merkle_root_upload_authority")
    if last[7] not in AUTHORITY_OK:
        failed.append("priority_fee_merkle_root_upload_authority")

    votes = min(int(ratio * RATIO_MAX), 2**25 - 1)
    raw = (100 - min(100, commission)) << 56 | (10000 - mev_avg) << 42 | min(age, 2**17 - 1) << 25 | votes
    return {"raw": raw, "failed": failed, "commission_max": commission, "mev_commission_avg": round(mev_avg / 100, 2),
            "age": age, "bam_epochs": bam_on, "votes_ratio_pct": round(100 * ratio, 2)}


AGE_BITS = (2**17 - 1) << 25


def settings(rows, epoch):
    """(MEV commission in basis points, commission in percent, BAM) as the chain knows them last; all ones = never set."""
    found = []
    for column, nothing in ((1, NONE16), (3, NONE8), (8, NONE8)):
        known = [e for e, r in rows.items() if e <= epoch and r[column] != nothing]
        found.append(rows[max(known)][column] if known else nothing)
    return found


def later(history, epoch, to, mev=None, commission=None, bam=None):
    """The account as it will be in epoch `to`, if the validator keeps its settings or changes them from the epoch after
    `epoch` on. The votes to come are left out, so their share stays what it is."""
    index, age, rows = history
    if not rows:
        return history
    now = settings(rows, epoch)
    rows, last = dict(rows), rows.get(epoch) or rows[max(rows)]
    if epoch in rows and last[8] == NONE8:             # whether it runs BAM is written down when the epoch is over
        rows[epoch] = last[:8] + (now[2],) + last[9:]
    mev, commission, bam = (old if new is None else new for old, new in zip(now, (mev, commission, bam)))
    for e in range(epoch + 1, to + 1):
        rows[e] = (e, mev, last[2], commission, *last[4:8], bam, NONE64, last[10])
    return index, age + to - epoch, rows


def back_to(history, epoch, now):
    """The account as it was in the middle of `epoch`, before anybody knew the rest."""
    index, age, rows = history
    rows = {e: r for e, r in rows.items() if e <= epoch}
    if epoch in rows and epoch < now:
        rows[epoch] = rows[epoch][:8] + (NONE8, NONE64) + rows[epoch][10:]
    return index, age - (now - epoch), rows


def standings(histories, cluster, rules, listed, epoch):
    """The scoring of `epoch`: {"judged": {vote: judge()}, "rank": {vote: n}, "in": who has a place, "eligible": n,
    "last": judge() of the last place, "last_vote": whose it is, both None when there are more places than validators}. listed: who is in the pool's list."""
    judged = {v: judge(h, cluster, rules, epoch) for v, h in histories.items()}
    judged = {v: j for v, j in judged.items() if j}
    order = sorted((v for v in listed if v in judged), key=lambda v: (bool(judged[v]["failed"]), -judged[v]["raw"], v))
    eligible = sum(not judged[v]["failed"] for v in order)
    return {"judged": judged, "rank": {v: i for i, v in enumerate(order, 1)}, "in": set(order[:min(eligible, rules["places"])]),
            "eligible": eligible, "last": judged[order[rules["places"] - 1]] if eligible >= rules["places"] else None,
            "last_vote": order[rules["places"] - 1] if eligible >= rules["places"] else None}


def line(j):
    """What the last place takes."""
    return {k: j[k] for k in ("commission_max", "mev_commission_avg", "age")} if j else None


def way_in(history, cluster, rules, epoch, scorings):
    """The first scoring that gives this validator a place, and the smallest change for it, made from the next epoch on,
    if nobody else changes anything. scorings: [(epoch, last place)]. None = in none of them.
    {"epoch", "best": the raw score with 0% on MEV, and only what has to change: "mev_commission_max" in whole percent,
    "commission_max", "bam"}."""
    mev, commission, bam = settings(history[2], epoch)

    def place(to, last, **change):
        j = judge(later(history, epoch, to, **change), cluster, rules, to)
        return j["raw"] if j and not j["failed"] and (last is None or j["raw"] > last["raw"]) else None

    for to, last in scorings:
        if place(to, last):
            return {"epoch": to, "best": place(to, last, mev=0)}
        # everything that can be changed; below the commission of the last place comes last, it takes the whole window
        for limit in dict.fromkeys((rules["commission_max"], min(rules["commission_max"], (last or {}).get("commission_max", 99) - 1))):
            change = {"commission": limit} if commission > limit else {}
            if limit < 0:
                continue
            if bam != 1 and place(to, last, mev=0, bam=1, **change) and not place(to, last, mev=0, **change):
                change["bam"] = 1
            best = place(to, last, mev=0, **change)
            if not best:
                continue
            out = {"epoch": to, "best": best}
            if not place(to, last, **change):
                most = rules["mev_max_bps"] if mev == NONE16 else mev
                out["mev_commission_max"] = next(p for p in range(most // 100, -1, -1) if p == 0 or place(to, last, mev=100 * p, **change))
            if "commission" in change:
                out["commission_max"] = limit
            if "bam" in change:
                out["bam"] = True
            return out
    return None


def queue(pool, rules, scorings):
    """When the stake of those without a place goes. pool: {"stake": {vote: lamports the program has spread itself}, "spread":
    what it spreads altogether}. scorings: (epoch, standings()) of the next ones, one after the other. A scoring makes the
    targets, an equal part for every place and nothing for the others, and allows as much to be taken back until the next one
    as unstake_cap_bps says. The lowest raw score gives first, whoever has a place gives what is above its part. That happens
    in the last tenth of the epoch of the scoring, so the stake is gone with the epoch after it. What was taken goes to those
    whose part is not full, the highest score first.
    Returns ({vote: [first, last] scoring after which its stake is taken}, [{"scoring_epoch", "validators", "sol"}]), without what is SMALL."""
    left, who, cycles = dict(pool["stake"]), {}, []
    small = {v for v, lamports in left.items() if lamports < SMALL}
    free = max(0, pool["spread"] - sum(left.values()))
    for n, (epoch, t) in enumerate(scorings):
        if n >= TABLES and not any(left[v] > DUST for v in left if v in t["judged"] and v not in t["in"] and v not in small):
            break
        room, part, taken, count = pool["spread"] * rules["unstake_cap_bps"] // 10**4, pool["spread"] // max(1, len(t["in"])), 0, 0
        order = sorted((v for v in left if v in t["judged"]), key=lambda v: (t["judged"][v]["raw"], v))
        for v in order:
            above = left[v] - (part if v in t["in"] else 0)
            take = min(above, room)
            if above <= DUST or take <= 0:
                continue
            left[v], room, free = left[v] - take, room - take, free + take
            if v not in t["in"] and v not in small:
                taken, count = taken + take, count + 1
                who.setdefault(v, [epoch, epoch])[1] = epoch
        for v in reversed(order):
            give = min(part - left[v], free) if v in t["in"] else 0
            if give > DUST:
                left[v], free = left[v] + give, free - give
        if count:
            cycles.append({"scoring_epoch": epoch, "validators": count, "sol": taken // 10**9})
    return who, cycles


def saved(pool, who, scorings):
    """{vote: epoch}: who has no place at the first of these scorings and has one again at the one of this epoch, before its stake was taken.
    pool, scorings: see queue(), who: what it returned."""
    (_, first), *later_on = scorings
    out = {}
    for v, lamports in pool["stake"].items():
        if lamports >= SMALL and v in first["judged"] and v not in first["in"] and v not in who:
            again = next((epoch for epoch, t in later_on if v in t["in"]), None)
            if again:
                out[v] = again
    return out


def forecast(histories, cluster, rules, cycle, epoch, pool=None):
    """What the next scoring will say if everybody goes on as now, and how good such a forecast was last time."""
    listed = [v for v in cycle["listed"] if v in histories]
    first, ahead = cycle["next_cycle_epoch"], max(1, cycle["next_cycle_epoch"] - epoch)
    known = {}

    def scoring(n):
        to = first + n * rules["scoring_every"]
        if to not in known:
            known[to] = standings({v: later(h, epoch, to) for v, h in histories.items()}, cluster, rules, listed, to)
        return to, known[to]

    tables = [scoring(n) for n in range(TABLES)]
    then = tables[0][1]
    people = {}
    for v, j in then["judged"].items():
        row = {"rank": then["rank"].get(v), "place": v in then["in"], "failed": j["failed"]}
        row.update({k: j[k] for k in ("commission_max", "mev_commission_avg", "age", "bam_epochs")})
        people[v] = {"at_scoring": row}
        if v not in then["in"]:
            # nobody has to be better than itself: who has the last place at one of them has a place
            way = way_in(histories[v], cluster, rules, epoch, [(to, None if t["last_vote"] == v else t["last"]) for to, t in tables])
            if way:
                best = way.pop("best")
                table = dict(tables)[way["epoch"]]
                way["rank"] = 1 + sum(table["judged"][u]["raw"] > best for u in table["rank"] if u != v and not table["judged"][u]["failed"])
                stake = max(histories[v][2].items())[1][10]
                if v not in then["rank"] and stake < rules["stake_min"]:
                    way["stake_sol_min"] = rules["stake_min"] // 10**9
            people[v]["way"] = way

    who, cycles = queue(pool, rules, (scoring(n) for n in range(QUEUE_CYCLES))) if pool else ({}, None)
    for v, epochs in who.items():
        people[v]["at_scoring"]["leaves"] = epochs
    for v, again in (saved(pool, who, sorted(known.items())) if pool else {}).items():
        people[v]["at_scoring"]["back"] = again

    # the same forecast, made as many epochs before the last scoring, against what the rules said then
    was, seen = cycle["epoch"], cycle["epoch"] - ahead
    old = {v: back_to(h, seen, epoch) for v, h in histories.items()}
    old_cluster = {e: x if e < seen else (x[0], NONE64) for e, x in cluster.items() if e <= seen}
    guessed = standings({v: later(h, seen, was) for v, h in old.items()}, old_cluster, rules, listed, was)["in"]
    real = standings({v: back_to(h, was, epoch) for v, h in histories.items()}, cluster, rules, listed, was)["in"]

    # the last place over time, as if every one of these epochs had been a scoring with the places of the next one
    history = []
    for e in range(epoch - LINE_EPOCHS, epoch + 1):
        t = standings({v: back_to(h, e, epoch) for v, h in histories.items()}, cluster, rules, listed, e)
        cuts = sum(1 for v in listed for r, before in [(histories[v][2].get(e), histories[v][2].get(e - 1))]
                   if r and before and NONE16 not in (r[1], before[1]) and r[1] < before[1])
        history.append({"epoch": e, "eligible": t["eligible"], "last_place": line(t["last"]), "mev_cuts": cuts})
    return {"eligible": then["eligible"], "last_place": line(then["last"]), "validators": people,
            "later": [{"epoch": to, "eligible": t["eligible"], "last_place": line(t["last"])} for to, t in tables[1:]],
            "history": history, "tried": {"scoring_epoch": was, "epochs_ahead": ahead, "right": len(guessed & real), "of": len(real)},
            "leaving": {"cap_sol": pool["spread"] * rules["unstake_cap_bps"] // 10**13, "taken_sol": pool["taken"] // 10**9, "cycles": cycles} if pool else None}


def check(histories, cluster, rules, cycle, epoch, pool=None):
    """The last scoring repeated and compared, and the outlook. cycle: parse_steward_state() of pools_fetch.py.
    histories: {vote: read_history()}, of the pool and of anybody else. pool: what queue() wants, with "taken", the stake
    that the program has taken back for the score since the last scoring; without it nothing is said about the stake."""
    failed, same = {}, 0
    compared = [v for v in cycle["validators"] if v in histories]
    for vote in compared:
        score, raw, _ = cycle["validators"][vote]
        j = judge(histories[vote], cluster, rules, cycle["epoch"])
        # the age has grown since then, everything else has to be the same
        if j and (j["raw"] ^ raw) & ~AGE_BITS == 0 and bool(j["failed"]) == (score == 0):
            same += 1
            failed[vote] = j["failed"]
    match = round(100 * same / len(compared), 2) if compared else 0.0
    out = {"cycle": cycle["epoch"], "epoch": epoch, "compared": len(compared), "match_pct": match, "failed": failed, "next": None}
    if match < MATCH_MIN_PCT:
        return out
    today = standings(histories, cluster, rules, cycle["listed"], epoch)
    ahead = forecast(histories, cluster, rules, cycle, epoch, pool)
    people = ahead.pop("validators")
    out["next"] = {
        "scoring_epoch": cycle["next_cycle_epoch"], "places": rules["places"], "eligible": today["eligible"], "last_place": line(today["last"]),
        "rules": {"commission_max": rules["commission_max"], "mev_commission_max": rules["mev_max_bps"] / 100,
                  "historical_commission_max": rules["historical_commission_max"], "window_epochs": rules["commission_range"],
                  "bam_epochs_min": rules["bam_epochs_min"], "bam_window": rules["bam_window"],
                  "votes_ratio_min_pct": round(100 * rules["votes_ratio_min"], 2), "unstake_cap_pct": rules["unstake_cap_bps"] / 100,
                  "stake_sol_min": rules["stake_min"] // 10**9, "scoring_progress": rules["scoring_progress"]},
        "at_scoring": ahead,
        "validators": {v: {"rank": today["rank"].get(v), "place": v in today["in"], **{k: x for k, x in j.items() if k != "raw"}, **people[v]}
                       for v, j in today["judged"].items()},
    }
    return out
