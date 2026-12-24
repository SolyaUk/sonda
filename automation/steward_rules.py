#!/usr/bin/env python3
"""
steward_rules.py - the rules by which the steward of the Jito pool scores validators (v1.0, 2026-12-24)

Once in ten epochs the steward scores the validators of the pool, zeroes everybody who fails one of
its rules and gives a share of the pool to the best of the rest. The scores stay on chain, the reasons
do not, and nobody is told beforehand. This file repeats validator_score() of the program (stakenet,
programs/steward/src/score.rs) on the same accounts: the parameters and the blacklist from the steward
Config, the ValidatorHistory of every validator, the ClusterHistory. So SONDA can tell an operator
  - which rules the validator failed at the last scoring,
  - what the scoring would say if it ran today: the rules, the rank, a place or not.

It proves itself. The last scoring is repeated as well and compared with the scores on chain; on
2026-12-24 all 627 came out the same, to the last bit. A reason is given only to a validator whose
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
AUTHORITY_OK = (2, 3, 255)        # OldJitoLabs, TipRouter, unset

CONFIG_BLACKLIST = 8 + 5 * 32     # discriminator, five pubkeys; one bit per index of ValidatorHistory
CONFIG_BLACKLIST_LEN = 313 * 8
PARAMETERS = {                    # offset inside Parameters (repr(C)), struct format
    "mev_range": (0, "<H"), "credits_range": (2, "<H"), "commission_range": (4, "<H"), "mev_max_bps": (6, "<H"),
    "votes_ratio_min": (8, "<d"), "commission_max": (24, "<B"), "historical_commission_max": (25, "<B"),
    "places": (32, "<I"), "bam_epochs_min": (98, "<B"), "bam_window": (99, "<B"), "migration_epoch": (100, "<H"),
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


def check(histories, cluster, rules, cycle, epoch):
    """The last scoring repeated and compared, and the outlook. cycle: parse_steward_state() of pools_fetch.py.
    histories: {vote: read_history()}, of the pool and of anybody else."""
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
    today = {v: judge(h, cluster, rules, epoch) for v, h in histories.items()}
    today = {v: j for v, j in today.items() if j}
    listed = [v for v in cycle["listed"] if v in today]
    order = sorted(listed, key=lambda v: (bool(today[v]["failed"]), -today[v]["raw"], v))
    rank = {v: i for i, v in enumerate(order, 1)}
    passed = sum(not today[v]["failed"] for v in listed)
    last = today[order[min(passed, rules["places"]) - 1]] if passed else None
    out["next"] = {
        "scoring_epoch": cycle["next_cycle_epoch"], "places": rules["places"], "eligible": passed,
        "last_place": {k: last[k] for k in ("commission_max", "mev_commission_avg", "age")} if last and passed >= rules["places"] else None,
        "rules": {"commission_max": rules["commission_max"], "mev_commission_max": rules["mev_max_bps"] / 100,
                  "historical_commission_max": rules["historical_commission_max"], "window_epochs": rules["commission_range"],
                  "bam_epochs_min": rules["bam_epochs_min"], "bam_window": rules["bam_window"],
                  "votes_ratio_min_pct": round(100 * rules["votes_ratio_min"], 2)},
        "validators": {v: {"rank": rank.get(v), "place": v in rank and not j["failed"] and rank[v] <= rules["places"],
                           **{k: x for k, x in j.items() if k != "raw"}} for v, j in today.items()},
    }
    return out
