"""When the stake of a validator without a place in the pool of Jito goes: the queue of steward_rules.py and the accounts behind it."""
import struct

import pools_fetch as P
import steward_rules as R

SOL = 10**9
RULES = {"unstake_cap_bps": 375}


def table(raws, places):
    """standings() of made-up validators: the best `places` of them are in."""
    order = sorted(raws, key=lambda v: -raws[v])
    return {"judged": {v: {"raw": r} for v, r in raws.items()}, "in": set(order[:places])}


def test_the_lowest_score_gives_first_and_a_scoring_takes_only_so_much():
    raws = {"a": 9, "b": 8, "c": 3, "d": 2, "e": 1}
    pool = {"stake": {v: 200 * SOL for v in raws}, "spread": 8000 * SOL, "taken": 0}      # 300 SOL a scoring
    who, cycles = R.queue(pool, RULES, [(1130 + 10 * n, table(raws, 2)) for n in range(6)])
    assert who == {"e": [1130, 1130], "d": [1130, 1140], "c": [1140, 1140]}
    assert cycles == [{"scoring_epoch": 1130, "validators": 2, "sol": 300}, {"scoring_epoch": 1140, "validators": 2, "sol": 300}]


def test_a_place_won_back_in_time_saves_the_stake():
    first, then = {"a": 9, "b": 8, "c": 3, "d": 2, "e": 1}, {"a": 9, "b": 1, "c": 8, "d": 2, "e": 0}
    pool = {"stake": {v: 300 * SOL for v in first}, "spread": 1500 * SOL, "taken": 0}
    who, cycles = R.queue(pool, {"unstake_cap_bps": 2000}, [(1130, table(first, 2))] + [(1140 + 10 * n, table(then, 2)) for n in range(5)])
    # c is in again before its turn comes; b had a place at the next scoring and loses it at the one after
    assert who == {"e": [1130, 1130], "b": [1140, 1140], "d": [1150, 1150]}
    assert [c["validators"] for c in cycles] == [1, 1, 1]
    assert R.saved(pool, who, [(1130, table(first, 2)), (1140, table(then, 2))]) == {"c": 1140}


def test_who_has_nothing_from_the_pool_neither_loses_nor_saves_it():
    first, then = {"a": 9, "b": 8, "c": 3, "d": 2, "e": 1}, {"a": 9, "b": 1, "c": 8, "d": 2, "e": 0}
    pool = {"stake": {"a": 300 * SOL, "b": 300 * SOL, "c": 40 * SOL, "d": 300 * SOL, "e": 60 * SOL}, "spread": 1000 * SOL, "taken": 0}
    scorings = [(1130, table(first, 2))] + [(1140 + 10 * n, table(then, 2)) for n in range(5)]
    who, cycles = R.queue(pool, {"unstake_cap_bps": 2000}, scorings)                      # 200 SOL a scoring
    assert who == {"d": [1130, 1160], "b": [1140, 1150]} and cycles[0] == {"scoring_epoch": 1130, "validators": 1, "sol": 140}   # 60 of the 200 were those of e
    assert R.saved(pool, who, scorings) == {}


def test_what_was_taken_goes_to_the_best_whose_part_is_not_full():
    first, then = {"a": 9, "b": 8, "c": 3}, {"a": 9, "b": 1, "c": 8}
    pool = {"stake": {"a": 400 * SOL, "b": 300 * SOL, "c": 300 * SOL}, "spread": 1000 * SOL, "taken": 0}                 # a part is 500 SOL
    who, cycles = R.queue(pool, {"unstake_cap_bps": 3000}, [(1130, table(first, 2))] + [(1140 + 10 * n, table(then, 2)) for n in range(5)])
    # of the 300 SOL of c 100 go to a and 200 to b, which has 500 to give after it has lost its place
    assert who == {"c": [1130, 1130], "b": [1140, 1150]} and [c["sol"] for c in cycles] == [300, 300, 200]


def test_what_is_above_the_part_of_a_place_goes_with_the_same_allowance():
    raws = {"a": 9, "rich": 1, "c": 0}
    pool = {"stake": {"a": 100 * SOL, "rich": 4200 * SOL, "c": 250 * SOL}, "spread": 8000 * SOL, "taken": 0}      # a part is 4000 SOL
    who, cycles = R.queue(pool, RULES, [(1130 + 10 * n, table(raws, 2)) for n in range(5)])
    assert who == {"c": [1130, 1130]} and cycles == [{"scoring_epoch": 1130, "validators": 1, "sol": 250}]
    # a lower score than c: the rich one uses most of the allowance first
    raws = {"a": 9, "b": 8, "rich": 7, "c": 7.5}
    pool = {"stake": {"rich": 2900 * SOL, "a": 1 * SOL, "b": 1 * SOL, "c": 250 * SOL}, "spread": 8000 * SOL, "taken": 0}
    who, _ = R.queue(pool, RULES, [(1130, {**table(raws, 2), "in": {"a", "b", "rich"}})] + [(1140 + 10 * n, {**table(raws, 2), "in": {"a", "b", "rich"}}) for n in range(5)])
    assert who == {"c": [1130, 1140]}


def test_dust_and_nobody_waiting():
    raws = {"a": 9, "b": 8, "c": 3}
    assert R.queue({"stake": {"a": 5 * SOL, "b": 5 * SOL, "c": SOL}, "spread": 8000 * SOL, "taken": 0}, RULES, [(1130 + 10 * n, table(raws, 2)) for n in range(9)]) == ({}, [])


def accounts(active, chosen, applied, total, taken=5 * SOL):
    vlist = bytes([2]) + struct.pack("<II", 5000, len(active))
    for i, lamports in enumerate(active):
        vlist += struct.pack("<QQQQIIB", lamports, 0, 7, 0, 0, 0, 0) + bytes([i + 1]) * 32
    state = bytearray(P.STEWARD_STATE_SIZE)
    struct.pack_into("<Q", state, 142576, taken)
    directed = bytearray(P.STEWARD_DIRECTED_SIZE)
    for i, lamports in chosen.items():
        struct.pack_into("<Q", directed, 88 + 96 * 5000 + 8 * i, lamports)
    for i, lamports in enumerate(applied):
        struct.pack_into("<Q", directed, 88 + 96 * i + 40, lamports)
    pool = bytearray(611)
    struct.pack_into("<Q", pool, 258, total)
    owner = P.STEWARD_PROGRAM
    return {P.STEWARD_STATE: (bytes(state), owner), P.POOLS["jito"][1]: (vlist, "x"), P.POOLS["jito"][0]: (bytes(pool), "x"), P.STEWARD_DIRECTED: (bytes(directed), owner)}


class Rpc:
    def __init__(self, known):
        self.known = known

    def accounts_raw(self, keys):
        return [self.known[k] for k in keys]


def test_the_stake_that_holders_direct_themselves_is_not_counted():
    base = P.STAKE_ACCOUNT_BASE
    known = accounts([100 * SOL + base, 900 * SOL + base, base], {1: 700 * SOL}, [0, 700 * SOL], 1020 * SOL + 3 * base)
    got = P.read_spread(Rpc(known))
    votes = [P.b58encode(bytes([i]) * 32) for i in (1, 2, 3)]
    assert got == {"stake": dict(zip(votes, (100 * SOL, 200 * SOL, 0))), "spread": 320 * SOL, "taken": 5 * SOL}


def test_another_layout_is_not_read():
    import pytest
    known = accounts([100 * SOL], {}, [], 100 * SOL)
    for key, change in ((P.STEWARD_DIRECTED, lambda b: b + b"\0"), (P.STEWARD_STATE, lambda b: b[:-1])):
        with pytest.raises(RuntimeError, match="layout"):
            P.read_spread(Rpc({**known, key: (change(known[key][0]), P.STEWARD_PROGRAM)}))
    with pytest.raises(RuntimeError, match="missing"):
        P.read_spread(Rpc({**known, P.STEWARD_DIRECTED: (None, None)}))
    with pytest.raises(RuntimeError, match="spreads"):
        P.read_spread(Rpc({**known, P.POOLS["jito"][0]: (bytes(611), "x")}))
