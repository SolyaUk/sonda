"""What of the rewards reaches the people who stake: ten epochs of a day each, in which the network pays one SOL for every hundred."""

import pytest

import validator_series as series

FIRST, LAST = 1101, 1110
YEAR = round(100 * (1.01 ** 365.25 - 1), 2)


@pytest.fixture(autouse=True)
def network(monkeypatch):
    monkeypatch.setattr(series.chain, "read_cluster", lambda raw: {e: (100, 1) for e in range(FIRST - 1, LAST + 2)})
    monkeypatch.setattr(series, "epoch_starts", lambda raw: {e: e * 86400 for e in range(FIRST - 1, LAST + 2)})


def validator(performance, commission=0, stake=1000, first=FIRST):
    n = len(performance)
    line = lambda x: x if isinstance(x, list) else [x] * n
    return {"from_epoch": first, "to_epoch": first + n - 1, "stake_sol": line(stake), "performance_pct": performance, "commission_pct": line(commission)}


def rewards(**validators):
    found = series.staker_rewards(validators, b"", FIRST - 1)
    assert (found["from_epoch"], found["to_epoch"], found["epochs"], found["epoch_days"], found["possible_apy_pct"]) == (FIRST, LAST, 10, 1.0, YEAR)
    return found["validators"]


def test_what_the_commission_leaves():
    got = rewards(free=validator([100] * 10), tenth=validator([100] * 10, 10), once=validator([100] * 10, [0] * 9 + [100]), all_of_it=validator([99] * 10, 100))
    assert got["free"] == [100, 100, YEAR, 10, 0]
    assert got["tenth"][:2] == got["once"][:2] == [90, 100]                     # a commission of 100% for one epoch out of ten is 10%
    assert got["all_of_it"] == [0, 99, 0, 10, 0]                                # it has earned something, and it keeps it


def test_an_epoch_without_a_vote_is_an_epoch_without_rewards():
    """It is not let in, so the chain cannot say how much it should have earned. Its stake was active all the same, and has got nothing."""
    got = rewards(half=validator([100, None] * 5), let_in=validator([100, 0] * 5), paid_for_others=validator([100, None] * 5, 10))
    assert got["half"] == got["let_in"] and got["half"][:2] == [50, 50] and got["half"][3:] == [10, 5]
    assert got["paid_for_others"][:2] == [45, 50]
    assert rewards(gone=validator([100, 100] + [None] * 8))["gone"][:2] == [20, 20]


def test_who_votes_no_more_brings_nothing():
    got = rewards(dark=validator([90] * 5 + [None] * 10, first=FIRST - 5))      # the last vote before the first of these epochs
    assert got["dark"] == [0, 0, 0, 10, 10]


def test_without_stake_there_is_nothing_to_lose():
    got = rewards(empty=validator([100] * 5 + [None] * 5, stake=[1000] * 5 + [0] * 5), unknown=validator([100] * 5 + [None] * 5, stake=[1000] * 5 + [None] * 5))
    assert got["empty"] == got["unknown"] == [100, 100, YEAR, 5, 0]


def test_a_newcomer_is_not_blamed_for_its_first_epoch():
    """Its stake is active an epoch before it is let in, or there is nothing yet to compare its first rewards with."""
    got = rewards(new=validator([None, 100, 100, 100], first=LAST - 3), too_new=validator([None, 100, 100], first=LAST - 2), never=validator([None] * 10))
    assert got["new"] == [100, 100, YEAR, 3, 0] and "too_new" not in got and "never" not in got


def test_hardly_any_epochs_say_nothing():
    assert series.staker_rewards({"a": validator([100] * 10)}, b"", LAST - 2) is None
