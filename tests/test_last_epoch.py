"""The last epoch counts when its figures are final: Jito writes them for the last time after the epoch has ended."""

import json

import pytest

import validator_series as series

NONE = series.chain.NONE64
EPOCH, BEGAN = 1131, 1_798_806_270
NETWORK = {1129: (1000, 900), 1130: (1000, 1000), 1131: (1000, NONE)}
STARTS = {1130: BEGAN - 93_000, 1131: BEGAN}


def accounts(*rewards):
    row = lambda sol: (None,) * 9 + (sol,)
    return {f"validator {i}": {1129: row(300), **({1130: row(sol)} if sol else {})} for i, sol in enumerate(rewards)}


def last(rewards, minutes, network=NETWORK, starts=STARTS):
    return series.last_whole(accounts(*rewards), network, starts, EPOCH, BEGAN + 60 * minutes)


def test_it_waits_for_the_last_copy():
    assert last((300, 300, 300), 14) == 1129                                     # nine tenths: the copy of before the end
    assert last((333, 333, 333), 40) == 1130
    assert last((500, 485, None), 14) == 1130                                    # one of them has not voted, the others have what there was


def test_it_does_not_wait_for_ever():
    assert last((300, 300, 300), 299) == 1129 and last((300, 300, 300), 301) == 1130
    assert last((300, 300, 300), 14, starts={}) == 1130                          # nobody knows when it began


def test_before_the_network_has_said_what_it_paid():
    missing = {1129: (1000, 900), 1130: (1000, NONE)}
    assert last((333, 333, 333), 14, missing) == last((333, 333, 333), 14, {}) == 1129


def test_it_asks_again_soon_and_not_after_six_hours(tmp_path):
    config = {"paths": {"data_dir": str(tmp_path)}}
    assert not series.settled(config)
    path = series.memory(config)
    path.parent.mkdir(parents=True, exist_ok=True)
    for known, done in (({"method": series.METHOD, "waits": False}, True), ({"method": series.METHOD}, True), ({"method": series.METHOD, "waits": True}, False), ({"method": 1}, False)):
        path.write_text(json.dumps(known))
        assert series.settled(config) is done


@pytest.fixture(autouse=True)
def nothing_outside(monkeypatch):
    monkeypatch.setattr(series.time, "time", lambda: pytest.fail("the clock of today has nothing to say here"))
