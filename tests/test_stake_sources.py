"""Who delegates the stake, and does it go where others are not."""

import gzip
import json
import threading

import pytest
import source_watch
import stake_sources


def test_labels_of_one_house_are_added_up():
    stake, parts = stake_sources.of_row({"activated_stake": 1000, "stake_pools": {"JITO": 100, "JITO_DIRECTED": 50, "FOUNDATION": 300, "UNK_59L2": 20, "BLAZESTAKE": 0.001}})
    assert stake == 1000
    assert parts == {"Solana Foundation": 300, "Jito": 150, "Unnamed 59L2": 20}          # crumbs that a pool has left behind are nothing


def test_the_shares_of_a_validator():
    short = stake_sources.short(1123, 1000, {"Solana Foundation": 300, "Jito": 150, "Unnamed 59L2": 20})
    assert (short["foundation_pct"], short["pools_pct"], short["others_pct"]) == (30, 15, 55)     # nobody knows who the unnamed one is
    assert short["largest"] == ["Solana Foundation", 30]
    assert stake_sources.short(1123, 1000, {"Jito": 150, "Unnamed 59L2": 700})["largest"] == [None, 70] and stake_sources.short(1123, 1000, {})["largest"] is None


def test_the_history_adds_the_pools_up():
    assert set(stake_sources.short(1123, 1000, {"Jito": 150, "BlazeStake": 200})) == {"epoch", "foundation_pct", "pools_pct", "others_pct", "largest"}
    past, places = stake_sources.Past(), {f"v{i}": (f"Host {i % 7}", "DE" if i % 2 else "JP") for i in range(20)}
    for e in range(1000, 1004):
        past.add(e, "2026-01-01", {f"v{i}": [1000, 1, {"FOUNDATION": 100 if i < 10 else 0, "JITO": 200, "BLAZESTAKE": 50, "UNK_59L2": 5}] for i in range(20)}, places)
    history = past.history()
    assert history["foundation"]["stake_sol"] == [1000] * 4 and history["pools"]["stake_sol"] == [5000] * 4 and history["others"]["stake_sol"] == [14_000] * 4
    assert history["foundation"]["validators"] == [10] * 4 and None not in history["foundation"]["shared_fate_pct"] + history["foundation"]["effect"]


def rows(pool_goes_to):
    """Ten validators in one crowded place and ten each in a place of its own; a pool delegates to five of one kind."""
    crowd = [{"stake": 100_000, "place": ("Big", "DE", "Frankfurt am Main", "EU")} for _ in range(10)]
    lonely = [{"stake": 100_000, "place": (f"Host {i}", f"X{i}", f"City {i}", "AS")} for i in range(10)]
    chosen = (crowd if pool_goes_to == "crowd" else lonely)[:5]
    return [{**r, "parts": {"Pool": 50_000} if r in chosen else {}, "participant": False, "top": False} for r in crowd[:5] + crowd[5:] + lonely]


@pytest.mark.parametrize("where, spreads", [("crowd", False), ("lonely", True)])
def test_a_source_spreads_the_network_or_draws_it_together(where, spreads):
    network = [dict(r, place=(*r["place"][:2], r["place"][2], r["place"][3])) for r in rows(where)]
    _, table = stake_sources.network(network)
    pool = next(s for s in table["sources"] if s["name"] == "Pool")
    assert (pool["shared_fate_pct"] < table["network"]["shared_fate_pct"]) == spreads
    assert (pool["effect"] < 0) == spreads


def test_what_became_of_validators_that_the_foundation_has_left():
    past = stake_sources.Past()
    for i in range(20):                                                                  # one record every ten days
        with_it = 30_000 if i < 8 else 0
        kept = {"lives": [70_000 + with_it, 1, {"FOUNDATION": with_it}],
                "stops later": [2_000 + with_it, int(i < 14), {"FOUNDATION": with_it}],
                "stops at once": [1_000 + with_it, int(i < 8), {"FOUNDATION": with_it}],
                "still has it": [40_000, 1, {"FOUNDATION": 30_000}]}
        past.add(1000 + i, "2026-01-01", kept)
    result = past.left_alone(lambda epoch: (epoch - 1000) * 10)
    assert (result["left"], result["together"], result["stayed"], result["vote_now"]) == (3, 1, 2, 1)
    assert result["all"]["30d"] == {"of": 2, "vote_pct": 100.0} and result["all"]["90d"] == {"of": 2, "vote_pct": 50.0}
    assert result["all"]["365d"]["of"] == 0                                              # nobody left so long ago


def test_a_part_of_an_epoch_is_not_kept(tmp_path):
    row = {"activated_stake": 1000, "vote_credits": 5, "stake_pools": {"JITO": 100}}
    assert not stake_sources.save(tmp_path, 1123, [{**row, "vote_account_pubkey": f"v{i}"} for i in range(100)])
    assert stake_sources.save(tmp_path, 1123, [{**row, "vote_account_pubkey": f"v{i}"} for i in range(500)])
    assert stake_sources.kept(tmp_path) == [1123]


def test_the_watch_lists_the_accounts_that_are_closed_today(root, tmp_path):
    """Who had stake once and is in no other list: with these keys the history of the past can be completed."""
    known = next(iter(json.loads(gzip.decompress((root / "automation" / "past" / "stays.json.gz").read_bytes()))["stays"]))
    row = lambda vote: {"vote_account_pubkey": vote, "activated_stake": 80_000, "stake_pools": {"JITO": 500}, "vote_credits": 1}
    for i in range(12):
        there = [known, "gone"] if 2 <= i <= 5 else [known]
        assert stake_sources.save(tmp_path / "stake_sources", 613 + 4 * i, [row(vote) for vote in there + [f"other{k}" for k in range(320)]])
    doc = source_watch.SourceWatch(tmp_path, threading.Event()).build([613 + 4 * i for i in range(12)])["closed_accounts"]
    assert doc["votes"]["gone"] == [621, 633] and doc["votes"]["other7"] == [613, 657] and known not in doc["votes"] and len(doc["votes"]) == 321
