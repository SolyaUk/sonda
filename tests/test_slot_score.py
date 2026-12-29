"""How long a validator holds its slots: the score of the explorer of BAM, and the same score from Trillium when that explorer stops."""

import pytest
import solana_analyzer as sa


def trillium(vote, epoch, lasts, led=400, made=None):
    return {"vote_account_pubkey": vote, "epoch": epoch, "leader_slots": led, "blocks_produced": led if made is None else made, "slot_duration_ex_handoff_mean_ms": lasts}


def analyzer(explorer, rows, now=1128):
    """explorer: the epoch at which the explorer of BAM stands"""
    a = object.__new__(sa.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir, a.current_epoch, a.ibrl_epoch, a.ibrl_behind = "mainnet-beta", None, now, explorer, None
    a.records = [sa.NodeInfo(identity_pubkey=f"i{v}", ip_address="192.0.2.1", role="validator", is_validator=True, vote_account=v, stake_percentage=1.0) for v in ("a", "b", "c")]
    for r in a.records:
        r.ibrl = {**dict.fromkeys(sa.IBRL_FIELDS), "epoch": explorer, "ibrl_score": 77.0, "source": "bam"} if explorer else None
    a.trillium_data = {f"i{x['vote_account_pubkey']}": x for x in rows}
    a.bam_validators_api, a.rakurai_data, a.dz_multicast_groups, a.pools_meta, a.geo_data = {}, {}, [], None, {}
    return a


def test_the_formula():
    in_time = sa.slot_score(trillium("a", 1127, 203.5 - 16.45), 1127)
    assert (in_time["ibrl_score"], in_time["avg_slot_time_ms"], in_time["source"], in_time["low_sample"]) == (100.0, 203.5, "trillium", False)
    assert sa.slot_score(trillium("a", 1127, 180.0), 1127)["ibrl_score"] == 100.0                                    # faster is not better
    assert [sa.slot_score(trillium("a", 1127, 203.5 - 16.45 + more), 1127)["ibrl_score"] for more in (20, 40)] == [50.0, 25.0]
    skipped = sa.slot_score(trillium("a", 1127, 180.0, led=400, made=380), 1127)
    assert (skipped["ibrl_score"], skipped["slot_time_score"], skipped["blocks"], skipped["skipped_slots"]) == (95.0, 100.0, 380, 20)
    assert sa.slot_score(trillium("a", 1127, 180.0, led=36), 1127)["low_sample"] is True
    assert set(in_time) == set(sa.IBRL_FIELDS) and in_time["flagged"] is in_time["windows"] is in_time["slow_windows"] is None      # tests of the explorer, not known from here


def test_real_slots_of_epoch_1124():
    """what Trillium measured and what the explorer said of the same slots"""
    for lasts, score in ((236.95, 18.67), (207.74, 54.9), (256.76, 9.4), (187.10, 94.7), (186.94, 100.0)):
        assert sa.slot_score(trillium("a", 1124, lasts), 1124)["ibrl_score"] == pytest.approx(score, abs=6.5)


def test_without_a_slot_there_is_nothing_to_say():
    assert sa.slot_score(trillium("a", 1127, None, led=0, made=0), 1127) is None and sa.slot_score({}, 1127) is None
    nothing_measured = sa.slot_score(trillium("a", 1127, None, led=8, made=0), 1127)
    assert nothing_measured["ibrl_score"] is None and nothing_measured["skipped_slots"] == 8


def test_only_when_the_explorer_has_missed_two_epochs():
    rows = [trillium("a", 1127, 203.5 - 16.45 + 20), trillium("b", 1127, 180.0)]
    a = analyzer(1126, rows)
    a._score_slots()
    assert [r.ibrl["ibrl_score"] for r in a.records] == [77.0] * 3 and a.ibrl_epoch == 1126                          # it is only a little late
    a = analyzer(1125, rows)
    a._score_slots()
    assert [r.ibrl and r.ibrl["ibrl_score"] for r in a.records] == [50.0, 100.0, None] and (a.ibrl_epoch, a.ibrl_behind) == (1127, 1125)
    a = analyzer(None, rows)
    a._score_slots()
    assert a.records[0].ibrl["epoch"] == 1127                                                                        # it does not answer at all
    a = analyzer(1120, [])
    a._score_slots()
    assert a.ibrl_epoch == 1120 and a.records[0].ibrl["source"] == "bam"                                             # nor does Trillium


def test_the_snapshot_says_where_it_comes_from():
    a = analyzer(1124, [trillium("a", 1127, 203.5 - 16.45 + 20), trillium("b", 1127, 180.0)])
    a._score_slots()
    a._judge_sources()
    assert a.sources["ibrl"] == {"epoch": 1127, "changed": None, "max_epochs": 3, "max_days": None, "stale": False, "instead": "trillium", "explorer_epoch": 1124, "hidden": []}
    summary = a._ibrl_summary([r for r in a.records if r.ibrl])
    assert (summary["epoch"], summary["source"], summary["ibrl_score"], summary["flagged"], summary["slow_windows_pct"]) == (1127, "trillium", 75.0, None, None)
    a.geo_data = {"192.0.2.1": sa.GeolocationData(ip="192.0.2.1", country_code="NO", asn="AS1", city="Oslo")}
    assert a._ibrl_aggregates([r for r in a.records if r.ibrl])["by_country"] == {"NO": {"count": 2, "flagged": None, "avg_ibrl_score": 75.0, "avg_slot_time_score": 75.0, "avg_slot_time_ms": pytest.approx(209.975, abs=0.01)}}
    a = analyzer(1124, [])
    a._judge_sources()
    assert a.sources["ibrl"]["stale"] and not any(r.ibrl for r in a.records)                                         # neither of the two: nothing old is shown
