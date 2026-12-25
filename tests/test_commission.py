"""The commission: when it has changed, and what the rewards of the next epochs will pay (SIMD-0249)."""

import json
from types import SimpleNamespace

import epochs
import network_events
import solana_analyzer


def seen(*rows):
    """Our own snapshots, one at the start of each epoch: (epoch, commission, commission on MEV in basis points)"""
    return [(e, SimpleNamespace(commission=c, mev=m)) for e, c, m in rows]


def test_a_change_belongs_to_the_epoch_in_which_it_was_made():
    """The accounts were read while 1123 was running. The snapshot from the start of 1124 is the first one with the new number,
    and tomorrow, when the accounts are read again, the chain will name 1123."""
    today = epochs.commissions([[612, 5, 0], [1123, 5, 0]], seen((1122, 5, 0), (1123, 5, 0), (1124, 9, 0)))
    tomorrow = epochs.commissions([[612, 5, 0], [1123, 9, 0], [1124, 9, 0]], seen((1123, 5, 0), (1124, 9, 0), (1125, 9, 0)))
    assert today["commission"] == tomorrow["commission"] == [[1123, 5, 9]]
    assert today["commission_record"]["last_raise"] == [1123, 5, 9]


def test_without_the_chain_our_snapshots_are_all_there_is():
    assert epochs.commissions([], seen((5, 1, None), (6, 2, None)))["commission"] == [[6, 1, 2]]


def ahead(tmp_path, now, rates, epoch=1124, file_epoch=1124):
    """What the analyzer says. now: {vote: commission on chain}, rates: {vote: [at the start of 1123, at the start of 1124]}"""
    folder = tmp_path / "epochs" / "mainnet-beta"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "rates.json").write_text(json.dumps({"meta": {"genesis": "G"}, "epoch": file_epoch, "commission": rates}))
    a = solana_analyzer.SolanaNetworkAnalyzer.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.data_dir, a.cluster, a.current_epoch, a.genesis_hash, a.commission_ahead = str(tmp_path), "mainnet-beta", epoch, "G", None
    a.records = [SimpleNamespace(is_validator=True, vote_account=v, commission=c, stake_percentage=0.5, commission_ahead=None) for v, c in now.items()]
    a._attach_commission_ahead()
    return {r.vote_account: r.commission_ahead for r in a.records if r.commission_ahead}, a.commission_ahead


def test_the_rewards_of_an_epoch_are_paid_with_the_commission_from_the_start_of_the_epoch_before(tmp_path):
    each, all_of_them = ahead(tmp_path, {"same": 5.0, "raised yesterday": 95.0, "raised today": 7.5, "cut": 0.0, "new": 3.0, "came today": 4.0},
                              {"same": [5.0, 5.0], "raised yesterday": [0.0, 95.0], "raised today": [5.0, 5.0], "cut": [5.0, 0.0], "new": [None, 3.0]})
    assert each == {"raised yesterday": {"from_pct": 0, "to_pct": 95, "from_epoch": 1125, "pays": [0, 95, 95]},
                    "raised today": {"from_pct": 5, "to_pct": 7.5, "from_epoch": 1126, "pays": [5, 5, 7.5]},
                    "cut": {"from_pct": 5, "to_pct": 0, "from_epoch": 1125, "pays": [5, 0, 0]}}
    assert all_of_them == {"epoch": 1124, "raises": {"validators": 2, "stake_pct": 1.0}, "cuts": {"validators": 1, "stake_pct": 0.5}}


def test_up_and_down_again(tmp_path):
    each, _ = ahead(tmp_path, {"a": 0.0, "b": 0.0}, {"a": [0.0, 100.0], "b": [100.0, 50.0]})
    assert each["a"] == {"from_pct": 0, "to_pct": 0, "from_epoch": 1126, "pays": [0, 100, 0]} and each["b"]["pays"] == [100, 50, 0]


def test_nothing_is_said_until_the_new_epoch_is_known(tmp_path):
    assert ahead(tmp_path, {"a": 9.0}, {"a": [5.0, 5.0]}, epoch=1125) == ({}, None)


def test_the_analyzer_gets_what_it_needs_from_the_snapshots():
    row = lambda c: SimpleNamespace(commission=c)
    cluster = SimpleNamespace(epochs=[1122, 1123, 1124], rows=[{}, {"a": row(5.0), "gone": row(1.0)}, {"a": row(9.0), "new": row(3.0), "unknown": row(None)}], meta=lambda: {"genesis": "G"})
    assert epochs.rates(cluster) == {"meta": {"genesis": "G"}, "epoch": 1124, "commission": {"a": [5.0, 9.0], "new": [None, 3.0]}}
    cluster.epochs[1] = 1121                                                                                     # an epoch is missing: then we do not know
    assert epochs.rates(cluster)["commission"] == {}


def test_the_channel_warns_while_there_is_time_to_leave():
    before = {"epoch": 1123, "fees": {"a": [0, 0.5], "b": [5, 0.25], "c": [5, 1.0], "d": [10, 3.0]}}
    now = {"epoch": 1124, "fees": {"a": [95, 0.5], "b": [7, 0.25], "c": [5, 1.0], "d": [0, 3.0], "new": [100, 1.0]}}
    line, = network_events.raised(now, before)
    assert line == ("⚠️ 2 validators with 0.75% of stake raised the commission, the highest to 95%. The rewards of epoch 1125 are the first to pay it: "
                    "stake that is deactivated during this epoch does not.")
    line, = network_events.raised({**now, "fees": {"b": [7, 0.25]}}, before)
    assert line.startswith("⚠️ 1 validator with 0.25% of stake raised the commission from 5% to 7%.")
    assert network_events.raised({**now, "fees": before["fees"]}, before) == [] and network_events.raised({**now, "epoch": 1125}, before) == []
    assert network_events.raised(now, {"epoch": 1123}) == []                                                     # the memory of the version before
