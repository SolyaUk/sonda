"""How far finality is behind: one moment says 0 or 1, an hour says more."""

import pytest

import solana_analyzer as sa


@pytest.fixture
def analyzer(monkeypatch):
    kept, clock = {}, [1_798_000_000.0]
    a = object.__new__(sa.SolanaNetworkAnalyzer)
    a.cluster = "mainnet-beta"
    a.api_cache = type("Cache", (), {"get": lambda _, source, key, ttl: kept.get(source), "set": lambda _, source, key, doc: kept.update({source: doc})})()
    monkeypatch.setattr(sa.time, "time", lambda: clock[0])
    a.clock, a.kept = clock, kept
    return a


def test_one_moment_is_chance_and_an_hour_is_not(analyzer):
    none = {"finality_lag_slots_avg": None, "finality_ms_avg": None}
    for i in range(9):
        assert analyzer._chain_finality(1 + i % 2, 0.05, 200.0) == none                       # too few to say anything
        analyzer.clock[0] += 60
    for i in range(11):
        out = analyzer._chain_finality(1 + (i + 1) % 2, 0.05, 200.0)
        analyzer.clock[0] += 60
    assert out == {"finality_lag_slots_avg": 1.2, "finality_ms_avg": 250}                     # 1.5, and a quarter of a slot went by between the two answers
    assert analyzer._chain_finality(None, 0, None) == out                                     # a scan without an answer changes nothing
    analyzer._chain_finality(5000, 0.05, 200.0)                                               # one server that was stuck for a moment does not either
    assert analyzer._chain_finality(1, 0.05, 200.0)["finality_lag_slots_avg"] <= 1.3
    analyzer.clock[0] += 3601
    assert analyzer._chain_finality(1, 0.05, 200.0) == none and len(analyzer.kept["chain_lag_hist"]) == 1


def test_it_is_never_less_than_nothing(analyzer):
    for _ in range(10):
        out = analyzer._chain_finality(0, 0.05, 200.0)
    assert out == {"finality_lag_slots_avg": 0, "finality_ms_avg": 0}
