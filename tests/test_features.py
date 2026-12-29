"""Feature gates of the runtime: what waits, what is on, and what only looks like a gate."""
import pytest

import solana_analyzer as sa

GATE = lambda k: f"Gate{k:040}"
NAMES = {GATE(k): f"Feature {k}" for k in range(150)}
STRANGER = "SomebodysOwnKey" + "1" * 28


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    """(run, gates): run(name of the cluster) gives `features` for the accounts in gates, {id: slot since which it is on, None = not yet}."""
    monkeypatch.setenv("HOME", str(tmp_path))
    gates, catalog = {GATE(k): 1000 + k for k in range(140)}, dict(NAMES)

    def run(name="mainnet-beta", texts=None):
        a = sa.SolanaNetworkAnalyzer(cluster=name)
        a.genesis_hash, a.current_epoch, a.current_slot, a.slot_index, a.slots_in_epoch = "5eykt4UsFv8P", 1128, 487_300_000, 4_000, 432_000
        a._feature_gates = lambda: [{"id": k, "status": "active" if slot else "pending", "activation_slot": slot} for k, slot in gates.items()]
        a._cli_feature_table = lambda max_age_s: {k: ["active", "1", text] for k, text in catalog.items()}
        a._agave_feature_names = lambda: {}
        if texts:
            monkeypatch.setattr(sa.upgrades, "load", lambda data_dir: {"texts": texts})
            a.data_dir = str(tmp_path)
        a._fetch_features()
        return a.features
    return run, gates, catalog


def test_an_account_that_no_release_knows_is_not_a_feature_that_waits(cluster):
    run, gates, catalog = cluster
    gates[GATE(149)] = None                       # in the catalog, opens with the next epoch
    gates[STRANGER] = None                        # anybody can make one
    f = run()
    assert (f["total_count"], f["active_count"], f["pending_count"]) == (141, 140, 1)
    assert [p["id"] for p in f["pending"]] == [GATE(149)] and f["pending"][0]["description"] == "Feature 149"
    assert f["unknown"] == [STRANGER]


def test_a_gate_that_only_a_newer_release_knows_waits_like_the_others(cluster):
    run, gates, catalog = cluster
    new = "NewestGate" + "1" * 33
    gates[new] = None
    assert run()["unknown"] == [new]
    f = run(texts={new: "SIMD-0999: Something new"})
    assert f["unknown"] == [] and f["pending"] == [{"id": new, "description": "SIMD-0999: Something new", "activation_epoch": None}]


def test_a_fork_has_gates_of_its_own_and_without_a_catalog_nobody_is_judged(cluster):
    run, gates, catalog = cluster
    gates[STRANGER] = None
    assert run("alpenglow-community")["pending_count"] == 1
    catalog.clear()
    f = run()
    assert f["unknown"] == [] and f["pending_count"] == 1
