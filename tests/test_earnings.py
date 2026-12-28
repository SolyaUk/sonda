"""Does a validator pay for its ticket: what comes in, epoch by epoch, on numbers that can be checked by hand."""

import json
import os
import threading
from types import SimpleNamespace

import earnings
import solana_analyzer
import source_watch
import steward_rules as chain

NONE = chain.NONE64


def entry(epoch, stake, rewards, commission, mev=0):
    """An entry of ValidatorHistory as read_history() gives it: SOL and percent in, lamports and basis points out"""
    row = [0] * 11
    row[0], row[1], row[3], row[9], row[10] = epoch, mev * 100, commission, rewards if rewards == NONE else round(rewards * 1e9), round(stake * 1e9)
    return tuple(row)


def history(epochs, stake, rewards, commission, mev=0):
    at = lambda x, e: x(e) if callable(x) else x
    return {e: entry(e, at(stake, e), at(rewards, e), at(commission, e), at(mev, e)) for e in epochs}


def test_the_commission_that_counts_is_two_entries_older():
    rows = history(range(1100, 1110), 1000, 10, lambda e: 5 if e < 1106 else 90)
    line = earnings.paid({"a": rows}, 1110)["a"]
    assert [(e, rate) for e, _, _, rate, _ in line][-5:] == [(1105, 5), (1106, 5), (1107, 5), (1108, 90), (1109, 90)]


def test_a_new_account_pays_what_it_has():
    assert [x[3] for x in earnings.paid({"a": history(range(1107, 1110), 1000, 10, 7)}, 1110)["a"]] == [7, 7, 7]


def test_epochs_without_rewards_are_left_out():
    """It was off, or it had no money for the ticket: then it did not pay either."""
    line = earnings.paid({"a": history(range(1100, 1110), 1000, lambda e: 0 if e == 1103 else NONE if e == 1104 else 10, 5)}, 1110)["a"]
    assert [x[0] for x in line] == [1100, 1101, 1102, 1105, 1106, 1107, 1108, 1109]
    assert earnings.paid({"off": history(range(1100, 1110), 1000, 0, 5)}, 1110) == {}


def network():
    """a: 0% and slots, b: 10% and no slot, c: 0% and nothing, d: 5% of rewards, 50% of tips. A slot brings 0.01 in fees, 0.002 beside the block, 0.004 in tips"""
    epochs = range(1100, 1110)
    histories = {"a": history(epochs, 80_000, 12, 0), "b": history(epochs, 20_000, 3, 10), "c": history(epochs, 5_000, 0.7, 0, 100), "d": history(epochs, 400_000, 60, 5, 50),
                 "young": history(range(1108, 1110), 1_000, 0.1, 5)}
    slots = {"a": 100, "d": 400}
    return earnings.paid(histories, 1110), [(e, {v: (n, n, n * 0.01, n * 0.004, n * 0.002, False) for v, n in slots.items()}) for e in epochs]


def test_what_comes_in():
    doc = earnings.build(*network(), price=0.8)
    rows = {r[0]: dict(zip(doc["fields"], r)) for r in doc["rows"]}
    assert rows["a"] == {"vote": "a", "epochs": 10, "stake_sol": 80_000, "slots": 100, "commission_sol": 0, "blocks_sol": 1.0, "others_sol": 0.2, "tips_sol": 0, "net_sol": 0.4, "without_foundation_sol": None, "bam_sol": 0}
    assert (rows["b"]["commission_sol"], rows["b"]["blocks_sol"], rows["b"]["net_sol"]) == (0.3, 0, -0.5)
    assert rows["c"]["net_sol"] == -0.8                                                                       # it pays the ticket for nothing
    assert (rows["d"]["commission_sol"], rows["d"]["blocks_sol"], rows["d"]["others_sol"], rows["d"]["tips_sol"], rows["d"]["net_sol"]) == (3.0, 4.0, 0.8, 0.8, 7.8)
    assert "young" not in rows and [r[0] for r in doc["rows"]] == ["d", "a", "b", "c"]


def test_the_subsidy_of_jito_counts():
    """b lacks 0.5 SOL an epoch for its ticket: with 0.6 in nine epochs of ten it has them."""
    doc = earnings.build(*network(), price=0.8, subsidy={e: {"b": [(0.4, 1, "now"), (0.2, 0, "before")]} for e in range(1101, 1110)})
    b = next(dict(zip(doc["fields"], r)) for r in doc["rows"] if r[0] == "b")
    assert (b["bam_sol"], b["net_sol"], b["commission_sol"]) == (0.54, 0.04, 0.3) and doc["covered"] == 3 and doc["covered_by_commission_alone"] == 1


def test_the_summary():
    doc = earnings.build(*network(), price=0.8)
    assert (doc["validators"], doc["covered"], doc["covered_by_commission_alone"], doc["not_covered"]) == (4, 2, 1, {"validators": 2, "stake_pct": 4.95})
    assert doc["meta"]["from_epoch"] == 1100 and doc["meta"]["epochs"] == 10 and doc["meta"]["ticket_sol"] == 0.8
    stake = 505_000 + 2 * 1_000 / 10                                                                          # the young one had stake as well
    assert abs(doc["per_100k_sol"]["blocks_sol"] - 1e5 * 5 / stake) < 0.001 and abs(doc["per_100k_sol"]["others_sol"] - 1e5 * 1 / stake) < 0.001
    assert [(x["ticket_sol"], x["covered"], x["not_covered"]) for x in doc["at_other_prices"]] == [(0.2, 3, 1), (0.4, 2, 2), (0.8, 2, 2), (1.6, 1, 3)]
    need = {x["commission_pct"]: x["stake_sol"] for x in doc["needed"]}
    assert abs(need[0] - 0.8 / (6 / stake)) < 100 and need[0] > need[5] > need[10]
    assert [(b["from_sol"], b["validators"], b["covered"]) for b in doc["by_stake"] if b["validators"]] == [(0, 2, 0), (50_000, 1, 1), (250_000, 1, 1)]
    assert [sum(b[k] for b in doc["by_stake"]) for k in ("validators", "covered")] == [doc["validators"], doc["covered"]]      # the table and the whole are the same people


def test_what_the_foundation_means():
    """a earns 1.2: with a quarter of its stake gone 0.9 are left, with a half 0.6, and that does not pay for the ticket any more"""
    rows = lambda sol: {"a": [80_000, 1, {"FOUNDATION": sol - 1000, "FOUNDATION_2": 1000, "JITO": 9000}], "b": [20_000, 1, {"FOUNDATION": 4999}], "d": [400_000, 1, {"FOUNDATION": 100_000}], "other": [9, 1, {}]}
    assert earnings.given(rows(20_000)) == {"a": 0.25, "d": 0.25}                                            # less than 5,000 SOL is what was left behind
    paid, kept = network()
    where = {"a": "AS", "d": "EU"}.get
    for sol, left, covered in ((20_000, 0.9, 2), (40_000, 0.6, 1)):
        doc = earnings.build(paid, kept, 0.8, earnings.given(rows(sol)), where)
        assert {r[0]: r[9] for r in doc["rows"]} == {"a": left, "b": None, "c": None, "d": 6.45}
        assert doc["foundation"] == {"validators": 2, "covered": 2, "covered_without": covered, "by_continent": {
            "AS": {"validators": 1, "covered": 1, "covered_without": covered - 1}, "EU": {"validators": 1, "covered": 1, "covered_without": 1}}}
    assert earnings.build(paid, kept)["foundation"] is None


def test_only_epochs_that_both_sides_know():
    paid, kept = network()
    doc = earnings.build(paid, [(1099, kept[0][1]), *kept, (1110, kept[0][1])])                                # the chain has nothing about 1099 and 1110
    assert (doc["meta"]["from_epoch"], doc["meta"]["to_epoch"]) == (1100, 1109)
    assert earnings.build(paid, kept[:2]) is None and earnings.build(paid, []) is None and earnings.build({}, kept) is None


def test_from_the_files_to_the_record(tmp_path):
    """source_watch.py makes the document out of what the other parts leave on the disk, the analyzer reads it."""
    paid, kept = network()
    many = {f"v{i}": [[x[0], *x[1:]] for x in paid["a"]] for i in range(320)}
    (tmp_path / "series").mkdir()
    (tmp_path / "watch").mkdir()
    (tmp_path / "series" / "paid.json").write_text(json.dumps(many))
    row = lambda v: {"vote_account_pubkey": v, "activated_stake": 80_000, "stake_pools": {"JITO": 500, "FOUNDATION": 60_000}, "vote_credits": 1, "leader_slots": 100, "blocks_produced": 100, "total_block_rewards_after_burn": 1.0, "mev_earned": 0}
    for e, _ in kept:
        assert source_watch.stake_sources.save(tmp_path / "stake_sources", e, [row(v) for v in many])
    w = source_watch.SourceWatch(tmp_path, threading.Event())
    assert w.earned(w.have(), {})["meta"]["ticket_sol"] == 0.8
    (tmp_path / "watch" / "mainnet-beta_tickets.json").write_text(json.dumps({"price": 500_000_000}))
    doc = w.earned(w.have(), {"v1": [(1000, 1110, ("Host 1", "JP", "Tokyo"))]})
    assert doc["meta"]["ticket_sol"] == 0.5 and dict(zip(doc["fields"], doc["rows"][0]))["net_sol"] == 0.5
    assert doc["foundation"] == {"validators": 320, "covered": 320, "covered_without": 0, "by_continent": {"AS": {"validators": 1, "covered": 1, "covered_without": 0}}}
    os.makedirs(tmp_path / "epochs" / "mainnet-beta")
    (tmp_path / "epochs" / "mainnet-beta" / "earnings.json").write_text(json.dumps(doc))
    a = solana_analyzer.SolanaNetworkAnalyzer.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.data_dir, a.cluster, a.current_epoch, a.earnings = str(tmp_path), "mainnet-beta", 1111, None
    a.records = [SimpleNamespace(is_validator=True, vote_account=v, earnings=None) for v in ("v1", "unknown")]
    a._attach_earnings()
    assert a.records[0].earnings == {"epochs": 10, "slots": 100, "commission_sol": 0, "blocks_sol": 1.0, "others_sol": 0, "tips_sol": 0, "net_sol": 0.5, "without_foundation_sol": 0.25, "bam_sol": 0} and a.records[1].earnings is None
    assert a.earnings["covered"] == 320 and a.earnings["to_epoch"] == 1109 and "rows" not in a.earnings
    a.current_epoch, a.earnings = 1120, None                                                                  # figures of ten days ago say nothing about today
    a._attach_earnings()
    assert a.earnings is None
