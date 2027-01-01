"""What every epoch has brought to a validator, source by source, on numbers that can be checked by hand."""

import base64
import gzip
import json
import struct
import threading
import time
from datetime import datetime

import earnings
import income
import pytest
import solana_analyzer
import source_watch
import steward_rules as chain
import timeline

NONE = chain.NONE64
LAST_OLD, FIRST = 1061, 1064                    # the last fourth epoch before Alpenglow, and the first one of it
NAMES = ("leader_slots", "blocks_produced", "total_block_rewards_after_burn", "mev_earned", "gravity_payments", "total_rakurai_tips", "landx_fees", "bam_preconf_fees")


def entry(epoch, stake, rewards, commission, mev=0):
    """An entry of ValidatorHistory as read_history() gives it."""
    row = [0] * 11
    row[0], row[1], row[3], row[9], row[10] = epoch, mev * 100, commission, rewards if rewards == NONE else round(rewards * 1e9), round(stake * 1e9)
    return tuple(row)


def chain_of(stake, rewards, commission, mev=0, epochs=range(1057, 1067), silent=()):
    return {e: entry(e, stake, NONE if e < FIRST else 0 if e in silent else rewards, commission, mev) for e in epochs}


HISTORIES = {"big": chain_of(400_000, 60, 5, 50), "small": chain_of(20_000, 3, 0), "off": chain_of(20_000, 3, 0, silent=(1066,))}


def test_entries_of_the_chain():
    found = income.entries(HISTORIES, 1067, FIRST)
    assert found["big"] == [[1057, 400_000, None, None, 50], [1061, 400_000, None, None, 50], [1064, 400_000, 60, 5, 50], [1065, 400_000, 60, 5, 50], [1066, 400_000, 60, 5, 50]]
    assert [row[0] for row in found["off"]] == [1057, 1061, 1064, 1065]                  # no rewards: not admitted or silent


def test_what_the_chain_forgets_is_kept():
    old = {"big": [[1053, 390_000, None, None, 50], [1057, 1, None, None, 1]], "closed": [[1057, 5, None, None, 0]]}
    found = income.entries(HISTORIES, 1067, FIRST, old)
    assert found["big"][:2] == [[1053, 390_000, None, None, 50], [1057, 400_000, None, None, 50]] and found["closed"] == old["closed"]


def files(folder):
    """The files of source_watch.py: big leads 100 slots and misses one, small leads 4 in Alpenglow only."""
    folder.mkdir(parents=True)
    for e in (1057, LAST_OLD, 1064, 1065, 1066):
        rows = {"big": [400_000, 1, {}, [100, 99, 1.0, 0.4, 0.2, 0.05, 0, None]], "small": [20_000, 1, {}] + ([[4, 4, 0.04, 0, 0, 0, 0, 0]] if e >= FIRST else []), "off": [20_000, 1, {}]}
        with gzip.open(folder / f"{e}.json.gz", "wt") as f:
            json.dump({"epoch": e, "blocks": NAMES, "rows": rows}, f)


DAYS = {1057: "2026-10-13", 1058: "2026-10-15", LAST_OLD: "2026-10-18", 1064: "2026-10-21", 1065: "2026-10-22", 1066: "2026-10-23"}
GIFTS = {1064: {"small": [(0.3, 1, "s")]}, 1065: {"small": [(0.31, 0, "s")]}, 1066: {"small": [(0.32, 0, "s")]}}


@pytest.fixture
def made(tmp_path):
    files(tmp_path / "blocks")
    docs, every = income.build(income.blocks(tmp_path / "blocks", [1066, 1057, LAST_OLD, 1064, 1065]), income.entries(HISTORIES, 1067, FIRST), GIFTS, DAYS, prices={1066: 0.4})
    return {vote: [dict(zip(doc["fields"], row)) for row in doc["rows"]] for vote, doc in docs.items()}, docs, every


def test_every_source_has_its_own_column(made):
    rows, _, _ = made
    assert rows["big"][-2] == {"epoch": 1065, "stake_sol": 400_000, "slots": 100, "skipped": 1, "commission_sol": 3.0, "fees_sol": 1.0, "tips_sol": 0.2, "gravity_sol": 0.2, "rakurai_sol": 0.05,
                               "landx_sol": 0, "preconf_sol": 0, "bam_sol": 0, "cost_sol": 0.8, "net_sol": 3.65, "pool_fees_sol": None}
    assert (rows["small"][-2]["fees_sol"], rows["small"][-2]["bam_sol"], rows["small"][-2]["net_sol"]) == (0.04, 0.31, -0.45)


def test_the_past_keeps_the_price_of_its_ticket(made):
    assert [row["cost_sol"] for row in made[0]["big"]] == [None, None, 0.8, 0.8, 0.4]


def test_before_alpenglow_only_the_blocks_are_known(made):
    old = made[0]["big"][0]
    assert (old["epoch"], old["fees_sol"], old["tips_sol"], old["bam_sol"]) == (1057, 1.0, 0.2, None)          # the subsidy of that epoch was not asked for yet
    assert (old["commission_sol"], old["cost_sol"], old["net_sol"]) == (None, None, None)


def test_an_epoch_without_votes_brings_nothing_and_costs_nobody_knows_what(made):
    last = made[0]["off"][-1]
    assert (last["epoch"], last["commission_sol"], last["cost_sol"], last["net_sol"]) == (1066, 0, None, None)


def test_the_subsidy_that_waits_and_all_together(made):
    _, docs, every = made
    assert docs["small"]["bam"] == {"unclaimed": [[1065, 0.31], [1066, 0.32]], "never_claimed_sol": 0} and docs["big"]["bam"] is None
    assert every["epochs"] == [1057, 1061, 1064, 1065, 1066] and every["dates"][0] == "2026-10-13"
    assert every["all"]["commission_sol"] == [None, None, 3.0, 3.0, 3.0] and every["all"]["bam_sol"] == [None, None, 0.3, 0.31, 0.32] and every["all"]["cost_sol"] == [None, None, 2.4, 2.4, 0.8]
    low = next(b for b in every["by_stake"] if b["from_sol"] == 0)
    assert low["validators"] == [0, 0, 2, 2, 1] and low["median_net_sol"][:4] == [None, None, -0.63, -0.625]


def test_who_takes_a_commission_and_who_does_not(made):
    _, _, every = made
    low, high = (next(b for b in every["by_stake"] if b["from_sol"] == start) for start in (0, 250_000))
    assert low["free"] == {"validators": [None, None, 2, 2, 1], "median_income_sol": low["median_income_sol"]} and low["paid"] == {"validators": [None, None, 0, 0, 0], "median_income_sol": [None] * 5}
    assert high["paid"]["validators"] == [None, None, 1, 1, 1] and high["paid"]["median_income_sol"][2:] == [4.45] * 3 and high["free"]["validators"] == [None, None, 0, 0, 0]


def test_the_blocks_of_every_epoch_without_a_gap(tmp_path, made):
    """Between two of our own files the totals of Trillium, and what an epoch of two days brings can be compared with one of a day."""
    past = ({1057: 9.0, 1058: 8.0, 1059: 6.0}, {1057: 0, 1058: 172_800, 1059: 345_600, 1060: 518_400}, {1058: 110.5, 1059: 111.0})
    doc = income.every_block({1057: 1.0, 1061: 2.0, 1062: 3.0}, {1060: 518_401, 1061: 604_801, 1062: 648_001}, past, {1061: 99.5})
    assert doc == {"from_epoch": 1057, "to_epoch": 1062, "fees_sol": [1.0, 8.0, 6.0, None, 2.0, 3.0], "fees_sol_a_day": [0.5, 4.0, 3.0, None, 4.0, None],      # our own figure first; the last one has no end yet
                   "starts": [0, 172_800, 345_600, 518_401, 604_801, 648_001], "sol_usd": [None, 110.5, 111.0, None, 99.5, None]}
    assert made[2]["blocks"]["fees_sol"][-3:] == made[2]["all"]["fees_sol"][-3:]
    fees, starts, usd = income.past_blocks()
    assert min(fees) == 553 and sorted(fees) == list(range(553, max(fees) + 1)) and sorted(starts) == list(range(553, max(fees) + 2))
    assert starts[553] < 1_704_067_200 < starts[554] and sorted(usd) == list(range(700, max(usd) + 1)) and 50 < min(usd.values()) and max(usd.values()) < 300          # the first day of 2024 is in it
    days = [(starts[e + 1] - starts[e]) / 86400 for e in fees]
    assert 1 < min(days) and max(days) < 2.5 and 3_000 < min(fees.values()) and max(fees.values()) < 120_000


def test_the_price_of_an_epoch_is_asked_for_once(tmp_path, monkeypatch):
    asked, answers = [], {}

    class Answer:
        def __init__(self, doc):
            self.doc, self.status_code = doc, 200 if doc else 404

        def raise_for_status(self):
            pass

        def json(self):
            return self.doc

    monkeypatch.setattr(income.requests, "get", lambda url, **_: asked.append(int(url.rsplit("/", 1)[1])) or Answer(answers.get(asked[-1])))
    first = max(income.past_blocks()[2]) + 1
    prices = income.Prices(tmp_path)
    assert not prices.step(first - 1, now=0) and not asked                                            # the past is in the repository
    assert not prices.step(first + 1, now=10_000) and not prices.step(first + 1, now=10_060) and asked == [first + 1, first]                 # not there yet: each once an hour
    answers.update({first: {"epoch": first, "sol_price_usd": 60.68}, first + 1: [{"epoch": str(first + 1), "sol_price_usd": None}]})
    assert not prices.step(first + 1, now=14_000) and prices.step(first + 1, now=14_060) and prices.read() == {first: 60.68}
    answers[first + 1] = [{"epoch": str(first + 1), "sol_price_usd": 61.2}]
    assert prices.step(first + 1, now=18_000) and income.Prices(tmp_path).read() == {first: 60.68, first + 1: 61.2}
    asked.clear()
    assert not prices.step(first + 1, now=99_000) and not asked


def test_an_epoch_that_the_chain_does_not_have_yet_waits(tmp_path):
    files(tmp_path / "blocks")
    _, every = income.build(income.blocks(tmp_path / "blocks", [1064, 1065, 1066]), income.entries(HISTORIES, 1066, FIRST), {}, DAYS)
    assert every["epochs"] == [1064, 1065]


def test_every_identity_counts_and_what_is_left_to_claim(tmp_path):
    files(tmp_path / "blocks")
    gifts = {**GIFTS, 1066: {"small": [(0.32, 0, "s"), (0.1, 1, "before"), (0.05, 0, "before")]}}
    docs, _ = income.build(income.blocks(tmp_path / "blocks", [1064, 1065, 1066]), income.entries(HISTORIES, 1067, FIRST), gifts, DAYS)
    rows = [dict(zip(docs["small"]["fields"], row)) for row in docs["small"]["rows"]]
    assert [row["bam_sol"] for row in rows] == [0.3, 0.31, 0.47] and docs["small"]["bam"]["unclaimed"] == [[1065, 0.31], [1066, 0.37]]


class Jito:
    """The open API of Jito. have: {epoch: rows}"""

    def __init__(self, have):
        self.have, self.asked = have, []

    def answer(self, doc):
        return type("Answer", (), {"json": lambda _: doc, "raise_for_status": lambda _: None})()

    def get(self, url, **more):
        if "/claim/" in url:
            return self.answer({"distributor_address": "account of " + url.split("/")[-2]})
        epoch = int(url.rpartition("=")[2])
        self.asked.append(epoch)
        return self.answer({"bam_boost_validators": self.have.get(epoch, [])})

    def post(self, url, json=None, **more):
        if json.get("method") == "getAccountInfo":
            epoch = int(json["params"][0].split()[-1])
            raw = bytes(income.CLAIM_AT) + struct.pack("<QQQ", epoch, epoch + 19, epoch + 20)
            return self.answer({"result": {"value": {"owner": income.BOOST if epoch != 1050 else "somebody else", "data": [base64.b64encode(raw).decode(), "base64"]}}})
        return self.answer({"ratios": [{"data": 1.3, "date": "2026-10-21T23:00:00Z"}, {"data": 1.31, "date": "2026-10-23T23:00:00Z"}]})


def test_the_subsidy_is_asked_for_once_and_again_while_it_can_be_claimed(tmp_path, monkeypatch):
    monkeypatch.setattr(income, "SUBSIDY_FROM", 1040)
    monkeypatch.setattr(income, "PAUSE_S", 0)
    monkeypatch.setattr(income, "AT_ONCE", 10)
    jito = Jito({e: [{"identity_account": "x", "epoch": e, "amount": 2_000_000_000, "claimed": e < 1060}] for e in range(1040, 1066)})
    monkeypatch.setattr(income, "requests", jito)
    subsidy, now = income.Subsidy(tmp_path), time.time()
    assert subsidy.step(1066, now) and jito.asked == list(range(1066, 1056, -1))             # ten at a time, 1066 has not been counted yet
    subsidy.step(1066, now + 240), subsidy.step(1066, now + 480)
    assert sorted(jito.asked) == list(range(1040, 1067)) and subsidy.due(1066, now + 600) == []
    assert subsidy.due(1066, now + 4000) == [1066]
    assert subsidy.due(1066, now + 100_000) == list(range(1066, 1046, -1))                   # a day later: who has claimed since
    rows = subsidy.read({1064: "2026-10-21", 1065: "2026-10-22", 1066: "2026-10-23"})
    assert rows == {1064: {"x": (2.6, 0)}, 1065: {"x": (2.62, 0)}}


def test_until_when_it_can_be_claimed_stands_on_the_chain(tmp_path, monkeypatch):
    monkeypatch.setattr(income, "SUBSIDY_FROM", 1045)
    monkeypatch.setattr(income, "PAUSE_S", 0)
    jito = Jito({e: [{"identity_account": "x", "epoch": e, "amount": 2_000_000_000, "claimed": e < 1048}] for e in range(1045, 1066)})
    monkeypatch.setattr(income, "requests", jito)
    subsidy, now = income.Subsidy(tmp_path), time.time()
    subsidy.step(1065, now)
    assert subsidy.claims() == {e: e + 19 for e in range(1046, 1066) if e != 1050}                      # 1050: an account of another program says nothing
    assert subsidy.due(1065, now + 3 * 3600) == [1051, 1049, 1048, 1047]                                # five epochs left or less: asked every two hours
    known = {"a": [[1000, 1066, "x"]]}
    row = income.waiting(income.by_vote(subsidy.amounts(range(1045, 1066)), known), subsidy.claims(), 1067, known)["a"]
    assert (row["epoch"], row["jitosol"], row["claimed"], row["waits"][0], len(row["waits"])) == (1065, 2.0, False, [1048, 2.0, 1067], 17)


def test_on_the_record_and_in_the_summary(tmp_path):
    a = solana_analyzer.SolanaNetworkAnalyzer.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir, a.current_epoch, a.epoch_completed_percent, a.chain = "mainnet-beta", str(tmp_path), 1126, 50.0, {"slot_time_ms_typical": 216.0}
    record = lambda vote: type("R", (), {"is_validator": True, "vote_account": vote, "bam_subsidy": None})()
    a.records = [record("a"), record("b"), record("c")]
    (tmp_path / "income").mkdir()
    votes = {"a": {"epoch": 1125, "jitosol": 0.2, "claimed": False, "waits": [[1106, 0.5, 1125], [1107, 0.3, 1126], [1125, 0.2, 1144]]}, "b": {"epoch": 1125, "jitosol": 0.4, "claimed": True, "waits": []}}
    (tmp_path / "income" / "waiting.json").write_text(json.dumps({"at": time.time(), "epoch": 1126, "votes": votes}))
    a._attach_subsidy()
    own = a.records[0].bam_subsidy
    assert (own["unclaimed"], own["unclaimed_jitosol"], own["claim_until_epoch"], own["epochs_left"]) == ([[1107, 0.3, 1126], [1125, 0.2, 1144]], 0.5, 1126, 0)            # 1106: too late
    left = datetime.fromisoformat(own["claim_until"]).timestamp() - time.time()
    assert abs(left - 216_000 * 0.216) < 400                                                         # half an epoch from now
    assert a.records[1].bam_subsidy["claim_until"] is None and a.records[2].bam_subsidy is None
    assert {k: v for k, v in a.bam_subsidy.items() if k != "next"} == {"epoch": 1125, "validators": 2, "jitosol": 0.6, "unclaimed_jitosol": 0.5, "unclaimed_validators": 1}
    assert (a.bam_subsidy["next"]["until_epoch"], a.bam_subsidy["next"]["validators"], a.bam_subsidy["next"]["jitosol"]) == (1126, 1, 0.3)
    (tmp_path / "income" / "waiting.json").write_text(json.dumps({"at": time.time() - 3 * 86400, "epoch": 1126, "votes": votes}))
    a._attach_subsidy()
    assert a.bam_subsidy is None                                                                      # nobody has looked for days


def test_who_forgets_it_is_reminded():
    s = {"epoch": 1125, "jitosol": 0.19, "claimed": False, "unclaimed": [[1107, 0.21, 1126], [1124, 0.25, 1143], [1125, 0.19, 1144]], "unclaimed_jitosol": 0.65, "claim_until_epoch": 1126,
         "claim_until": "2026-12-28T02:35+00:00", "epochs_left": 0}
    said = timeline.warnings([{"vote_account": "a", "bam_subsidy": s}], None, None)
    assert said == {"a": {"bam": "0.21 JitoSOL of the subsidy for BAM, from epoch 1107, can be claimed until epoch 1126 ends, 28 December about 02:35 UTC. After that it goes back to Jito. "
                                 "0.44 JitoSOL more, from 2 later epochs, can be claimed as well"}}
    assert timeline.to_do(said)["a"][0]["kind"] == "subsidy"
    assert timeline.warnings([{"vote_account": "a", "bam_subsidy": {**s, "epochs_left": 6}}], None, None) == {}
    assert timeline.warnings([{"vote_account": "a", "bam_subsidy": {**s, "unclaimed": [], "epochs_left": None}}], None, None) == {}
    notes = timeline.noted({}, "2026-12-28", 1126, said)
    assert len(timeline.noted(notes, "2026-12-29", 1127, said)["a"]) == 1 and len(timeline.noted(notes, "2027-01-02", 1131, said)["a"]) == 2          # not every day, but again


def test_from_the_files_to_the_site(tmp_path, monkeypatch):
    """source_watch.py puts it together: a file for every validator and one for all."""
    files(tmp_path / "stake_sources")
    (tmp_path / "series").mkdir()
    (tmp_path / "series" / "earned.json").write_text(json.dumps(income.entries(HISTORIES, 1067, FIRST)))
    home = tmp_path / "epochs" / "mainnet-beta"
    home.mkdir(parents=True)
    (home / "software.json").write_text(json.dumps({"names": [], "stays": {}, "identities": {"small": [[1057, 1066, "me"]]}}))
    sent = {}
    w = source_watch.SourceWatch(tmp_path, threading.Event(), send=lambda docs, prefix, memory: sent.update({prefix + name: doc for name, doc in docs.items()}) or (len(docs), []))
    monkeypatch.setattr(w, "days", lambda: DAYS)
    w.subsidy.write(w.subsidy.path(1066), {"me": [100_000_000, 0]})
    w.subsidy.write(w.subsidy.folder / "jitosol.json.gz", {"2026-10-23": 1.3})
    assert w.incomes([1057, LAST_OLD, 1064, 1065, 1066])
    assert sorted(sent) == ["epochs/mainnet-beta/income", "epochs/mainnet-beta/income/big", "epochs/mainnet-beta/income/off", "epochs/mainnet-beta/income/small"]
    assert dict(zip(income.FIELDS, sent["epochs/mainnet-beta/income/small"]["rows"][-1]))["bam_sol"] == 0.13
    assert json.loads((tmp_path / "income" / "prices.json").read_text()) == {"1066": earnings.PRICE}
    every = sent["epochs/mainnet-beta/income"]
    assert every["blocks"]["from_epoch"] == 553 and every["blocks"]["fees_sol_a_day"][613 - 553] == round(10247.7 / 193_749 * 86400, 1)
    assert json.loads((home / "income.json").read_text()) == every                              # datasets.py reads it
    (tmp_path / "series" / "kept.json.gz").write_bytes(gzip.compress(json.dumps({"docs": {}, "starts": {"1065": 1_792_700_000, "1066": 1_792_900_000}}).encode()))
    assert w.starts() == {1065: 1_792_700_000, 1066: 1_792_900_000}                              # before validator_series.py has written the small file
    (tmp_path / "series" / "starts.json").write_text(json.dumps({"1065": 1_792_700_000, "1066": 1_792_800_000}))
    w.incomes([1064, 1065, 1066])
    assert sent["epochs/mainnet-beta/income"]["blocks"]["fees_sol_a_day"][1065 - 553] == round(1.04 / 100_000 * 86400, 1)
    (home / "software.json").write_text(json.dumps({"names": [], "stays": {}}))                 # as epochs.py wrote it before
    assert w.incomes([1064, 1065, 1066]) and dict(zip(income.FIELDS, sent["epochs/mainnet-beta/income/small"]["rows"][-1]))["bam_sol"] is None       # not known, and not nothing


def test_what_doublezero_pays_is_beside_it(tmp_path, monkeypatch):
    """Once a month, in USDC: not in the rows of the epochs, and not in what is left."""
    files(tmp_path / "stake_sources")
    (tmp_path / "series").mkdir()
    (tmp_path / "series" / "earned.json").write_text(json.dumps(income.entries(HISTORIES, 1067, FIRST)))
    home, sent = tmp_path / "epochs" / "mainnet-beta", {}
    home.mkdir(parents=True)
    (home / "software.json").write_text(json.dumps({"names": [], "stays": {}, "identities": {"big": [[1057, 1066, "him"]], "small": [[1057, 1065, "old me"], [1066, 1066, "me"]]}}))
    w = source_watch.SourceWatch(tmp_path, threading.Event(), send=lambda docs, prefix, memory: sent.update({prefix + name: doc for name, doc in docs.items()}) or (len(docs), []))
    monkeypatch.setattr(w, "days", lambda: {**DAYS, 1067: "2026-11-01"})
    have = [1057, LAST_OLD, 1064, 1065, 1066]
    assert w.paid_by_doublezero(have) is None                                                        # nothing has been asked yet
    for e, rows in {1064: {"him": 100, "old me": 4}, 1065: {"him": 50}, 1066: {"him": 40, "me": 2}}.items():
        w.doublezero.folder.mkdir(exist_ok=True)
        w.doublezero.path(e).write_bytes(gzip.compress(json.dumps(rows).encode()))
    w.doublezero.keep("pay.json", {"at": 0, "addresses": ["him"], "months": {"2026-11": {"usdc": 100, "feeds": 1, "pays": 42.0, "weight": 420_000, "own": 273_000, "posted": 9e9}}})
    doc = w.paid_by_doublezero(have)
    assert doc["epochs"] == [1064, 1065, 1066] and doc["slots_pct"] == [100.0, 48.08, 40.38] and doc["months"][0]["no_address_usdc"] == 2
    assert w.incomes(have)
    assert sent["epochs/mainnet-beta/income/big"]["doublezero"] == {"fields": ["month", "slots", "usdc"], "months": [["2026-11", 40, 40.0]], "address": True, "waits_usdc": 0}
    assert sent["epochs/mainnet-beta/income/small"]["doublezero"] == {"fields": ["month", "slots", "usdc"], "months": [["2026-11", 2, 2.0]], "address": False, "waits_usdc": 2.0}
    assert sent["epochs/mainnet-beta/income/off"].get("doublezero") is None and sent["epochs/mainnet-beta/income"]["meta"]["not_counted"] == ["doublezero"]
