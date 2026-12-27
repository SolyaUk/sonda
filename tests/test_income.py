"""What every epoch has brought to a validator, source by source, on numbers that can be checked by hand."""

import gzip
import json
import threading
import time

import earnings
import income
import pytest
import source_watch
import steward_rules as chain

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
GIFTS = {1064: {"small": (0.3, 1)}, 1065: {"small": (0.31, 0)}, 1066: {"small": (0.32, 0)}}


@pytest.fixture
def made(tmp_path):
    files(tmp_path / "blocks")
    docs, every = income.build(income.blocks(tmp_path / "blocks", [1066, 1057, LAST_OLD, 1064, 1065]), income.entries(HISTORIES, 1067, FIRST), GIFTS, DAYS, prices={1066: 0.4})
    return {vote: [dict(zip(doc["fields"], row)) for row in doc["rows"]] for vote, doc in docs.items()}, docs, every


def test_every_source_has_its_own_column(made):
    rows, _, _ = made
    assert rows["big"][-2] == {"epoch": 1065, "stake_sol": 400_000, "slots": 100, "skipped": 1, "commission_sol": 3.0, "fees_sol": 1.0, "tips_sol": 0.2, "gravity_sol": 0.2, "rakurai_sol": 0.05,
                               "landx_sol": 0, "preconf_sol": 0, "bam_sol": 0, "cost_sol": 0.8, "net_sol": 3.65}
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


def test_an_epoch_that_the_chain_does_not_have_yet_waits(tmp_path):
    files(tmp_path / "blocks")
    _, every = income.build(income.blocks(tmp_path / "blocks", [1064, 1065, 1066]), income.entries(HISTORIES, 1066, FIRST), {}, DAYS)
    assert every["epochs"] == [1064, 1065]


def test_the_identity_of_that_time_counts():
    found = income.by_vote({1000: {"old": (1, 1), "new": (2, 1)}, 1060: {"new": (3, 0)}, 940: {"old": (4, 1)}}, {"a": [[961, 1010, "old"], [1011, 1066, "new"]]})
    assert found == {1000: {"a": (1, 1)}, 1060: {"a": (3, 0)}, 940: {"a": (4, 1)}}


class Jito:
    """The open API of Jito. have: {epoch: rows}"""

    def __init__(self, have):
        self.have, self.asked = have, []

    def answer(self, doc):
        return type("Answer", (), {"json": lambda _: doc, "raise_for_status": lambda _: None})()

    def get(self, url, **more):
        epoch = int(url.rpartition("=")[2])
        self.asked.append(epoch)
        return self.answer({"bam_boost_validators": self.have.get(epoch, [])})

    def post(self, url, **more):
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
    (home / "software.json").write_text(json.dumps({"names": [], "stays": {}}))                 # as epochs.py wrote it before
    assert w.incomes([1064, 1065, 1066]) and dict(zip(income.FIELDS, sent["epochs/mainnet-beta/income/small"]["rows"][-1]))["bam_sol"] is None       # not known, and not nothing
