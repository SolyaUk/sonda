"""Where the stake of the delegation program of the Solana Foundation is right now, and what is said when it leaves."""

import base64
import json
import struct
import threading
from datetime import datetime

import delegation_program as program
import network_events
import program_stake
import pytest
import timeline
from test_delegation_program import about, page, person, report

NEVER, EPOCH = program_stake.NEVER, 1125
VOTES = {name: bytes([n + 1]) * 32 for n, name in enumerate("abcdef")}
ACTED = int(datetime.fromisoformat("2026-12-26T15:16:52+00:00").timestamp())


def account(vote, sol, since, until=NEVER):
    return VOTES.get(vote, bytes(32)) + struct.pack("<QQQ", round(sol * 1e9), since, until)


def key(vote):
    return program_stake.b58(VOTES[vote])


def test_an_address_in_base58():
    assert program_stake.b58(bytes(32)) == "1" * 32
    raw = bytes.fromhex("06a7d517192c5c51218cc94c3d4af17f58daee089ba1fd44e3dbd98a00000000")
    assert program_stake.b58(raw) == "SysvarRent111111111111111111111111111111111"


def test_stays_leaves_and_comes():
    found = program_stake.where([account("a", 70_000, 900), account("a", 500, 1000), account("b", 80_000, 900, EPOCH), account("c", 60_000, EPOCH), account("d", 40_000, 900, EPOCH - 1),
                                 account("e", 24_000, EPOCH, EPOCH), account("nobody", 5, 900), b"short"], EPOCH)
    assert found == {key("a"): [70_500, 0, 0], key("b"): [0, 80_000, 0], key("c"): [0, 0, 60_000]}


class Node:
    """A node as program_stake.py asks it. slot: how far the epoch is"""

    def __init__(self, accounts, signed=(), epoch=EPOCH, slot=240_000):
        self.accounts, self.signed, self.epoch, self.slot, self.asked = accounts, list(signed), epoch, slot, []

    def post(self, url, json=None, timeout=None):
        method, params = json["method"], json["params"]
        self.asked.append(method)
        result = {"getEpochInfo": lambda: {"epoch": self.epoch, "slotIndex": self.slot, "absoluteSlot": self.epoch * 432_000 + self.slot},
                  "getSignaturesForAddress": lambda: self.newer(params[1].get("until")),
                  "getProgramAccounts": lambda: [{"account": {"data": [base64.b64encode(raw).decode(), "base64"]}} for raw in self.accounts]}[method]()
        return type("Answer", (), {"raise_for_status": lambda _: None, "json": lambda _: {"result": result}})()

    def newer(self, until):
        names = [x["signature"] for x in self.signed]
        return self.signed[:names.index(until)] if until in names else self.signed


def signature(name, ts, epoch=EPOCH, **more):
    return {"signature": name, "blockTime": ts, "slot": epoch * 432_000 + 100, "err": None, **more}


@pytest.fixture
def watch(tmp_path, monkeypatch):
    def make(node):
        monkeypatch.setattr(program_stake.requests, "post", node.post)
        return program_stake.ProgramStake(tmp_path, ["https://node.example/?api-key=secret"], threading.Event())
    return make


def test_the_accounts_are_only_read_when_something_was_signed(watch, tmp_path):
    node = Node([account("a", 70_000, 900), account("b", 80_000, 900)], [signature("old", ACTED - 90_000, EPOCH - 1)])
    w = watch(node)
    assert w.step(ACTED - 300) and w.state()["acted"] is None and w.state()["last"] == "old"
    assert not w.step(ACTED - 60) and node.asked.count("getProgramAccounts") == 1
    node.accounts, node.signed = [account("a", 70_000, 900), account("b", 80_000, 900, EPOCH)], [signature("second", ACTED + 60), signature("failed", ACTED - 5, err={"InstructionError": [0, "Custom"]}), signature("first", ACTED), *node.signed]
    assert w.step(ACTED + 200) and w.state()["acted"] == "2026-12-26T15:16:52+00:00" and w.state()["votes"][key("b")] == [0, 80_000, 0]
    node.signed.insert(0, signature("third", ACTED + 300))
    assert w.step(ACTED + 400) and w.state()["acted"] == "2026-12-26T15:16:52+00:00"                  # when it began, not when it went on
    node.epoch, node.slot, node.accounts = EPOCH + 1, 10, [account("a", 70_000, 900), account("b", 80_000, 900, EPOCH)]
    assert w.step(ACTED + 50_000) and w.state()["acted"] is None and list(w.state()["votes"]) == [key("a")]
    assert json.loads((tmp_path / "program" / "stake" / f"{EPOCH}.json").read_text())["votes"][key("b")] == [0, 80_000, 0]


def test_a_node_that_does_not_know_the_accounts_changes_nothing(watch):
    w = watch(Node([account("a", 70_000, 900)], [signature("old", ACTED)]))
    w.step(ACTED + 100)
    before = w.state()
    w = watch(Node([], [signature("new", ACTED + 200), signature("old", ACTED)]))
    with pytest.raises(RuntimeError) as e:
        w.step(ACTED + 300)
    assert "secret" not in str(e.value) and w.state() == before


STAKE = {"at": "2026-12-26T16:00:00+00:00", "epoch": EPOCH, "acted": "2026-12-26T15:16:52+00:00",
         "votes": {"old": [0, 79_000, 0], "late": [70_000, 0, 0], "fine": [50_000, 10_000, 0], "again": [0, 0, 60_000], "left over": [0.4, 0, 0], "nobody": [0, 1_500_000, 0]}}
PEOPLE = [person("old", version="4.5.0"), person("late", version="4.5.1"), person("fine"), person("again"), person("empty", version="4.5.1")]
OFFICIAL = {"mainnet-beta": program.together({1124: (about(), {"OLD": page("None", ["INELIGIBLE_VERSION"]), "LATE": page(), "FINE": page(), "AGAIN": page()})})}


def test_what_the_program_has_where():
    metrics, rows = report(PEOPLE, stake=STAKE, official=OFFICIAL)
    assert {v: r["stake"] for v, r in rows.items()} == {"old": "leaves", "late": "stays", "fine": "stays", "again": "comes", "empty": "none"}
    assert metrics["stake"] == {"at": STAKE["at"], "epoch": EPOCH, "acted": STAKE["acted"], "sol": 1_709_000, "validators": 4, "next_sol": 180_000, "until": None,
                                "leaves": {"validators": 2, "sol": 1_579_000, "issues": [{"code": "INELIGIBLE_VERSION", "text": "its release was too old", "validators": 1}]},
                                "comes": {"validators": 1, "sol": 60_000}}


def test_who_has_something_to_lose():
    """old has lost it already and empty has nothing: of the three that need a newer release for epoch 1129 one has something to lose."""
    metrics, _ = report(PEOPLE, stake=STAKE)
    assert [(v["epoch"], v["not_ready"], v["at_risk"]) for v in metrics["versions"]] == [(1125, 1, None), (1129, 3, {"validators": 1, "sol": 70_000})]
    assert metrics["stake"]["leaves"]["issues"] is None                                               # the Foundation has not said why yet


def test_without_an_answer_nothing_is_said():
    for stake in (None, {**STAKE, "epoch": EPOCH - 1}):
        metrics, rows = report(PEOPLE, stake=stake)
        assert metrics["stake"] is None and metrics["will_fail_sol"] is None and rows["old"]["stake"] is None and metrics["versions"][1]["at_risk"] is None


def told(ts, **more):
    votes = {**STAKE["votes"], "second": [0, 60_000, 0]}
    metrics, _ = report(PEOPLE, stake={**STAKE, "votes": votes, **more}, official=OFFICIAL)
    metrics["stake"]["until"] = "2026-12-27T02:40+00:00"
    return metrics


def test_the_channel_says_it_once():
    memory, metrics = {}, told(ACTED)
    assert network_events.taken(memory, ACTED + 600, metrics) == []                                   # it may still be at it
    text, = network_events.taken(memory, ACTED + 1900, metrics)
    assert text.startswith("💸 *Mainnet: the Foundation took its stake back from 3 validators*\n\nOn 26 December at 15:16 UTC the Solana Foundation deactivated 1.64M SOL of its delegation program. "
                           "It counts until epoch 1126 begins, 27 December about 02:40 UTC.\nOf these validators 1 ran a release that was too old.\n1 other that had none gets its stake from then on.\n")
    assert network_events.taken(memory, ACTED + 2500, metrics) == []


def test_the_channel_does_not_wait_for_the_reasons_for_ever():
    metrics = told(ACTED)
    metrics["stake"]["leaves"]["issues"] = None
    assert network_events.taken({}, ACTED + 1900, metrics) == []
    text, = network_events.taken({}, ACTED + 7300, metrics)
    assert "Of these validators" not in text


def test_two_are_no_news():
    metrics, _ = report(PEOPLE, stake=STAKE, official=OFFICIAL)
    assert network_events.taken({}, ACTED + 9000, metrics) == []


def test_the_operator_hears_of_it():
    metrics, rows = report(PEOPLE, stake=STAKE, official=OFFICIAL)
    metrics["stake"]["until"] = "2026-12-27T02:40+00:00"
    said = timeline.of_program({"sfdp": rows["old"], "client_type": "JitoBAM", "version": "4.5.0"}, metrics)
    assert said["program stake 1125"] == ("The Solana Foundation has taken the stake of its delegation program back. It counts until epoch 1126 begins, 27 December about 02:40 UTC. "
                                          "The reason: its release was too old")
    assert "program stake 1125" not in timeline.of_program({"sfdp": rows["fine"], "client_type": "JitoBAM", "version": "4.5.2"}, metrics)
