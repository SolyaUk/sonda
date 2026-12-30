"""How much stake comes and goes: what Solana writes down itself, and the past that it has forgotten."""

import base64
import json
import struct

import pytest

import stake_flow


def account(rows):
    return struct.pack("<Q", len(rows)) + b"".join(struct.pack("<QQQQ", e, *(round(x * 1e9) for x in row)) for e, row in rows.items()) + bytes(32)


def test_the_bytes_of_the_account():
    assert stake_flow.lines(account({1128: (416.4, 2, 1), 1127: (415, 3.5, 2.4)})) == {1128: (416, 2, 1), 1127: (415, 4, 2)}
    for broken in (b"\0" * 8, struct.pack("<Q", 513) + bytes(20000), account({7: (1, 1, 1)})[:30]):
        with pytest.raises(ValueError):
            stake_flow.lines(broken)


def test_the_past_adds_up():
    """What is active in the next epoch is what was active, with what came, without what left, and with the rewards: 40,000 to 120,000 SOL an epoch."""
    rows = stake_flow.past()
    assert min(rows) == 616 and len(rows) == max(rows) - 615
    rewards = [rows[e + 1][0] - rows[e][0] - rows[e][1] + rows[e][2] for e in rows if e + 1 in rows]
    assert 40_000 < min(rewards) and max(rewards) < 120_000
    assert max(max(coming, leaving) / active for active, coming, leaving in rows.values()) * 100 < stake_flow.LIMIT_PCT


def test_one_question_an_epoch_and_the_old_ones_stay(tmp_path, monkeypatch):
    first, asked, answer = max(stake_flow.past()) + 1, [], {}
    monkeypatch.setattr(stake_flow, "ask", lambda: asked.append(1) or dict(answer))
    flow = stake_flow.Flow(tmp_path)
    assert not flow.step(first - 1) and not asked                                             # the past knows it
    assert not flow.step(first) and asked == [1]                                              # nobody has answered
    answer.update({first - 1: (9, 9, 9), first: (400, 2, 1)})
    assert flow.step(first) and flow.own() == {first: (400, 2, 1)} and not flow.step(first) and len(asked) == 2
    answer.clear()
    answer[first + 2] = (403, 5, 6)                                                            # two epochs later the account has forgotten the first
    assert flow.step(first + 2) and sorted(flow.own()) == [first, first + 2]
    doc = flow.read({first: "2026-12-29T06:30:00+00:00"})
    assert (doc["from_epoch"], doc["to_epoch"]) == (616, first + 2) and doc["meta"]["limit_pct"] == 9
    assert [doc[k][-3:] for k in ("active_sol", "coming_sol", "leaving_sol", "dates")] == [[400, None, 403], [2, None, 5], [1, None, 6], ["2026-12-29", None, None]]
    assert len({len(doc[k]) for k in ("active_sol", "coming_sol", "leaving_sol", "dates")}) == 1


def test_the_second_server_is_asked_when_the_first_is_silent(monkeypatch):
    class Answer:
        def __init__(self, doc):
            self.doc = doc

        def raise_for_status(self):
            if self.doc is None:
                raise stake_flow.requests.HTTPError("429")

        def json(self):
            return self.doc

    good = {"result": {"value": {"data": [base64.b64encode(account({7: (5, 1, 2)})).decode(), "base64"]}}}
    answers = [None, good]
    monkeypatch.setattr(stake_flow.requests, "post", lambda url, **_: Answer(answers.pop(0)))
    assert stake_flow.ask() == {7: (5, 1, 2)}
    answers[:] = [{"result": {"value": None}}, {"error": {}}]
    assert stake_flow.ask() == {} and json.dumps(answers) == "[]"


def test_it_is_published_as_soon_as_the_epoch_is_there(tmp_path, monkeypatch):
    """source_watch.py asks once after every epoch, and a new line is a reason to publish."""
    import threading

    import source_watch

    first, sent = max(stake_flow.past()) + 1, []
    w = source_watch.SourceWatch(tmp_path, threading.Event(), publish=lambda path, key: sent.append(key) or True)
    folder = tmp_path / "stake_sources"
    folder.mkdir()
    (folder / f"{first}.json.gz").write_bytes(b"")
    for name, answer in {"have": [first], "missing": []}.items():
        monkeypatch.setattr(w, name, lambda *_, answer=answer: answer)
    for part in (w.subsidy, w.doublezero, w.bills):
        monkeypatch.setattr(part, "step", lambda *_: False)
    monkeypatch.setattr(w.subsidy, "due", lambda *_: [])
    monkeypatch.setattr(w, "claims", lambda *_: None)
    monkeypatch.setattr(w, "build", lambda have: {"stake_sources": {}})
    monkeypatch.setattr(w, "paid_by_doublezero", lambda have: None)
    monkeypatch.setattr(w, "days", lambda: {first: "2026-12-29"})
    monkeypatch.setattr(w, "starts", lambda: {963: 1_776_945_600, first: 0})
    monkeypatch.setattr(stake_flow, "ask", lambda: {first: (400, 2, 1)})
    monkeypatch.setattr(source_watch, "PUBLISH_S", 0)
    w.step()
    assert "epochs/mainnet-beta/stake_flow.json" in sent
    doc = json.loads((tmp_path / "epochs" / "mainnet-beta" / "stake_flow.json").read_text())
    assert doc["to_epoch"] == first and doc["active_sol"][-1] == 400 and doc["dates"][-1] == "2026-12-29"
    assert doc["dates"][963 - 616] == "2026-04-23" and doc["dates"][962 - 616] is None         # the clock of the chain, where our own record has a hole
    sent.clear()
    w.step()
    assert not sent                                                                            # nothing new
