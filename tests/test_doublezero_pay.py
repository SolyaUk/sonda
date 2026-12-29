"""What DoubleZero pays for the blocks of a validator, who does not get it, and whose blocks do not arrive."""

import gzip
import json
import struct
import time
from datetime import date, timedelta

import pytest
import requests

import doublezero_pay as dz
import solana_analyzer as analyzer
import timeline
from solana_analyzer import doublezero_of
from validator_age import b58encode

KEYS = [b58encode(bytes([n]) * 32) for n in range(1, 7)]
A, B, C, D, E, F = KEYS
DAYS = {e: (date(2026, 10, 30) + timedelta(days=e - 100)).isoformat() for e in range(100, 140)}        # an epoch a day, 100 begins on 30 October


def feed(year, month, usdc, chain=1, share=5000):
    return dz.FEED + bytes(32) + struct.pack("<HBBHBBQQH6x", year, month, 255, share, 255, 255, round(usdc * 1e6), 0, chain)


def journal(own, others, posted):
    return dz.JOURNAL + bytes(64) + struct.pack("<QQQQQQqQII", own, others, 0, 0, 0, 0, posted, 0, 5, 5)


def where(identity, owner=b"\x07" * 32):
    return dz.WHERE + identity + owner + bytes(112)


def test_the_months_from_the_accounts_of_the_program():
    found = dz.feeds({"x": feed(2026, 11, 1000), "y": feed(2026, 11, 200.5), "other chain": feed(2026, 11, 5, chain=0), "empty": feed(2026, 11, 0), "ahead": feed(2027, 1, 40), "else": b"12345678" + bytes(120)})
    assert [(k, m, usdc, share) for k, m, usdc, share in found] == [("x", "2026-11", 1000.0, 0.5), ("y", "2026-11", 200.5, 0.5), ("ahead", "2027-01", 40.0, 0.5)]
    got = dz.months(found, {"x": journal(650, 350, 1_796_430_400), "y": journal(650, 350, 1_796_430_394)})
    # half for those who send, a tenth of it burned, 35% of the rest for the makers of the client: 29.25% of 1200.50
    assert got == {"2026-11": {"usdc": 1200.5, "feeds": 2, "pays": 351.15, "weight": 1000, "own": 650, "posted": 1_796_430_394},
                   "2027-01": {"usdc": 40.0, "feeds": 1, "pays": None, "weight": None, "own": None, "posted": None}}
    with pytest.raises(ValueError):
        dz.months(found, {"x": journal(650, 350, 1), "y": journal(651, 350, 1)})


def test_an_empty_owner_is_no_address():
    assert dz.addressed({"1": where(bytes([1]) * 32), "2": where(bytes([2]) * 32, bytes(32)), "3": feed(2026, 11, 1)}) == {A}


def test_an_epoch_belongs_to_the_month_in_which_it_ends():
    have, slots = list(range(100, 135)), {e: 10 + e for e in range(100, 135)}
    november = sum(slots[e] for e in range(101, 131))                    # 101 begins on 31 October and ends on the first, 130 ends on 30 November
    assert dz.epochs_of("2026-11", DAYS, have) == [101, 130] and dz.epochs_of("2026-11", DAYS, have, november * 10000, slots) == [101, 130]
    later = november - slots[101] + slots[131]                           # an epoch that ended some minutes off midnight
    assert dz.epochs_of("2026-11", DAYS, have, later * 10000, slots) == [102, 131]
    assert dz.epochs_of("2026-11", DAYS, have, november * 10000 + 1, slots) is None and dz.epochs_of("2027-05", DAYS, have) is None


def network():
    """Two epochs of November and one of December. A sends all, B half, C has stopped, D never began, E has left the network."""
    exports = {129: {A: 60, B: 20, C: 20}, 130: {A: 40, B: 20, E: 40}, 131: {A: 50, B: 10}}
    blocks = {129: {A: 60, B: 40, C: 20, D: 8, E: 40}, 130: {A: 40, B: 40, C: 12, D: 8, E: 40}, 131: {A: 50, B: 20, C: 16, D: 4}}
    ledger = {"2026-11": {"usdc": 1000, "feeds": 1, "pays": 100.0, "weight": 2_000_000, "own": 1_300_000, "posted": 1_796_430_394}, "2026-12": {"usdc": 70, "feeds": 1, "pays": None, "weight": None, "own": None, "posted": None}}
    return exports, blocks, ledger


def test_who_gets_what():
    exports, blocks, ledger = network()
    money = dz.shares(ledger, exports, {129: "2026-11-28", 130: "2026-11-29", 131: "2026-11-30", 132: "2026-12-01"})
    assert money["2026-11"]["epochs"] == [129, 130] and money["2026-12"]["epochs"] == [131, 131] and money["2026-12"]["usdc_of"] == {}
    assert money["2026-11"]["usdc_of"] == {A: 50.0, B: 20.0, C: 10.0, E: 20.0} and money["2026-11"]["slots"] == {A: 100, B: 40, C: 20, E: 40}
    rows = dz.of_everybody(money, {A}, exports, blocks, {A: 100, B: 100, C: 100, D: 128}, 1_796_500_000)
    assert rows[A] == {"slots": 50, "led": 50, "last": 131, "address": True, "months": [["2026-11", 100, 50.0]], "waits": [], "silent": None, "agreed": None}
    assert rows[B]["waits"] == [["2026-11", 20.0]] and rows[B]["silent"] is None and (rows[B]["slots"], rows[B]["led"]) == (10, 20)
    assert (rows[C]["silent"], rows[C]["last"]) == (2, 129) and (rows[D]["silent"], rows[D]["last"], rows[D]["months"]) == (3, None, [])
    assert rows[E]["silent"] is None and rows[E]["waits"] == [["2026-11", 20.0]]                 # it has left, but its money is still there
    late = dz.of_everybody(money, {A}, exports, blocks, {}, 1_796_430_394 + dz.KEPT_S)
    assert late[B]["waits"] == [] and late[B]["months"]                                            # after three months nobody gets it any more
    every = dz.summary(money, exports, blocks, rows, "2026-12")
    assert every["months"][0] == {"month": "2026-11", "epochs": [129, 130], "feeds": 1, "usdc": 1000, "validators_usdc": 100, "validators": 4, "no_address": 3, "no_address_usdc": 50, "posted": "2026-12-05"}
    assert every["months"][1]["validators_usdc"] is None and every["slots_pct"] == [59.52, 71.43, 66.67] and every["validators"] == [3, 3, 2]
    assert len(dz.summary(money, exports, blocks, rows, "2026-11")["months"]) == 1


def test_a_month_that_does_not_agree_with_the_chain_gives_no_amounts():
    exports, blocks, ledger = network()
    ledger["2026-11"]["weight"] += 10000
    money = dz.shares(ledger, exports, {129: "2026-11-28", 130: "2026-11-29", 131: "2026-11-30", 132: "2026-12-01"})
    assert money["2026-11"]["usdc_of"] == {} and [m["month"] for m in dz.summary(money, exports, blocks, {}, "2026-12")["months"]] == ["2026-12"]


def test_silence_needs_blocks_that_could_have_arrived():
    assert dz.quiet(120, {119: 8, 120: 8, 121: 4, 122: 4}, 100) == 2 and dz.quiet(None, {119: 8, 120: 8, 121: 8}, 119) == 2
    assert dz.quiet(120, {121: 400}, 100) is None                         # one epoch says nothing
    assert dz.quiet(120, {121: 4, 122: 0, 123: 0}, 100) is None           # it has led only once
    assert dz.quiet(None, {120: 8, 121: 8}, 121) is None                  # set up only now
    assert dz.quiet(100, {120: 8, 121: 8, 122: 8}, 121) is None and dz.quiet(100, {120: 8, 121: 8, 122: 8}, 120) == 2       # nor is it blamed for the time before that


def snapshot(tmp_path, epoch, on):
    """The one of now (epoch None) or the archived one of an epoch, with the validators in `on` set up to send"""
    records = [{"identity_pubkey": i, "vote_account": i.lower(), "dz_multicast_publisher": i in on} for i in (A, B, C, D)] + [{"identity_pubkey": E, "dz_multicast_publisher": True}]
    path = tmp_path / "current" / "mainnet-beta" / "validators.json" if epoch is None else tmp_path / "epochs" / "mainnet-beta" / "5eykt4Us" / f"epoch-{epoch}.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps({"records": records}).encode()
    path.write_bytes(text if epoch is None else gzip.compress(text))


def test_since_when_it_is_set_up(tmp_path):
    p = dz.Payments(tmp_path)
    p.look(131)
    assert p.load("set_up.json", None) is None                               # there is no snapshot yet
    for epoch, on in ((127, (A, B, C)), (128, (A, C)), (129, (A, B)), (130, (A, B, C)), (None, (A, C, D))):
        snapshot(tmp_path, epoch, on)
    p.look(131)
    assert p.load("set_up.json", None) == {A: [127, 131], B: [129, 130], C: [130, 131], D: [131, 131]}       # E is no validator
    snapshot(tmp_path, None, (A, B, D))
    p.look(132)
    assert p.load("set_up.json", None) == {A: [127, 132], C: [130, 131], B: [132, 132], D: [131, 132]}       # B was away for longer than C, and begins anew
    snapshot(tmp_path, None, ())
    p.look(132)
    assert len(p.load("set_up.json", None)) == 4                             # all of them at once: the list was not there


class Answer:
    def __init__(self, status, rows=()):
        self.status_code, self.rows = status, list(rows)

    def raise_for_status(self):
        if self.status_code != 200:
            raise requests.HTTPError(self.status_code)

    def json(self):
        return self.rows


def line(epoch, identity, slots, client=6):
    return {"epoch": epoch, "node_identity": identity, "client_id": client, "software_client": "x", "number_of_leader_slots": slots}


def test_reading_the_export(monkeypatch, tmp_path):
    p, answers = dz.Payments(tmp_path), {}
    monkeypatch.setattr(requests, "get", lambda url, timeout, headers: answers[int(url.rsplit("/", 1)[1][:-5])])
    answers.update({1100: Answer(200, [line(1100, A, 40), line(1100, A, 8, 1), line(1100, B, 4)]), 1101: Answer(403), 1102: Answer(200, [line(1100, A, 4)]), 1103: Answer(500)})
    assert p.export(1100) and json.loads(gzip.decompress(p.path(1100).read_bytes())) == {A: 48, B: 4}          # a new client in this epoch
    assert not p.export(1101) and not p.path(1101).exists()                 # it is not there yet
    with pytest.raises(ValueError):
        p.export(1102)
    with pytest.raises(requests.HTTPError):
        p.export(1103)


def test_what_is_asked_and_how_often(tmp_path):
    p = dz.Payments(tmp_path)
    p.folder.mkdir()
    for e in range(dz.FROM, dz.FROM + 10):
        p.path(e).write_bytes(b"")
    now, last = p.path(dz.FROM).stat().st_mtime + 60, dz.FROM + 11
    assert p.due(last, now) == [last, last - 1]                              # the latest first
    assert p.due(last, now + 90000) == [last, last - 1, last - 2, last - 3]   # DoubleZero has corrected some of the last ones
    p.tried = {last: now}
    assert p.due(last, now + 600) == [last - 1]


def test_leader_slots_by_identity():
    spans = {"vote a": [[100, 110, A], [111, 120, B]], "vote b": [[105, 120, C]]}
    assert dz.by_epoch({99: {"vote a": 4}, 110: {"vote a": 4, "vote b": 8}, 121: {"vote a": 12, "nobody": 4}}, spans) == {99: {A: 4}, 110: {A: 4, C: 8}, 121: {B: 12}}


def row(**more):
    return {"slots": 0, "led": 40, "last": None, "address": True, "months": [], "waits": [], "silent": None, "former": {}, **more}


def test_what_the_operator_hears():
    of = lambda r, set_up=True: doublezero_of(r, 1125, set_up)
    assert of(row()) is None and of(row(silent=3), set_up=False) is None      # it never sent anything, and does not want to
    heard = lambda p: timeline.of_doublezero(p, A)
    owed = of(row(address=False, last=1125, slots=40, months=[["2026-10", 80, 22.17], ["2026-11", 90, 23.34]], waits=[["2026-10", 22.17], ["2026-11", 23.34]]))
    assert owed["waits_usdc"] == 45.51 and owed["terms"] is None and heard(owed) == {
        "doublezero 2026-11": "DoubleZero has 45.51 USDC for its blocks of October to November 2026 and cannot pay them out, because nobody has said where to. One command does that, with the key of the identity: "
                              f"doublezero-solana feeds publisher-rewards configure --node-id {A} --rewards-token-owner YOUR_WALLET -k IDENTITY_KEYPAIR. It pays in 2Z, or in USDC with --rewards-token-mint usdc. "
                              "By its code DoubleZero keeps the money for three months"}
    year = of(row(address=False, last=1125, months=[["2026-12", 80, 5], ["2027-01", 90, 5]], waits=[["2026-12", 5], ["2027-01", 5]]))
    assert "of December 2026 to January 2027 and" in heard(year)["doublezero 2027-01"]
    assert heard(of(row(address=False, last=1125, months=[["2026-11", 1, 0.4]], waits=[["2026-11", 0.4]]))) == {}         # less than a dollar
    stopped, never = of(row(silent=16, last=1078)), of(row(silent=5))
    assert heard(stopped) == {"silence 1078": "It is set up to send its blocks to DoubleZero, but none of them has arrived there since epoch 1078, so it is not paid for them. Every second time that begins with an update of the software"}
    assert "in the last 5 epochs" in heard(never)["silence 0"] and heard(of(row(silent=16, last=1078, months=[["2026-10", 1, 1]]), False)) == {}
    said = timeline.to_do(timeline.warnings([{"vote_account": "v", "identity_pubkey": A, "doublezero_pay": {**owed, "silent_epochs": 2}}], None, None))
    assert [x["kind"] for x in said["v"]] == ["subsidy", "doublezero"]


def settings(flags=0xeffc, terms=bytes(32), before=bytes(32), until=0):
    data = bytearray(10240)
    data[:16] = dz.SETTINGS + struct.pack("<Q", flags)
    data[272:304], data[304:336], data[336:344] = terms, before, struct.pack("<q", until)
    return {"settings": bytes(data)}


def test_the_terms_of_use_and_who_has_said_yes():
    """The layout: malbeclabs/doublezero, offchain/crates/solana-sdk/src/feed_subscription/state.rs"""
    old, new = b"\x11" * 32, b"\x22" * 32
    assert dz.terms_of(settings()) is None                                                 # so it was on 29 December 2026
    assert dz.terms_of(settings(terms=new)) == {"sha256": "22" * 32, "hold": False, "before": None, "until": None}
    terms = dz.terms_of(settings(0xeffc | 1 << 18, new, old, 1_800_000_000))
    assert terms == {"sha256": "22" * 32, "hold": True, "before": "11" * 32, "until": 1_800_000_000}
    with pytest.raises(ValueError):
        dz.terms_of({})
    said = {k: where(bytes([n]) * 32)[:152] + yes for k, n, yes in (("1", 1, new), ("2", 2, old), ("3", 3, bytes(32)))}
    assert dz.agreed(said, terms, 1_799_999_999) == {A, B} and dz.agreed(said, terms, 1_800_000_000) == {A}


def test_what_the_operator_hears_about_the_terms():
    asked, held = {"sha256": "22" * 32, "hold": False, "agreed": 1, "of": 3}, {"sha256": "22" * 32, "hold": True, "agreed": 1, "of": 3}
    paid = lambda terms, **more: timeline.of_doublezero(doublezero_of(row(last=1125, months=[["2026-11", 90, 23.34]], **more), 1125, True, terms), A)
    assert paid(None, agreed=None) == {} == paid(held, agreed=True)
    text = paid(held, agreed=False)
    assert set(text) == {"doublezero terms"} and "Until it does, its pay is held back" in text["doublezero terms"] and f"--node-id {A} " in text["doublezero terms"]
    assert "can be held back" in paid(asked, agreed=False)["doublezero terms"]
    both = paid(held, agreed=False, address=False, waits=[["2026-11", 23.34]])             # no address yet: one command, one line
    assert set(both) == {"doublezero 2026-11"} and "prints the terms of use" in both["doublezero 2026-11"]
    former = timeline.of_doublezero(doublezero_of(row(last=1125, months=[["2026-11", 90, 23.34]], waits=[["2026-11", 23.34]], former={B: 23.34}), 1125, True), A)
    assert f"--node-id {B} " in former["doublezero 2026-11"]                               # the money waits for the identity of before
    assert timeline.to_do({"v": text})["v"][0]["kind"] == "subsidy"


def test_half_an_advice_is_made_whole_where_it_stands():
    old = ["2026-12-28", 1127, "doublezero 2026-11", "DoubleZero has 1.00 USDC ..., because nobody has said where to. " + timeline.HALF + "By its code DoubleZero keeps the money for three months"]
    other = ["2026-12-20", 1119, "ticket", "The SOL in the vote account ..."]
    notes = timeline.noted({"v": [list(old), list(other)], "w": [list(old)]}, "2026-12-30", 1129, {"v": {"doublezero 2026-11": "the whole advice"}, "w": {}})
    assert notes == {"v": [["2026-12-28", 1127, "doublezero 2026-11", "the whole advice"], other], "w": [old]}


def test_one_validator_in_its_file():
    assert dz.of_one(None) is None and dz.of_one(row()) is None
    assert dz.of_one(row(address=False, months=[["2026-11", 90, 23.34]], waits=[["2026-11", 23.34]])) == {
        "fields": ["month", "slots", "usdc"], "months": [["2026-11", 90, 23.34]], "address": False, "waits_usdc": 23.34}


def test_all_together(monkeypatch, tmp_path):
    """From the kept files to now.json, as source_watch.py does it."""
    p, (exports, blocks, ledger) = dz.Payments(tmp_path), network()
    known = {i.lower(): [[129, 131, i]] for i in (A, B, C, D)}
    assert p.count({}, blocks, known) == (None, {})
    for e, rows in exports.items():
        p.folder.mkdir(exist_ok=True)
        p.path(e).write_bytes(gzip.compress(json.dumps(rows).encode()))
    p.keep("pay.json", {"at": 1_796_500_000, "months": ledger, "addresses": [A]})      # as an older version left it
    (tmp_path / "current" / "mainnet-beta").mkdir(parents=True)
    (tmp_path / "current" / "mainnet-beta" / "validators.json").write_text(json.dumps({"records": [
        {"identity_pubkey": A, "vote_account": "a", "dz_multicast_publisher": True}, {"identity_pubkey": B, "vote_account": "b"}, {"identity_pubkey": C, "vote_account": "c", "dz_multicast_publisher": True}]}))
    p.look(132)
    p.look(133)
    assert p.load("set_up.json", {}) == {A: [132, 133], C: [132, 133]}       # since the first time
    p.keep("set_up.json", {A: [128, 133], C: [129, 133]})
    every, rows = p.count({129: "2026-11-28", 130: "2026-11-29", 131: "2026-11-30", 132: "2026-12-01"}, blocks, known, 1_796_500_000)
    doc = p.load("now.json", {})
    assert doc["epoch"] == 131 and doc["all"]["slots_pct"] == 66.67 and doc["votes"][C.lower()]["silent"] == 2 and set(doc["votes"]) == {A.lower(), B.lower(), C.lower()} == set(rows)      # E is no validator any more
    assert every["epochs"] == [129, 130, 131] and doc["terms"] is None and doc["votes"][A.lower()]["agreed"] is None
    p.keep("pay.json", {"at": 1_796_500_000, "months": ledger, "addresses": [A, B], "terms": {"sha256": "22" * 32, "hold": True, "before": None, "until": None}, "agreed": [B, E]})
    p.count({129: "2026-11-28", 130: "2026-11-29", 131: "2026-11-30", 132: "2026-12-01"}, blocks, known, 1_796_500_000)
    doc = p.load("now.json", {})
    assert doc["terms"] == {"sha256": "22" * 32, "hold": True, "agreed": 1, "of": 2} and (doc["votes"][A.lower()]["agreed"], doc["votes"][B.lower()]["agreed"]) == (False, True)


def test_on_the_record_and_in_the_summary(tmp_path):
    a = object.__new__(analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir = "mainnet-beta", str(tmp_path)
    a.records = [analyzer.NodeInfo(identity_pubkey=k, ip_address=None, role="validator", vote_account=f"vote {k}", dz_multicast_publisher=on) for k, on in ((A, True), (B, None), (C, True), (D, None))]
    for r in a.records:
        r.is_validator = True
    a._attach_doublezero_pay()
    assert a.doublezero_pay is None                                          # not written yet
    (tmp_path / "doublezero").mkdir()
    doc = {"at": time.time(), "epoch": 1125, "all": {"slots_pct": 41.5, "validators": 315, "months": [{"month": "2026-11"}]}, "votes": {f"vote {i}": x for i, x in {
        A: row(slots=40, last=1125, months=[["2026-11", 90, 23.34]]), B: row(address=False, last=1120, months=[["2026-11", 9, 2.34]], waits=[["2026-11", 2.34]]),
        C: row(silent=7, last=1118, months=[["2026-11", 9, 2.34]]), D: row(silent=7), E: row(silent=7)}.items()}}
    (tmp_path / "doublezero" / "now.json").write_text(json.dumps(doc))
    a._attach_doublezero_pay()
    assert a.doublezero_pay == {"epoch": 1125, "slots_pct": 41.5, "validators": 315, "no_address": 1, "waits_usdc": 2, "silent": 1, "months": [{"month": "2026-11"}], "terms": None}
    assert [r.doublezero_pay and r.doublezero_pay["silent_epochs"] for r in a.records] == [None, None, 7, None] and a.records[3].doublezero_pay is None
    (tmp_path / "doublezero" / "now.json").write_text(json.dumps({**doc, "at": time.time() - 3 * 86400}))
    a._attach_doublezero_pay()
    assert a.doublezero_pay is None                                          # too old to say who has no address
