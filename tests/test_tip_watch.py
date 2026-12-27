"""Who takes tips and has no account for them in this epoch."""

import json
import threading

import timeline
import tip_watch
from solana_analyzer import tip_account_of
from tip_watch import PROGRAM, TipWatch, address

VOTES = [c * 44 for c in "ABCDEF"]                                   # as good as any other key for this


class Chain:
    """An RPC node of a made-up network. opened: {(vote, epoch)}, made: {vote: blocks}"""

    def __init__(self, opened=(), made=None, epoch=10, most=100):
        self.opened, self.made, self.epoch, self.most, self.asked = set(opened), made or {}, epoch, most, []

    def __call__(self, method, params=None):
        self.asked.append(method)
        if method == "getEpochInfo":
            return {"epoch": self.epoch}
        if method == "getVoteAccounts":
            rows = [{"votePubkey": v, "nodePubkey": f"node {v}", "activatedStake": 5} for v in VOTES]
            return {"current": rows[:5], "delinquent": rows[5:] + [{"votePubkey": "G" * 44, "nodePubkey": "node G", "activatedStake": 0}]}
        if method == "getBlockProduction":
            return {"value": {"byIdentity": {f"node {v}": [n + 1, n] for v, n in self.made.items()}}}
        keys, there = params[0], {address(v, e) for v, e in self.opened}
        if len(keys) > self.most:
            raise RuntimeError("too many")
        return {"value": [{"owner": PROGRAM, "lamports": 1} if k in there else None for k in keys]}


def watch(chain, tmp_path):
    w = TipWatch("mainnet-beta", ["http://127.0.0.1:9"], str(tmp_path), threading.Event())
    w.rpc = chain
    return w


A, B, C, D, E, F = VOTES


def test_the_address_is_the_one_on_the_chain():
    assert address("HwcVgFSgmfeeF7zGFUBLoVA8Hpx8rtwyfCrJ1npBaSVC", 1126) == "BCsWmtEZqgJSsv4xeShe2uMkaNAWGre6AhdBfdaFvNjL"          # read there on 27 December 2026


def test_who_makes_blocks_without_an_account(tmp_path):
    chain = Chain({(v, 9) for v in (A, B, C, D)} | {(A, 10)}, {A: 40, B: 12, C: 7, E: 90})
    w = watch(chain, tmp_path)
    w.step()
    assert w.had == {A, B, C, D} and w.has == {A} and {v: row[0] for v, row in w.missing.items()} == {B: 12}      # C has made too few, D none, E takes no tips
    since = w.missing[B][1]
    chain.made.update({B: 16, C: 8}); chain.opened.add((C, 10))
    w.step()
    assert w.missing == {B: [16, since]} and w.has == {A, C}
    chain.opened.add((B, 10))
    w.step()
    assert not w.missing and w.has == {A, B, C}


def test_a_new_epoch_says_what_was_missing_until_the_end(tmp_path):
    chain = Chain({(v, 9) for v in (A, B, C)}, {A: 40, B: 12, C: 20})
    w = watch(chain, tmp_path)
    w.step()
    assert set(w.missing) == {A, B, C}
    chain.opened |= {(C, 10)}                                                                                          # in the last minutes of the epoch
    chain.epoch, chain.made = 11, {}
    w.step()
    assert w.last == {"epoch": 10, "missing": {A: 40, B: 12}} and w.had == {C} and not w.missing
    chain.epoch = 13                                                                                                   # it did not run in between: nothing is said about epoch 12
    w.step()
    assert w.last is None


def test_what_it_knows_survives_a_restart(tmp_path):
    w = watch(Chain({(A, 9), (B, 9), (A, 10)}, {A: 9, B: 9}), tmp_path)
    w.genesis = "g"
    w.step()
    w.save()
    doc = json.loads((tmp_path / "watch" / "mainnet-beta_tips.json").read_text())
    new = watch(Chain(), tmp_path)
    new.restore(doc)
    assert (new.epoch, new.had, new.has, new.missing, new.last) == (w.epoch, w.had, w.has, w.missing, w.last)


def test_a_node_that_answers_for_ten_accounts_only(tmp_path):
    chain = Chain({(v, 9) for v in VOTES}, {}, most=3)
    tip_watch.AT_ONCE_FREE, before = 3, tip_watch.AT_ONCE_FREE
    try:
        w = watch(chain, tmp_path)
        w.step()
    finally:
        tip_watch.AT_ONCE_FREE = before
    assert w.had == set(VOTES)


def test_what_the_record_says():
    doc = {"epoch": 10, "had": {A, B, C}, "has": {A}, "missing": {B: [12, 1798380000]}, "last": {"epoch": 9, "missing": {D: 180, C: 9}}}
    assert tip_account_of(A, doc) == {"epoch": 10, "open": True, "blocks": None, "since": None, "last_epoch_blocks": None}
    assert tip_account_of(B, doc) == {"epoch": 10, "open": False, "blocks": 12, "since": "2026-12-27T14:00+00:00", "last_epoch_blocks": None}
    assert tip_account_of(C, doc)["open"] is None and tip_account_of(D, doc)["last_epoch_blocks"] == 180 and tip_account_of(E, doc) is None


def test_what_the_operator_reads():
    records = [{"vote_account": v, "tip_account": t} for v, t in ((A, {"epoch": 10, "open": False, "blocks": 12, "last_epoch_blocks": 5}), (B, {"epoch": 10, "open": None, "blocks": None, "last_epoch_blocks": 180}),
                                                                 (C, {"epoch": 10, "open": True, "blocks": None, "last_epoch_blocks": None}), (D, None))]
    told = timeline.warnings(records, None, None)
    assert set(told) == {A, B} and told[A]["tips 10"].startswith("It has made 12 blocks in epoch 10 without an account for tips, which it had in epoch 9.")
    assert told[B] == {"tips 9": "In all of epoch 9 it had no account for tips, and made 180 blocks without one"}
    assert timeline.to_do(told)[A][0]["kind"] == "tips"
