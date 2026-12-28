"""What the stake pools charge for their stake: bills made up here, every sum can be checked by hand."""

import gzip
import json
import struct

import income
import pool_fees
import pytest
from validator_age import b58decode, b58encode

VOTE = {name: b58encode(bytes([n]) * 32) for n, name in enumerate(("anna", "boris", "clara"), 1)}
BOND = {name: b58encode(bytes([n]) * 32) for n, name in enumerate(("anna", "boris", "clara", "stranger"), 11)}


def bond(config, name):
    return pool_fees.BOND + b58decode(config) + b58decode(VOTE[name])


def bill(name, sol, epoch):
    data = bytearray(pool_fees.EPOCH_AT + 8)
    data[:8], data[8:40] = pool_fees.SETTLEMENT, b58decode(BOND[name])
    struct.pack_into("<Q", data, pool_fees.TOTAL_AT, round(sol * 1e9))
    struct.pack_into("<Q", data, pool_fees.EPOCH_AT, epoch)
    return bytes(data)


BONDS = {BOND["anna"]: bond(pool_fees.AUCTION, "anna"), BOND["boris"]: bond(pool_fees.AUCTION, "boris"), BOND["clara"]: bond(b58encode(b"\7" * 32), "clara")}


def direct(name, epoch, sol, price, more=0, more_price=0):
    """A bill of The Vault: price in lamports for 1000 SOL"""
    return {"validatorVoteKey": VOTE[name], "epoch": epoch, "stakeLamports": str(round(sol * 1e9)), "pricePer1KSol": str(price), "poolStakeLamports": str(round(more * 1e9)), "poolPricePer1KSol": str(more_price), "amount": "1"}


def test_a_bill_of_the_vault_has_two_parts():
    rows = [direct("anna", 1125, 4000, 5_000_000, 500, 10_000_000), direct("boris", 1125, 0, 5_000_000), {k: v for k, v in direct("clara", 1125, 1000, 7_000_000).items() if not k.startswith("pool")}]
    assert pool_fees.vault(rows, 1125) == {VOTE["anna"]: 25_000_000, VOTE["clara"]: 7_000_000}                   # 4 * 0.005 + 0.5 * 0.01 SOL
    with pytest.raises(ValueError):
        pool_fees.vault(rows, 1124)


def test_a_bill_on_the_chain_belongs_to_the_validator_of_its_bond():
    bills = {"a": bill("anna", 1.5, 1124), "b": bill("boris", 0.25, 1124), "c": bill("clara", 9, 1124), "d": bill("stranger", 9, 1124), "e": bill("anna", 2, 1125)}
    assert pool_fees.settled(bills, BONDS) == {1124: {"a": [VOTE["anna"], 1_500_000_000], "b": [VOTE["boris"], 250_000_000]}, 1125: {"e": [VOTE["anna"], 2_000_000_000]}}


def payout(name, epoch, sol, kind="staker"):
    return {"epoch": epoch, "vote_account": VOTE[name], "payout_lamports": str(round(sol * 1e9)), "payout_type": kind}


def test_what_select_hands_on_is_one_sum():
    rows = [payout("anna", 1125, 0.2, "distributor"), payout("anna", 1125, 0.05), payout("boris", 1125, 1), payout("anna", 1124, 3)]
    assert pool_fees.select(rows) == {1125: {VOTE["anna"]: 250_000_000, VOTE["boris"]: 10**9}, 1124: {VOTE["anna"]: 3 * 10**9}}


def test_the_auction_says_the_price_of_a_thousand_sol():
    rows = [{"voteAccount": "x", "marinadeActivatedStakeSol": 50_000, "revShare": {"bidPmpe": 9, "auctionEffectiveBidPmpe": 0.03, "bidTooLowPenaltyPmpe": 0.01}},
            {"voteAccount": "no stake", "marinadeActivatedStakeSol": 0, "revShare": {"auctionEffectiveBidPmpe": 0.03}}, {"voteAccount": "old", "marinadeActivatedStakeSol": 1000, "revShare": {"auctionEffectiveBidPmpe": 0.1}},
            {"voteAccount": "no bond", "marinadeActivatedStakeSol": 50_000, "bondBalanceSol": 1.5, "revShare": {"auctionEffectiveBidPmpe": 0.01, "blacklistPenaltyPmpe": 5}},
            {"voteAccount": "bond", "marinadeActivatedStakeSol": 50_000, "bondBalanceSol": 1.5, "revShare": {"auctionEffectiveBidPmpe": 0.01}}]
    assert pool_fees.auction({"auctionData": {"validators": rows}}) == {"x": 2_000_000_000, "old": 100_000_000, "no bond": None, "bond": 500_000_000}


def test_a_sum_with_an_unknown_part_is_unknown():
    three = pool_fees.by_pool({"a": 10**9, "b": None}, {"a": 5 * 10**8, "b": 1}, {"c": 2 * 10**9})
    assert three == {"a": [1.0, 0.5, 0], "b": [None, 0.0, 0], "c": [0, 0, 2.0]}
    assert {vote: pool_fees.total(x) for vote, x in three.items()} == {"a": 1.5, "b": None, "c": 2.0}


def test_an_epoch_counts_when_all_its_bills_are_there(monkeypatch):
    monkeypatch.setattr(pool_fees, "end_of_past", lambda: 10)
    chain = {"10": {"a": ["x", 10**9]}, "11": {"b": ["x", 10**9], "c": ["y", 5 * 10**8]}, "12": {}, "13": {}, "14": {"d": ["x", 1]}, "15": {"e": ["x", 1]}}
    looked, vault = {"10": 12, "11": 11, "12": 13, "13": 15, "14": 15, "15": 15}, {"10": {}, "11": {"z": 10**8}, "12": {}, "13": {"x": 10**9}, "15": {}}
    select = {"10": {}, "11": {"x": 10**9}, "12": {}, "13": {}, "14": {}}
    # 10 is of the past; 12: the auction may still come; 13: it does not; 14 and 15: one of the others has not been there
    assert pool_fees.complete({"chain": chain, "vault": vault, "select": select, "looked": looked}) == {"11": {"x": [0, 1.0, 1.0], "y": [0, 0.5, 0], "z": [0.1, 0, 0]}, "13": {"x": [1.0, 0, 0]}}


class Answer:
    def __init__(self, doc, status=200):
        self.doc, self.status_code = doc, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise pool_fees.requests.HTTPError(self.status_code)

    def json(self):
        return self.doc


@pytest.fixture
def world(monkeypatch, tmp_path):
    """The chain, GitHub and the API of Select as they are at a moment: chain {address: data}, files {epoch: rows}, payouts [rows]."""
    now = {"chain": {}, "files": {}, "payouts": [], "asked": []}

    def post(url, json, **_):
        begins = json["params"][1]["filters"][0]["memcmp"]["bytes"]
        found = BONDS if begins == b58encode(pool_fees.BOND) else now["chain"]
        return Answer({"result": [{"pubkey": k, "account": {"data": [pool_fees.base64.b64encode(v).decode(), "base64"]}} for k, v in found.items()]})

    def get(url, **_):
        if "from_epoch" in url:
            first, last = (int(x.split("=")[1]) for x in url.split("?")[1].split("&"))
            now["asked"].append((first, last))
            return Answer([x for x in now["payouts"] if first <= x["epoch"] <= last]) if now["payouts"] is not None else Answer(None, 502)
        epoch = int(url.split("/")[-2])
        now["asked"].append(epoch)
        return Answer(now["files"].get(epoch), 200 if epoch in now["files"] else 404)

    monkeypatch.setattr(pool_fees.requests, "post", post)
    monkeypatch.setattr(pool_fees.requests, "get", get)
    monkeypatch.setattr(pool_fees.time, "sleep", lambda s: None)
    monkeypatch.setattr(pool_fees, "SELECT_FROM", 1120)
    monkeypatch.setattr(pool_fees, "AT_ONCE", 2)
    past = tmp_path / "past.json.gz"
    past.write_bytes(gzip.compress(json.dumps(pool_fees.build({e: {VOTE["anna"]: 10**9} for e in range(1119, 1123)}, {1119: {VOTE["boris"]: 10**9}, 1121: {}, 1122: {}}, 1122)).encode()))
    monkeypatch.setattr(pool_fees, "PAST", past)
    return now


def test_bills_that_are_closed_stay_with_us(world, tmp_path):
    bills = pool_fees.Bills(tmp_path)
    world["chain"], world["files"], world["payouts"] = {"a": bill("anna", 1, 1123)}, {}, [payout("anna", 1121, 0.5), payout("clara", 1122, 0.5), payout("boris", 1123, 2)]
    assert bills.step(1123, 1e6) is False and 1123 not in bills.read()                                              # no file of The Vault yet
    assert world["asked"] == [1123, (1120, 1121), (1122, 1123)]
    assert bills.step(1123, 1e6 + 60) is False and len(world["asked"]) == 3                                         # not so soon again
    world["chain"], world["files"] = {"b": bill("boris", 3, 1123)}, {1123: [direct("boris", 1123, 1000, 10**8)]}    # the first one is closed
    assert bills.step(1123, 2e6) is True and bills.read()[1123] == {VOTE["anna"]: [0, 1.0, 0], VOTE["boris"]: [0.1, 3.0, 2.0]}
    assert world["asked"][3:] == [1123]                                                                             # and Select is not asked twice for an epoch
    assert bills.step(1124, 3e6) is False                                                                           # nothing new: no new files for everybody


def test_the_past_waits_for_the_payouts_of_its_epoch(world, tmp_path):
    bills = pool_fees.Bills(tmp_path)
    assert bills.read() == {1119: {VOTE["anna"]: [0, 1.0, 0], VOTE["boris"]: [1.0, 0, 0]}}                          # before Select there is nothing to wait for
    world["chain"], world["payouts"] = {"a": bill("anna", 1, 1123)}, [payout("anna", 1120, 0.25), payout("clara", 1122, 0.5)]
    bills.step(1123, 1e6)
    known = bills.read()
    assert known[1120] == {VOTE["anna"]: [0, 1.0, 0.25], VOTE["boris"]: [None, 0, 0]}                               # the file of The Vault was missing between two others
    assert known[1121] == {VOTE["anna"]: [0, 1.0, 0]} and known[1122] == {VOTE["anna"]: [0, 1.0, 0], VOTE["clara"]: [0, 0, 0.5]} and 1123 not in known


def test_one_source_that_fails_does_not_stop_the_others(world, tmp_path):
    bills = pool_fees.Bills(tmp_path)
    world["files"], world["payouts"] = {1123: [direct("boris", 1123, 1000, 10**8)]}, None
    assert bills.step(1123, 1e6) is False                                                                           # not one bill on the chain: that is an error, not an empty epoch
    kept = bills.load("bills.json", {})
    assert kept["chain"] == {} and kept["select"] == {} and kept["vault"] == {"1123": {VOTE["boris"]: 10**8}}


def test_a_row_of_the_income_ends_with_the_bills():
    earned = {VOTE["anna"]: [[e, 40_000, 5, 5, 0] for e in (1064, 1065, 1066)]}
    figures = [(e, {VOTE["anna"]: (40_000, 4, 0, 0.1, 0, {})}) for e in (600, 1064, 1065, 1066)]
    docs, every = income.build(figures, earned, {}, {e: "2026-12-01" for e in (600, 1064, 1065, 1066)}, bills={1000: {VOTE["anna"]: [None, 3, 0]}, 1064: {VOTE["anna"]: [0.05, 0.2, 0], VOTE["boris"]: [1, 0, 0]}, 1065: {VOTE["anna"]: [0, 0, 0], VOTE["boris"]: [1, 0, 0]}})
    rows = [dict(zip(docs[VOTE["anna"]]["fields"], row)) for row in docs[VOTE["anna"]]["rows"]]
    assert [x["pool_fees_sol"] for x in rows] == [0, 0.25, 0, None]                                                 # before the first auction, billed, not billed, not known yet
    assert rows[1]["net_sol"] == rows[2]["net_sol"] and every["all"]["pool_fees_sol"] == [0, 1.25, 1, None]         # the net is what it was
    assert docs[VOTE["anna"]]["pool_fees"] == {"fields": ["epoch", "the_vault_sol", "marinade_sol", "marinade_select_sol"], "rows": [[1000, None, 3, 0], [1064, 0.05, 0.2, 0]], "total_sol": [0.05, 3.2, 0], "unknown": [1, 0, 0]}
    assert every["meta"]["pools"] == {"the_vault": "The Vault", "marinade": "Marinade", "marinade_select": "Marinade Select"}


def test_who_never_had_a_bill_has_no_block_of_bills():
    docs, _ = income.build([(1064, {"v": (40_000, 4, 0, 0.1, 0, {})})], {"v": [[1064, 40_000, 5, 5, 0]]}, {}, {1064: "2026-12-01"}, bills={1064: {"other": [1, 0, 0]}})
    assert docs["v"]["pool_fees"] is None and docs["v"]["rows"][0][-1] == 0


def test_the_file_of_the_past_is_there():
    known = pool_fees.past()
    assert min(known) == pool_fees.FROM and pool_fees.end_of_past() - min(known) + 1 == len(known) and all(len(two) == 2 and all(x is None or x >= 0 for x in two) for row in known.values() for two in row.values())
