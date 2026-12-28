"""
pool_fees.py - what a validator pays to stake pools for their stake, epoch by epoch (v1.1, 2026-12-28)

Not all stake is a gift. Two pools send a bill after every epoch, and both keep their bills where everybody can read them:

  The Vault         so much for every thousand SOL, a quarter of what they have brought. On GitHub since epoch 763, one file per epoch
  Marinade          an auction since epoch 652: who wants the stake bids a part of what it brings and pays from a bond. The bill is an account
                    on the chain (settlement, max_total_claim), made about two hours after the end of the epoch and closed three days later
  Marinade Select   its product for institutions, since epoch 779: the validator hands on to them what is above its own agreed part. All
                    payouts are in an open API; for 183 bills of three epochs it says to the lamport what the chain said

Published in epochs/mainnet-beta/income/<vote>.json: the sum of them as the last field of a row, and under pool_fees what each of them has
charged (v1.1). For how much stake is not said there. A pool that has another agreement with a validator does not show it, and nobody can
tell from here.

The bills of the auction before we have begun to read the chain are gone, but the auction publishes its results: the price of the epoch times
the active stake (github.com/marinade-finance/ds-sam-pipeline). Compared with 152 bills of three epochs, all of them together differ by 0.1% to
0.4%. Where the bond did not hold what the auction asked for, nobody knows whether it was paid: null. These and the files of The Vault until
then are in past/pool_fees.json.gz, made once with --past.

Kept in <data_dir>/pool_fees/: bills.json, everything that we have seen, and known.json, {epoch: {vote: [SOL, SOL, SOL]}} of the epochs since then
of which all bills are there: its time says when there is something new. Called by source_watch.py. By hand, for the file in past/:

  python3 pool_fees.py --past pool_fees.json.gz --auctions <clone of ds-sam-pipeline> --vault <clone of stake-as-a-service-data> --until 1125
"""

import argparse
import base64
import gzip
import hashlib
import json
import logging
import os
import struct
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
from validator_age import b58encode                                       # noqa: E402

logger = logging.getLogger("source_watch")

VAULT = "https://raw.githubusercontent.com/SolanaVault/stake-as-a-service-data/main/{}/invoices.json"
SELECT = "https://institutional-staking.marinade.finance/v1/payouts/epoch?from_epoch={}&to_epoch={}"
NODES = ("https://api.mainnet-beta.solana.com",)
BONDS = "vBoNdEvzMrSai7is21XgVYik65mqtaKXuSdMBJ1xkW4"
AUCTION = "vbMaRfmTCg92HWGzmd53APkMNpPnGVGZTUHwUJQkXAU"                      # the same program keeps the bonds of Select and of others
SETTLEMENT, BOND = (hashlib.sha256(f"account:{name}".encode()).digest()[:8] for name in ("Settlement", "Bond"))      # how such accounts begin
TOTAL_AT, EPOCH_AT = 104, 144
AGENT = "SONDA (https://sonda.network)"
PAST = Path(__file__).resolve().parent / "past" / "pool_fees.json.gz"
FROM, SELECT_FROM = 652, 779               # the first auction, before that nobody sent a bill; the first payouts of Select
ASK_S = 3 * 3600                           # so often we look
OPEN, LATE = 3, 10                         # so many epochs a bill can be seen on the chain; so long a file may be late
SURE = 2                                   # so many epochs later a bill that is not there does not come any more
AT_ONCE = 10                               # epochs of Select in one question, four megabytes
TRIFLE = 0.001                             # SOL
SOL = 1e9
POOLS = {"the_vault": "The Vault", "marinade": "Marinade", "marinade_select": "Marinade Select"}      # the order of every list of three below


def vault(rows, epoch):
    """{vote: lamports} of one file of The Vault: the stake that was directed to the validator, and that of the pool itself, each with its price for 1000 SOL"""
    out = defaultdict(float)
    for x in rows:
        if int(x["epoch"]) != epoch:
            raise ValueError("the bill is of another epoch")
        out[x["validatorVoteKey"]] += (int(x["stakeLamports"]) * float(x["pricePer1KSol"]) + int(x.get("poolStakeLamports") or 0) * float(x.get("poolPricePer1KSol") or 0)) / 1e12
    return {vote: round(paid) for vote, paid in out.items() if paid >= 1}


def select(rows):
    """{epoch: {vote: lamports}} of the payouts of Select: what goes to its stakers and what to those who distribute it"""
    out = defaultdict(Counter)
    for x in rows:
        out[int(x["epoch"])][x["vote_account"]] += int(x["payout_lamports"])
    return {e: dict(paid) for e, paid in out.items()}


def settled(bills, bonds):
    """{epoch: {address: [vote, lamports]}} of the auction. bills, bonds: {address: data} of the two kinds of accounts"""
    owner = {key: b58encode(data[40:72]) for key, data in bonds.items() if b58encode(data[8:40]) == AUCTION}
    out = defaultdict(dict)
    for key, data in bills.items():
        vote = owner.get(b58encode(data[8:40]))
        if vote:
            out[struct.unpack_from("<Q", data, EPOCH_AT)[0]][key] = [vote, struct.unpack_from("<Q", data, TOTAL_AT)[0]]
    return dict(out)


def auction(doc):
    """{vote: lamports} of the results of one auction: the price for 1000 SOL that came out for this validator, and what it is fined for a bid that was
    too low or for what it has done. None where the bond did not hold that much: some have paid then, some never did, and the auction does not say who."""
    out = {}
    for x in (doc.get("auctionData") or doc)["validators"]:
        share, stake, bond = x.get("revShare") or {}, x.get("marinadeActivatedStakeSol") or 0, x.get("bondBalanceSol")
        paid = stake / 1000 * sum(share.get(k) or 0 for k in ("auctionEffectiveBidPmpe", "bidTooLowPenaltyPmpe", "blacklistPenaltyPmpe"))
        if paid * SOL >= 1:
            out[x["voteAccount"]] = None if bond is not None and paid > bond and paid >= TRIFLE else round(paid * SOL)
    return out


def by_pool(vaults, auctions, payouts=None):
    """{vote: [SOL of The Vault, of the auction, of Select]} from three times {vote: lamports}: 0 = no bill, None = nobody knows"""
    parts = (vaults, auctions, payouts or {})
    sol = lambda x: None if x is None else round(x / SOL, 6)
    return {vote: [sol(part.get(vote, 0)) for part in parts] for vote in {vote for part in parts for vote in part}}


def total(three):
    """Their sum, None when one of them is not known"""
    return None if None in three else round(sum(three), 6)


class Bills:
    """What the pools have billed, see above."""

    def __init__(self, data_dir):
        self.folder, self.asked = Path(data_dir) / "pool_fees", 0

    def load(self, name, empty):
        try:
            return json.loads((self.folder / name).read_text())
        except (OSError, ValueError):
            return empty

    def keep(self, name, doc):
        self.folder.mkdir(parents=True, exist_ok=True)
        part = self.folder / f"{name}.part"
        part.write_text(json.dumps(doc, separators=(",", ":"), sort_keys=True))
        os.replace(part, self.folder / name)

    def accounts(self, begins, length):
        """{address: data} of all accounts of the program that begin so"""
        r = requests.post(NODES[0], timeout=90, headers={"User-Agent": AGENT}, json={"jsonrpc": "2.0", "id": 1, "method": "getProgramAccounts", "params": [
            BONDS, {"encoding": "base64", "dataSlice": {"offset": 0, "length": length}, "filters": [{"memcmp": {"offset": 0, "bytes": b58encode(begins)}}]}]})
        r.raise_for_status()
        return {x["pubkey"]: base64.b64decode(x["account"]["data"][0]) for x in r.json()["result"]}

    def look(self, doc, last):
        """The open bills of the auction. A bill that has been closed since then stays with us."""
        found = settled(self.accounts(SETTLEMENT, EPOCH_AT + 8), self.accounts(BOND, 72))
        if not found:
            raise ValueError("no bill on the chain")
        for e in range(last - OPEN + 1, last + 1):
            doc["chain"].setdefault(str(e), {}).update(found.get(e, {}))
            doc["looked"][str(e)] = last

    def files(self, doc, last):
        """The files of The Vault that we do not have"""
        for e in range(max(last - LATE, end_of_past()) + 1, last + 1):
            if str(e) not in doc["vault"]:
                r = requests.get(VAULT.format(e), timeout=30, headers={"User-Agent": AGENT})
                if r.status_code != 404:                                  # not there yet
                    r.raise_for_status()
                    doc["vault"][str(e)] = vault(r.json(), e)

    def payouts(self, doc, last):
        """The epochs of Select that we do not have, the first time all of them. An epoch without payouts is one only when it is long over."""
        missing = [e for e in range(SELECT_FROM, last + 1) if str(e) not in doc["select"]]
        while missing:
            some = [e for e in missing if e < missing[0] + AT_ONCE]
            missing = missing[len(some):]
            r = requests.get(SELECT.format(some[0], some[-1]), timeout=60, headers={"User-Agent": AGENT})
            r.raise_for_status()
            paid = select(r.json())
            doc["select"].update({str(e): paid.get(e, {}) for e in some if e in paid or e <= last - SURE})
            if missing:
                self.keep("bills.json", doc)
                time.sleep(1)

    def step(self, last, now=None):
        """A few questions. True when the bills of another epoch are complete. last: the last finished epoch"""
        now = now or time.time()
        if now - self.asked < ASK_S:
            return False
        doc, self.asked = self.load("bills.json", {"chain": {}, "looked": {}, "vault": {}, "select": {}}), now
        for ask in (self.look, self.files, self.payouts):
            try:
                ask(doc, last)
            except Exception as e:                                        # the others may be there
                logger.warning(f"bills of the pools: {ask.__name__}: {type(e).__name__}")
        self.keep("bills.json", doc)
        old, known = self.load("known.json", {}), complete(doc)
        if known != old:
            self.keep("known.json", known)
        return known != old

    def read(self):
        """{epoch: by_pool()} of the epochs whose bills are complete, those of the past too"""
        doc = self.load("bills.json", {"chain": {}, "looked": {}, "vault": {}, "select": {}})
        known = {int(e): paid for e, paid in complete(doc).items()}
        lamports = lambda x: None if x is None else x * SOL
        for e, paid in past().items():
            if e < SELECT_FROM or str(e) in doc["select"]:
                known[e] = by_pool({vote: lamports(x) for vote, (x, _) in paid.items()}, {vote: lamports(x) for vote, (_, x) in paid.items()}, doc["select"].get(str(e)))
        return known


def complete(doc):
    """{epoch: by_pool()} of the epochs after the past of which we have all bills. A bill of the auction that is not there is waited for as
    long as it could still come, and an epoch after which nobody has looked at the chain in time is never complete."""
    out, before = {}, end_of_past()
    for e, bills in doc["chain"].items():
        if int(e) > before and e in doc["vault"] and e in doc["select"] and (bills or doc["looked"][e] >= int(e) + SURE):
            asked = Counter()
            for vote, amount in bills.values():
                asked[vote] += amount
            out[e] = by_pool(doc["vault"][e], asked, doc["select"][e])
    return out


def past():
    """{epoch: {vote: [SOL of The Vault, SOL of the auction]}} from past/pool_fees.json.gz, None where nobody knows. Select is not in it."""
    try:
        with gzip.open(PAST, "rt") as f:
            doc = json.load(f)
    except OSError:
        return {}
    return {doc["from"] + i: {doc["votes"][int(k)]: paid for k, paid in row.items()} for i, row in enumerate(doc["epochs"])}


def end_of_past():
    return max(past(), default=0)


# ---------------------------------------------------------------------------
# The file in past/, once
# ---------------------------------------------------------------------------
def build(auctions, vaults, until):
    """The document of past/pool_fees.json.gz. auctions, vaults: {epoch: {vote: lamports}}. A file of The Vault that is missing between two others:
    nobody knows for those who had a bill in the epoch before or after it."""
    votes, epochs = {}, []
    begins = min(vaults)
    for e in range(min(auctions), until + 1):
        bills = vaults.get(e, {})
        if e > begins and e not in vaults:
            before, after = max(x for x in vaults if x < e), min((x for x in vaults if x > e), default=begins)
            bills = {vote: None for vote in {*vaults[before], *vaults[after]}}
        epochs.append({votes.setdefault(vote, len(votes)): [None if x is None else round(x, 4) for x in three[:2]] for vote, three in sorted(by_pool(bills, auctions[e]).items())})
    return {"from": min(auctions), "votes": list(votes), "epochs": epochs}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--past", required=True, help="the file to write")
    ap.add_argument("--auctions", required=True)
    ap.add_argument("--vault", required=True)
    ap.add_argument("--until", type=int, required=True)
    args = ap.parse_args()
    auctions = {}
    for path in Path(args.auctions).glob("auctions/[0-9]*/outputs/results.json"):
        e = int(path.parent.parent.name.split(".")[0])
        if e <= args.until:
            auctions[e] = auction(json.loads(path.read_text()))
    vaults = {int(p.parent.name): vault(json.loads(p.read_text()), int(p.parent.name)) for p in Path(args.vault).glob("[0-9]*/invoices.json")}
    doc = build(auctions, vaults, args.until)
    Path(args.past).write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 9, mtime=0))
    print(f"epochs {doc['from']} to {args.until}, {len(doc['votes'])} validators, {sum(x or 0 for row in doc['epochs'] for two in row.values() for x in two):.0f} SOL")


if __name__ == "__main__":
    main()
