#!/usr/bin/env python3
"""
ticket_watch.py - who can pay for the next epochs (v1.0, 2026-12-25)

Under Alpenglow a validator pays for a place in the voting set of every epoch: the admission ticket
(VAT, SIMD-0357), 0.8 SOL in December 2026, burned from its vote account in the first block of the epoch.
An account without the money is left out, and nobody tells the operator beforehand.

The first block of an epoch says all of it: a "VATDebit" for everybody who paid, with the balance that was
left, and right after it the commission on inflation ("Voting") that came to the same account. The watch
keeps this for KEEP epochs, so one can see who tops the account up, and looks at the balances again every
half an hour. One thread per cluster, started by run_sonda.py; it writes <data_dir>/watch/<cluster>_tickets.json
in lamports, the analyzer makes record.ticket out of it.

By hand, without the service (prints a summary, writes nothing):
  python3 ticket_watch.py --config config.yaml --cluster mainnet-beta
"""

import argparse
import json
import threading
import time

import yaml

from vote_watch import Watch

POLL_S = 300
KEEP = 8                   # epochs
TRIES = 3                  # for the first block of an older epoch: most nodes have thrown it away
LOOK = 64                  # slots after the start of an epoch in which its first block is looked for
BALANCES_S, RESERVE_S = 1800, 86400
AT_ONCE, AT_ONCE_FREE = 100, 10       # accounts per request; free nodes allow fewer
CLOSEST = 60               # then only the accounts closest to zero are asked
VOTE_ACCOUNT_SIZE = 3762


def first_block(rewards):
    """(price of a ticket, {vote account: [balance after paying, commission that came next]}) from the rewards of a block."""
    paid = {r["pubkey"]: r for r in rewards if r.get("rewardType") == "VATDebit"}
    income = {r["pubkey"]: r["lamports"] for r in rewards if r.get("rewardType") == "Voting"}
    price = max((-r["lamports"] for r in paid.values()), default=0)
    return price, {vote: [r["postBalance"], income.get(vote, 0)] for vote, r in paid.items()}


class TicketWatch(Watch):

    name_ = "tickets"
    format_ = 1

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s=POLL_S, persist=True):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.reset()

    def reset(self):
        self.epochs, self.tries, self.price = {}, {}, None
        self.balances, self.balances_ts, self.reserve, self.reserve_ts = {}, 0, None, 0

    def state(self):
        if not self.epochs or not self.price or self.reserve is None:
            return None
        return {"price": self.price, "reserve": self.reserve, "epochs": {str(e): self.epochs[e] for e in sorted(self.epochs)},
                "balances": {"ts": self.balances_ts, "lamports": self.balances}}

    def restore(self, doc):
        self.price, self.reserve = doc["price"], doc["reserve"]
        self.epochs = {int(e): row for e, row in doc["epochs"].items()}
        self.balances, self.balances_ts = doc["balances"]["lamports"], doc["balances"]["ts"]

    def step(self):
        now = time.time()
        info = self.rpc("getEpochInfo", [{"commitment": "finalized"}])
        epoch, size, start = info["epoch"], info["slotsInEpoch"], info["absoluteSlot"] - info["slotIndex"]
        if self.reserve is None or now - self.reserve_ts > RESERVE_S:
            self.reserve, self.reserve_ts = self.rpc("getMinimumBalanceForRentExemption", [VOTE_ACCOUNT_SIZE]), now
        for e in range(epoch, max(-1, epoch - KEEP), -1):
            if e in self.epochs or self.tries.get(e, 0) >= TRIES and e != epoch:
                continue
            self.tries[e] = self.tries.get(e, 0) + 1
            try:
                self.read_epoch(e, start - (epoch - e) * size)
            except Exception:
                if e == epoch:                # the running epoch has to be known, the older ones only help
                    raise
        self.epochs = {e: row for e, row in self.epochs.items() if epoch - KEEP < e <= epoch}
        if self.epochs.get(epoch) and now - self.balances_ts > BALANCES_S:
            self.balances_ts = now            # also when nobody answers: again in half an hour
            self.read_balances(self.epochs[epoch]["accounts"])

    def read_epoch(self, epoch, start):
        """The first block may still be missing in the first seconds of an epoch, then the next sample asks again."""
        slots = self.rpc("getBlocks", [start, start + LOOK, {"commitment": "finalized"}])
        if not slots:
            return
        block = self.rpc("getBlock", [slots[0], {"transactionDetails": "none", "rewards": True, "maxSupportedTransactionVersion": 2,
                                                 "commitment": "finalized"}])
        price, accounts = first_block(block.get("rewards") or [])
        if accounts:
            self.epochs[epoch] = {"slot": slots[0], "ts": block.get("blockTime") or 0, "accounts": accounts}
            if epoch == max(self.epochs):
                self.price = price

    def read_balances(self, paid):
        votes = self.rpc("getVoteAccounts", [{"commitment": "finalized"}])
        votes = [v["votePubkey"] for part in ("current", "delinquent") for v in votes[part] if v["activatedStake"]]
        balances = {vote: sum(row) for vote, row in paid.items()}
        votes.sort(key=lambda v: balances.get(v, 0))
        try:
            fresh = self.ask(votes, AT_ONCE)
        except Exception:
            fresh = self.ask(votes[:CLOSEST], AT_ONCE_FREE)
        self.balances = fresh

    def ask(self, votes, n):
        out = {}
        for i in range(0, len(votes), n):
            part = votes[i:i + n]
            got = self.rpc("getMultipleAccounts", [part, {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}, "commitment": "finalized"}])
            out.update({vote: a["lamports"] for vote, a in zip(part, got["value"]) if a})
        return out


def main():
    ap = argparse.ArgumentParser(description="Admission tickets of one cluster: a short look, nothing is written")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="mainnet-beta")
    args = ap.parse_args()
    with open(args.config) as f:
        c = (yaml.safe_load(f).get("clusters") or {})[args.cluster]
    urls = c.get("rpc_urls") or [c["rpc_url"]]
    w = TicketWatch(args.cluster, [urls] if isinstance(urls, str) else urls, ".", threading.Event(), persist=False)
    w.step()
    print(json.dumps({"price": w.price, "reserve": w.reserve, "epochs": {e: len(row["accounts"]) for e, row in w.epochs.items()},
                      "balances": len(w.balances)}, indent=2))


if __name__ == "__main__":
    main()
