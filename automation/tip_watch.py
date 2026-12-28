#!/usr/bin/env python3
"""
tip_watch.py - who takes tips and has no account for them in this epoch (v1.1, 2026-12-28)

A validator that takes tips opens an account for them in every epoch, with its first block (TipDistributionAccount of
the tip distribution program of Jito; the address follows from the vote account and the epoch). When that does not
happen, no tips reach the validator and its stakers before the next epoch, and nobody tells the operator.

From epoch 1080 to 1123 it happened 44 times to validators that had such an account in the epoch before, and they
made 43,732 blocks without one; five of them were moving away from Latitude.sh after the break-in there. And in all
four epochs in which the blocks of a validator, 68 to 192 of them, brought no fees at all, the account was missing.

The watch asks every ten minutes: whose account of the last epoch exists, whose of this one, and how many
blocks everybody has made. Missing is an account after BLOCKS blocks, two turns of a leader. In the middle of epoch
1126 592 of 597 validators had theirs, and the other five had not made a block yet. One thread, mainnet only, started
by run_sonda.py; it writes <data_dir>/watch/mainnet-beta_tips.json, the analyzer makes record.tip_account out of it.

By hand, without the service (prints a summary, writes nothing):
  python3 tip_watch.py --config config.yaml
"""

import argparse
import json
import struct
import sys
import threading
import time
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
import identities
from validator_age import b58decode, b58encode, find_program_address
from vote_watch import Watch

CLUSTER = "mainnet-beta"
PROGRAM = "4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7"
SEED = b"TIP_DISTRIBUTION_ACCOUNT"
POLL_S = 600
BLOCKS = 8
AT_ONCE, AT_ONCE_FREE = 100, 10       # accounts per request; free nodes allow fewer


def address(vote, epoch):
    """The account for the tips of one validator in one epoch."""
    return b58encode(find_program_address([SEED, b58decode(vote), struct.pack("<Q", epoch)], b58decode(PROGRAM))[0])


class TipWatch(Watch):

    name_ = "tips"
    format_ = 1

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s=POLL_S, persist=True):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.reset()

    def reset(self):
        self.epoch, self.had, self.has, self.missing, self.last = None, set(), set(), {}, None

    def state(self):
        if self.epoch is None:
            return None
        return {"epoch": self.epoch, "had": sorted(self.had), "has": sorted(self.has), "missing": self.missing, "last": self.last}

    def restore(self, doc):
        self.epoch, self.missing, self.last = doc["epoch"], doc["missing"], doc["last"]
        self.had, self.has = set(doc["had"]), set(doc["has"])

    def step(self):
        epoch = self.rpc("getEpochInfo", [{"commitment": "confirmed"}])["epoch"]
        found = self.rpc("getVoteAccounts", [{"commitment": "confirmed"}])
        who = {v["votePubkey"]: v["nodePubkey"] for part in ("current", "delinquent") for v in found[part] if v["activatedStake"]}
        if epoch != self.epoch:
            had = self.opened(list(who), epoch - 1)                              # asked anew: some open theirs in the last hour
            last = {"epoch": self.epoch, "missing": {v: row[0] for v, row in self.missing.items() if v not in had}} if self.epoch == epoch - 1 else None
            self.epoch, self.had, self.has, self.missing, self.last = epoch, had, set(), {}, last
        waiting = [v for v in who if v in self.had and v not in self.has]
        self.has |= self.opened(waiting, epoch)
        made = self.rpc("getBlockProduction", [{"commitment": "confirmed"}])["value"]["byIdentity"]
        now, missing, mine = int(time.time()), {}, {v: {node} for v, node in who.items()}
        for i, v in identities.leaders(self.data_dir, CLUSTER, {node: v for v, node in who.items()}).items():
            mine[v].add(i)                                                       # while the identity changes the blocks still come from the old one
        for v in waiting:
            blocks = sum((made.get(i) or (0, 0))[1] for i in mine[v])
            if v not in self.has and blocks >= BLOCKS:
                missing[v] = [blocks, self.missing[v][1] if v in self.missing else now]
        self.missing = missing

    def opened(self, votes, epoch):
        """Which of these validators have an account for the tips of this epoch."""
        try:
            return self.ask(votes, epoch, AT_ONCE)
        except Exception:
            return self.ask(votes, epoch, AT_ONCE_FREE)

    def ask(self, votes, epoch, n):
        out = set()
        for i in range(0, len(votes), n):
            part = votes[i:i + n]
            got = self.rpc("getMultipleAccounts", [[address(v, epoch) for v in part], {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}, "commitment": "confirmed"}])
            out |= {v for v, a in zip(part, got["value"]) if a and a.get("owner") == PROGRAM}
        return out


def main():
    ap = argparse.ArgumentParser(description="Accounts for tips in this epoch: a short look, nothing is written")
    ap.add_argument("--config", required=True)
    args = ap.parse_args()
    with open(args.config) as f:
        c = (yaml.safe_load(f).get("clusters") or {})[CLUSTER]
    urls = c.get("rpc_urls") or [c["rpc_url"]]
    w = TipWatch(CLUSTER, [urls] if isinstance(urls, str) else urls, ".", threading.Event(), persist=False)
    w.step()
    print(json.dumps({"epoch": w.epoch, "had": len(w.had), "has": len(w.has), "missing": w.missing}, indent=2))


if __name__ == "__main__":
    main()
