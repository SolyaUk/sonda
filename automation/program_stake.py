#!/usr/bin/env python3
"""
program_stake.py - what the Solana Foundation does with the stake of its delegation program, while it does it (v1.0, 2026-12-27)

After every epoch the Foundation judges everybody in its program and moves its stake, all of it within a few minutes: it deactivates the
stake accounts of those that have missed a rule, and delegates to those that have met all of them again. Why, stands on its pages the
same day, see program_watch.py. That it is done, and how much it is, stands on the chain at once.

All stake accounts of the program name the same key as the one that may delegate them. Every ASK_S seconds we ask whether this key has signed
anything new, and only then for its accounts, one request for all of them:

  stays    delegated, and counted now
  leaves   deactivated in this epoch: counted until the epoch ends
  comes    delegated in this epoch: counted from the next one on

  <data_dir>/program/stake.json            for the analyzer: {"at", "epoch", "acted": the first signature of this epoch that moved something,
                                           "last": the last signature, "votes": {vote account: [stays, leaves, comes] in SOL}}
  <data_dir>/program/stake/<epoch>.json    how every epoch ended. Nobody else keeps that

What goes to the site are sums, and for one validator only whether its stake leaves or comes, see of_stake() in analyzer/delegation_program.py.

Started by run_sonda.py. By hand: program_stake.py --rpc https://api.mainnet-beta.solana.com, asks once and says what it found.
"""

import argparse
import base64
import json
import logging
import struct
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from program_watch import write                                           # noqa: E402

logger = logging.getLogger("program_watch")

KEY = "mpa4abUkjQoAvPzREkh5Mo75hZhPFQ2FSH6w7dWKuQ5"         # may delegate the stake of the program
OPEN = "https://api.mainnet-beta.solana.com"                 # asked first, so that it costs nothing
STAKE = "Stake11111111111111111111111111111111111111"
SIZE, MAY_DELEGATE, DELEGATION = 200, 12, 124                # of a stake account, and where in it these stand
NEVER = 2 ** 64 - 1
NOBODY = "1" * 32                                            # an account that is not delegated
ASK_S = 300
ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58(raw):
    n, out = int.from_bytes(raw, "big"), ""
    while n:
        n, rest = divmod(n, 58)
        out = ALPHABET[rest] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def where(accounts, epoch):
    """{vote account: [stays, leaves, comes]} in SOL. accounts: the parts of the stake accounts behind DELEGATION: who, how much, since which
    epoch, until which one. What was deactivated before this epoch is counted nowhere any more."""
    out = {}
    for raw in accounts:
        if len(raw) < 56 or b58(raw[:32]) == NOBODY:
            continue
        lamports, since, until = struct.unpack("<QQQ", raw[32:56])
        if until < epoch or since == until:                             # taken back before it ever counted
            continue
        row = out.setdefault(b58(raw[:32]), [0.0, 0.0, 0.0])
        row[0 if until == NEVER and since < epoch else 2 if until == NEVER else 1] += lamports / 1e9
    return {vote: [round(x, 3) for x in row] for vote, row in out.items()}


class ProgramStake(threading.Thread):

    def __init__(self, data_dir, urls, stop, ask_s=ASK_S):
        super().__init__(name="program-stake", daemon=True)
        self.folder, self.urls, self.stop, self.ask_s = Path(data_dir) / "program", [OPEN, *(u for u in urls if u != OPEN)], stop, ask_s

    def ask(self, method, params):
        """The answer of the first node that has one. The address of a node can hold a key, so it is never in what we say."""
        said = None
        for url in self.urls:
            try:
                r = requests.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=60)
                r.raise_for_status()
                doc = r.json()
                if "result" in doc:
                    return doc["result"]
                said = f"error {(doc.get('error') or {}).get('code')}"
            except (requests.RequestException, ValueError) as e:
                said = type(e).__name__
        raise RuntimeError(f"{method}: {said}")

    def state(self):
        try:
            return json.loads((self.folder / "stake.json").read_text())
        except (OSError, ValueError):
            return {}

    def step(self, now=None):
        """True when the accounts have been read."""
        now, old = now or time.time(), self.state()
        signed = self.ask("getSignaturesForAddress", [KEY, {"limit": 1000, **({"until": old["last"]} if old.get("last") else {})}])
        epoch = self.ask("getEpochInfo", [{"commitment": "confirmed"}])
        stamp = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
        if old and not signed and old["epoch"] == epoch["epoch"]:
            write(self.folder / "stake.json", json.dumps({**old, "at": stamp}, separators=(",", ":")).encode())
            return False
        rows = self.ask("getProgramAccounts", [STAKE, {"encoding": "base64", "commitment": "confirmed", "dataSlice": {"offset": DELEGATION, "length": 56},
                                                       "filters": [{"dataSize": SIZE}, {"memcmp": {"offset": MAY_DELEGATE, "bytes": KEY}}]}])
        votes = where((base64.b64decode(x["account"]["data"][0]) for x in rows), epoch["epoch"])
        if not votes:
            raise RuntimeError("no stake account of the program")          # a node that keeps no list of accounts answers like that
        times = [x["blockTime"] for x in signed if x.get("blockTime") and not x.get("err") and x["slot"] >= epoch["absoluteSlot"] - epoch["slotIndex"]]
        acted = old.get("acted") if old.get("epoch") == epoch["epoch"] else None
        if not acted and times and any(leaves or comes for _, leaves, comes in votes.values()):
            acted = datetime.fromtimestamp(min(times), timezone.utc).isoformat(timespec="seconds")
        doc = {"at": stamp, "epoch": epoch["epoch"], "acted": acted, "last": signed[0]["signature"] if signed else old.get("last"), "votes": votes}
        (self.folder / "stake").mkdir(parents=True, exist_ok=True)
        for path in (self.folder / "stake.json", self.folder / "stake" / f"{doc['epoch']}.json"):
            write(path, json.dumps(doc, separators=(",", ":")).encode())
        logger.info(said(doc))
        return True

    def run(self):
        while not self.stop.is_set():
            wait = self.ask_s
            try:
                self.step()
            except Exception as e:
                logger.warning(f"stake of the program: {type(e).__name__}: {e}")
                wait = 3 * self.ask_s
            if self.stop.wait(wait):
                return


def said(doc):
    total = [sum(row[i] for row in doc["votes"].values()) for i in range(3)]
    kinds = Counter(i for row in doc["votes"].values() for i in range(3) if row[i] >= 1)
    return (f"stake of the program, epoch {doc['epoch']}: {total[0]:,.0f} SOL stay with {kinds[0]} validators, {total[1]:,.0f} leave {kinds[1]}, {total[2]:,.0f} come to {kinds[2]}"
            + (f", since {doc['acted']}" if doc["acted"] else ""))


if __name__ == "__main__":
    import tempfile
    parser = argparse.ArgumentParser(description="Where the stake of the delegation program of the Solana Foundation is right now")
    parser.add_argument("--rpc", default=OPEN)
    w = ProgramStake(tempfile.mkdtemp(prefix="program_stake."), [parser.parse_args().rpc], threading.Event())
    w.step()
    print(said(w.state()))
