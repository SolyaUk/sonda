"""
stake_flow.py - how much stake comes and goes in all of Solana, epoch by epoch (v1.0, 2026-12-29)

Solana writes it down itself. At the end of every epoch the account SysvarStakeHistory gets a line: how much stake was active, how much was on its
way in and how much on its way out. It remembers 512 epochs; what it has forgotten since May 2024 is in past/stake_flow.json.gz, made with --past.

Who moves from one validator to another takes the stake out in one epoch and puts it in again in the next one, so it is in both columns. This is how
much moves, not how many people begin to stake or stop. What is active in the next epoch is what was active, with what came, without what left, and
with the rewards. In one epoch at most LIMIT_PCT of all active stake can come, and as much can leave: if there is ever more than that, everybody
waits for a part of it. The account has no names in it, so this is about the network and says nothing about a validator or a pool.

Called by source_watch.py, which publishes it as epochs/mainnet-beta/stake_flow.json. By hand, for the file in past/:
  python3 stake_flow.py --past stake_flow.json.gz
"""

import argparse
import base64
import gzip
import json
import logging
import os
import struct
from pathlib import Path

import requests

logger = logging.getLogger("source_watch")

ACCOUNT = "SysvarStakeHistory1111111111111111111111111"
LINE = struct.Struct("<QQQQ")              # epoch, active, on its way in, on its way out; lamports
NODES = ("https://api.mainnet-beta.solana.com", "https://solana-rpc.publicnode.com")
AGENT = "SONDA (https://sonda.network)"
LIMIT_PCT = 9                              # TOWER_WARMUP_COOLDOWN_RATE_BPS of the stake program, 900
COLUMNS = ("active_sol", "coming_sol", "leaving_sol")
PAST = Path(__file__).resolve().parent / "past" / "stake_flow.json.gz"


def lines(raw):
    """{epoch: (active, coming, leaving)} in SOL out of the bytes of the account"""
    count, = struct.unpack_from("<Q", raw)
    if not 0 < count <= 512 or len(raw) < 8 + count * LINE.size:
        raise ValueError("not the stake history")
    return {epoch: tuple(round(x / 1e9) for x in rest) for epoch, *rest in (LINE.unpack_from(raw, 8 + i * LINE.size) for i in range(count))}


def past():
    doc = json.loads(gzip.decompress(PAST.read_bytes()))
    return {doc["from_epoch"] + i: row for i, row in enumerate(zip(*(doc[k] for k in COLUMNS)))}


def ask():
    for url in NODES:
        try:
            r = requests.post(url, timeout=30, headers={"User-Agent": AGENT},
                              json={"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo", "params": [ACCOUNT, {"encoding": "base64"}]})
            r.raise_for_status()
            return lines(base64.b64decode(r.json()["result"]["value"]["data"][0]))
        except (requests.RequestException, ValueError, KeyError, TypeError, struct.error) as e:
            logger.info(f"stake history: {type(e).__name__}")              # the next one may answer
    return {}


def document(rows):
    """rows: lines(), of one epoch after the other. The columns of the file."""
    first, last = min(rows), max(rows)
    empty = (None,) * len(COLUMNS)
    return {"from_epoch": first, "to_epoch": last, **{k: list(x) for k, x in zip(COLUMNS, zip(*(rows.get(e, empty) for e in range(first, last + 1))))}}


class Flow:
    """<data_dir>/stake_flow.json: {epoch: [active, coming, leaving]} of all epochs after the past"""

    def __init__(self, data_dir):
        self.path = Path(data_dir) / "stake_flow.json"

    def own(self):
        try:
            return {int(e): tuple(row) for e, row in json.loads(self.path.read_text()).items()}
        except (OSError, ValueError):
            return {}

    def step(self, last):
        """One question, when the last finished epoch is not there yet. True when something is new."""
        old, known = self.own(), past()
        if last in old or last in known:
            return False
        new = {**old, **{e: row for e, row in ask().items() if e not in known}}
        if new == old:
            return False
        part = self.path.with_suffix(".part")
        part.write_text(json.dumps({e: new[e] for e in sorted(new)}, separators=(",", ":")))
        os.replace(part, self.path)
        return True

    def read(self, days):
        """The document. days: {epoch: date}"""
        doc = document({**past(), **self.own()})
        return {"meta": {"cluster": "mainnet-beta", "source": f"Solana, {ACCOUNT}", "limit_pct": LIMIT_PCT}, **doc,
                "dates": [(days.get(e) or "")[:10] or None for e in range(doc["from_epoch"], doc["to_epoch"] + 1)]}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--past", required=True, metavar="FILE", help="write what the account remembers now into this file")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    rows = ask()
    Path(args.past).write_bytes(gzip.compress(json.dumps(document(rows), separators=(",", ":")).encode(), 9, mtime=0))
    print(f"{len(rows)} epochs, {min(rows)} to {max(rows)}")


if __name__ == "__main__":
    main()
