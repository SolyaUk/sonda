#!/usr/bin/env python3
"""
pq_watch.py - post-quantum signatures in the blocks of a cluster (v1.1, 2026-12-24)

A version 2 transaction (SIMD-0759) names the scheme of every signature in one
byte: 0 = Ed25519, 1 = ML-DSA-44, the post-quantum one (FIPS 204). The watch
reads the newest final blocks once a minute, counts the schemes and the sizes of
the transactions, and keeps hourly sums for two days. It also counts the wallets
that send them, because on a test cluster a handful of scripts can make all the
traffic, and reads the feature gates that turn this on.

Runs for the clusters listed in FEATURES, one thread each, started by run_sonda.py.
Writes <data_dir>/watch/<cluster>_pq.json, read by the analyzer.

By hand, without the service (prints the counts, writes nothing):
  python3 pq_watch.py --config config.yaml --cluster alpenglow-community
"""

import argparse
import base64
import json
import struct
import threading
import time

import yaml

from vote_watch import Watch, iso

POLL_S = 60
BLOCKS = 3             # newest final blocks per sample
HOURS_KEEP = 48
FEATURES_S = 3600
SENDERS_KEEP = 1000    # wallets per hour

# Feature gates per cluster. A cluster is watched only when it is listed here.
FEATURES = {
    "alpenglow-community": {
        "tx_v2": "TxV2Dev111111111111111111111111111111111111",             # SIMD-0759: typed signatures, ML-DSA-44
        "tx_8192_bytes": "8KTXNkRZFexjDHadwxurDbhuchNWptwkzPxVTgVDCMy9",    # SIMD-0742: transactions up to 8192 bytes
    },
}
FEATURE_PROGRAM = "Feature111111111111111111111111111111111111"

SCHEMES = {0: "ed25519", 1: "ml_dsa_44"}
TYPED_SIGNATURE = {0: 1 + 64, 1: 1 + 1 + 1312 + 2420}   # bytes: scheme, bump, public key, signature
POST_QUANTUM = {1}


def signature_schemes(tx):
    """Scheme numbers of all signatures of one serialized transaction."""
    if tx[0] < 128:                  # legacy and v0: signatures come first, all Ed25519
        return [0] * tx[0]
    if tx[0] == 129:                 # v1
        return [0] * tx[1]
    if tx[0] != 130:
        raise ValueError(f"transaction version byte {tx[0]}")
    # v2: version, header (3), config mask (4), blockhash (32), instructions, addresses, then the lists they describe
    count, (mask,), n_instructions, n_addresses = tx[1], struct.unpack_from("<I", tx, 4), tx[40], tx[41]
    at = 42 + 32 * n_addresses + 4 * bin(mask).count("1")
    payload = 0
    for i in range(n_instructions):
        _, accounts, data = struct.unpack_from("<BBH", tx, at + 4 * i)
        payload += accounts + data
    at += 4 * n_instructions + payload
    schemes = []
    for _ in range(count):
        schemes.append(tx[at])
        at += TYPED_SIGNATURE[tx[at]]
    if at != len(tx):
        raise ValueError("signatures do not end at the end of the transaction")
    return schemes


def sender(tx):
    """The wallet that pays for a transaction, the first address in it (6 bytes in hex are enough to tell them apart)."""
    if tx[0] >= 129:                 # v1 and v2: signatures come last, addresses begin at byte 42
        return tx[42:48].hex()
    at = 1 + 64 * tx[0]
    at += 1 if tx[at] & 128 else 0   # version byte of v0
    at += 3                          # header
    at += 1 if tx[at] < 128 else 2   # how many addresses
    return tx[at:at + 6].hex()


def count_block(block, into):
    """Add one getBlock result (base64) to an hourly bucket."""
    into["blocks"] += 1
    for t in block.get("transactions") or []:
        tx = base64.b64decode(t["transaction"][0])
        try:
            schemes = signature_schemes(tx)
        except (ValueError, KeyError, IndexError, struct.error):
            into["unreadable"] += 1       # a format newer than this file
            continue
        pq = any(s in POST_QUANTUM for s in schemes)
        into["txs"] += 1; into["bytes"] += len(tx)
        into["pq_txs"] += pq; into["pq_bytes"] += len(tx) if pq else 0
        wallet = into.setdefault("senders", {})
        if (who := sender(tx)) in wallet or len(wallet) < SENDERS_KEEP:
            n = wallet.setdefault(who, [0, 0])
            n[0] += 1; n[1] += pq
        version = str(t.get("version", "legacy"))
        into["versions"][version] = into["versions"].get(version, 0) + 1
        for s in schemes:
            into["signatures"][SCHEMES[s]] = into["signatures"].get(SCHEMES[s], 0) + 1


def new_hour(ts):
    return {"hour": iso(ts - ts % 3600), "blocks": 0, "txs": 0, "bytes": 0, "pq_txs": 0, "pq_bytes": 0, "unreadable": 0,
            "versions": {}, "signatures": {}, "senders": {}}   # senders: {wallet: [transactions, post-quantum ones]}


class PqWatch(Watch):

    name_ = "pq"
    format_ = 2

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s=POLL_S, persist=True):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.hours, self.features, self.features_ts, self.last_slot = [], {}, 0, 0

    def state(self):
        return {"hours": self.hours, "features": self.features} if self.hours else None

    def restore(self, doc):
        self.hours, self.features = doc["hours"], doc["features"]

    def reset(self):
        self.hours, self.features, self.features_ts, self.last_slot = [], {}, 0, 0

    def step(self):
        now = time.time()
        if now - self.features_ts >= FEATURES_S:
            self.features, self.features_ts = self.read_features(), now
        slot = self.rpc("getSlot", [{"commitment": "finalized"}])
        slots = self.rpc("getBlocks", [max(self.last_slot + 1, slot - 20), slot, {"commitment": "finalized"}])[-BLOCKS:] if slot > self.last_slot else []
        for s in slots:
            block = self.rpc("getBlock", [s, {"encoding": "base64", "maxSupportedTransactionVersion": 2, "transactionDetails": "full",
                                              "rewards": False, "commitment": "finalized"}])
            hour = new_hour(int(now))
            if not self.hours or self.hours[-1]["hour"] != hour["hour"]:
                self.hours.append(hour)
                del self.hours[:-HOURS_KEEP]
            count_block(block, self.hours[-1])
            self.last_slot = s

    def read_features(self):
        """{name: {"id", "active", "since_slot"}}: a feature account holds an option with the activation slot."""
        ids = FEATURES[self.cluster]
        accounts = self.rpc("getMultipleAccounts", [list(ids.values()), {"encoding": "base64", "commitment": "finalized"}])["value"]
        out = {}
        for (name, pubkey), acc in zip(ids.items(), accounts):
            data = base64.b64decode(acc["data"][0]) if acc and acc.get("owner") == FEATURE_PROGRAM else b""
            active = len(data) >= 9 and data[0] == 1
            out[name] = {"id": pubkey, "active": active, "since_slot": struct.unpack_from("<Q", data, 1)[0] if active else None}
        return out


def main():
    ap = argparse.ArgumentParser(description="Signature schemes in the newest blocks: a short look, nothing is written")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="alpenglow-community")
    args = ap.parse_args()
    with open(args.config) as f:
        c = (yaml.safe_load(f).get("clusters") or {})[args.cluster]
    urls = c.get("rpc_urls") or [c["rpc_url"]]
    w = PqWatch(args.cluster, [urls] if isinstance(urls, str) else urls, ".", threading.Event(), persist=False)
    w.step()
    print(json.dumps({"features": w.features, "hours": w.hours}, indent=2))


if __name__ == "__main__":
    main()
