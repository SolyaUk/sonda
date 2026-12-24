#!/usr/bin/env python3
"""
validator_series.py - what the chain remembers about every validator, epoch by epoch (v1.0, 2026-12-25)

Mainnet only, used by pools_fetch.py, which reads these accounts once an epoch anyway. Results:
  epochs/mainnet-beta/series/<vote>.json   stake, performance and commissions of one validator
  epochs/mainnet-beta/series/axis.json     dates of the epochs and the network to compare with

The source is the validator history program of Jito: one account per validator with its last 512
epochs, about two and a half years. Finished epochs only, null = the chain has no record.

performance_pct, 100 = everything that could be earned by voting:
- until epoch 1063 (TowerBFT): vote credits, as a share of the best validator of that epoch;
- from epoch 1064 (Alpenglow): inflation rewards for votes and blocks, as a share of what the stake
  and the leader slots of the validator could have earned, the rule of the Jito stake pool, see
  steward_rules.votes_ratios.
"""

import hashlib
import json
import logging
import statistics
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import steward_rules as chain

logger = logging.getLogger("pools_fetch")

PREFIX = "epochs/mainnet-beta/series/"
FORMAT = 1
WORKERS = 8
STAKE = struct.Struct("<QH118x")          # the first number of an entry, active stake, and its epoch


def number(x, digits=2):
    x = round(x, digits)
    return int(x) if x == int(x) else x


def without_blanks(line):
    """Zero for one epoch between two equal numbers is an epoch without the usual settings, not a decision: null."""
    return [None if x == 0 and 0 < i < len(line) - 1 and line[i - 1] == line[i + 1] and line[i - 1] else x for i, x in enumerate(line)]


def epoch_starts(cluster):
    """{epoch: unix time} from the ClusterHistory account."""
    out = {}
    for i in range(chain.HISTORY_LEN):
        epoch, start = struct.unpack_from("<4xH2xQ", cluster, chain.CLUSTER_AT + chain.CLUSTER_ROW * i)
        if epoch != chain.NONE16 and start != chain.NONE64:
            out[epoch] = start
    return out


def build(raws, cluster, migration, epoch):
    """({vote: document}, axis). raws: {vote: account}, cluster: ClusterHistory account, epoch: the running one."""
    network, starts = chain.read_cluster(cluster), epoch_starts(cluster)
    histories, stakes, best = {}, {}, {}
    for vote, raw in raws.items():
        histories[vote] = rows = chain.read_history(raw)[2]
        entries = raw[chain.HISTORY_AT:chain.HISTORY_AT + chain.HISTORY_LEN * chain.ROW]
        stakes[vote] = {e: s / 1e9 for s, e in STAKE.iter_unpack(entries) if e != chain.NONE16 and s != chain.NONE64}
        for e, row in rows.items():
            if e < migration and row[2] != chain.NONE32:
                best[e] = max(best.get(e, 1), row[2])
    rules = {"credits_range": chain.HISTORY_LEN, "migration_epoch": migration - 1}
    docs, last = {}, epoch - 1
    for vote, rows in histories.items():
        done = [e for e in rows if e <= last]
        if not done:
            continue
        rewards = chain.votes_ratios(rows, network, rules, epoch)
        epochs = range(min(done), last + 1)

        def performance(e):
            if e in rewards:
                return number(min(100, 100 * rewards[e]))
            return number(100 * rows[e][2] / best[e]) if e in rows and e in best and rows[e][2] != chain.NONE32 else None

        docs[vote] = {
            "vote": vote, "format": FORMAT, "from_epoch": min(done), "to_epoch": last,
            "stake_sol": [round(stakes[vote][e]) if e in stakes[vote] else None for e in epochs],
            "performance_pct": [performance(e) for e in epochs],
            "commission_pct": [rows[e][3] if e in rows and rows[e][3] <= 100 else None for e in epochs],
            "mev_commission_pct": without_blanks([number(rows[e][1] / 100) if e in rows and rows[e][1] <= 10000 else None for e in epochs]),
        }
    first = min(d["from_epoch"] for d in docs.values())
    at = lambda key, e: [d[key][e - d["from_epoch"]] for d in docs.values() if e >= d["from_epoch"] and (d["stake_sol"][e - d["from_epoch"]] or 0) > 0]
    middle = lambda key, e: (lambda xs: number(statistics.median(xs)) if xs else None)([x for x in at(key, e) if x is not None])
    span = range(first, last + 1)
    axis = {"cluster": "mainnet-beta", "format": FORMAT, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "from_epoch": first, "to_epoch": last, "alpenglow_from_epoch": migration, "starts": [starts.get(e) for e in span],
            "validators": [len(at("stake_sol", e)) for e in span],
            **{"median_" + key: [middle(key, e) for e in span] for key in ("stake_sol", "performance_pct", "commission_pct", "mev_commission_pct")}}
    return docs, axis


def memory(config):
    """The file that remembers what has been uploaded."""
    return Path(config["paths"]["data_dir"]) / "series" / "uploaded.json"


def publish(raws, cluster, migration, epoch, config):
    """Uploads what has changed since the last time."""
    path = memory(config)
    try:
        seen = json.loads(path.read_text())
    except Exception:
        seen = {}
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}")                 # also when the rest fails: one try per epoch is enough
    import r2_upload
    docs, axis = build(raws, cluster, migration, epoch)
    bodies = {name: json.dumps(doc, separators=(",", ":")).encode() for name, doc in docs.items()}
    marks = {name: hashlib.sha256(body).hexdigest()[:16] for name, body in bodies.items()}
    todo = [name for name in bodies if seen.get(name) != marks[name]]
    s3, bucket = r2_upload.make_s3_client(config), config["r2"]["bucket"]

    def put(name, body):
        s3.put_object(Bucket=bucket, Key=f"{PREFIX}{name}.json", Body=body, ContentType="application/json", CacheControl="public, max-age=3600")

    def one(name):
        try:
            put(name, bodies[name])
            return name
        except Exception as e:
            return type(e).__name__, name

    with ThreadPoolExecutor(WORKERS) as pool:
        results = list(pool.map(one, todo))
    failed = [r for r in results if isinstance(r, tuple)]
    seen.update({r: marks[r] for r in results if isinstance(r, str)})
    put("axis", json.dumps(axis, separators=(",", ":")).encode())
    path.write_text(json.dumps(seen))
    logger.info(f"series: {len(todo) - len(failed)} of {len(docs)} files, epochs {axis['from_epoch']}..{axis['to_epoch']}"
                + (f", {len(failed)} not uploaded ({failed[0][0]})" if failed else ""))
