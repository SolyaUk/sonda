#!/usr/bin/env python3
"""
validator_series.py - what the chain remembers about every validator, epoch by epoch (v1.2, 2026-12-25)

Mainnet only, used by pools_fetch.py, which reads these accounts once an epoch anyway. Results:
  epochs/mainnet-beta/series/<vote>.json   stake, performance and commissions of one validator, and where it stood
                                           before our own snapshots: "stays", see past_from_chain.py
  epochs/mainnet-beta/series/axis.json     dates of the epochs and the network to compare with

The source is the validator history program of Jito: one account per validator with its last 512
epochs, about two and a half years. Finished epochs only, null = the chain has no record. The account
forgets one epoch a day, we do not: kept.json.gz has everything that was ever read, and the epochs that
are gone from the chain come from there.

performance_pct, 100 = everything that could be earned by voting:
- until epoch 1063 (TowerBFT): vote credits, as a share of the best validator of that epoch;
- from epoch 1064 (Alpenglow): inflation rewards for votes and blocks, as a share of what the stake
  and the leader slots of the validator could have earned, the rule of the Jito stake pool, see
  steward_rules.votes_ratios.
"""

import gzip
import json
import logging
import statistics
import struct
from datetime import datetime, timezone
from pathlib import Path

import series_upload
import steward_rules as chain
import validator_age

logger = logging.getLogger("pools_fetch")

PREFIX = "epochs/mainnet-beta/series/"
FORMAT = 1
METHOD = 2                                # with another number everything is made again at once, not at the next epoch
FIRST_SNAPSHOT = 961                      # the first epoch of our own snapshots, see provider_series.py
STAKE = struct.Struct("<QH118x")          # the first number of an entry, active stake, and its epoch


def number(x, digits=2):
    x = round(x, digits)
    return int(x) if x == int(x) else x


def joined(old, new):
    """Rows of commission_rows() with those in front that the account has forgotten since they were read."""
    head = [row for row in old if new and row[0] < new[0][0]]
    return head + (new[1:] if head and len(new) > 1 and head[-1][1:] == new[0][1:] else new)


def save_commissions(raws, config):
    """commissions.json for epochs.py (record.json) and the analyzer (record.mev_commission)."""
    path = Path(config["paths"]["data_dir"]) / "epochs" / "mainnet-beta" / "commissions.json"
    try:
        known = json.loads(path.read_text())
    except (FileNotFoundError, ValueError):
        known = {}
        path.parent.mkdir(parents=True, exist_ok=True)
    known.update({vote: joined(known.get(vote) or [], validator_age.commission_rows(raw)) for vote, raw in raws.items()})
    part = path.with_suffix(".part")
    part.write_text(json.dumps(known, separators=(",", ":")))
    part.replace(path)


def epoch_starts(cluster):
    """{epoch: unix time} from the ClusterHistory account."""
    out = {}
    for i in range(chain.HISTORY_LEN):
        epoch, start = struct.unpack_from("<4xH2xQ", cluster, chain.CLUSTER_AT + chain.CLUSTER_ROW * i)
        if epoch != chain.NONE16 and start != chain.NONE64:
            out[epoch] = start
    return out


def with_head(doc, old):
    """The document with the epochs in front that only the one of an earlier day still has."""
    missing = doc["from_epoch"] - old["from_epoch"]
    if missing <= 0 or old["to_epoch"] < doc["from_epoch"] - 1:
        return doc
    return {k: old[k][:missing] + x if isinstance(x, list) else old[k] if k == "from_epoch" else x for k, x in doc.items()}


def build(raws, cluster, migration, epoch, kept=None):
    """({vote: document}, axis). raws: {vote: account}, cluster: ClusterHistory account, epoch: the running one,
    kept: {"docs", "starts"} of an earlier day; the starts of new epochs are added to it."""
    network, starts = chain.read_cluster(cluster), epoch_starts(cluster)
    if kept:
        kept["starts"].update({str(e): t for e, t in starts.items()})
        starts = {int(e): t for e, t in kept["starts"].items()}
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
            "mev_commission_pct": [number(rows[e][1] / 100) if e in rows and rows[e][1] <= 10000 else None for e in epochs],
        }
    if kept:
        docs = {vote: with_head(doc, kept["docs"][vote]) if vote in kept["docs"] else doc for vote, doc in docs.items()}
    first = min(d["from_epoch"] for d in docs.values())
    at = lambda key, e: [d[key][e - d["from_epoch"]] for d in docs.values() if e >= d["from_epoch"] and (d["stake_sol"][e - d["from_epoch"]] or 0) > 0]
    middle = lambda key, e: (lambda xs: number(statistics.median(xs)) if xs else None)([x for x in at(key, e) if x is not None])
    span = range(first, last + 1)
    axis = {"cluster": "mainnet-beta", "format": FORMAT, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "from_epoch": first, "to_epoch": last, "alpenglow_from_epoch": migration, "starts": [starts.get(e) for e in span],
            "validators": [len(at("stake_sol", e)) for e in span],
            **{"median_" + key: [middle(key, e) for e in span] for key in ("stake_sol", "performance_pct", "commission_pct", "mev_commission_pct")}}
    return docs, axis


def stays_before():
    """{vote: [[first epoch, last epoch or null, provider, country, city], ...]}, null = was still there in our first snapshot."""
    with gzip.open(Path(__file__).with_name("past") / "stays.json.gz", "rt") as f:
        d = json.load(f)
    places = [[p["provider"], p["country_code"], p["city"]] for p in d["places"]]
    return {vote: [[a, b, *places[k]] for a, b, k in stays] for vote, stays in d["stays"].items()}


def memory(config):
    """The file that remembers what has been uploaded."""
    return Path(config["paths"]["data_dir"]) / "series" / "uploaded.json"


def settled(config):
    """False before the first run and after a change of METHOD."""
    try:
        return json.loads(memory(config).read_text()).get("method") == METHOD
    except Exception:
        return False


def publish(raws, cluster, migration, epoch, config):
    """Uploads what has changed since the last time and leaves two files for epochs.py."""
    save_commissions(raws, config)
    path = memory(config)
    seen = series_upload.remembered(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({**seen, "method": METHOD}))      # also when the rest fails: one try per epoch is enough
    store = path.with_name("kept.json.gz")
    try:
        with gzip.open(store, "rt") as f:
            kept = json.load(f)
    except FileNotFoundError:
        kept = {"docs": {}, "starts": {}}
    docs, axis = build(raws, cluster, migration, epoch, kept)
    if any(kept["docs"].get(vote) != doc for vote, doc in docs.items()):
        part = path.with_name("kept.part")
        with gzip.open(part, "wt", compresslevel=6) as f:
            json.dump({"docs": {**kept["docs"], **docs}, "starts": kept["starts"]}, f, separators=(",", ":"))
        part.replace(store)
    earned = {vote: [max(FIRST_SNAPSHOT, d["from_epoch"]), d["performance_pct"][max(0, FIRST_SNAPSHOT - d["from_epoch"]):]] for vote, d in docs.items()}
    (path.parent / "performance.json").write_text(json.dumps(earned, separators=(",", ":")))
    stays = stays_before()
    sent, failed = series_upload.send({**{vote: {**doc, "stays": stays.get(vote, [])} for vote, doc in docs.items()}, "axis": axis}, PREFIX, path, config)
    logger.info(f"series: {sent} of {len(docs) + 1} files, epochs {axis['from_epoch']}..{axis['to_epoch']}"
                + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
