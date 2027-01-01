#!/usr/bin/env python3
"""
validator_series.py - what the chain remembers about every validator, epoch by epoch (v1.6, 2027-01-01)

Mainnet only, used by pools_fetch.py, which reads these accounts once an epoch anyway. Results:
  epochs/mainnet-beta/series/<vote>.json   stake, performance and commissions of one validator, and where it stood
                                           before our own snapshots: "stays", see past_from_chain.py; what it
                                           earned before and after every move: "after_moves", see after_move.py
  epochs/mainnet-beta/series/axis.json     dates of the epochs and the network to compare with

The source is the validator history program of Jito: one account per validator with its last 512
epochs, about two and a half years. Finished epochs only, and the last one when its figures are final,
see last_whole(); null = the chain has no record. The account
forgets one epoch a day, we do not: kept.json.gz has everything that was ever read, and the epochs that
are gone from the chain come from there.

performance_pct, 100 = everything that could be earned by voting:
- until epoch 1063 (TowerBFT): vote credits, as a share of the best validator of that epoch;
- from epoch 1064 (Alpenglow): inflation rewards for votes and blocks, as a share of what the stake
  and the leader slots of the validator could have earned, the rule of the Jito stake pool, see
  steward_rules.votes_ratios.

rewards.json, for the analyzer (record.rewards): what of the inflation rewards has reached the stakers of
every validator in the last 30 finished epochs, see staker_rewards().
"""

import gzip
import json
import logging
import statistics
import struct
import time
from datetime import datetime, timezone
from pathlib import Path

import after_move
import earnings
import income
import series_upload
import steward_rules as chain
import validator_age

logger = logging.getLogger("pools_fetch")

PREFIX = "epochs/mainnet-beta/series/"
FORMAT = 1
METHOD = 8                                # with another number everything is made again at once, not at the next epoch
REWARDS_EPOCHS, REWARDS_MIN = 30, 3       # about a month; fewer than three epochs say nothing
FIRST_SNAPSHOT = 961                      # the first epoch of our own snapshots, see provider_series.py
WHOLE = 0.97                              # of what the network has paid for an epoch is in the accounts of the validators: it is final
PATIENCE_S = 5 * 3600                     # so long we wait for that, then the epoch counts as it is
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


def last_whole(histories, network, starts, epoch, now=None):
    """The last epoch of which the figures are final. epoch: the running one.

    Jito copies what a validator has earned into its account several times in an epoch, the last time up to an hour after the end. Until then
    everybody has nine tenths of it, and it looked as if all of them had missed every tenth vote. Together they have 98.5 to 99.9% of what
    the network has paid for an epoch when it is final (October to December 2026)."""
    last = epoch - 1
    paid = network.get(last, (0, chain.NONE64))[1]
    got = sum(rows[last][9] for rows in histories.values() if last in rows and rows[last][9] != chain.NONE64)
    whole = paid not in (0, chain.NONE64) and got >= WHOLE * paid
    return last if whole or (now or time.time()) - starts.get(epoch, 0) > PATIENCE_S else last - 1


def build(raws, cluster, migration, epoch, kept=None, now=None):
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
    docs, last = {}, last_whole(histories, network, starts, epoch, now)
    for vote, rows in histories.items():
        done = [e for e in rows if min(starts) <= e <= last]             # a closed account remembers older epochs than the network does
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


def known_epochs(d, epochs):
    """[(what it earned, commission), ...] in percent, for those of the epochs of which that is known.

    An epoch in which its stake was active and the validator was not let in, or did not cast one vote, counts with nothing: that is what
    the people who stake with it got. Such an epoch has no performance_pct. The first epoch of a newcomer has none either, for another
    reason: there is no epoch before it to say how much it could have earned. So this begins with the first performance that is known."""
    lines = zip(range(d["from_epoch"], d["to_epoch"] + 1), d["stake_sol"], d["performance_pct"], d["commission_pct"])
    out, begun = [], False
    for e, stake, earned, commission in lines:
        begun = begun or earned is not None
        if e not in epochs:
            continue
        if earned is None and begun and stake:
            earned = commission = 0
        if earned is not None and commission is not None:
            out.append((earned, commission))
    return out


def staker_rewards(docs, cluster, migration):
    """What reached the stakers in the last REWARDS_EPOCHS finished epochs. For every validator [kept, earned, APY, epochs, silent]:
    earned = performance_pct, kept = what the commission left of it. Both are averages over the epochs, so a commission that
    went up for one epoch counts for one, and an epoch without a vote counts as an epoch without rewards, see known_epochs();
    silent = how many of those there were. The APY is what `kept` gives in a year at the yield of these epochs, added to the
    stake every epoch. Inflation only: MEV gave the stakers less than 0.1% a year in December 2026."""
    network, starts = chain.read_cluster(cluster), epoch_starts(cluster)
    good, last = lambda x: x not in (0, chain.NONE64), max(d["to_epoch"] for d in docs.values())
    paid = {e: rewards / network[e - 1][0] for e, (_, rewards) in network.items()
            if migration < e <= last and good(rewards) and e - 1 in network and good(network[e - 1][0]) and e in starts and e + 1 in starts}
    epochs = sorted(paid)[-REWARDS_EPOCHS:]
    if len(epochs) < REWARDS_MIN:
        return None
    days = sum(starts[e + 1] - starts[e] for e in epochs) / 86400 / len(epochs)
    each, times = sum(paid[e] for e in epochs) / len(epochs), 365.25 / days
    apy = lambda kept: number(100 * ((1 + each * kept / 100) ** times - 1))
    out = {}
    for vote, d in docs.items():
        rows = known_epochs(d, set(epochs))
        if len(rows) >= REWARDS_MIN:
            kept = sum(p * (100 - c) / 100 for p, c in rows) / len(rows)
            out[vote] = [number(kept), number(sum(p for p, _ in rows) / len(rows)), apy(kept), len(rows), sum(p == 0 for p, _ in rows)]
    return {"from_epoch": epochs[0], "to_epoch": epochs[-1], "epochs": len(epochs), "epoch_days": round(days, 3),
            "possible_apy_pct": apy(100), "validators": out}


def stays_before():
    """{vote: [[first epoch, last epoch or null, provider, country, city], ...]}, null = was still there in our first snapshot."""
    with gzip.open(Path(__file__).with_name("past") / "stays.json.gz", "rt") as f:
        d = json.load(f)
    places = [[p["provider"], p["country_code"], p["city"]] for p in d["places"]]
    return {vote: [[a, b, *places[k]] for a, b, k in stays] for vote, stays in d["stays"].items()}


def moves(docs, axis, migration, config):
    """{vote: [[epoch, before, after, minutes], ...]}, and the two files about all moves, see after_move.py."""
    try:
        return after_move.publish(docs, axis, migration, config)
    except Exception as e:
        logger.warning(f"series: nothing about moves ({type(e).__name__})")
        return {}


def memory(config):
    """The file that remembers what has been uploaded."""
    return Path(config["paths"]["data_dir"]) / "series" / "uploaded.json"


def settled(config):
    """False before the first run, after a change of METHOD and while the figures of the last epoch are still to come."""
    try:
        known = json.loads(memory(config).read_text())
        return known.get("method") == METHOD and not known.get("waits")
    except Exception:
        return False


def publish(raws, cluster, migration, epoch, config):
    """Uploads what has changed since the last time and leaves two files for epochs.py."""
    save_commissions(raws, config)
    path = memory(config)
    seen = series_upload.remembered(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({**seen, "method": METHOD, "waits": False}))      # also when the rest fails: one try per epoch is enough
    store = path.with_name("kept.json.gz")
    try:
        with gzip.open(store, "rt") as f:
            kept = json.load(f)
    except FileNotFoundError:
        kept = {"docs": {}, "starts": {}}
    docs, axis = build(raws, cluster, migration, epoch, kept)
    done = axis["to_epoch"] + 1
    path.write_text(json.dumps({**seen, "method": METHOD, "waits": done < epoch}))
    if any(kept["docs"].get(vote) != doc for vote, doc in docs.items()):
        part = path.with_name("kept.part")
        with gzip.open(part, "wt", compresslevel=6) as f:
            json.dump({"docs": {**kept["docs"], **docs}, "starts": kept["starts"]}, f, separators=(",", ":"))
        part.replace(store)
    (path.parent / "starts.json").write_text(json.dumps(kept["starts"]))         # {epoch: unix time}, for income.py
    earned = {vote: [max(FIRST_SNAPSHOT, d["from_epoch"]), d["performance_pct"][max(0, FIRST_SNAPSHOT - d["from_epoch"]):]] for vote, d in docs.items()}
    (path.parent / "performance.json").write_text(json.dumps(earned, separators=(",", ":")))
    rewards = staker_rewards(docs, cluster, migration)
    if rewards:
        (path.parent / "rewards.json").write_text(json.dumps(rewards, separators=(",", ":")))
    part = path.with_name("paid.part")                               # for earnings.py, read by another process
    part.write_text(json.dumps(earnings.paid({vote: chain.read_history(raw)[2] for vote, raw in raws.items()}, done), separators=(",", ":")))
    part.replace(path.with_name("paid.json"))
    long = path.with_name("earned.json")                             # and for income.py, all epochs
    part = path.with_name("earned.part")
    part.write_text(json.dumps(income.entries({vote: chain.read_history(raw)[2] for vote, raw in raws.items()}, done, migration, series_upload.remembered(long)), separators=(",", ":")))
    part.replace(long)
    stays, moved = stays_before(), moves({**kept["docs"], **docs}, axis, migration, config)
    more = lambda vote: {"stays": stays.get(vote, []), "after_moves": moved.get(vote, [])}
    sent, failed = series_upload.send({**{vote: {**doc, **more(vote)} for vote, doc in docs.items()}, "axis": axis}, PREFIX, path, config)
    logger.info(f"series: {sent} of {len(docs) + 1} files, epochs {axis['from_epoch']}..{axis['to_epoch']}"
                + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))
