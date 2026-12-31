#!/usr/bin/env python3
"""
split_snapshot.py
=================
Takes a full solana_analyzer.py snapshot and splits it into
separate files for R2 upload, organized by cluster and category.

Output structure (mirrors R2 bucket):
  {data_dir}/current/{cluster}/
    network_summary.json   — meta + metrics (no records)
    validators.json        — validator/validator-hidden/validator-inactive + co-hosted
    cards.json             - the same validators in a few fields, for link previews and widgets
    check.json             - mainnet: what else somebody wants to know who stakes with one of them, beside cards.json
    jito.json              - mainnet: who keeps a place in the pool of Jito and what the others can change
    jagpool.json           - mainnet: the validators of JagPool, where each of them stands and how we know that
    pools/<name>.json      - mainnet: whom xSHIN, SOL Strategies and JPool rank, and where they stand, see pool_files.py
    sfdp.json              - mainnet: the validators in the delegation program of the Foundation and which of its rules they miss
    unheard.json           - which leaders do not get whose votes, see unheard.py
    todo.json              - what the operator of a validator should know today, see timeline.py
    stake_sources.json     - mainnet: where in the world the sources of stake put it; stays on the server
    rpc.json               — rpc nodes
    infrastructure.json    — jito-*/harmonic-*/solana-*/dz-device

Usage:
  python split_snapshot.py --snapshot /path/to/snapshot.json --data-dir /path/to/sonda_data
  python split_snapshot.py --config /path/to/config.yaml --snapshot /path/to/snapshot.json
"""

import json
import argparse
import importlib
import logging
import os
import sys
from collections import Counter
from pathlib import Path
from datetime import datetime, timezone

import pool_files

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Role groupings
VALIDATOR_ROLES = {"validator", "validator-hidden", "validator-inactive", "co-hosted"}
RPC_ROLES = {"rpc"}
INFRASTRUCTURE_ROLES = {
    "jito-block-engine", "jito-shred-receiver", "jito-ntp", "jito-bam",
    "harmonic-auction", "harmonic-tpu-relayer", "harmonic-shred-receiver", "harmonic-bundles",
    "solana-rpc-official", "solana-entrypoint",
    "dz-device",
}
# unknown-node and backup-node stay server-side only, not uploaded to R2

# cards.json: one row per vote account, the largest stake first, instead of 2.7 MB of records
CARD_FIELDS = ("vote", "identity", "name", "logo_v", "city", "country_code", "provider", "stake_sol", "stake_rank",
               "stake_pct", "delinquent", "commission_pct", "mev_commission_pct", "shared_fate_pct", "online_90d_pct",
               "missed_votes_pct", "checks_passed", "checks_failed", "ticket_epochs", "metro", "upgrades_missed", "kept_pct", "apy_pct",
               "commission_next_pct", "commission_from_epoch", "net_sol", "lat", "lon", "basis", "client", "version", "other_server", "mainnet_pubkey",
               "in_gossip", "dz", "bam", "sfdp", "outages_90d", "raised", "commission_from_pct", "admitted", "admitted_last", "skip_pct")


def cards(validators, meta):
    """logo_v: the logo is assets/validators/<vote>.png?v=<logo_v>, null = there is none. metro: the city together
    with its suburbs, see metros.yaml. upgrades_missed: for how many of the next activations its software is not ready.
    kept_pct: what of the possible inflation rewards reaches the stakers, apy_pct: what that gives them in a year.
    commission_next_pct, commission_from_epoch: a commission that has been announced and the first epoch whose rewards pay it.
    net_sol: what an epoch brings to the operator less the admission ticket. lat, lon: the middle of the city; basis: what
    proves the place, as in geolocation. client, version: client_type and version of the validator. other_server: [provider, country code, city]
    of the server where a node of this validator waits right now, null when none is seen. mainnet_pubkey: on testnet, the identity of the
    same validator on mainnet. in_gossip: its node is seen and it votes. dz: 0 = not on DoubleZero, 1 = connected, 2 = sends its blocks there
    too. bam: builds its blocks through BAM. sfdp: sfdp_state. outages_90d: null while we have watched it for less than a month. raised: has the
    commission on rewards or on MEV ever gone up. commission_from_pct: what is paid until commission_from_epoch. admitted, admitted_last: did its
    vote account pay for this epoch and for the last one. skip_pct: skip_rate."""
    other, steady = with_analyzer("second_server").other, with_analyzer("steady")
    rows = []
    for r in validators:
        if not r.get("vote_account"):
            continue
        geo, votes, checks = r.get("geolocation") or {}, r.get("votes") or {}, r.get("checks") or {}
        last, up = votes.get("previous") or votes, r.get("upgrades")
        mev, commission = r.get("mev_commission"), r.get("commission")
        whole = lambda x: int(x) if x is not None and x == int(x) else x
        rows.append([
            r["vote_account"], r["identity_pubkey"], r.get("name"), (r.get("logo") or "").partition("?v=")[2] or None,
            geo.get("city"), geo.get("country_code"), geo.get("provider"), round((r.get("activated_stake_lamports") or 0) / 1e9), None,
            round(r.get("stake_percentage") or 0, 4), bool(r.get("delinquent")), whole(commission), whole(mev / 100) if mev is not None else None,
            (r.get("shared_fate") or {}).get("pct"), (r.get("uptime") or {}).get("online_90d_pct"),
            last.get("missed_own_pct"), checks.get("passed"), checks.get("failed"), (r.get("ticket") or {}).get("epochs"), geo.get("metro"),
            len(up["misses"]) if up else None, (r.get("rewards") or {}).get("kept_pct"), (r.get("rewards") or {}).get("apy_pct"),
            (r.get("commission_ahead") or {}).get("to_pct"), (r.get("commission_ahead") or {}).get("from_epoch"), (r.get("earnings") or {}).get("net_sol"),
            geo.get("latitude"), geo.get("longitude"), geo.get("basis"), r.get("client_type"), r.get("version"),
            [away[k] for k in ("provider", "country_code", "city")] if (away := other(r.get("second_server"))) else None, r.get("mainnet_pubkey"),
            r.get("role") == "validator", (2 if r.get("dz_multicast_publisher") else 1) if r.get("dz_connected") else 0, bool(r.get("bam_node")), r.get("sfdp_state"),
            steady.outages(r.get("uptime")), steady.raised(r.get("commission_record")), (r.get("commission_ahead") or {}).get("from_pct"),
            votes.get("admitted"), (votes.get("previous") or {}).get("admitted"), r.get("skip_rate"),
        ])
    rows.sort(key=lambda x: (-x[7], x[0]))
    for i, row in enumerate(rows, 1):
        row[8] = i if row[7] else None
    return {"meta": {**meta, "count": len(rows)}, "fields": CARD_FIELDS, "rows": rows}


# check.json: for somebody who stakes with a validator and asks whether it is all right. Only what cards.json does not say
CHECK_FIELDS = ("vote", "earned_pct", "epochs", "silent_epochs", "offline_30d_min", "offline_90d_min", "last_raise", "commissions_from", "ticket", "foundation_pct",
                "sfdp_fails", "sfdp_will_fail", "first_seen_epoch", "second")


def check(validators, meta):
    """In the order of cards.json. epochs: over how many finished epochs earned_pct is, silent_epochs: in how many of them it did not vote. last_raise: [epoch,
    from, to], commissions_from: the first epoch of which its commission is known. sfdp_fails, sfdp_will_fail: null for those who are not in the program of the
    Foundation. second: [kind, where it runs, provider of the main server, of the second one, city of the second one, what the two have in common, how often it
    went there], null = no second server is seen."""
    rows = []
    for r in validators:
        if not r.get("vote_account"):
            continue
        paid, up, record, program, two = (r.get(k) or {} for k in ("rewards", "uptime", "commission_record", "sfdp", "second_server"))
        rows.append((-round((r.get("activated_stake_lamports") or 0) / 1e9), [
            r["vote_account"], paid.get("earned_pct"), paid.get("epochs"), paid.get("silent_epochs"), up.get("offline_30d_min"), up.get("offline_90d_min"),
            record.get("last_raise"), record.get("from_epoch"), r.get("ticket"), (r.get("stake_sources") or {}).get("foundation_pct"),
            program.get("fails"), program.get("will_fail"), r.get("first_seen_epoch"),
            [two["kind"], two["runs_on"], two["main"]["provider"], two["second"]["provider"], two["second"]["city"], two["apart"], two["times"]] if two else None]))
    rows = [row for _, row in sorted(rows, key=lambda x: (x[0], x[1][0]))]
    return {"meta": {**meta, "count": len(rows)}, "fields": CHECK_FIELDS, "rows": rows}


def with_analyzer(name):
    """A module that lives in analyzer/ or needs one from there"""
    path = str(Path(__file__).resolve().parent.parent / "analyzer")
    if path not in sys.path:
        sys.path.append(path)
    return importlib.import_module(name)


def by_networks(doc, validators):
    """Under networks in unheard.json: [provider, provider, how many couples of servers there do not hear each other], from three on, the most
    first. Then the reason is most likely on the way between the two, or inside of the one."""
    timeline, unheard = with_analyzer("timeline"), with_analyzer("unheard")
    homes = {r["vote_account"]: timeline.home(r) for r in validators if r.get("vote_account")}
    for part in filter(None, (doc.get("now"), doc.get("previous"))):
        found = timeline.networks((p[:2] for p in part["pairs"]), homes)
        part["networks"] = [[*names, n] for names, n in sorted(found.items(), key=lambda x: (-x[1], x[0])) if n >= unheard.MANY]


# jagpool.json: one row per validator of the pool, group by group, in the order of its rank
JAGPOOL_FIELDS = ("vote", "identity", "name", "logo_v", "group", "rank", "score", "stake_sol", "target_sol", "parts", "country_code", "city", "provider", "asn",
                  "basis", "rtt_ms", "from", "checked", "shared_fate_pct", "total_stake_sol", "commission_pct", "mev_commission_pct", "online_90d_pct",
                  "delinquent", "metro", "lat", "lon", "finality_pct", "since")


def jagpool(validators, pool, meta):
    """The pool looks for places far from the rest of the stake, so every row says where the node stands and what that rests on.
    basis: ping, neighbours, route, only_site or databases, see proven_places.py; rtt_ms, from, checked: the shortest answer to a ping, where
    it was sent from and when. finality_pct: in how many of the certificates that made blocks final its signature was, in the last
    whole epoch. They are closed as soon as they have enough stake, so a node far from Europe is seldom in them: a second witness
    of the place that does not depend on the address. metro: the city together with its suburbs, as in cards.json. since: the
    day on which the node came to this place."""
    table = {r["vote"]: r for r in (dict(zip(CARD_FIELDS, row)) for row in cards(validators, meta)["rows"])}
    rows, parts, groups = [], Counter(), Counter()
    for r in validators:
        j = (r.get("pool_ranks") or {}).get("jagpool")
        if not j or not r.get("vote_account"):
            continue
        geo, card = r.get("geolocation") or {}, table[r["vote_account"]]
        ping = geo.get("measured") or {}
        groups[j.get("region")] += 1
        parts.update({k: v or 0 for k, v in (j.get("parts") or {}).items()})
        rows.append([card["vote"], card["identity"], card["name"], card["logo_v"], j.get("region"), j.get("rank"), j.get("score"), j.get("stake_sol"), j.get("target_sol"),
                     j.get("parts"), geo.get("country_code"), geo.get("city"), geo.get("provider"), geo.get("asn"), geo.get("basis"),
                     ping.get("rtt_ms"), ping.get("from"), ping.get("checked"), card["shared_fate_pct"], card["stake_sol"], card["commission_pct"],
                     card["mev_commission_pct"], card["online_90d_pct"], card["delinquent"], card["metro"], geo.get("latitude"), geo.get("longitude"),
                     ((r.get("votes") or {}).get("previous") or {}).get("finality_pct"), geo.get("since")])
    if not rows:
        return None
    rows.sort(key=lambda x: (x[4] or "~", x[5] if x[5] is not None else 1e9, x[0]))

    def fate(weight):
        """The shared fate of the average SOL."""
        known = [(weight(r), r["shared_fate"]["pct"]) for r in validators if (r.get("shared_fate") or {}).get("pct") is not None]
        total = sum(w for w, _ in known)
        return round(sum(w * pct for w, pct in known) / total, 1) if total else None

    return {"meta": {**meta, "count": len(rows), "updated": pool.get("updated")},
            "pool": {"stake_sol": round(sum(x[7] or 0 for x in rows), 2), "target_sol": round(sum(x[8] or 0 for x in rows), 2), "validators": len(rows),
                     "groups": dict(sorted(groups.items(), key=lambda x: x[0] or "~")), "parts": {k: round(v, 2) for k, v in parts.most_common()},
                     "shared_fate_pct": fate(lambda r: ((r.get("pool_ranks") or {}).get("jagpool") or {}).get("stake_sol") or 0),
                     "network_shared_fate_pct": fate(lambda r: r.get("activated_stake_lamports") or 0)},
            "fields": JAGPOOL_FIELDS, "rows": rows}


# sfdp.json: one row per validator in the delegation program of the Solana Foundation, the largest stake first
SFDP_FIELDS = ("vote", "identity", "name", "logo_v", "stake_sol", "client", "version", "fails", "version_from_epoch", "version_needed", "commission_pct",
               "mev_commission_pct", "votes_pct", "votes_below", "votes_of", "votes_count", "country_code", "city", "provider", "delinquent",
               "testnet_client", "testnet_version", "testnet_version_from_epoch", "testnet_version_needed", "testnet_delinquent",
               "provider_pct", "site_pct", "place_over", "will_fail", "votes_now_pct", "others_sol", "state", "issues", "metrics_missed", "metrics_epochs", "without",
               "testnet_state", "testnet_issues", "testnet_metrics_missed", "testnet_passed", "testnet_too_few_after", "testnet_enough_after", "stake")


def sfdp(validators, program, meta):
    """Who in the program meets its rules, see delegation_program.py. fails: the rules that a validator misses today; version_from_epoch: the
    first epoch for which its release is too old, version_needed: the one that is enough for all epochs known so far; votes_pct:
    its votes in votes_epoch against the validator in the middle, votes_now_pct: in this epoch so far, votes_below: in how many of the
    last votes_of epochs it was under the line, votes_count: its stake is large enough for the rule about votes; testnet_*: the
    same of its node on testnet, null when it is not there; provider_pct and site_pct: of all stake, at its provider and in its data
    centre, place_over: "provider" or "site" when that is more than the program takes; will_fail: rules that are announced and that it
    would miss; state, issues, metrics_missed, without and the same with testnet_: as the Foundation has judged the last epoch, see
    program.official, null when it has no page for this validator; testnet_passed: in how many of the last ten epochs, testnet_too_few_after
    and testnet_enough_after: see of_ten() of delegation_program.py; stake: where the stake of the program is right now, stays, leaves, comes
    or none."""
    table = {r["vote"]: r for r in (dict(zip(CARD_FIELDS, row)) for row in cards(validators, meta)["rows"])}
    rows = []
    for r in validators:
        p = r.get("sfdp")
        if not p or r.get("vote_account") not in table:
            continue
        card = table[r["vote_account"]]
        there, here, own = {f"testnet_{k}": v for k, v in (p.get("testnet") or {}).items()}, p.get("place") or {}, p.get("official") or {}
        there.update(provider_pct=here.get("provider_pct"), site_pct=here.get("site_pct"), place_over=here.get("over"),
                     **{k: own.get(k) for k in ("state", "issues", "metrics_missed", "metrics_epochs", "without")},
                     **{f"testnet_{k}": v for k, v in {**(own.get("testnet") or {}), **((own.get("testnet") or {}).get("of_ten") or {})}.items() if k not in ("metrics_epochs", "of_ten")})
        rows.append([{**card, **p, **there, "client": r.get("client_type"), "version": r.get("version")}.get(field) for field in SFDP_FIELDS])
    rows.sort(key=lambda x: (-(x[4] or 0), x[0]))
    return {"meta": {**meta, "count": len(rows)}, "program": program, "fields": SFDP_FIELDS, "rows": rows} if rows else None


def todo(validators, metrics, meta, data_dir):
    """What the operator of a validator should know today: it does not vote, money for tickets, new rules, the program of the Foundation,
    votes that do not arrive, a place in a pool, work of the provider. All but the first come into its feed as well, once an epoch,
    see timeline.py."""
    timeline = with_analyzer("timeline")
    import series_upload
    notices = series_upload.remembered(Path(data_dir) / "notices" / "notices.json").get("notices") or ()
    found = timeline.to_do({**timeline.of_today(validators, metrics, notices if meta["cluster"] == "mainnet-beta" else (), meta["timestamp"][:10]), **timeline.silent(validators)})
    kinds = Counter(kind for rows in found.values() for kind in {x["kind"] for x in rows})
    return {"meta": {**meta, "count": len(found)}, "kinds": dict(kinds.most_common()), "validators": found}


def split_snapshot(snapshot_path: str, data_dir: str) -> dict:
    """
    Split a full snapshot into category files.
    Returns dict with file paths and record counts.
    """
    logger.info(f"📂 Loading snapshot: {snapshot_path}")
    with open(snapshot_path) as f:
        snap = json.load(f)

    cluster = snap.get("cluster", "mainnet-beta")
    epoch = snap.get("epoch")
    timestamp = snap.get("timestamp", datetime.now(timezone.utc).isoformat())
    records = snap.get("records", [])

    logger.info(f"  cluster={cluster}, epoch={epoch}, records={len(records)}")

    # Prepare output directory
    out_dir = Path(data_dir) / "current" / cluster
    out_dir.mkdir(parents=True, exist_ok=True)

    # --- network_summary.json: everything except records ---
    summary = {k: v for k, v in snap.items() if k not in ("records", "jito_pool", "stake_sources", "unheard")}
    summary["split_at"] = datetime.now(timezone.utc).isoformat()

    # --- Split records by role ---
    validators = []
    rpc_nodes = []
    infrastructure = []
    skipped = 0

    for rec in records:
        role = rec.get("role", "unknown-node")
        if role in VALIDATOR_ROLES:
            validators.append(rec)
        elif role in RPC_ROLES:
            rpc_nodes.append(rec)
        elif role in INFRASTRUCTURE_ROLES:
            infrastructure.append(rec)
        else:
            # unknown-node, backup-node — server-side only
            skipped += 1

    # --- Write files ---
    files = {
        "network_summary.json": summary,
        "validators.json": {
            "meta": {"cluster": cluster, "epoch": epoch, "timestamp": timestamp,
                     "count": len(validators)},
            "records": validators,
        },
        "cards.json": cards(validators, {"cluster": cluster, "epoch": epoch, "timestamp": timestamp}),
        "rpc.json": {
            "meta": {"cluster": cluster, "epoch": epoch, "timestamp": timestamp,
                     "count": len(rpc_nodes)},
            "records": rpc_nodes,
        },
        "infrastructure.json": {
            "meta": {"cluster": cluster, "epoch": epoch, "timestamp": timestamp,
                     "count": len(infrastructure)},
            "records": infrastructure,
        },
    }

    if snap.get("jito_pool"):
        files["jito.json"] = snap["jito_pool"]
    if snap.get("stake_sources"):
        files["stake_sources.json"] = snap["stake_sources"]
    if snap.get("unheard"):
        files["unheard.json"] = snap["unheard"]
        try:
            by_networks(snap["unheard"], validators)
        except Exception as e:
            logger.warning(f"  unheard.json goes without the networks: {type(e).__name__}: {e}")
    pool = (((snap.get("metrics") or {}).get("pools") or {}).get("pools") or {}).get("jagpool") or {}
    if pool.get("updated"):
        try:
            jag = jagpool(validators, pool, {"cluster": cluster, "epoch": epoch, "timestamp": timestamp})
            if jag:
                files["jagpool.json"] = jag
        except Exception as e:                  # the other files must not wait for it
            logger.warning(f"  jagpool.json was not made: {type(e).__name__}: {e}")
    if cluster == "mainnet-beta":
        try:
            files["check.json"] = check(validators, {"cluster": cluster, "epoch": epoch, "timestamp": timestamp})
        except Exception as e:
            logger.warning(f"  check.json was not made: {type(e).__name__}: {e}")
        try:
            meta = {"cluster": cluster, "epoch": epoch, "timestamp": timestamp}
            table = {r["vote"]: r for r in (dict(zip(CARD_FIELDS, row)) for row in files["cards.json"]["rows"])}
            files.update(pool_files.tables(validators, ((snap.get("metrics") or {}).get("pools") or {}).get("pools") or {}, table, meta))
        except Exception as e:
            logger.warning(f"  the files of the pools were not made: {type(e).__name__}: {e}")
    if (snap.get("metrics") or {}).get("sfdp"):
        try:
            files["sfdp.json"] = sfdp(validators, snap["metrics"]["sfdp"], {"cluster": cluster, "epoch": epoch, "timestamp": timestamp})
        except Exception as e:
            logger.warning(f"  sfdp.json was not made: {type(e).__name__}: {e}")
    try:
        files["todo.json"] = todo(validators, snap.get("metrics") or {}, {"cluster": cluster, "epoch": epoch, "timestamp": timestamp}, data_dir)
    except Exception as e:
        logger.warning(f"  todo.json was not made: {type(e).__name__}: {e}")
    files = {name: doc for name, doc in files.items() if doc}

    written = {}
    for filename, data in files.items():
        path = out_dir / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        part = path.with_suffix(".part")                  # the analyzer of another cluster may be reading the old one right now
        with open(part, "w") as f:
            json.dump(data, f, separators=(",", ":"), ensure_ascii=False)
        os.replace(part, path)
        size_kb = path.stat().st_size // 1024
        written[filename] = str(path)
        logger.info(f"  ✅ {filename}: {size_kb}KB")

    logger.info(f"  ℹ️  Skipped {skipped} unknown/backup nodes (server-side only)")
    logger.info(f"  📁 Output: {out_dir}")

    return {
        "cluster": cluster,
        "epoch": epoch,
        "out_dir": str(out_dir),
        "files": written,
        "counts": {
            "validators": len(validators),
            "rpc": len(rpc_nodes),
            "infrastructure": len(infrastructure),
            "skipped": skipped,
        },
    }


def main():
    parser = argparse.ArgumentParser(description="Split SONDA snapshot into R2-ready files")
    parser.add_argument("--snapshot", required=True, help="Path to full snapshot JSON")
    parser.add_argument("--data-dir", default="/home/solya/sonda_data",
                        help="Base data directory (default: /home/solya/sonda_data)")
    parser.add_argument("--config", help="Path to config.yaml (to read data_dir from)")
    args = parser.parse_args()

    data_dir = args.data_dir
    if args.config:
        try:
            import yaml
            with open(args.config) as f:
                cfg = yaml.safe_load(f)
            data_dir = cfg.get("paths", {}).get("data_dir", data_dir)
        except Exception as e:
            logger.warning(f"Could not read config: {e}, using default data_dir")

    result = split_snapshot(args.snapshot, data_dir)

    print(f"\nSplit complete:")
    print(f"  validators:     {result['counts']['validators']}")
    print(f"  rpc:            {result['counts']['rpc']}")
    print(f"  infrastructure: {result['counts']['infrastructure']}")
    print(f"  skipped:        {result['counts']['skipped']}")
    print(f"  output:         {result['out_dir']}")


if __name__ == "__main__":
    main()
