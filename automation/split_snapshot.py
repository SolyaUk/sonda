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
    jito.json              - mainnet: who keeps a place in the pool of Jito and what the others can change
    rpc.json               — rpc nodes
    infrastructure.json    — jito-*/harmonic-*/solana-*/dz-device

Usage:
  python split_snapshot.py --snapshot /path/to/snapshot.json --data-dir /path/to/sonda_data
  python split_snapshot.py --config /path/to/config.yaml --snapshot /path/to/snapshot.json
"""

import json
import argparse
import logging
from pathlib import Path
from datetime import datetime, timezone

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
               "missed_votes_pct", "checks_passed", "checks_failed", "ticket_epochs", "metro", "upgrades_missed", "kept_pct", "apy_pct")


def cards(validators, meta):
    """logo_v: the logo is assets/validators/<vote>.png?v=<logo_v>, null = there is none. metro: the city together
    with its suburbs, see metros.yaml. upgrades_missed: for how many of the next activations its software is not ready.
    kept_pct: what of the possible inflation rewards reaches the stakers, apy_pct: what that gives them in a year."""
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
        ])
    rows.sort(key=lambda x: (-x[7], x[0]))
    for i, row in enumerate(rows, 1):
        row[8] = i if row[7] else None
    return {"meta": {**meta, "count": len(rows)}, "fields": CARD_FIELDS, "rows": rows}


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
    summary = {k: v for k, v in snap.items() if k not in ("records", "jito_pool")}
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

    written = {}
    for filename, data in files.items():
        path = out_dir / filename
        with open(path, "w") as f:
            json.dump(data, f, separators=(",", ":"), ensure_ascii=False)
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
