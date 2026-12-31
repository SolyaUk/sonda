#!/usr/bin/env python3
"""
doublezero_feeds.py - who sends to every feed of DoubleZero and how many take it, epoch by epoch (v1.0, 2026-12-31)

DoubleZero says how many publishers and subscribers each of its feeds has right now, and keeps no history of that. Our archive has the
last snapshot of every epoch, and in it the answer of that moment, see metrics.doublezero.multicast_groups.

Used by epochs.py on mainnet. Result: epochs/mainnet-beta/doublezero_feeds.json, a value for each of `epochs`, null = there was no such
feed then, or DoubleZero did not answer.
"""

import gzip
import json
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

FIRST = 1124                        # until 25 December 2026 we asked for a list that nobody kept up to date any more
OLD_S = 86400                       # an answer from the day before does not say how it was at the end of this epoch


def groups_of(snapshot):
    """{feed: (publishers, subscribers)} of one snapshot, None when it is not known."""
    told = (snapshot.get("metrics") or {}).get("doublezero") or {}
    groups = told.get("multicast_groups")
    if not groups or (told.get("source_age_s") or 0) > OLD_S:
        return None
    return {g["code"]: (g.get("publishers"), g.get("subscribers")) for g in groups if g.get("code")}


def build(folder, kept=None):
    """The document. folder: epochs/mainnet-beta on the server, with archive.json and the snapshots that it names, kept: the document so far."""
    try:
        listed = json.loads((folder / "archive.json").read_text())
    except FileNotFoundError:
        return None
    kept = kept or {}
    days, feeds = dict(zip(kept.get("epochs") or (), kept.get("days") or ())), {}
    for code, lines in (kept.get("feeds") or {}).items():
        feeds[code] = {e: pair for e, pair in zip(days, zip(lines["publishers"], lines["subscribers"])) if pair != (None, None)}
    for row in sorted(listed, key=lambda row: row["epoch"]):
        epoch, path = row["epoch"], folder / row["file"]
        if epoch < FIRST or epoch in days or not path.exists():
            continue
        try:
            groups = groups_of(json.loads(gzip.decompress(path.read_bytes())))
        except (OSError, EOFError, ValueError) as e:
            logger.warning(f"feeds of DoubleZero in epoch {epoch}: {type(e).__name__}")
            continue
        days[epoch] = (row.get("timestamp") or "")[:10] or None
        for code, pair in (groups or {}).items():
            feeds.setdefault(code, {})[epoch] = pair
    if not feeds:
        return None
    epochs = sorted(days)
    line = lambda known, i: [known[e][i] if e in known else None for e in epochs]
    return {"meta": {"cluster": "mainnet-beta", "source": "DoubleZero Foundation", "updated": datetime.now(timezone.utc).isoformat(timespec="seconds")},
            "epochs": epochs, "days": [days[e] for e in epochs], "feeds": {code: {"publishers": line(known, 0), "subscribers": line(known, 1)} for code, known in sorted(feeds.items())}}
