#!/usr/bin/env python3
"""
endpoint_history.py - when the public endpoints of a cluster did not answer (v1.0, 2026-12-25)

Used by epochs.py, result: epochs/<cluster>/endpoints.json. timeseries.py writes down every check of
every endpoint (block engines, BAM nodes, auctions, relayers, entrypoints, public RPC), once in a
cycle, since May 2026. This turns the checks into outages and into a share of time for every day.

An endpoint is a provider, a service and a region. It answers when at least one of its addresses
does. How it is asked depends on the service: a TCP connection, an HTTPS request, or, for the BAM
nodes of mainnet, the list that BAM itself publishes. Services on UDP do not answer such questions
and are left out.

- An outage is at least two failed checks in a row. It lasts from the first of them to the next
  good one. A single failed check can be our own line, so it does not count.
- Checks in which half of all endpoints fail at once say something about our server, not about
  them. When the list of BAM nodes cannot be read, nothing is known about any of them.
- Time in which SONDA itself did not work is taken out.
- Everything is seen from one place, so an outage means "did not answer us".

The first run reads everything, some twenty million rows on mainnet, the next ones only what is new.
"""

import json
import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger("epochs")

FORMAT = 1                       # another number makes the next run read everything again
DAY = 86400
DAYS = 90                        # length of the series by day
FAILED = 2                       # failed checks in a row that make an outage
HIDDEN = DAY                     # not offered for longer than this: no longer in the list
ANEW = 7 * DAY                   # withdrawn for longer than this and back again: its history starts anew
OURS = 0.5                       # share of endpoints that fail at once when the fault is ours
NOT_THEIRS = ("216.239.35.",)    # time.google.com, where the names of Jito's time servers lead since 2026-12-08


def stamp(text):
    return datetime.fromisoformat(text).timestamp()


def load(path, cluster, first):
    """What the previous run has kept, or an empty state."""
    try:
        state = json.loads(path.read_text())
        if state["format"] == FORMAT and state["cluster"] == cluster:
            return state
    except FileNotFoundError:
        pass
    except Exception as e:
        logger.warning(f"{cluster}: {path.name} is not readable ({type(e).__name__}), endpoints are read from the start")
    return {"format": FORMAT, "cluster": cluster, "as_of": first, "endpoints": {}}


def judge(state, ts, rows):
    """One cycle. rows: {"provider|service|region": True, False, or None when the check says nothing}."""
    t, known = stamp(ts), state["endpoints"]
    services = {key.rsplit("|", 1)[0] for key in rows}
    answers = {}
    for key, e in known.items():
        if key in rows:
            answers[key] = rows[key]
        elif key.rsplit("|", 1)[0] in services:
            answers[key] = False                 # its service is there, this region is not offered
    working = [k for k, e in known.items() if not e["failed"] and k in answers]
    lost = sum(answers[k] is False for k in working)
    if lost >= 3 and lost >= OURS * len(working):
        return
    for key, answer in rows.items():
        if key not in known and answer:
            known[key] = {"since": t, "up": t, "offered": t, "failed": 0, "from": None, "outages": []}
    for key, answer in answers.items():
        e = known[key]
        if key in rows:
            e["offered"] = t
        if answer is None:
            continue
        if not answer:
            if not e["failed"]:
                e["from"] = t
            e["failed"] += 1
            continue
        if e["failed"] >= FAILED:
            if t - e["offered_before"] > ANEW:
                e["since"], e["outages"] = t, []
            else:
                e["outages"].append([round(e["from"]), round(t)])
        e["up"], e["failed"], e["from"] = t, 0, None
    for key, e in known.items():
        e["offered_before"] = e["offered"]


def read(conn, state):
    """Adds every cycle after state["as_of"]."""
    name, now, rows = state["cluster"], None, {}
    query = "SELECT ts, provider, service, label, ip, reachable FROM endpoint_status WHERE cluster=? AND ts>? ORDER BY ts"
    for ts, provider, service, label, ip, reachable in conn.execute(query, (name, state["as_of"])):
        if ts != now:
            if now:
                judge(state, now, rows)
            now, rows = ts, {}
        if (ip or "").startswith(NOT_THEIRS):
            continue
        key = f"{provider}|{service}|{label}"
        answer = None if reachable is None else bool(reachable)
        rows[key] = answer if rows.get(key) is None else rows[key] or bool(answer)
    if now:
        judge(state, now, rows)
        state["as_of"] = now
    return state


def report(state, up, meta):
    """The published document. up: epochs.Uptime of the cluster, it knows when SONDA itself did not work."""
    now = stamp(state["as_of"])
    today = datetime.fromtimestamp(now, timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    dates = [today - timedelta(days=k) for k in range(DAYS - 1, -1, -1)]

    def share(since, spans, a, b):
        """(per cent of the time between a and b in which it answered, minutes in which it did not)."""
        a = max(a, since)
        watched = b - a - up.lost(a, b) if b > a else 0
        if watched < 600:
            return None, 0
        off = sum(min(b, y) - max(a, x) - up.lost(max(a, x), min(b, y)) for x, y in spans if y > a and x < b)
        pct = round(100 - 100 * max(0, off) / watched, 3)
        return int(pct) if pct == int(pct) else pct, round(off / 60)

    out = []
    for key, e in sorted(state["endpoints"].items()):
        if now - e["offered"] > HIDDEN:
            continue
        provider, service, region = key.split("|")
        down = e["failed"] >= FAILED
        spans = e["outages"] + ([[e["from"], now]] if down else [])
        minutes = [[a, max(1, round((b - a - up.lost(a, b)) / 60))] for a, b in spans]
        d30, d90, d = share(e["since"], spans, now - 30 * DAY, now), share(e["since"], spans, now - 90 * DAY, now), share(e["since"], spans, 0, now)
        out.append({
            "provider": provider, "service": service, "region": region,
            "since": datetime.fromtimestamp(e["since"], timezone.utc).strftime("%Y-%m-%d"),
            "down_since": round(e["from"]) if down else None,
            "up_30d_pct": d30[0], "up_90d_pct": d90[0], "up_pct": d[0], "down_30d_min": d30[1], "down_90d_min": d90[1], "down_min": d[1],
            "outages_90d": sum(b > now - 90 * DAY for _, b in spans),
            "days": [share(e["since"], spans, x.timestamp(), min(now, x.timestamp() + DAY))[0] for x in dates],
            "outages": [[round(a), m] for a, m in minutes[-50:]],
        })
    return {"meta": {**meta, "as_of": state["as_of"], "failed_checks": FAILED},
            "dates": [x.strftime("%Y-%m-%d") for x in dates], "endpoints": out}


def history(conn, cluster, up, path, meta):
    state = load(path, cluster, datetime.fromtimestamp(up.first, timezone.utc).isoformat())
    read(conn, state)
    path.parent.mkdir(parents=True, exist_ok=True)
    draft = path.with_suffix(".tmp")
    draft.write_text(json.dumps(state, separators=(",", ":")))
    draft.replace(path)
    return report(state, up, meta)
