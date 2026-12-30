#!/usr/bin/env python3
"""
release_history.py - how fast mainnet takes a new release, and how ready it was for every feature (v1.0, 2026-12-25)

epochs/mainnet-beta/releases.json, written by epochs.py at the start of every epoch:

  releases   one row per release line of Agave (and of everything built on it): the share of their stake that runs this
             line or a later one, epoch by epoch, from the first percent until nobody is left; the day on which Anza
             recommended it to everybody, and the days on which it reached 20, 50, 80, 90, 95 and 99%.
  opened     the feature gates that were opened on mainnet: how much of the stake ran software that was ready for them at
             that moment. A gate opened too early throws the rest off the network, so this tells how much readiness the
             core developers wait for. Stake that did not tell its release is left out (unknown_stake_pct): until August
             2026 every Firedancer called itself 0.1.1.
  ready      gates that are still closed: the share of stake whose software knows them, epoch by epoch, by the feature
             set of every node, see upgrades.py. Recorded since 25 December 2026.

The epochs before our own first snapshot come from the ValidatorHistory accounts, see past_from_chain.py: past/versions.json.gz.
"""

import statistics
from collections import defaultdict
from datetime import date

import upgrades

STEPS = (20, 50, 80, 90, 95, 99)
SHOWN_PCT = 50              # a line is shown once so much of the stake has come to it, the newest one from its first percent
FIRST_PCT, LAST_PCT = 1, 99
LONGEST = 90                # epochs
SLOTS = 432000              # per epoch, mainnet


def shares(people):
    """{(side, release): % of the stake}. people: [(client, release text, % of the stake)]."""
    out = defaultdict(float)
    for client, text, pct in people:
        out[upgrades.software(client, text)] += pct
    return dict(out)


def timeline(cluster, past, client_name):
    """[(epoch, day, {(side, release): %})], the past first."""
    rows = []
    if past:
        for epoch, day, line in zip(past["epochs"], past["dates"], past["software"]):
            if epoch < cluster.epochs[0]:
                rows.append((epoch, day, {(k.split()[0], upgrades.release(k.split()[1])): x for k, x in line.items()}))
    for epoch, ts, snap in zip(cluster.epochs, cluster.dates, cluster.snaps):
        rows.append((epoch, ts[:10], shares((client_name(v["client"], ts), v.get("version"), v["stake_pct"] or 0) for v in snap["validator_locations"] if v["vote"])))
    return rows


def adoption(rows, calendar):
    """The releases of Agave, the oldest first."""
    lines = sorted({r[:2] for _, _, line in rows for side, r in line if side == "agave" and r})
    out = []
    for major_minor in lines:
        series = []
        for epoch, day, line in rows:
            agave = sum(x for (side, r), x in line.items() if side == "agave" and r)
            here = sum(x for (side, r), x in line.items() if side == "agave" and r and r[:2] >= major_minor)
            series.append((epoch, day, 100 * here / agave if agave else 0))
        first = next((i for i, x in enumerate(series) if x[2] >= FIRST_PCT), None)
        if first is None or not first or max(x[2] for x in series) < SHOWN_PCT and major_minor != lines[-1]:
            continue                              # it was there before the record begins, or nobody ever moved to it
        last = next((i for i, x in enumerate(series) if x[2] >= LAST_PCT), len(series) - 1)
        part = series[first:min(last, first + LONGEST) + 1]
        name = ".".join(map(str, major_minor))
        planned, done = (calendar.get(name) or {}).get("recommended") or (None, None)
        reached = {str(step): next((day for _, day, x in part if x >= step), None) for step in STEPS}
        out.append({"release": name, "recommended": done, "planned": planned, "from_epoch": part[0][0], "epochs": [x[0] for x in part],
                    "dates": [x[1] for x in part], "stake_pct": [round(x[2], 2) for x in part], "reached": reached,
                    "days_to_95": (date.fromisoformat(reached["95"]) - date.fromisoformat(done)).days if done and reached["95"] else None})
    # 1.100 was never released for mainnet, a few nodes wrote it instead of 2.0: the same curve twice
    return [r for i, r in enumerate(out) if not any(o["stake_pct"] == r["stake_pct"] and o["from_epoch"] == r["from_epoch"] for o in out[i + 1:])]


def opened(rows, gates, activation):
    """Gates that were opened, the last one first. gates: rows of upgrades.read_queue(), activation: {gate: slot}."""
    at, out = {epoch: i for i, (epoch, _, _) in enumerate(rows)}, []
    for g in gates:
        slot = activation.get(g["id"])
        epoch = slot // SLOTS if slot else None
        lowest = {side: [r for r in map(upgrades.release, v) if r] for side, v in g["min"].items()}
        i = at.get(epoch)
        if i is None or not i or not lowest["agave"]:
            continue
        line = rows[i][2]
        told = sum(x for (_, r), x in line.items() if r)
        yes = sum(x for (side, r), x in line.items() if r and (not lowest[side] or upgrades.reaches(r, lowest[side])))
        out.append({"id": g["id"], "simds": [n.zfill(4) for n in g["simds"]], "title": g["title"], "epoch": epoch, "date": rows[i][1],
                    "ready_pct": round(100 * yes / told, 2), "unknown_stake_pct": round(max(0, 100 - told), 2)})
    return sorted(out, key=lambda g: (-g["epoch"], g["title"]))


def how_long(done, doc):
    """How many days from the day on which a proposal was written to the day on which its first gate was opened on mainnet, every proposal once.
    Only of those that came there: what still waits, or was given up, is not in it."""
    first = {}
    for g in done:
        for n in g["simds"]:
            first[n] = min(first.get(n, g["date"]), g["date"])
    begun = {n: upgrades.proposed([n], doc) for n in first}
    days = sorted((date.fromisoformat(first[n]) - date.fromisoformat(day)).days for n, day in begun.items() if day)
    return {"count": len(days), "median": round(statistics.median(days)), "fastest": days[0], "slowest": days[-1]} if days else None


def closed(cluster, doc, active):
    """{"epochs": [...], "gates": {gate: [%]}} for the epochs whose snapshot has the feature sets."""
    own = [(epoch, snap["validator_locations"]) for epoch, snap in zip(cluster.epochs, cluster.snaps) if any(v.get("feature_set") for v in snap["validator_locations"])]
    sets = {int(k): set(v["gates"]) for k, v in doc["sets"].items()}
    known = {g["id"] for g in doc["queue"]} | {g for g, text in doc["texts"].items() if upgrades.split_title(text)[0] and not upgrades.placeholder(g)}
    out = {}
    for gate in sorted(known - active):
        line = [round(sum(v["stake_pct"] or 0 for v in people if v["vote"] and gate in sets.get(v.get("feature_set"), ())), 2) for _, people in own]
        if any(line) or any(gate == g["id"] for g in doc["queue"]):
            out[gate] = line
    return {"epochs": [epoch for epoch, _ in own], "gates": out}


def build(cluster, past, doc, gates, client_name):
    """releases.json. past: past/versions.json.gz, doc: upgrades.json, gates: [{"id", "status", "activation_slot"}] of mainnet."""
    rows = timeline(cluster, past, client_name)
    activation = {g["id"]: g["activation_slot"] for g in gates if g["status"] == "active"}
    done = [{**g, "proposed": upgrades.proposed(g["simds"], doc)} for g in opened(rows, doc["done"] + doc["queue"], activation)]
    pct = [g["ready_pct"] for g in done]
    return {"meta": cluster.meta(), "releases": adoption(rows, doc["calendar"]), "opened": done,
            "opened_median_pct": round(statistics.median(pct), 2) if pct else None, "opened_below_95": sum(x < 95 for x in pct), "from_proposal_days": how_long(done, doc),
            "ready": closed(cluster, doc, set(activation))}
