"""
block_income.py - what a leader slot brings, by place and by software (v1.0, 2026-12-25)

Used by source_watch.py, mainnet -> epochs/mainnet-beta/block_income.json. The figures are those of Trillium, one file for
every epoch:

  fees      priority fees and the half of the signature fees that is not burned
  tips      Jito tips, as they reach the tip account of the validator
  others    what is paid next to the block: by the builders of the Gravity Block Exchange (since November 2026), Rakurai, landX,
            and by BAM for its preconfirmations

Who leads a slot is drawn by lot, so the slots of one validator are worth as much as those of another. What they have brought is
counted per leader slot, one without a block has brought nothing, and always against the average of the same epoch: a week in
which everybody earned more says nothing about a place.

A place is compared with the rest of the world with the same software, because the software decides where tips come from:
100 * (what its slots have brought / what as many slots with the same software have brought elsewhere - 1). Software is compared
in the same way with the same continent. low and high: between them the number lies with 95% certainty; the sample are the
validators, not their slots, so one big validator does not make a place certain. When both are on one side of zero the
difference is real, otherwise it can be chance.
"""

import gzip
import json
import math
from collections import defaultdict, deque
from pathlib import Path

WINDOW = 10                      # epochs; the newest ones that are over
KINDS = ("fees", "tips", "others", "all")
OTHERS = ("gravity_payments", "total_rakurai_tips", "landx_fees", "bam_preconf_fees")
VALIDATORS, SLOTS = 5, 2000      # a place or a software with less is not on the list
EFFECTIVE = 3.0                  # validators, counted by the weight of their slots: 5 of which one has nearly all are not 5
ELSEWHERE = 3                    # validators with the same software that there must be on the other side


def figures(folder, epochs=None):
    """(epoch, {vote: (slots, blocks, fees, tips, others, on Gravity)}), the oldest first. Files without blocks are left out."""
    for path in sorted(Path(folder).glob("*.json.gz"), key=lambda p: p.name.zfill(16)):
        epoch = path.name.split(".")[0]
        if not epoch.isdigit() or epochs is not None and int(epoch) not in epochs:
            continue
        with gzip.open(path, "rt") as f:
            doc = json.load(f)
        names, out = doc.get("blocks") or (), {}
        for vote, row in doc["rows"].items():
            x = dict(zip(names, row[3])) if len(row) > 3 else {}
            if x.get("leader_slots") and x.get("total_block_rewards_after_burn") is not None:
                extra = [x.get(k) or 0 for k in OTHERS]
                out[vote] = (x["leader_slots"], min(x.get("blocks_produced") or 0, x["leader_slots"]), x["total_block_rewards_after_burn"], x.get("mev_earned") or 0, sum(extra), extra[0] > 0)
        if out:
            yield int(epoch), out


def network(rows):
    """One epoch: (slots, blocks, fees, tips, others) of everybody."""
    return [sum(r[i] for r in rows.values()) for i in range(5)]


def cells(epochs, place_of, software_of):
    """{(vote, place, software): [slots, blocks, fees, tips, others, all]}, the money in slots of the average leader of the same
    epoch. epochs: [(epoch, rows of figures())]; place_of(vote, epoch) -> anything or None, software_of(vote, epoch) -> name or None"""
    out = defaultdict(lambda: [0.0] * 6)
    for epoch, rows in epochs:
        slots, _, *money = network(rows)
        money.append(sum(money))
        for vote, (own, blocks, *got, gravity) in rows.items():
            place, software = place_of(vote, epoch), software_of(vote, epoch)
            if place is None or software is None:
                continue
            c = out[vote, place, software + (" with Gravity" if gravity else "")]
            c[0] += own
            c[1] += blocks
            for i, sol in enumerate([*got, sum(got)]):
                c[2 + i] += sol / (money[i] / slots) if money[i] else 0
    return out


def surely(df):
    """How many standard errors make 95% when the sample is small (Student); exact to 0.04 from 4 degrees of freedom on."""
    return 1.96 + 2.4 / df + 2.8 / df ** 2


def against(inside, outside, i):
    """(percent, low, high) for the money in column i. inside, outside: {alike: {vote: cell}}, alike = what both sides must have in common"""
    got, owed, expected, spread = defaultdict(float), defaultdict(float), 0.0, 0.0
    for alike, members in inside.items():
        others = outside.get(alike, {})
        n = sum(c[0] for c in others.values())
        if len(others) < ELSEWHERE or not n:
            continue
        per_slot, slots = sum(c[i] for c in others.values()) / n, sum(c[0] for c in members.values())
        expected += slots * per_slot
        spread += (slots / n) ** 2 * sum((c[i] - per_slot * c[0]) ** 2 for c in others.values()) * len(others) / (len(others) - 1)
        for vote, c in members.items():
            got[vote] += c[i]
            owed[vote] += c[0] * per_slot
    weight = sum(x * x for x in owed.values())
    if not expected or len(got) < 2 or not weight or expected ** 2 / weight < EFFECTIVE:
        return None
    ratio, n = sum(got.values()) / expected, len(got)
    own = sum((got[v] - ratio * owed[v]) ** 2 for v in got) * n / (n - 1)
    error = surely(expected ** 2 / weight - 1) * math.sqrt(own + ratio ** 2 * spread) / expected
    return [round(100 * (x - 1), 1) for x in (ratio, ratio - error, ratio + error)]


def table(cells, key, alike, total):
    """One line for every value of key(place, software), the most slots first; alike(place, software): what is compared with what"""
    groups = defaultdict(lambda: defaultdict(dict))
    for (vote, place, software), c in cells.items():
        same = groups[key(place, software)][alike(place, software)]
        same[vote] = [a + b for a, b in zip(same[vote], c)] if vote in same else c
    out = []
    for name, inside in groups.items():
        slots, blocks = (sum(c[i] for m in inside.values() for c in m.values()) for i in (0, 1))
        votes = {v for m in inside.values() for v in m}
        if name is None or len(votes) < VALIDATORS or slots < SLOTS:
            continue
        outside = defaultdict(dict)
        for other, parts in groups.items():
            if other != name:
                for a in inside:
                    for vote, c in parts.get(a, {}).items():
                        outside[a][vote] = [x + y for x, y in zip(outside[a][vote], c)] if vote in outside[a] else c
        line = {"validators": len(votes), "slots": round(slots), "slots_pct": round(100 * slots / total, 2), "skipped_pct": round(100 * (1 - blocks / slots), 3)}
        for i, kind in enumerate(KINDS):
            found = against(inside, outside, 2 + i)
            line[kind] = dict(zip(("pct", "low", "high"), found)) if found else None
        if line["all"]:
            out.append((name, line))
    return sorted(out, key=lambda x: -x[1]["slots"])


def build(kept, place_of, software_of, dates, continent):
    """The document, or None without figures. kept: figures(); place_of(vote, epoch) -> (provider, country code, city) or None;
    software_of(vote, epoch) -> name or None; dates: {epoch: date}; continent: country code -> continent code"""
    lines, last = defaultdict(list), deque(maxlen=WINDOW)
    for epoch, rows in kept:
        last.append((epoch, rows))
        slots, blocks, fees, tips, others = network(rows)
        for name, value in (("epochs", epoch), ("dates", dates.get(epoch)), ("slots", slots), ("skipped_pct", round(100 * (1 - blocks / slots), 3)),
                            *((k, round(sol / slots, 6)) for k, sol in (("fees_sol", fees), ("tips_sol", tips), ("others_sol", others)))):
            lines[name].append(value)
    if not last:
        return None
    found, total = cells(last, place_of, software_of), sum(sum(r[0] for r in rows.values()) for _, rows in last)
    by_software, land = lambda p, s: s, lambda p, s: continent(p[1])
    named = lambda rows, *keys: [{**dict(zip(keys, name if isinstance(name, tuple) else (name,))), **line} for name, line in rows]
    return {
        "meta": {"cluster": "mainnet-beta", "format": 1, "from_epoch": last[0][0], "to_epoch": last[-1][0], "from": dates.get(last[0][0]), "epochs": len(last), "source": "Trillium"},
        "lines": dict(lines),
        "continents": named(table(found, land, by_software, total), "continent"),
        "countries": named(table(found, lambda p, s: p[1], by_software, total), "country_code"),
        "cities": named(table(found, lambda p, s: (p[2], p[1]), by_software, total), "city", "country_code"),
        "software": named(table(found, by_software, land, total), "software"),
    }
