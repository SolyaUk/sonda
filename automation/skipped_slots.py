"""
skipped_slots.py - when mainnet is alive and yet skips its blocks (v1.0, 2026-12-26)

Every slot has a leader who should make a block. In an epoch of December 2026 more than 600 of 626 leaders make every one of
theirs, and one or two slots in a thousand stay empty. On 14 December a project wrote an AI model of 21 GB on the chain (says
the weekly summary of Chainflow), and from 06:26 to 07:47 UTC every sixth block was missing. Nothing had stopped, and whoever
saw his transactions fail had nowhere to read why.

The share of skipped slots that everybody publishes counts from the beginning of the epoch, so an hour of trouble drowns in
the day around it: that morning it said 3.8%. What the last ten minutes were like is the difference between two looks at it.

Tried on every minute from 25 May to 24 December 2026:

  - at 10% and more for seven minutes without a break: once, on 14 December. network_events.py tells the public channel then;
  - at 5% and more: seventeen stretches. The worst was on 12 August, when validators with 28.9% of the stake were dark together:
    every fourth block was missing for half an hour. SONDA itself was off the network in these 32 minutes, so only their average is
    known, from the last look before and the first one after ("blind_min"), and nobody could have been told. Nine of them are the beginning of an epoch in the two weeks after Alpenglow was switched
    on: Agave and its forks skipped most of the blocks of their first turn, a bug that was repaired in 4.4. The last was on
    1 November.

epochs.py writes them into halts.json once an epoch: "skipped".
"""

from datetime import datetime

WINDOW_S = 600
BEGINS, LASTS_S = 10, 420         # per cent of the slots of ten minutes, for seven minutes more: worth a message
STILL_S = 150                     # and it still goes on
ENDS, CALM_S = 3, 900             # so few, for a quarter of an hour: over
LISTED = 5                        # a stretch above ENDS that has reached this is in the list
SAME_S = 1800                     # shorter pauses do not end a stretch
BLIND_S = 7200                    # nobody looked for up to this long: the average of that time is known all the same
FIRST_LOOK_S = 1200               # nobody looked for so long when an epoch began: its first minutes are not known, so none of it is


def between(then, now):
    """Per cent of the slots between two looks that were skipped."""
    (_, _, before, was), (_, _, done, rate) = then, now
    return min(100.0, max(0.0, (done * rate - before * was) / (done - before))) if done > before else None


def recent(looks, ts, epoch, done, rate):
    """Add a look to looks, [[time, epoch, how much of the epoch is over, per cent of its slots skipped so far], ...], and say how
    many per cent of the last ten minutes were skipped. None: an epoch has just begun, or nobody looked ten minutes ago."""
    if looks and looks[-1][1] != epoch:
        looks.clear()
    looks.append([ts, epoch, done, rate])
    while ts - looks[0][0] > WINDOW_S:
        looks.pop(0)
    return between(looks[0], looks[-1]) if ts - looks[0][0] >= 0.8 * WINDOW_S else None


def goes_on(looks):
    """Two minutes without any block are 20% of ten minutes as well: what were the last three minutes like?"""
    then = next((x for x in reversed(looks) if looks[-1][0] - x[0] >= STILL_S), looks[0])
    return (between(then, looks[-1]) or 0) >= BEGINS / 2


def ends(first, last, most):
    """When it really began and was over, from the first and the last look above ENDS and the highest share: ten minutes that are
    bad for a tenth of the time are bad by a tenth, so the share rises and falls ten minutes behind what happens."""
    slope = WINDOW_S * ENDS / max(most, ENDS)
    return first - slope, max(first - slope, last - WINDOW_S + slope)


def stretches(rows):
    """[{"start", "minutes", "max_pct", "offline_pct", "epoch", "epoch_minute", "blind_min"}], the newest first; epoch_minute: how long
    after the beginning of the epoch, blind_min: for so long nobody looked, and max_pct is at least the average of that time. rows: [(time, epoch, per cent skipped since the epoch began, per cent of stake offline)] in the order of time."""
    found, looks, begun, last = [], [], {}, None
    for ts, epoch, rate, offline in rows:
        if epoch not in begun:                          # the first look at an epoch is where it began, when somebody was looking
            begun[epoch] = ts if last and ts - last < FIRST_LOOK_S else None
        last = ts
        if begun[epoch] is None:
            continue
        if looks and looks[-1][1] == epoch and WINDOW_S < ts - looks[-1][0] <= BLIND_S:
            since, share = looks[-1][0], between(looks[-1], (ts, epoch, ts - begun[epoch], rate))
            if share >= LISTED:
                found.append({"first": since, "last": ts, "at_once": False, "most": share, "offline": offline or 0, "epoch": epoch, "blind": ts - since})
        share = recent(looks, ts, epoch, ts - begun[epoch], rate)
        if share is None or share < ENDS:
            continue
        if not found or ts - found[-1]["last"] > SAME_S:
            found.append({"first": ts, "at_once": looks[0][2] == 0, "most": 0, "offline": 0, "epoch": epoch})
        found[-1].update(last=ts, most=max(found[-1]["most"], share), offline=max(found[-1]["offline"], offline or 0))
    out = []
    for s in found:
        a, b = ends(s["first"], s["last"], s["most"])
        a = begun[s["epoch"]] if s["at_once"] else s["first"] if s.get("blind") else a
        b = max(b, s["first"] + s.get("blind", 0))
        if s["most"] >= LISTED:
            out.append({"start": round(a), "minutes": max(1, round((b - a) / 60)), "max_pct": round(s["most"], 1), "offline_pct": round(s["offline"], 1),
                        "epoch": s["epoch"], "epoch_minute": round((a - begun[s["epoch"]]) / 60),
                        "blind_min": round(s.get("blind", 0) / 60) or None})
    return out[::-1]


def explained(found, known):
    """What others have written about a stretch goes into it. known: [{"from", "to", "why", "url"[, "epoch_minute"]}], by hand in halts_past.json."""
    at = lambda text: datetime.fromisoformat(text + "+00:00").timestamp()
    for s in found:
        k = next((k for k in known if at(k["from"]) <= s["start"] <= at(k["to"]) and s["epoch_minute"] <= k.get("epoch_minute", s["epoch_minute"])), None)
        s.update(why=k["why"], url=k["url"]) if k else s.update(why=None, url=None)
    return found


def of_database(conn, cluster):
    rows = conn.execute("select ts, epoch, skip_rate, delinquent_stake_pct from cluster_metrics where cluster = ? and skip_rate is not null "
                        "and epoch is not null order by ts", (cluster,))
    return stretches((datetime.fromisoformat(ts).timestamp(), epoch, rate, offline) for ts, epoch, rate, offline in rows)
