"""
weeks.py - what has changed on mainnet in a week (v1.0, 2026-12-25)

Used by epochs.py at the beginning of every epoch. Results:
  epochs/mainnet-beta/week.json              the last seven days, up to the start of the running epoch
  epochs/mainnet-beta/weeks/<year>-W<nn>.json   every finished week, Monday to Monday, since our first snapshot
  epochs/mainnet-beta/weeks/index.json       the list of them with their main numbers

A week goes from one start of an epoch to another, so it can be up to a day longer or shorter than seven days: "from" and
"to" are the days on which these two epochs began. Everything is the difference between the two, or happened in between:

  numbers      [then, now] of the network. there: validators with stake by the rule of came and left, so there + came - left
               gives the number of now to the last one. "validators" are those that voted at that very moment, also without stake
  came, left   validators that vote now and did not a week ago, and those that voted then and do not any more. Whoever is off
               at the start of one epoch only has not left. returns: it had voted earlier already, before a pause
  moved        to another provider or city, for good: a visit to a spare server does not count, and a move is counted when
               the validator has been in the new place for two epochs
  commission, mev_commission   changes in percent; of validators that are still there today
  outages      validators of one provider that went dark together, see outages.json
  shares       who has won or lost the most stake: providers, countries, cities, clients
  opened       new rules of the protocol
"""

import json
import logging
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta, timezone

logger = logging.getLogger("epochs")

FORMAT = 1
SHOWN = 8                        # so many of every kind that have won, and as many that have lost
WORTH = 0.05                     # points of all stake; less than that is no news
NUMBERS = ("validators", "stake_sol", "shared_fate", "spreading_stake_pct", "nakamoto_validator", "nakamoto_provider", "nakamoto_country", "nakamoto_city",
           "dz_stake_pct", "bam_stake_pct", "centre", "half_km")


class Weeks:

    def __init__(self, cluster, trends, moves, record, outages, opened=(), names=None):
        """cluster: Cluster of epochs.py, the rest: the documents that it has just made; opened: releases.json, opened;
        names: {vote account: (name, version of its logo)}"""
        self.cluster, self.trends, self.moves, self.record, self.outages, self.opened, self.names = cluster, trends, moves, record, outages, opened, names or {}
        self.starts = [datetime.fromisoformat(t) for t in cluster.dates]

    def person(self, vote, k, **more):
        """A validator as it was in epoch number k of the list"""
        row, name = self.cluster.rows[k][vote], self.names.get(vote) or (None, None)
        sol = ((self.cluster.snaps[k].get("stake") or {}).get("total_active_lamports") or 0) / 1e9
        return {"vote": vote, "identity": row.identity, "name": name[0], "logo_v": name[1], "stake_sol": round(row.stake * sol / 100), "stake_pct": round(row.stake, 3), **more}

    def place(self, vote, k):
        home = self.cluster.homes[k].get(vote)
        return dict(zip(("provider", "country_code", "city"), home)) if home else None

    def between(self, a, b):
        """The week from epoch number a to epoch number b of the list"""
        c, epochs = self.cluster, self.cluster.epochs
        voting = lambda *ks: {v for k in ks if k >= 0 for v, r in c.rows[k].items() if r.stake and not r.delinquent}
        there = lambda k: voting(k - 1, k)                        # the same rule at both ends, so every departure is in one week and only one
        came, left = there(b) - there(a), there(a) - there(b)
        seen = lambda vote, k: k if vote in voting(k) else k - 1
        largest = lambda rows: sorted(rows, key=lambda r: (-r["stake_pct"], r["vote"]))
        inside = lambda epoch: epochs[a] < epoch <= epochs[b]
        day = lambda epoch: self.trends["dates"][epochs.index(epoch)]
        spot = self.moves["places"].__getitem__
        where = lambda k: {x: spot(k)[x] for x in ("provider", "country_code", "city")}
        first = lambda vote: next(k for k in range(a, b + 1) if vote in voting(k))
        before = voting(*range(a - 1)) if a > 1 else set()
        moved = [self.person(m["vote"], epochs.index(m["epoch"]), epoch=m["epoch"], date=day(m["epoch"]), **{"from": where(m["from"]), "to": where(m["to"])}, returns=m["returns"])
                 for m in self.moves["moves"] if inside(m["epoch"])]

        def changed(kind):
            rows = []
            for vote, r in self.record["validators"].items():
                for epoch, was, new in r.get(kind) or ():
                    if inside(epoch) and epoch in epochs and vote in c.rows[epochs.index(epoch)]:
                        rows.append(self.person(vote, epochs.index(epoch), epoch=epoch, date=day(epoch), **{"from": was, "to": new}))
            return largest(rows)

        shares = {}
        for kind in ("provider", "country", "city", "client"):
            rows = [{"name": name, "stake_pct": [d["stake_pct"][a], d["stake_pct"][b]], "change": round(d["stake_pct"][b] - d["stake_pct"][a], 2), "validators": [d["validators"][a], d["validators"][b]]}
                    for name, d in self.trends["by"][kind].items() if None not in (d["stake_pct"][a], d["stake_pct"][b])]
            rows = sorted((r for r in rows if abs(r["change"]) >= WORTH), key=lambda r: (-r["change"], r["name"]))
            shares[kind] = {"up": [r for r in rows if r["change"] > 0][:SHOWN], "down": [r for r in reversed(rows) if r["change"] < 0][:SHOWN]}
        begin, end = self.starts[a].timestamp(), self.starts[b].timestamp()
        lines = self.trends["lines"]
        return {
            "meta": {"cluster": c.cluster, "format": FORMAT, "from_epoch": epochs[a], "to_epoch": epochs[b], "from": self.trends["dates"][a], "to": self.trends["dates"][b],
                     "days": round((end - begin) / 86400, 1)},
            "numbers": {**{k: [lines[k][a], lines[k][b]] for k in NUMBERS if k in lines}, "there": [len(there(k)) for k in (a, b)]},
            "came": largest(self.person(v, seen(v, b), epoch=epochs[first(v)], date=day(epochs[first(v)]), place=self.place(v, seen(v, b)), returns=v in before) for v in came),
            "left": largest(self.person(v, seen(v, a), place=self.place(v, seen(v, a))) for v in left),
            "moved": largest(moved), "commission": changed("commission"), "mev_commission": changed("mev_commission"),
            "outages": [{k: e.get(k) for k in ("start", "minutes", "provider", "validators", "of", "stake_pct", "cities", "announced")} for e in self.outages["events"] if begin <= e["start"] < end],
            "shares": shares, "opened": [{k: g.get(k) for k in ("id", "simds", "title", "epoch", "date", "ready_pct")} for g in self.opened if inside(g["epoch"])],
        }

    def rolling(self):
        """The last seven days, None when we have not watched for so long"""
        b = len(self.starts) - 1
        a = bisect_right(self.starts, self.starts[b] - timedelta(days=7)) - 1
        return self.between(a, b) if a >= 0 else None

    def finished(self):
        """{"2026-W51": document}: all weeks from Monday to Monday that lie between our first and our last epoch"""
        out, monday = {}, self.starts[0].astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        monday += timedelta(days=(7 - monday.weekday()) % 7)
        while monday + timedelta(days=7) <= self.starts[-1]:
            a, b = (bisect_left(self.starts, monday + timedelta(days=d)) for d in (0, 7))
            if b < len(self.starts) and a < b:
                year, week, _ = monday.isocalendar()
                out[f"{year}-W{week:02d}"] = self.between(a, b)
            monday += timedelta(days=7)
        return out


def index(weeks):
    """The list of finished weeks, the newest first"""
    rows = [{"week": name, "from": w["meta"]["from"], "to": w["meta"]["to"], "validators": w["numbers"]["validators"][1],
             **{k: len(w[k]) for k in ("came", "left", "moved", "commission", "mev_commission", "outages", "opened")}} for name, w in weeks.items()]
    return {"format": FORMAT, "weeks": rows[::-1]}


def names(path):
    """{vote account: (name, version of its logo)} from cards.json of the last cycle"""
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
        at = doc["fields"].index
        return {r[at("vote")]: (r[at("name")], r[at("logo_v")]) for r in doc["rows"]}
    except (OSError, ValueError, KeyError) as e:
        logger.warning(f"no names for the week: {type(e).__name__}")
        return {}
