"""
wiz_days.py - the Wiz Score over 30 days, by which the stake pool of SOL Strategies chooses (v1.1, 2026-12-31)

The pool goes by the average of 30 days (support.solstrategies.io/stke-stake-pool/delegation-strategy), and the list of Stakewiz has the score of
this moment. On 29 December 2026 the pool had 75 validators: 73 of them were among the 75 best by the average, and 68 among the 75 best of the
moment.

pools_fetch.py reads the list every half an hour, and each time is one reading of the day: read(). The 30 days before we saw a validator here for
the first time are asked for once, a quarter of a megabyte each, AT_ONCE after a run and the best first: fill(). Days count alike, however many
readings they have.

Kept in <data_dir>/wiz_days.json: {"days": {day: {vote: [sum, readings]}}, "asked": [vote, ...]}

Stakewiz forgets a day after a month, we do not: when a day leaves the window, the average of everybody goes to <data_dir>/wiz/<month>.json.gz,
{day: {vote: score}}. Do not delete these files, nobody else has them.
"""

import gzip
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

logger = logging.getLogger("pools_fetch")

URL = "https://api.stakewiz.com/validator_wiz_scores/{}"
AGENT = "SONDA (https://sonda.network)"
DAYS = 30
AT_ONCE, PAUSE_S = 80, 0.5


def ask(vote):
    """[(day, score), ...] of the last 30 days, a reading every five minutes, from 0 to 1"""
    r = requests.get(URL.format(vote), timeout=60, headers={"User-Agent": AGENT})
    r.raise_for_status()
    return [(when(x["created_at"]), float(x["wiz_score"])) for x in r.json() if x.get("wiz_score") is not None]


def when(text):
    """'2026-12-29 18:40:24.682441+01' -> '2026-12-29', the day in UTC"""
    moment, zone = text[:19], text[19:].lstrip(".0123456789")
    return (datetime.fromisoformat(moment) - timedelta(hours=int(zone[:3] or 0))).date().isoformat()


class Days:

    def __init__(self, data_dir):
        self.path = Path(data_dir) / "wiz_days.json"
        try:
            doc = json.loads(self.path.read_text())
        except (OSError, ValueError):
            doc = {}
        self.days, self.asked = doc.get("days") or {}, set(doc.get("asked") or ())

    def keep(self, today):
        first = (datetime.fromisoformat(today) - timedelta(days=DAYS - 1)).date().isoformat()
        for day in sorted(day for day in self.days if day < first):
            self.put_away(day, self.days.pop(day))
        self.days = dict(sorted(self.days.items()))
        part = self.path.with_suffix(".part")
        part.write_text(json.dumps({"days": self.days, "asked": sorted(self.asked)}, separators=(",", ":")))
        os.replace(part, self.path)

    def put_away(self, day, rows):
        """The averages of a day that is over go to the file of its month. What the pool needs does not wait for it."""
        path = self.path.with_name("wiz") / f"{day[:7]}.json.gz"
        try:
            path.parent.mkdir(exist_ok=True)
            month = json.loads(gzip.decompress(path.read_bytes())) if path.exists() else {}
            month[day] = {vote: round(total / n, 2) for vote, (total, n) in sorted(rows.items())}
            part = path.with_suffix(".part")
            part.write_bytes(gzip.compress(json.dumps(month, separators=(",", ":")).encode(), mtime=0))
            os.replace(part, path)
        except (OSError, EOFError, ValueError) as e:
            logger.warning(f"scores of {day} are not kept: {type(e).__name__}")

    def fill(self, votes, today=None):
        """The past of some of those that we have not asked about yet. votes: the best first. How many are still left"""
        today, left = today or datetime.now(timezone.utc).date().isoformat(), [v for v in votes if v not in self.asked]
        for i, vote in enumerate(left[:AT_ONCE]):
            if i:
                time.sleep(PAUSE_S)
            try:
                past = ask(vote)
            except (requests.RequestException, ValueError, KeyError, TypeError) as e:
                logger.info(f"scores of 30 days: {type(e).__name__}, the rest next time")
                break
            for day in {d for d, _ in past} - {today}:                      # of today we have readings of our own
                values = [score for d, score in past if d == day]
                self.days.setdefault(day, {})[vote] = [round(sum(values) * 100, 3), len(values)]
            self.asked.add(vote)
        if left:
            self.keep(today)
        return sum(v not in self.asked for v in left)

    def read(self, scores, today=None):
        """One reading of everybody. scores: {vote: score of this moment, 0 to 100}. {vote: (average, number of days in it)}; somebody whose past we
        have not asked for yet is not in it."""
        today = today or datetime.now(timezone.utc).date().isoformat()
        for vote, score in scores.items():
            if score is not None:
                total, n = self.days.setdefault(today, {}).get(vote, (0, 0))
                self.days[today][vote] = [round(total + score, 3), n + 1]
        self.keep(today)
        out = {}
        for vote in scores:
            mine = [rows[vote][0] / rows[vote][1] for rows in self.days.values() if vote in rows]
            if vote in self.asked and mine:
                out[vote] = (round(sum(mine) / len(mine), 2), len(mine))
        return out


def places(averages):
    """{vote: rank by the average}"""
    return {vote: i for i, vote in enumerate(sorted(averages, key=lambda v: (-averages[v][0], v)), 1)}
