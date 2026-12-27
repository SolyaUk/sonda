"""
host_feeds.py - what happens at a hosting provider, as a feed for each of them (v1.0, 2026-12-27)

Used by epochs.py, on mainnet. Result: feeds/host/<slug>.xml, Atom, for feed readers, Slack (/feed subscribe) and Discord,
for every provider that has a validator now. The slug is the one of provider_series.py.

  came, left    validators that came from another provider or are new, and those that went somewhere else or stopped: one entry
                for each of the two in an epoch. A visit to a spare server is neither, the same rule as in moves.json, so an
                epoch is told when the next one has begun
  outage        validators there that went dark together, see outages.json
  hurry         hours in which many left at once, see departures.json
  work          maintenance that the provider has announced for a place with validators, see provider_notices.py

An entry never changes its id, and a feed is uploaded only when something in it is new.
"""

from collections import defaultdict
from datetime import datetime, timezone

import events_feed
import provider_series
from timeline import span_of_time

IN_FEED = 40
NAMES = 12                      # so many validators are named in one entry, the largest first
ABOUT = "Validators that come and go, outages that they share, and announced work. By SONDA."


def few(n, one="validator"):
    return f"{n} {one}{'s' * (n != 1)}"


def share(pct):
    return f"{pct:.2f}% of the stake of Solana" if pct >= 0.005 else "less than 0.01% of the stake of Solana"


def called(vote, names):
    return (names.get(vote) or (None,))[0] or f"{vote[:4]}...{vote[-4:]}"


def listed(rows):
    """rows: [(stake, text)] -> one line for each, the largest first"""
    texts = [text for _, text in sorted(rows, key=lambda r: (-r[0], r[1]))]
    return "\n".join(texts[:NAMES] + ([f"and {len(texts) - NAMES} more"] if len(texts) > NAMES else []))


def came_and_left(cluster, names, known=()):
    """{provider: [entry]}. cluster: Cluster of epochs.py, known: votes that have voted before our own snapshots began."""
    size, dates = len(cluster.epochs), [d[:10] for d in cluster.dates]
    came, left = defaultdict(list), defaultdict(list)
    for vote, runs in cluster.runs.items():
        stands = provider_series.visits(runs)
        for n, (provider, a, b) in enumerate(stands):
            before, after = stands[n - 1][0] if n else None, stands[n + 1][0] if n + 1 < len(stands) else None
            stake = lambda k: cluster.rows[k][vote].stake if vote in cluster.rows[k] else 0
            if 0 < a < size - 1:                         # who came with the last epoch may be on a visit only
                city = (cluster.homes[a].get(vote) or (None, None, None))[2]
                was = f" from {before}" if before else ", back after a pause" if vote in known else ", new"
                came[provider, a].append((stake(a), f"{called(vote, names)}{was}{f', in {city}' if city else ''}"))
            if b + 1 < size - 1:
                left[provider, b + 1].append((stake(b), f"{called(vote, names)} to {after}" if after else f"{called(vote, names)} is not there any more"))
    out = defaultdict(list)
    for kind, table, words in (("came", came, "came to"), ("left", left, "left")):
        for (provider, k), rows in table.items():
            out[provider].append({"kind": kind, "key": str(cluster.epochs[k]), "at": f"{dates[k + 1]}T00:00:00+00:00",
                                  "title": f"{few(len(rows))} {words} {provider}, {share(sum(s for s, _ in rows))}",
                                  "text": f"{listed(rows)}\nEpoch {cluster.epochs[k]}, {dates[k]}."})
    return out


def moment(t):
    return datetime.fromtimestamp(t, timezone.utc)


def in_time(t):
    return f"{moment(t).day} {moment(t):%B %Y, %H:%M} UTC"


def of_outages(events):
    """{provider: [entry]} of outages.json"""
    out = defaultdict(list)
    for e in events:
        cities = [f"{c['validators']} of {c['of']} in {c['city']}" for c in e["cities"] if c.get("city")]
        one = len(cities) == 1
        said = e.get("announced")
        out[e["provider"]].append({
            "kind": "outage", "key": str(e["start"]), "at": moment(e["start"] + 60 * e["minutes"]).isoformat(timespec="seconds"),
            "title": f"{cities[0].replace(' in ', ' validators in ') if one else few(e['validators'])} went dark together for {few(e['minutes'], 'minute')}",
            "text": f"{in_time(e['start'])}, {share(e['stake_pct'])}." + (f" {', '.join(cities)}." if len(cities) > 1 else "")
                    + (f"\n{e['provider']} wrote about it: {said['title']}, {said['url']}" if said else "")})
    return out


def of_departures(events):
    """{provider: [entry]} of departures.json"""
    out = defaultdict(list)
    for e in events:
        hours = max(1, round((e["end"] - e["start"]) / 3600))
        to = ", ".join(f"{x['validators']} to {x['provider']}" for x in e.get("to") or ())
        out[e["provider"]].append({
            "kind": "hurry", "key": str(e["start"]), "at": moment(e["end"]).isoformat(timespec="seconds"),
            "title": f"{few(e['left']['validators'])} of {few(e['left']['operators'], 'operator')} left within {few(hours, 'hour')}, {share(e['left']['stake_pct'])}",
            "text": f"It began on {in_time(e['start'])}." + (f" {to}." if to else "") + (f" A day later {e['away_a_day_later']['validators']} were away still." if e.get("away_a_day_later") else "")})
    return out


def of_work(notices):
    """{provider: [entry]} of notices.json: work on a whole place where validators of mainnet stand"""
    out = defaultdict(list)
    for n in notices:
        here = (n.get("validators") or {}).get("mainnet-beta")
        if n["kind"] == "maintenance" and n["part"] == "site" and here and n.get("from"):
            cities = " and ".join(c["city"] for c in n["cities"][:3]) if len(n["cities"]) <= 3 else few(len(n["cities"]), "city").replace("citys", "cities")
            out[n["provider"]].append({
                "kind": "work", "key": str(n["id"]), "at": datetime.fromisoformat(n.get("first_seen") or n["from"]).isoformat(timespec="seconds"),
                "title": f"Work announced in {cities}, {span_of_time(n['from'], n.get('to'))}",
                "text": f"{n['title']}. {few(here)} of mainnet {'stands' if here == 1 else 'stand'} there." + (f" Announced by {n['by']}." if n.get("by") else "") + f"\n{n['url']}"})
    return out


def feeds(cluster, names, outages=(), departures=(), notices=(), known=()):
    """{slug: Atom}, for every provider with a validator now"""
    parts = [came_and_left(cluster, names, known), of_outages(outages), of_departures(departures), of_work(notices)]
    here, out = {home[0] for home in cluster.homes[-1].values()}, {}
    for provider in sorted(here):
        key = provider_series.slug(provider)
        if not key or key in out:                        # the larger one has the file of epochs as well, but two such names are not there today
            continue
        page = f"{events_feed.SITE}/datacenter/?provider={key}"
        entries = sorted((e for part in parts for e in part.get(provider, ())), key=lambda e: (e["at"], e["kind"], e["key"]), reverse=True)[:IN_FEED]
        out[key] = events_feed.as_atom([{"id": f"tag:sonda.network,2026:host/{key}/{e['kind']}/{e['key']}", "url": page, "title": e["title"], "content_text": e["text"],
                                         "date_published": e["at"], "tags": [e["kind"]]} for e in entries], "2026-12-27T00:00:00+00:00",
                                       title=f"{provider}: Solana validators there", key=f"feeds/host/{key}.xml", page=page, about=ABOUT)
    return out
