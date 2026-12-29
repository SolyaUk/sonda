"""
timeline.py - what has happened to every validator of mainnet and around it, one line for each event (v1.1, 2026-12-28)

Used by epochs.py at the beginning of every epoch. Results, only what has changed is uploaded:
  epochs/mainnet-beta/timeline/<vote>.json   all events since May 2024, the newest first: [date, epoch, kind, text]
  feeds/<vote>.xml                           the last ones as Atom, so that anybody can follow a validator in a reader,
                                             in Slack or Discord, without an account and without a bot of ours

  kind             from
  first            the first epoch in which it was there, if that was after the record began
  moved            moves.json and past_stays.json; visits to a spare server are left out, and in its first epoch there it "went over". "Went back" when it had been there before: two of
                   three moves since May 2026, because many have two servers and stay on each of them for weeks. Whether it was the only validator in the
                   country then, and, since April 2026, what the move did to its shared risk
  risk             others have changed its shared risk by RISK_STEP points or more, while it stayed where it was, and that has lasted for
                   RISK_LASTS epochs: the stake that shares its provider or its country, since April 2026. Or the last other validator has
                   left its country
  commission, mev_commission   record.json, back to May 2024
  dark             did not vote for DARK_MIN minutes or longer, since 25 May 2026
  outage           the same together with others at the provider; from vote credits since December 2024
  near             others at its provider in its city went dark together, and it did not; the same two sources
  steady           so many days without an interruption of DARK_MIN minutes, by our own record since 25 May 2026
  network          connected to DoubleZero or left it, for two days or longer, since 25 May 2026
  software         another release or client, since April 2026
  program          accepted into the delegation program of the Solana Foundation, or left it, since 25 May 2026
  stake            the Solana Foundation began or stopped to delegate, see source_watch.py
  warning          something that its operator would want to know in time: the money for the admission tickets runs out,
                   a rule opens that the software does not know, a place in the Jito stake pool is about to be lost,
                   the provider has announced work for its city (provider_notices.py), the program of the Foundation is
                   about to refuse it (delegation_program.py), servers do not hear its votes (unheard.py)

Everything but the warnings is made anew every time. The warnings are true only on their day, so epochs.py keeps them
in timeline_notes.json. Each is given once, those of the tickets and of the subsidy again after REPEAT epochs.
"""

from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import bam_registry
import delegation_program
import events_feed
import unheard
import upgrades
from network_events import span

FORMAT = 1
DARK_MIN = 10
REPEAT = 5
CLAIM_LEFT = 5                           # epochs that are left to claim the subsidy for BAM: from then on it is a warning
BEGAN_SOL, NOTHING_SOL = 1000, 100       # with as much the Foundation has begun, with less than the second it has stopped
IN_FEED = 30
UNHEARD_PCT = 0.1                        # of all votes: fewer that are missing between two servers are not worth a line
MOSTLY = 0.6                       # so many of the servers that do not hear it stand at one provider: look at that provider
WORK_DAYS = 14                           # work of a provider is told this long before it at the earliest
IDLE_FROM = 5                            # epochs in a row without stake of the program, half of what it takes to be thrown out
DELAYED = 990                            # SIMD-0249: from here on a new commission counts for the rewards of the epoch after the next
KINDS = ("warning", "outage", "dark", "near", "moved", "risk", "commission", "mev_commission", "stake", "program", "network", "software", "steady", "first")      # of one day in this order
RISK_STEP, RISK_LASTS = 5, 5             # points of all stake, and epochs: less than that is the coming and going of every week
LATER = {"moved": 1, "stake": 1, "commission": 1, "mev_commission": 1, "risk": RISK_LASTS - 1}      # we know of it so many epochs later, so the feed tells it then
NEAR_MIN = 3                             # so many went dark in its city: fewer say nothing about the place
ALONE = RISK_LASTS                       # epochs without another validator in the country
HELD_S = 2 * 86400                       # a connection to DoubleZero counts when it has lasted so long, and so does the time without
AT_ONCE = 100                            # so many that change in the same second: the list was not there, not they
STEADY = (100, 200, 365, 730)            # days
KEPT = 50                                # interruptions that record.json has of a validator: with as many we do not know the older ones
CLIENTS = {"JitoBAM": "Jito with BAM", "HarmonicAgave": "Harmonic on Agave", "HarmonicFiredancer": "Harmonic on Firedancer", "HarmonicFrankendancer": "Harmonic on Frankendancer"}


def day(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def percent(x):
    return f"{x:g}%"


def sol(x):
    return f"{round(x):,} SOL"


def points(x):
    """31%, and 0.4% where 0% would say that nothing is left"""
    return f"{x:.0f}%" if x >= 1 else f"{x:.1f}%"


def named(country):
    """the Netherlands, Norway"""
    return f"the {country}" if country.startswith("United ") or country.endswith(("Netherlands", "Islands", "Republic", "Philippines", "Bahamas", "Maldives", "Seychelles")) else country


# ----- one kind after the other -----

def moved(chain, record_from, only=lambda epoch, country: None, shares=None, over=None):
    """chain: [(first epoch, last epoch, (provider, country code, city)), ...], only(epoch, country code): the name of the country when no other
    validator stood there, shares: {epoch: per cent of all stake that shared its provider or country}, over: the running epoch, when the validator
    is on one of its two servers right now. In the first epoch on the other one nobody knows yet whether it stays"""
    (first, _, (provider, country, city)), out, shares = chain[0], [], shares or {}
    alone = lambda epoch, place: f", the only validator in {name} then" if (name := only(epoch, place)) else ""
    if first > record_from:
        out.append((first, "first", f"Seen for the first time, at {provider} in {city}{alone(first, country)}"))
    for i, ((_, _, old), (epoch, _, new)) in enumerate(zip(chain, chain[1:])):
        back = any(place == new for _, _, place in chain[:i])       # it was there before: many have two servers and stay on each for weeks
        if old[0] == new[0]:
            text = f"{'Went back' if back else 'Moved'} from {old[2]} to {new[2]}, at {new[0]}"
        elif old[1:] == new[1:]:
            text = f"Went back to {new[0]} in {new[2]}, from {old[0]}" if back else f"Changed the host in {new[2]}, from {old[0]} to {new[0]}"
        else:
            text = f"{'Went back' if back else 'Moved'} from {old[0]} in {old[2]} to {new[0]} in {new[2]}"
        if epoch == over and not back:
            text = f"Went over to its other server, at {new[0]} in {new[2]}"
        text += alone(epoch, new[1]) if new[1] != old[1] else ""
        before, after = next((shares[e] for e in range(epoch - 1, epoch - 6, -1) if e in shares), None), shares.get(epoch)
        if before is not None and after is not None and abs(after - before) >= 1:
            text += f". Its shared risk went from {points(before)} to {points(after)}"
        out.append((epoch, "moved", text))
    return out


class Countries:
    """In which country a validator stood alone. stays: {vote: [[first epoch, last epoch, (provider, country code, city)], ...]} of everybody,
    seam: the epoch in which our own snapshots begin: who is not in them has not left for that reason"""

    def __init__(self, stays, names, seam=None):
        self.names, self.seam, self.there = names, seam, defaultdict(list)
        for vote, chain in stays.items():
            for first, last, place in chain:
                self.there[place[1]].append((first, last, vote))

    def others(self, vote, epoch, country):
        return any(a <= epoch <= b and v != vote for a, b, v in self.there[country])

    def alone(self, vote):
        return lambda epoch, country: named(self.names[country]) if country in self.names and not self.others(vote, epoch, country) else None

    def left(self, vote, chain):
        """[(epoch, "risk", text)]: the others have left the country while it stayed, and nobody has come for ALONE epochs"""
        out = []
        for first, last, (_, country, _) in chain:
            ends = sorted({b + 1 for a, b, v in self.there[country] if v != vote and first < b + 1 <= last - ALONE}) if country in self.names else ()
            out += [(e, "risk", f"The last other validator has left {named(self.names[country])}. This one is the only one there") for e in ends
                    if e != self.seam and self.others(vote, e - 1, country) and not any(a < e + ALONE and b >= e and v != vote for a, b, v in self.there[country])]
        return out


def risk(rows, names, largest=lambda *where: None):
    """What others have done to the shared risk of a validator that stayed where it was. rows: [(epoch, per cent of all stake that shares its
    provider or country, at its provider, in its country, place), ...], the oldest first, names: {country code: name}, largest(epoch, later epoch,
    0 for a provider and 1 for a country, which one): the stake of the largest validator that came there in between, below zero when it left.
    A change counts when it has lasted RISK_LASTS epochs: the largest validators change their host for some days and come back."""
    out, ref = [], None
    for k, (epoch, pct, provider, country, place) in enumerate(rows):
        if ref is None or ref[4][:2] != place[:2]:
            ref = rows[k]
            continue
        by, then = pct - ref[1], rows[k:k + RISK_LASTS]
        if abs(by) < RISK_STEP or len(then) < RISK_LASTS or not all(x[4][:2] == place[:2] and (x[1] - ref[1]) * by >= RISK_STEP * abs(by) for x in then):
            continue
        land = abs(country - ref[3]) > abs((pct - country) - (ref[1] - ref[3]))
        who, now, before = (named(names.get(place[1], place[1])), country, ref[3]) if land else (place[0], provider, ref[2])
        one = largest(ref[0], epoch, int(land), place[int(land)])
        whose = f". The largest part of it is one validator with {abs(one):.1f}% of all stake that {'came' if one > 0 else 'left'}" if one and one * (now - before) >= (now - before) ** 2 / 2 else ""
        out.append((epoch, "risk", f"Its shared risk {'rose' if by > 0 else 'fell'} from {points(ref[1])} to {points(pct)} without a move of its own: {who} has {now:.1f}% of all stake, in epoch {ref[0]} it was {before:.1f}%{whose}"))
        ref = rows[k]
    return out


class Largest:
    """The largest validator that came to a provider or to a country between two epochs, or left it. cluster: Cluster of epochs.py"""

    def __init__(self, cluster):
        self.index, self.known, self.cluster = {e: i for i, e in enumerate(cluster.epochs)}, {}, cluster

    def __call__(self, before, after, part, name):
        key = before, after, part, name
        if key not in self.known:
            (rows, homes), (rows2, homes2) = ((self.cluster.rows[i], self.cluster.homes[i]) for i in (self.index[before], self.index[after]))
            there = lambda homes, v: v in homes and homes[v][part] == name
            changes = [(rows2[v].stake if v in rows2 else 0) * there(homes2, v) - (rows[v].stake if v in rows else 0) * there(homes, v)
                       for v in {*homes, *homes2} if there(homes, v) != there(homes2, v)]
            total = sum(changes)
            self.known[key] = max(changes, key=lambda x: x * (1 if total > 0 else -1), default=None)
        return self.known[key]


def network(states):
    """states: [(time, connected to DoubleZero), ...], the oldest first and the last one the time up to which we know it"""
    steady = []
    for (a, on), (b, _) in zip(states, states[1:]):
        if steady and (steady[-1][1] == on or b - a < HELD_S):
            continue
        steady.append((a, on))
    return [(datetime.fromtimestamp(ts, timezone.utc).isoformat(), "network", "Connected to DoubleZero" if on else "Left DoubleZero") for (_, before), (ts, on) in zip(steady, steady[1:]) if on != before]


def together_only(rows):
    """[(identity, time, state)] without the moments in which more than AT_ONCE changed: then the source was not there"""
    many = Counter(ts for _, ts, _ in rows)
    return [r for r in rows if many[r[1]] <= AT_ONCE]


def steady(own, since, now):
    """own: [[start, minutes], ...] of record.json, since: from when on we have watched it, now: up to when"""
    out, begin = [], own[0][0] if len(own) >= KEPT else since
    for start, minutes in [x for x in own if x[1] >= DARK_MIN] + [[now, 0]]:
        out += [(day(begin + n * 86400), "steady", f"{n} days without an interruption of ten minutes or longer") for n in STEADY if begin + n * 86400 <= start]
        begin = start + minutes * 60
    return out


def commission(rows, kind):
    what, since = "the commission on MEV" if kind == "mev_commission" else "the commission", lambda epoch: f", for the rewards of epoch {epoch + 2} and later" if kind == "commission" and epoch >= DELAYED else ""
    return [(epoch, kind, f"{'Raised' if new > old else 'Lowered'} {what} from {percent(old)} to {percent(new)}{since(epoch)}") for epoch, old, new in rows]


def software(seen):
    """seen: [(epoch, client, version)], one for every epoch in which the version is known; client None: never heard of"""
    steady = [x for i, x in enumerate(seen) if not (0 < i < len(seen) - 1 and seen[i - 1][1:] == seen[i + 1][1:] != x[1:])]     # one epoch on the spare server
    out = []
    for (_, client, version), (epoch, client2, version2) in zip(steady, steady[1:]):
        if client and client2 and client != client2:
            out.append((epoch, "software", f"Switched from {CLIENTS.get(client, client)} {version} to {CLIENTS.get(client2, client2)} {version2}"))
        elif version != version2:
            a, b = upgrades.release(version), upgrades.release(version2)
            out.append((epoch, "software", f"{'Went back' if a and b and b < a else 'Updated'} from {version} to {version2}"))
    return out


def program(states):
    """states: [(time, state)] of the program of the Foundation, the oldest first; None means that nobody knew"""
    out, known = [], [(ts, s) for ts, s in states if s]
    for (_, old), (ts, new) in zip(known, known[1:]):
        if (old == "Approved") != (new == "Approved"):
            out.append((ts, "program", "Accepted into the delegation program of the Solana Foundation" if new == "Approved" else "Left the delegation program of the Solana Foundation"))
    return out


def foundation(given):
    """given: [(epoch, SOL of the Foundation), ...], the oldest first. It counts from the second epoch on: one alone may be a slip."""
    out, gives = [], given[0][1] >= BEGAN_SOL
    for (_, before), (epoch, now), (_, after) in zip(given, given[1:], given[2:]):
        if not gives and min(now, after) >= BEGAN_SOL:
            gives = True
            out.append((epoch, "stake", f"The Solana Foundation began to delegate, {sol(now)}"))
        elif gives and max(now, after) < NOTHING_SOL:
            gives = False
            out.append((epoch, "stake", f"The Solana Foundation stopped delegating, it had given {sol(before)}"))
    return out


class Outages:
    """Who went dark together with whom"""

    def __init__(self, now, before):
        """now: outages.json, before: past_outages.json or None"""
        self.together, self.counted = defaultdict(list), defaultdict(list)
        for e in now["events"]:
            whole = e.get("chain") or e                          # counted from the chain when we did not see all of it
            for vote in whole["votes"]:
                self.together[vote].append((e["start"], whole["validators"], e["provider"], e.get("chain")))
        for e in (before or {}).get("events", ()):
            for vote in e["votes"]:
                self.counted[vote].append((e["epoch"], "outage", f"Lost about {span(e['minutes_of_votes'] * 60)} of votes, together with {e['validators'] - 1} others at {e['provider']}"))

    def of(self, vote, own):
        """own: [[start, minutes], ...] of record.json"""
        out, used = list(self.counted[vote]), set()
        for start, many, provider, chain in self.together[vote]:
            mine = next((x for x in own if abs(x[0] - start) <= 900), None)
            used.add(mine and mine[0])
            minutes = chain["minutes"] if chain else mine[1] if mine else None
            others = f"together with {many - 1} others" + ("" if chain else f" at {provider}")
            out.append((day(start), "outage", f"Did not vote for {'about ' * bool(chain)}{span(minutes * 60)}, {others}" if minutes else f"Went dark {others}"))
        return out + [(day(start), "dark", f"Did not vote for {span(minutes * 60)}") for start, minutes in own if minutes >= DARK_MIN and start not in used]

    def around(self, events, before, at, homes):
        """What others at its place went through and it did not: self.near, {vote: [(day or epoch, "near", text)]}. at(time): the epoch,
        homes(epoch): {vote: (provider, country code, city)} of those with stake"""
        self.near = defaultdict(list)
        for e in events:
            if e.get("chain"):                                        # counted from the chain: by network, not by city
                c = e["chain"]
                hit = {n["provider"]: n for n in c["networks"] if n["validators"] >= NEAR_MIN}
                for vote, place in homes(at(c["start"])).items():
                    n = hit.get(place[0])
                    if n and vote not in c["votes"]:
                        self.near[vote].append((c["start"], c["minutes"], f"{n['validators']} of the {n['of']} validators at {place[0]} went dark for about {span(c['minutes'] * 60)}, {c['validators']} in all networks. This one kept voting"))
                continue
            hit = {(e["provider"], c["country_code"], c["city"]): c for c in e.get("cities", ()) if c["validators"] >= NEAR_MIN}
            for vote, place in homes(at(e["start"])).items():
                c = hit.get(place)
                if c and vote not in e["votes"]:
                    self.near[vote].append((e["start"], e["minutes"], f"{c['validators']} of the {c['of']} validators at {place[0]} in {place[2]} went dark for {span(e['minutes'] * 60)}. This one kept voting"))
        for e in (before or {}).get("events", ()):
            hit = {(e["provider"], c["country_code"], c["city"]): c for c in e.get("cities", ()) if c["validators"] >= NEAR_MIN}
            for vote, place in homes(e["epoch"]).items():
                c = hit.get(place)
                if c and vote not in e["votes"]:
                    self.near[vote].append((e["epoch"], None, f"{c['validators']} of the {c['of']} validators at {place[0]} in {place[2]} lost about {span(c['minutes_of_votes'] * 60)} of votes together. This one did not"))

    def stood(self, vote, own):
        """The lines of around() without the times in which it was offline for a reason of its own"""
        return [(day(when) if minutes else when, "near", text) for when, minutes, text in self.near.get(vote, ())
                if not minutes or not any(a <= when + minutes * 60 + 900 and a + n * 60 >= when - 900 for a, n in own)]


# ----- what is true only today -----

def span_of_time(begin, end):
    """28 December, 14:00 to 20:00 UTC; 5 January, 21:30, to 6 January, 05:30 UTC"""
    a, b = (t and datetime.fromisoformat(t) for t in (begin, end))
    day = lambda t: f"{t.day} {t:%B}"
    if b is None or b <= a:
        return f"{day(a)}, {a:%H:%M} UTC"
    return f"{day(a)}, {a:%H:%M} to {b:%H:%M} UTC" if a.date() == b.date() else f"{day(a)}, {a:%H:%M}, to {day(b)}, {b:%H:%M} UTC"


def other_place(x):
    """(provider, country code, city) of the server on which a validator does not run now, None when we are not sure that there is one. x: record.second_server"""
    p = x and x["kind"] != "maybe" and (x["main"] if x["runs_on"] == "second" else x["second"])
    return (p["provider"], p["country_code"], p["city"]) if p and p.get("provider") else None


def of_providers(records, notices, today):
    """{vote: {key: text}}: what the provider of a validator has announced for its city in the next two weeks, and what we know of a trouble that
    its operators have to act on. The same for the place of its other server, which has to be there when it is needed. notices: of notices.json,
    see provider_notices.py"""
    out, places = defaultdict(dict), defaultdict(list)
    for r in records:
        geo = r.get("geolocation") or {}
        if not r.get("vote_account") or r.get("delinquent"):
            continue
        here, other = (geo.get("provider"), geo.get("country_code"), geo.get("metro") or geo.get("city")), other_place(r.get("second_server"))
        if here[0]:
            places[here[0]].append((r["vote_account"], here[1:], "Both of its servers stand there" if other == here else None))
        if other and other != here:
            places[other[0]].append((r["vote_account"], other[1:], "Its other server stands there"))
    until = (datetime.fromisoformat(today) + timedelta(days=WORK_DAYS)).date().isoformat()
    for n in notices:
        there = {(c["country_code"], c["city"]) for c in n["cities"]}
        if n["kind"] == "maintenance" and n["state"] == "ahead" and n["part"] == "site" and there and n["from"][:10] <= until:
            for vote, place, which in places[n["provider"]]:
                if place in there:
                    who = f"{n['by']}, whose network {n['provider']} uses," if n.get("by") else n["provider"]
                    out[vote][f"work {n['id']} {n['from']}"] = f"{who} has announced work in {place[1]} for {span_of_time(n['from'], n['to'])}: {n['title']}" + (f"{'' if n['title'].endswith('.') else '.'} {which}" if which else "")
        elif n["state"] == "now" and n.get("warning"):
            for vote, place, which in places[n["provider"]]:
                key = f"notice {n['id']}"
                if (not there or place in there) and (which != "Its other server stands there" or key not in out[vote]):
                    out[vote][key] = n["warning"] + (". Its other server stands there" if which == "Its other server stands there" else "")
    return out


def home(r):
    g = r.get("geolocation") or {}
    return g.get("provider") or g.get("asn_name")


def of_program(r, metrics):
    """{key: text}: what costs a validator the stake of the Foundation, once for every release and every epoch. metrics: metrics.sfdp"""
    p, out = r.get("sfdp") or {}, {}
    side = lambda client, version: "Firedancer" if upgrades.software(client, version)[0] == "firedancer" else "Agave"
    if p.get("version_from_epoch") is not None:
        first = next((v for v in metrics.get("versions") or () if v["epoch"] == p["version_from_epoch"]), {})
        name, need = side(r.get("client_type"), r.get("version")), p.get("version_needed")
        if not need:
            out["program client"] = "The delegation program of the Solana Foundation takes no release of the software that this validator runs"
        elif "version" in p["fails"]:
            out[f"program {name} {need}"] = f"The delegation program of the Solana Foundation does not take {name} {r['version']}, which this validator runs. It needs {need}"
        else:
            day = f", about {in_words(first['begins'])}" if first.get("begins") else ""
            out[f"program {name} {need}"] = f"From epoch {p['version_from_epoch']}{day}, the delegation program of the Solana Foundation takes no {name} older than {need}, and this validator runs {r['version']}"
    there = metrics.get("stake") or {}
    if p.get("stake") == "leaves":
        judged = (metrics.get("official") or {}).get("epoch") == there["epoch"] - 1                      # until the Foundation says why we go by our own count
        codes = judged and (p.get("official") or {}).get("issues") or [delegation_program.OURS[k] for k in p.get("fails") or ()]
        words = [delegation_program.ISSUES[c] for c in codes if c in delegation_program.ISSUES]
        day = f", {in_words(there['until'])} about {there['until'][11:16]} UTC" if there.get("until") else ""
        out[f"program stake {there['epoch']}"] = (f"The Solana Foundation has taken the stake of its delegation program back. It counts until epoch {there['epoch'] + 1} begins{day}"
                                                  + (f". The reason: {' and '.join(words)}" if words else ""))
    here, rules, missed = p.get("place") or {}, metrics.get("rules") or {}, {*(p.get("fails") or ()), *(p.get("will_fail") or ())}
    from_day = lambda rule: "" if rules[f"{rule}_in_force"] else f"from {in_words(rules[f'{rule}_from'])} {rules[f'{rule}_from'][:4]} on "
    if "votes" in missed:
        out[f"program votes {metrics.get('votes_epoch')}"] = (f"In epoch {metrics.get('votes_epoch')} it had {p['votes_pct']:.1f}% of the votes of the validator in the middle, and "
                                                             f"{from_day('votes')}the delegation program of the Solana Foundation asks for {rules['votes_pct']}%")
    out.update(of_official(p.get("official") or {}, metrics.get("official") or {}, rules, missed, side(r.get("client_type"), r.get("version")), from_day))
    if here.get("over") == "provider":
        out[f"program provider {home(r)}"] = (f"{home(r)} has {here['provider_pct']:.0f}% of all stake by the count of SONDA, and the delegation program of the Solana Foundation asks for a provider with less than {rules['provider_pct']}%"
                                              + (f". In epoch {metrics['official']['epoch']} it gave this validator nothing for that reason" if "provider" in missed else ""))
    elif here.get("over"):
        out[f"program site {home(r)}"] = f"The data centre of {home(r)} in its city has {here['site_pct']:.1f}% of all stake by the count of SONDA. The delegation program of the Solana Foundation accepts up to {rules['site_pct']}%: above that it takes its stake back, beginning with those who came last"
    t, there = p.get("testnet") or {}, metrics.get("testnet") or {}
    if there and t.get("version_from_epoch") is not None:
        name, need = side(t["client"], t["version"]), t.get("version_needed")
        since = f" from epoch {t['version_from_epoch']} of testnet on" if t["version_from_epoch"] > there["epoch"] else ""
        asks = f"needs {need} there{since}" if need else f"takes no release of this software there{since}"
        runs = f"Its node on testnet runs {name} {t['version']}, and the delegation program of the Solana Foundation {asks}. "
        passed, ten = of_testnet((p.get("official") or {}).get("testnet") or {})
        lost = too_seldom(passed, rules, ten)
        out.pop("program testnet epochs", None)                                        # that is what comes of it
        if lost:
            out["program testnet lost"] = f"{runs}It has {lost}"
        else:
            out[f"program testnet {name} {need}"] = (f"{runs}A node has to pass in {there['passes']} of the last {there['of']} epochs of testnet" + (f", and this one has passed in {passed}" if passed is not None else "")
                                                    + (f". With this release that is too few after epoch {ten['too_few_after']} there, and then the program gives no stake on mainnet" if ten.get("too_few_after") else ""))
    return out


def of_testnet(node):
    """(in how many of the last ten epochs a node on testnet has passed or None, of_ten() of delegation_program.py or {}). node: record.sfdp.official.testnet"""
    ten = node.get("of_ten") or {}
    return ten.get("passed", node.get("passed")), ten


def too_seldom(passed, rules, ten):
    """What comes of it when a node on testnet has passed in too few epochs, None when it has not."""
    need, again = rules["testnet_passes"], ten.get("enough_after")
    if passed is None or passed >= need and not again:
        return None
    return (f"passed in {passed} of the last {rules['testnet_of']} epochs there" + ("" if passed < need else f", and in fewer than {need} after epoch {ten['too_few_after']}")
            + f". With fewer than {need} the delegation program of the Solana Foundation gives no stake on mainnet"
            + (f". It has {need} again after epoch {again} of testnet at the earliest, if it passes in every one from {ten['from_epoch']} on" if again else ""))


def of_official(own, everybody, rules, missed, name, from_day):
    """{key: text}: what only the Foundation knows about a validator in its program. own: record.sfdp.official, everybody: metrics.sfdp.official,
    missed: the rules that it misses, in force or announced, name: its software, from_day: rule -> "from .. on " for one that is not in force"""
    out, node, hours = {}, own.get("testnet") or {}, (everybody.get("metrics") or {}).get("hours")
    month, there = (everybody.get("begun") or "")[:7], f"epoch {everybody.get('testnet_epoch')} of testnet"
    gone = lambda x: " at all" if x["metrics_missed"] >= hours else f" for {x['metrics_missed']} of {hours} hours"

    def why(x):
        words = [delegation_program.ISSUES[c] for c in x["issues"] if c in delegation_program.ISSUES]
        return f", because {' and '.join(words)}" if words else ""

    if "metrics" in missed:
        out[f"program metrics {month}"] = (f"In epoch {everybody['epoch']} the Solana Foundation got no metrics from this validator{gone(own)}. Its delegation program accepts {rules['metrics_missed']} hours without them, "
                                           f"and {from_day('metrics')}it takes its stake away from whoever misses more. "
                                           + ("On Firedancer telemetry = true switches them on" if name == "Firedancer" else "On Agave SOLANA_METRICS_CONFIG switches them on"))
    if "testnet_metrics" in missed:
        day = from_day("metrics")
        out[f"program testnet metrics {month}"] = (f"In {there} the Solana Foundation got no metrics from its node there{gone(node)}. {day[:1].upper()}{day[1:]}its delegation program does not count such an epoch, "
                                                   f"and a node has to pass in {rules['testnet_passes']} of the last {rules['testnet_of']}")
    if own.get("state") == "Baseline" and own.get("skipped_pct") is not None and rules.get("skipped_pct") is not None and own["skipped_pct"] > rules["skipped_pct"]:
        out[f"program skipped {month}"] = (f"In epoch {everybody['epoch']} the delegation program of the Solana Foundation gave it nothing for the stake of others, because it had skipped {own['skipped_pct']:.1f}% of its blocks "
                                           f"in five epochs. It accepts up to {rules['skipped_pct']:.1f}%, five points more than all validators together")
    passed, ten = of_testnet(node)
    if passed is not None:
        need, well, lost = rules["testnet_passes"], node["state"] in delegation_program.GOT, too_seldom(passed, rules, ten)
        said = "Its node on testnet has" if well else f"Its node on testnet did not pass in {there}{why(node)}. It has"
        if lost:
            out["program testnet lost"] = f"{said} {lost}"
        elif not well and passed - need < 2:
            out["program testnet epochs"] = (f"{said} passed in {passed} of the last {rules['testnet_of']} epochs there. The delegation program of the Solana Foundation asks for {need}, "
                                             f"so its stake on mainnet can be gone in {('one more epoch', 'two more epochs')[passed - need]}")
    if own.get("without", 0) >= IDLE_FROM and "HIGH_THIRD_PARTY_STAKE" not in own["issues"]:
        out[f"program idle {min(own['without'], rules['idle_epochs']) // IDLE_FROM}"] = (f"It has got no stake from the delegation program of the Solana Foundation for {own['without']} epochs in a row, "
                                                                                        f"the last time{why(own)[1:] or ' in epoch ' + str(everybody['epoch'])}. By its rules a validator is out of the program after {rules['idle_epochs']}")
    return out


def in_words(day):
    """30 December"""
    d = datetime.fromisoformat(day[:10])
    return f"{d.day} {d:%B}"


def networks(pairs, homes):
    """{(provider, provider): how many couples of servers there do not hear each other}. pairs: [(vote account, vote account), ...]"""
    return Counter(tuple(sorted(homes[v] for v in c)) for c in {frozenset(p) for p in pairs} if len(c) == 2 and all(homes.get(v) for v in c))


def deaf(records):
    """The pairs of the epoch that has just ended, from the records of the validators"""
    for r in records:
        ep = (r.get("votes") or {}).get("previous") or {}
        for x in [*((ep.get("unheard") or {}).get("by") or ()), *((ep.get("leaves_out") or {}).get("whose") or ())]:
            yield r["vote_account"], x["vote"]


def of_the_way(r, names, homes, between=None):
    """{key: text}: servers that did not hear each other in the epoch that has just ended, see unheard.py. names: {vote account: name},
    homes: {vote account: provider}, between: of networks()"""
    ep, out = (r.get("votes") or {}).get("previous") or {}, {}

    def whom(rows, n):
        at = {homes.get(x["vote"]) for x in rows}
        same = f", all at {next(iter(at))}" if n > 1 and len(rows) == n and len(at) == 1 and None not in at else ""        # then it is worth to look there
        return (names.get(rows[0]["vote"]) or rows[0]["vote"][:8]) + (f" and {n - 1} other{'s' * (n > 2)}" if n > 1 else "") + same

    def began(rows):
        """Only when it was the same epoch for all of them, and we have seen it come"""
        at = {(x.get("since_epoch"), x.get("since_exact")) for x in rows}
        epoch, exact = at.pop() if len(at) == 1 else (None, None)
        return f" since epoch {epoch}" if exact and epoch < ep["epoch"] else ""

    def where():
        """On which side to look: who has the trouble with many is the common point"""
        mine, rows = lost.get("partners") or 0, {x["vote"]: x for x in [*lost["by"], *(left.get("whose") or ())]}
        me, (there, most_of_them) = homes.get(r["vote_account"]), Counter(homes.get(v) for v in rows).most_common(1)[0]
        there = there if most_of_them >= MOSTLY * len(rows) else None
        n = (between or {}).get(tuple(sorted((me, there)))) if me and there else 0
        if (n or 0) >= unheard.MANY:
            return f"{n} pairs of servers at {me} have this, so ask the provider first" if me == there else f"{n} pairs of servers at {me} and {there} have this, so the reason is most likely on the way between the two networks"
        most = [x.get("partners") or 0 for x in rows.values()]
        if mine >= unheard.MANY and mine > max(most):
            return f"It has this with {mine} servers, so look on its own side first: a firewall, its provider, or an address that the others do not know yet"
        if mine < unheard.MANY <= min(most):
            more = f"The other one has this with {most[0] - 1} more servers" if len(rows) == 1 else "The others have this with more servers"
            return f"{more}, so the reason is most likely over there"
        return "The reason can be a firewall, the route between them or an old identity"

    worth = lambda sol: f", about {sol:.1f} SOL" if (sol or 0) >= 0.1 else ""
    lost, left = ep.get("unheard") or {}, ep.get("leaves_out") or {}
    if (lost.get("lost_pct") or 0) >= UNHEARD_PCT:
        out[f"unheard {lost['by'][0]['vote']}"] = (f"In epoch {ep['epoch']} its votes were missing in the blocks of {whom(lost['by'], lost['leaders'])}: {lost['lost_pct']:.1f}% of all its votes{worth(lost.get('cost_sol'))}. "
                                                   f"These servers do not hear each other{began(lost['by'])}. {where()}")
    if left.get("validators") and (left.get("pct") or 0) >= UNHEARD_PCT:
        out[f"leaves out {left['whose'][0]['vote']}"] = (f"In epoch {ep['epoch']} the votes of {whom(left['whose'], left['validators'])} were missing in its own blocks: {left['pct']:.1f}% of all votes by stake. "
                                                         f"A leader is paid for every vote in its blocks{', so that costs' + worth(left.get('cost_sol'))[1:] if worth(left.get('cost_sol')) else ''}")
    return out


def of_before(former, total):
    """What an operator who has changed the identity has to know about money that waits for one of before. former: {identity: amount}, total: of all"""
    if not former:
        return ""
    whole, keys = "It" if sum(former.values()) > 0.99 * total else "A part of it", " and ".join(f"{i[:8]}..." for i in former)
    return f". {whole} waits for the " + (f"identities that the validator had before, {keys}, so their keys are needed" if len(former) > 1 else f"identity that the validator had before, {keys}, so the key of that one is needed")


def of_subsidy(s):
    """{"bam": text}: a part of the subsidy of Jito for BAM that has not been claimed and soon cannot be claimed any more. s: record.bam_subsidy"""
    soon = [x for x in s["unclaimed"] if x[2] <= s["claim_until_epoch"]]
    if s["epochs_left"] > CLAIM_LEFT:
        return {}
    more = len(s["unclaimed"]) - len(soon)
    day = f", {in_words(s['claim_until'])} about {s['claim_until'][11:16]} UTC" if s.get("claim_until") else ""
    return {"bam": f"{sum(x[1] for x in soon):.2f} JitoSOL of the subsidy for BAM, from epoch {soon[0][0]}, can be claimed until epoch {s['claim_until_epoch']} ends{day}. After that it goes back to Jito"
                   + (f". {s['unclaimed_jitosol'] - sum(x[1] for x in soon):.2f} JitoSOL more, from {more} later epoch{'s' * (more != 1)}, can be claimed as well" if more else "")
                   + of_before(s.get("former"), s["unclaimed_jitosol"])}


def of_tips(t):
    """{"tips <epoch>": text}: blocks made without an account for tips by a validator that had one in the epoch before. t: record.tip_account"""
    if t["open"] is False:
        return {f"tips {t['epoch']}": f"It has made {t['blocks']} blocks in epoch {t['epoch']} without an account for tips, which it had in epoch {t['epoch'] - 1}. So neither the validator nor its stakers get any. "
                                      "Where this lasted for a whole epoch, the blocks of some validators brought no fees either. Look into the log of the node"}
    if t["last_epoch_blocks"]:
        return {f"tips {t['epoch'] - 1}": f"In all of epoch {t['epoch'] - 1} it had no account for tips, and made {t['last_epoch_blocks']} blocks without one"}
    return {}


def of_doublezero(p, identity):
    """{key: text}: money of DoubleZero that waits for an address or for a yes to its terms, and blocks that do not arrive there. p: record.doublezero_pay"""
    out, name, terms = {}, lambda m: f"{datetime.strptime(m, '%Y-%m'):%B}", p.get("terms")
    command = lambda who: f"doublezero-solana feeds publisher-rewards configure --node-id {who} --rewards-token-owner YOUR_WALLET -k IDENTITY_KEYPAIR"
    if p["waits_usdc"] >= 1:
        first, last = p["waits"][0][0], p["waits"][-1][0]
        who = identity if not p["address"] else next(iter(p.get("former") or {}), identity)
        span = (f"{name(first)}{'' if first[:4] == last[:4] else ' ' + first[:4]} to " if first != last else "") + f"{name(last)} {last[:4]}"
        out[f"doublezero {last}"] = (f"DoubleZero has {p['waits_usdc']:.2f} USDC for its blocks of {span} and cannot pay them out, because nobody has said where to. "
                                     f"One command does that, with the key of the identity: {command(who)}. It pays in 2Z, or in USDC with --rewards-token-mint usdc. "
                                     + ("The command also prints the terms of use of DoubleZero and says how to accept them. " if terms and not terms["agreed"] else "")
                                     + "By its code DoubleZero keeps the money for three months" + of_before(p.get("former"), p["waits_usdc"]))
    if terms and not terms["agreed"] and p["address"]:
        out["doublezero terms"] = ("DoubleZero has terms of use now, and this validator has not accepted them. " + ("Until it does, its pay is held back. " if terms["hold"] else "Its pay can be held back for that. ")
                                   + f"The newest doublezero-solana prints them and says how to accept them: {command(identity)}. Name the wallet that is paid today")
    if p["silent_epochs"]:
        since = f"since epoch {p['last_epoch']}" if p["last_epoch"] else f"in the last {p['silent_epochs']} epochs"
        out[f"silence {p['last_epoch'] or 0}"] = f"It is set up to send its blocks to DoubleZero, but none of them has arrived there {since}, so it is not paid for them. Every second time that begins with an update of the software"
    return out


def warnings(records, queue, scoring, notices=(), today=None, program=None):
    """{vote: {key: text}}. records: of validators.json, queue: metrics.upgrades, scoring: (epoch, places) of the next scoring of the Jito pool, notices: of notices.json, program: metrics.sfdp"""
    names = {r["vote_account"]: r["name"] for r in records if r.get("vote_account") and r.get("name")}
    homes = {r["vote_account"]: home(r) for r in records if r.get("vote_account") and home(r)}
    between = networks(deaf(records), homes)
    waits, out = {g["id"]: g for part in ("queue", "later") for g in (queue or {}).get(part) or () if g.get("waits")}, defaultdict(dict)
    for r in records:
        vote, t, jito = r.get("vote_account"), r.get("ticket") or {}, (r.get("pool_ranks") or {}).get("jito") or {}
        if not vote or r.get("delinquent"):
            continue
        if t.get("paid") and t.get("epochs") is not None and t["epochs"] <= 2 and not t.get("topped_up_now") and not t.get("topped_up") and (t.get("of") or 0) >= 2:
            left = f"pays the admission tickets of {t['epochs']} more epoch{'s' * (t['epochs'] != 1)}" if t["epochs"] else "cannot pay the admission ticket of the next epoch"
            out[vote]["ticket"] = f"The SOL in the vote account {left}, and nobody has topped it up in the last {t['of']}"
        for key, text in (of_subsidy(r["bam_subsidy"]) if (r.get("bam_subsidy") or {}).get("unclaimed") else {}).items():
            out[vote][key] = text
        for key, text in (of_tips(r["tip_account"]) if r.get("tip_account") else {}).items():
            out[vote][key] = text
        for key, text in (of_doublezero(r["doublezero_pay"], r.get("identity_pubkey")) if r.get("doublezero_pay") else {}).items():
            out[vote][key] = text
        for g in (r.get("upgrades") or {}).get("misses") or ():
            if g in waits:
                need = next((f": it needs {side.capitalize()} {v}" for side, v in (waits[g].get("min") or {}).items() if v and side == upgrades.software(r.get("client_type"), r.get("version"))[0]), "")
                name = " and ".join(f"SIMD-{n}" for n in waits[g].get("simds") or ()) or waits[g]["title"]
                out[vote][f"gate {g}"] = f"A new rule, {name}, opens with the next epoch, and the software of this validator does not know it{need}"
        text = bam_registry.warning(r.get("client_type"), r.get("version"), today) if today and r.get("bam_node") else None
        if text:                                                       # said once, and once more in the last week
            out[vote]["reach bam again" if today >= bam_registry.LAST_WEEK else "reach bam"] = text
        for key, text in (of_program(r, program) if program and r.get("sfdp") else {}).items():
            out[vote][key] = text
        for key, text in of_the_way(r, names, homes, between).items():
            out[vote][key] = text
        then = (jito.get("next") or {}).get("at_scoring") or {}
        if scoring and jito.get("in_set") and then.get("place") is False:
            why = f"it would be number {then['rank']}, and there are {scoring[1]} places" if then.get("rank") and scoring[1] else ""
            goes = (then.get("leaves") or [None])[0]
            stake = f". It would win one back at the scoring of epoch {then['back']}, before its stake is taken" if then.get("back") else "" if not goes else ". Its stake would go right after it" if goes == scoring[0] else \
                f". Its stake would follow after the scoring of epoch {goes}, because every time only the lowest scores give theirs back"
            out[vote][f"jito {scoring[0]}"] = f"By the figures of today it would lose its place in the Jito stake pool at the scoring of epoch {scoring[0]}" + (f": {why}" if why else "") + stake
    for vote, texts in of_providers(records, notices, today).items() if notices else ():
        out[vote].update(texts)
    return out


def of_today(records, metrics, notices, today):
    """warnings() from the files of a snapshot: records of validators.json, metrics of network_summary.json, notices of notices.json"""
    then = (((metrics.get("pools") or {}).get("pools") or {}).get("jito") or {}).get("next") or {}
    return warnings(records, metrics.get("upgrades"), (then["scoring_epoch"], then.get("places")) if then.get("scoring_epoch") else None, notices, today, metrics.get("sfdp"))


def silent(records):
    """{vote: {"offline": text}}: who does not vote right now, and since when"""
    out = {}
    for r in records:
        if r.get("vote_account") and r.get("delinquent"):
            votes, last = r.get("votes") or {}, (r.get("uptime") or {}).get("last_outage")
            gaps, before = votes.get("outages"), (votes.get("previous") or {}).get("outages")
            since = gaps[-1][0] if gaps else None
            if since and before and since - before[-1][1] < 600:                         # it was silent already when this epoch began
                since = before[-1][0]
                if last and last[0] < since <= last[0] + last[1] * 60:                   # and even when the one before it did
                    since = last[0]
            when = datetime.fromtimestamp(since, timezone.utc) if since else None
            out[r["vote_account"]] = {"offline": f"It has not voted since {in_words(when.isoformat())}, {when:%H:%M} UTC" if when else "It does not vote"}
    return out


# the first word of a key -> what it is about, the most urgent first
ABOUT = {"offline": "offline", "tips": "tips", "ticket": "ticket", "bam": "subsidy", "doublezero": "subsidy", "gate": "upgrade", "notice": "provider", "program": "program", "reach": "upgrade", "unheard": "votes", "leaves": "votes", "silence": "doublezero", "jito": "pool", "work": "maintenance"}


def to_do(found):
    """{vote: [{"kind", "text"}, ...]} of of_today() and silent(), the most urgent first, for todo.json"""
    order = list(ABOUT)
    return {vote: [{"kind": ABOUT[key.split()[0]], "text": text} for key, text in sorted(texts.items(), key=lambda x: (order.index(x[0].split()[0]), x[0]))]
            for vote, texts in found.items() if texts}


HALF = "One command does that: doublezero-solana feeds publisher-rewards configure. "      # so it stood here until 29 December 2026, without what the command needs


def noted(notes, today, epoch, found):
    """Add the warnings of today to notes, {vote: [[date, epoch, key, text], ...]}, unless they have been given already."""
    for vote, texts in found.items():
        rows = notes.setdefault(vote, [])
        for row in rows:
            if HALF in row[3] and row[2] in texts:                         # whoever comes back to the old advice finds the whole one
                row[3] = texts[row[2]]
        for key, text in texts.items():
            if not any(k == key and (key not in ("ticket", "bam") or epoch - at < REPEAT) for _, at, k, _ in rows):
                rows.append([today, epoch, key, text])
    return notes


# ----- together -----

def homes_of(cluster, stays):
    """(at(time), homes(epoch)) for Outages.around(): who stood where, with stake; before our own snapshots everybody whose place is known"""
    starts, index = [datetime.fromisoformat(d).timestamp() for d in cluster.dates], {e: i for i, e in enumerate(cluster.epochs)}

    def homes(epoch):
        if epoch in index:
            i = index[epoch]
            return {v: place for v, place in cluster.homes[i].items() if cluster.rows[i][v].stake and not cluster.rows[i][v].delinquent}
        return {v: place for v, chain in stays.items() for a, b, place in chain if a <= epoch <= b}
    return lambda ts: cluster.epochs[max(0, bisect_right(starts, ts) - 1)], homes


def build(cluster, dates, stays, record, outages, before=None, states=None, given=None, notes=None, countries=None, shared=None, links=None, on_its_own=()):
    """{vote: [[date, epoch, kind, text], ...]}, the newest first, for everybody in the current set.
    cluster: Cluster of epochs.py, dates: {epoch: date}, stays: after_move.chains(), before: past_outages.json, states: {identity: [(time, state)]},
    given: stake_sources.of_foundation(), notes: noted(), countries: {code: name}, shared: {vote: rows of risk()}, links: {identity: states of network()},
    on_its_own: votes that run on one of their two servers right now, see second_server.py"""
    epochs = sorted(dates)
    at = lambda date: next((e for e in reversed(epochs) if dates[e] <= date), epochs[0])
    common, seen, known = Outages(outages, before), defaultdict(list), {}
    common.around(outages["events"], before, *homes_of(cluster, stays))
    names, shared = countries or {}, shared or {}
    map_of, largest, until = Countries(stays, names, cluster.epochs[0]), Largest(cluster), datetime.fromisoformat(cluster.dates[-1]).timestamp()
    for epoch, snap, rows in zip(cluster.epochs, cluster.snaps, cluster.rows):
        for v in snap["validator_locations"]:
            row = rows.get(v["vote"])
            if row and row.identity == v["id"] and v.get("version") and v["version"] != "unknown":
                if row.client != "Unknown":
                    known[v["vote"]] = row.client
                seen[v["vote"]].append((epoch, known.get(v["vote"]), v["version"]))      # a client that has no name for a while is the one from before
    out = {}
    for vote, row in cluster.rows[-1].items():
        r, found = record["validators"].get(vote) or {}, []
        own, uptime = r.get("outages") or [], r.get("uptime") or {}
        if stays.get(vote):
            found += moved(stays[vote], epochs[0], map_of.alone(vote), {row[0]: row[1] for row in shared.get(vote, ())}, epochs[-1] if vote in on_its_own else None) + map_of.left(vote, stays[vote])
        found += risk(shared.get(vote, ()), names, largest) + common.stood(vote, own) + network((links or {}).get(row.identity) or [])
        if uptime.get("since"):
            found += steady(own, datetime.fromisoformat(uptime["since"]).replace(tzinfo=timezone.utc).timestamp(), until)
        found += commission(r.get("commission") or (), "commission") + commission(r.get("mev_commission") or (), "mev_commission")
        found += common.of(vote, own) + software(seen[vote]) + program((states or {}).get(row.identity) or [])
        found += foundation(given[vote]) if (given or {}).get(vote) else []
        events = [(when[:10], at(when[:10]), kind, text) if isinstance(when, str) else (dates[when] if when in dates else dates[max(e for e in epochs if e <= when)], when, kind, text)
                  for when, kind, text in found if isinstance(when, str) or when >= epochs[0]]
        events += [(date, epoch, "warning", text) for date, epoch, _, text in (notes or {}).get(vote, ())]
        out[vote] = [list(e) for e in sorted(events, key=lambda e: (e[0], e[1], -KINDS.index(e[2])), reverse=True)]
    return out


def documents(events, names):
    """{vote: document}, which changes only when something has happened. names: {vote: (name, logo)}"""
    return {vote: {"vote": vote, "name": (names.get(vote) or (None,))[0], "format": FORMAT, "fields": ["date", "epoch", "kind", "text"], "events": rows} for vote, rows in events.items()}


def feed(doc, dates):
    """The last events of a validator as Atom, by the day on which they became known. dates: {epoch: date}"""
    vote, name = doc["vote"], doc["name"] or f"{doc['vote'][:6]}...{doc['vote'][-4:]}"
    url, items, count = f"{events_feed.SITE}/validator/?id={vote}", [], defaultdict(int)
    for date, epoch, kind, text in reversed(doc["events"]):                   # numbered from the oldest on: a number never changes its owner
        n = count[date, kind]
        count[date, kind] += 1
        known = dates.get(epoch + LATER[kind], date) if kind in LATER else (datetime.fromisoformat(date) + timedelta(seconds=HELD_S)).date().isoformat() if kind == "network" else date
        items.append({"id": f"tag:sonda.network,2026:{vote}/{date}/{kind}/{n}", "url": url, "title": text, "content_text": f"{name}, {date}, epoch {epoch}.", "date_published": f"{known}T00:00:00+00:00", "tags": [kind]})
    items.sort(key=lambda i: i["date_published"])
    return events_feed.as_atom(items[::-1][:IN_FEED], "2026-12-25T00:00:00+00:00", title=f"{name}: what happened to this Solana validator", key=f"feeds/{vote}.xml", page=url,
                               about="Moves, commissions, outages of its own and next to it, who comes to its place, software, the Foundation, and warnings for its operator. By SONDA.")
