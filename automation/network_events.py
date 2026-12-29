#!/usr/bin/env python3
"""
network_events.py - what the public channel is told, t.me/sonda_network_events (v1.1, 2026-12-29)

Until December 2026 every crossing of a threshold was a message. Counted afterwards on the figures of seven
months, that made about 1,900 of them, most about one figure that moved up and down around a round number.
Now a message says that something has begun or that it is over, and once an epoch how mainnet is doing.
On the same seven months these rules give some 170 messages, and one per epoch:

  halt        a cluster makes no blocks, for at least ten minutes
  place       validators of one provider went dark together and are still dark three minutes later. The rule is
              that of outages.json, see common_outages() in epochs.py: at least three and a third of all that the
              provider has in the city, or at least seven at the provider, and not when everybody else was hit
              too. We see that they went dark together, not why, and the message says so; when they come back
              with other software, it was an upgrade by their operator, and the second message says that
  skipped     mainnet is alive and yet a tenth of its blocks or more is missing, not only for a moment: so far once in seven
              months, on 14 December, see skipped_slots.py. And when it is over
  offline     the share of stake that does not vote has reached 5, 10, 20 or 40% (20 or 40% on the test clusters);
              from 20% on blocks need a second round of votes to be final, from 40% they cannot be final
  leaving     validators leave a provider in a hurry, see departures.py: on seven months of history that was so twice, at
              TeraSwitch when it was down in August and at Latitude.sh four hours before it told its customers that
              somebody had broken in. One message when it begins, one when it is over: who went where, who came back
  endpoint    a block engine, BAM node, relayer, entrypoint or public RPC has not answered for ten minutes (half
              an hour on the test clusters); all that fails at one provider together is one message
  gate        a new rule of the protocol opens with the next epoch: how much of the stake is ready for it
  program     from one of the next epochs on the delegation program of the Foundation takes no older release, and some of its
              validators still run one: once for each such epoch, two days before. The same two days before 4 January 2027,
              when it begins to ask for metrics and votes, and whenever it has judged an epoch by another limit than the last one
  terms       DoubleZero asks the validators that it pays for a yes to terms of use, or begins to hold the pay of those who have
              not given it
  epoch       once per epoch of mainnet: who came and went, votes, hosts, DoubleZero, BAM, software, and how many have
              raised their commission while there is still time to leave (SIMD-0249)

What is under way already when the service is started for the first time is taken as known. Whatever happens,
nobody gets more than MOST messages a day: the rest goes to the private bot, with a note.

The functions here know nothing of Telegram and of the clock, so the past can be played to them again.
"""

import json
import logging
import os
import sys
import threading
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

import departures
import endpoint_history
import skipped_slots
from provider_series import slug

sys.path.append(str(Path(__file__).resolve().parent.parent / "analyzer"))
import delegation_program                                                 # noqa: E402

logger = logging.getLogger("telegram")

SITE = "https://sonda.network"
MAINNET = "mainnet-beta"
NAMES = {MAINNET: "Mainnet", "testnet": "Testnet", "devnet": "Devnet"}
MOST = 12                         # messages a day
DAY = 86400
SAVE_S = 300
WAY_TURNS = 40000                 # of 108,000 in an epoch: so many must have been looked at before the pairs are counted in a message
PROGRAM_S = 2 * DAY               # so long before the first epoch that needs a newer release
LIMITS = {                        # of metrics.sfdp.rules: what to say when it changes, and the rule that counts who misses it
    "others_sol": ("not more than {:,} SOL of stake from others", "stake"),
    "commission_pct": ("a commission of not more than {:,}%", "commission"),
    "mev_commission_pct": ("a commission on MEV of not more than {:,}%", "mev_commission"),
    "votes_pct": ("at least {:,}% of the votes of the validator in the middle", "votes"),
    "provider_pct": ("a provider with less than {:,}% of all stake", "provider"),
    "site_pct": ("a data center with not more than {:,}% of all stake", "site"),
    "testnet_passes": ("a node on testnet that passes in {:,} of the last ten epochs", "testnet"),
}

TAKEN_MIN, TAKEN_S, TAKEN_WHY_S = 3, 1800, 7200     # validators from which the Foundation took its stake back; it is through by then; the reasons come from its pages, but nobody waits longer for them
TAKEN_WHY = {                     # why, of so many of them: the words of the Foundation and ours, see ISSUES in delegation_program.py
    "INELIGIBLE_VERSION": "ran a release that was too old",
    "INELIGIBILE_TESTNET_HISTORY": "had a node on testnet that had not passed often enough",
    "INELIGIBLE_METRIC_REPORTING": "had not reported their metrics",
    "LOW_VOTES_LANDED": "had too few votes",
    "HIGH_THIRD_PARTY_STAKE": "had more stake from others than the program allows",
    "HIGH_COMPANY_CONCENTRATION": "stood at a provider with too much stake",
    "HIGH_DCC": "stood in a data centre with too much stake",
    "INELIGIBLE_COMMISSION_HISTORY": "took too much commission",
    "INELIGIBLE_JITO_COMMISSION_HISTORY": "took too much commission on MEV",
    "HIGH_SKIP_RATE": "had skipped too many blocks",
}
HALTED_S = 600
TOGETHER_S = 180                  # the same four as in epochs.py; after a longer pause nobody knows who went dark with whom
CITY_MIN, CITY_PCT, PROVIDER_MIN = 3, 33, 7
STILL_DARK_S = 150                # after the last of them went dark: a restart is over by then more often than not
STAKE_MIN = 0.1                   # per cent of all stake; less than that is somebody who closes a few small nodes
LONG_WAVE_S = 480                 # but nobody waits longer for a wave that goes on and on
BACK_PCT = 80                     # so many of them vote again: it is over
LOOK_BACK_S = 3600
LEVELS = {MAINNET: (5, 10, 20, 40)}
LEVELS_ELSE = (20, 40)
LEVEL_S, CALM_S, MARGIN = 170, 900, 1.5     # a level counts after so long, the end after so long below the first one less the margin
ENDPOINT_S, ENDPOINT_ELSE_S = 600, 1800     # on mainnet, on the test clusters
EPOCH_PCT = 1                     # an epoch is told about when so much of it is over and all sources know that it began
PROVIDERS = {"jito": "Jito", "harmonic": "Harmonic"}
SERVICES = {"block-engine": "block engine", "shred-receiver": "shred receiver", "bam": "BAM", "auction": "auction", "tpu-relayer": "TPU relayer",
            "bundles": "bundles", "rpc-official": "public RPC", "ntp": "time server", "entrypoint": "entrypoint"}
REGIONS = {"ams": "Amsterdam", "dfw": "Dallas", "dub": "Dublin", "ewr": "Newark", "fra": "Frankfurt", "hkg": "Hong Kong", "iad": "Ashburn", "lax": "Los Angeles",
           "lon": "London", "ny": "New York", "pit": "Pittsburgh", "sea": "Seattle", "sin": "Singapore", "slc": "Salt Lake City", "sqq": "Siauliai", "tyo": "Tokyo"}
VALIDATORS = {"validator", "validator-hidden", "validator-inactive", "co-hosted"}


# ---------------------------------------------------------------------------
# Words
# ---------------------------------------------------------------------------
def esc(text):
    """For the Markdown of Telegram."""
    text = str(text)
    for c in "_*`[":
        text = text.replace(c, "\\" + c)
    return text


def link(text, path, **query):
    return f"[{text}]({SITE}{path}{'?' + urlencode(query) if query else ''})"


def clock(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M UTC")


def span(seconds):
    minutes = max(1, round(seconds / 60))
    if minutes < 100:
        return f"{minutes} minute{'s' if minutes > 1 else ''}"
    if minutes < 48 * 60:
        return f"{minutes // 60} h {minutes % 60} min" if minutes % 60 else f"{minutes // 60} hours"
    return f"{round(minutes / 1440)} days"


def both(names, most=4):
    """A, B and C; A, B, C and 5 more."""
    names = list(names)
    if len(names) > most:
        return f"{', '.join(names[:most - 1])} and {len(names) - most + 1} more"
    return names[0] if len(names) == 1 else f"{', '.join(names[:-1])} and {names[-1]}"


def pct(x):
    return f"{x:.1f}%" if x >= 1 else f"{x:.2f}%"


def change(now, before, digits=1):
    """" (+1.1)" when it is worth telling."""
    if now is None or before is None or abs(now - before) < 0.5 * 10 ** -digits:
        return ""
    return f" ({now - before:+.{digits}f})"


# ---------------------------------------------------------------------------
# What happens. Every function gets its own memory (a dict that goes to a file), the time and the figures of a cycle,
# and returns the messages of this cycle.
# ---------------------------------------------------------------------------
def halt(memory, ts, cluster, chain):
    """chain: metrics.chain of the snapshot."""
    status, name = chain.get("status"), NAMES[cluster]
    where = link("Every halt since April", "/outages/", cluster=cluster)
    if status == "halted":
        since = datetime.fromisoformat(chain["halted_since"]).timestamp() if chain.get("halted_since") else ts
        memory.setdefault("since", since)
        if memory.get("told") or ts - memory["since"] < HALTED_S:
            return []
        memory["told"] = True
        return [f"🛑 *{name} has stopped*\n\nNo new blocks since {clock(memory['since'])}.\n\n{where}"]
    if status in ("live", "degraded") and memory.get("since"):
        since, told = memory.pop("since"), memory.pop("told", False)
        if told:
            return [f"🟢 *{name} makes blocks again*\n\nIt stood for {span(ts - since)}.\n\n{where}"]
    return []


def skipped(memory, ts, epoch, done, rate):
    """done: per cent of the epoch that is over, rate: per cent of its slots so far that have no block."""
    share = skipped_slots.recent(memory.setdefault("looks", []), ts, epoch, done, rate)
    if share is None:                                             # an epoch has just begun
        return []
    where = link("Every halt and every slow hour", "/outages/", cluster=MAINNET)
    if share >= skipped_slots.ENDS:
        memory.setdefault("first", ts)
        memory.update(last=ts, most=max(memory.get("most", 0), share))
    if memory.get("told"):
        if ts - memory["last"] < skipped_slots.CALM_S:
            return []
        begun, over = skipped_slots.ends(memory["first"], memory["last"], memory["most"])
        most = memory["most"]
        for key in ("first", "last", "most", "high", "told"):
            memory.pop(key, None)
        return [f"🟢 *Mainnet makes its blocks again*\n\nFrom {clock(begun)} to {clock(over)} up to {pct(most)} of the slots had none.\n\n{where}"]
    if share < skipped_slots.ENDS:
        for key in ("first", "last", "most"):
            memory.pop(key, None)
    if share < skipped_slots.BEGINS:
        memory.pop("high", None)
        return []
    if ts - memory.setdefault("high", ts) < skipped_slots.LASTS_S or not skipped_slots.goes_on(memory["looks"]):
        return []
    memory["told"] = True
    return [f"⚠️ *Mainnet skips its blocks*\n\nIn the last ten minutes {pct(share)} of the slots had no block, usually it is one or two in a thousand. "
            f"It began around {clock(skipped_slots.ends(memory['first'], ts, memory['most'])[0])}.\n\n{where}"]


def places(memory, ts, rows, cluster=MAINNET):
    """rows: {vote account: (does not vote, (provider, country code, city) or None, per cent of stake, version)}, everybody with stake."""
    fresh = memory.get("ts") is not None and ts - memory["ts"] <= TOGETHER_S
    memory["ts"] = ts
    homes, dark, versions, running = (memory.setdefault(k, {}) for k in ("homes", "dark", "versions", "open"))
    for old in (homes, dark, versions):
        for vote in [v for v in old if v not in rows]:
            del old[vote]
    for vote, (off, place, _, version) in rows.items():
        if place:
            homes[vote] = list(place)
        if off:
            dark.setdefault(vote, ts if fresh else 0)            # 0: since before we looked
        else:
            dark.pop(vote, None)
            versions[vote] = version
    there, of_provider = Counter(tuple(p) for p in homes.values()), Counter(p[0] for p in homes.values())
    out = []

    # is something over?
    for provider, event in list(running.items()):
        for vote in event["votes"]:
            if vote not in dark and vote not in event["back"]:
                event["back"][vote] = ts
            elif vote in dark:
                event["back"].pop(vote, None)
        back = [t - event["votes"][v] for v, t in event["back"].items()]
        over = len(back) * 100 >= BACK_PCT * len(event["votes"]) and ts - max(event["back"].values()) >= 60
        if over or ts - event["start"] > DAY:                     # after a day somebody has given them up: no message
            del running[provider]
            dark.update({v: 0 for v in event["votes"] if v in dark})          # who is still off is no news any more
        if over:
            other = sum(versions.get(v) != event["versions"].get(v) for v in event["back"])
            still = len(event["votes"]) - len(back)
            back.sort()
            text = f"🟢 *{esc(event['name'])}: the validators are back*\n\nThey were off for {span(back[len(back) // 2])}: {len(event['votes'])} validators, {pct(event['stake'])} of stake."
            if still:
                text += f" {still} {'is' if still == 1 else 'are'} still off."
            if other * 100 >= BACK_PCT * len(back):
                text += "\nThey came back with other software, so this was an upgrade by their operator."
            out.append(f"{text}\n\n{link('Common outages since May', '/outages/', cluster=cluster)}")
            memory.setdefault("ended", {})[provider] = ts

    # does something begin?
    by_provider = defaultdict(list)
    for vote, since in dark.items():
        if since and ts - since <= LOOK_BACK_S and vote in homes:
            by_provider[homes[vote][0]].append((since, vote))
    for provider, went in by_provider.items():
        went.sort()
        waves = [[went[0]]]
        for item in went[1:]:
            waves[-1].append(item) if item[0] - waves[-1][-1][0] <= TOGETHER_S else waves.append([item])
        for wave in waves:
            last = wave[-1][0]
            if len(wave) < CITY_MIN or ts - last < STILL_DARK_S and ts - wave[0][0] < LONG_WAVE_S:
                continue
            cities = Counter(tuple(homes[v]) for _, v in wave)
            full = {p for p, n in cities.items() if n >= CITY_MIN and 100 * n >= CITY_PCT * there[p]}
            wide = len(wave) >= PROVIDER_MIN
            part = wave if wide else [(t, v) for t, v in wave if tuple(homes[v]) in full]
            others = len(homes) - of_provider[provider]
            elsewhere = sum(bool(t) and last - 2 * TOGETHER_S < t <= last and homes.get(v, [provider])[0] != provider for v, t in dark.items()) / others if others else 0
            if not part or 3 * elsewhere > len(part) / of_provider[provider]:
                continue
            votes = {v: t for t, v in part}
            if provider in running:                               # one more wave of the same event
                event = running[provider]
                for v, t in votes.items():
                    if v not in event["votes"]:
                        event["votes"][v], event["versions"][v] = t, versions.get(v)
                        event["stake"] += rows[v][2]
                continue
            cities = Counter(tuple(homes[v]) for v in votes)
            stake = sum(rows[v][2] for v in votes)
            if stake < STAKE_MIN:
                continue
            name = f"{provider}, {next(iter(cities))[2]}" if len(cities) == 1 else provider
            of = there[next(iter(cities))] if len(cities) == 1 else of_provider[provider]
            running[provider] = {"start": part[0][0], "name": name, "votes": votes, "back": {}, "stake": stake, "versions": {v: versions.get(v) for v in votes}}
            again = ts - (memory.get("ended") or {}).get(provider, 0) <= 3 * LOOK_BACK_S
            text = f"🔴 *{esc(name)}: {len(votes)} of {of} validators went dark together{' again' if again else ''}*\n\nThey stopped voting at {clock(part[0][0])}. That is {pct(stake)} of all stake."
            if len(cities) > 1:
                text += "\n" + esc(both([f"{p[2]} {n} of {there[p]}" for p, n in cities.most_common()], 5)) + "."
            out.append(f"{text}\nWe see that they went dark together, not why.\n\n{link('All about this provider', '/datacenter/', provider=slug(provider), cluster=cluster)}")
    memory["ended"] = {p: t for p, t in (memory.get("ended") or {}).items() if ts - t <= DAY}
    return out


def leaving(memory, ts, rows, operators):
    """rows: {identity: (provider, per cent of stake, address)} of everybody who votes and has a place, operators: departures.Operators, or None"""
    at, moves, running, out = memory.setdefault("at", {}), memory.setdefault("moves", []), memory.setdefault("open", {}), []
    for who, (provider, share, address) in rows.items():
        was, before = at.get(who) or (provider, address)
        if was != provider and before != address:                      # the same address with another name: a database has changed its mind
            moves.append([ts, who, was, provider, share])
        at[who] = [provider, address]
    for who in [w for w in at if w not in rows and ts - memory.setdefault("seen", {}).get(w, ts) > DAY]:
        del at[who]
    memory["seen"] = {who: memory.get("seen", {}).get(who, ts) for who in at if who not in rows}         # who is off keeps the place for a day
    moves[:] = [m for m in moves if m[0] >= ts - departures.HOUR]
    there = lambda provider: [share for p, share, _ in rows.values() if p == provider]

    def ways(places):
        return esc(both([f"{p} {n}" for p, n in Counter(places).most_common()], 5))

    for provider, event in list(running.items()):
        for when, who, old, new, share in moves:
            if when == ts and old == provider:
                event["gone"][who], event["last"] = [new, share], ts
        if ts - event["last"] > departures.QUIET_S or ts - event["noticed"] > departures.LONGEST_S:
            del running[provider]
            away = {who: to for who, to in event["gone"].items() if at.get(who, to)[0] != provider}
            page = link("All about this provider", "/datacenter/", provider=slug(provider), cluster=MAINNET)
            if 2 * len(away) < len(event["gone"]):
                out.append(f"🟢 *{esc(provider)}: most of the validators that left are back*\n\n{len(event['gone'])} had gone since {clock(event['start'])}, {len(away)} of them are still elsewhere.\n\n{page}")
            else:
                left, share = len(there(provider)), sum(there(provider))
                out.append(f"🚚 *{esc(provider)}: {len(away)} validators have left*\n\nFrom {clock(event['start'])} to {clock(event['last'])} they took {pct(sum(x for _, x in away.values()))} of all stake elsewhere: "
                           f"{ways(p for p, _ in away.values())}. {left} validators with {pct(share)} are still there.\n\n{page}")
    for provider in {m[2] for m in moves if m[0] == ts} - set(running):
        gone = departures.judge(moves, ts, provider, operators or departures.Operators())
        if not gone:
            continue
        mine = [m for m in moves if m[1] in gone]
        running[provider] = {"start": min(m[0] for m in mine if m[2] == provider), "noticed": ts, "last": ts, "gone": {m[1]: [gone[m[1]], m[4]] for m in mine}}
        out.append(f"🚚 *Validators are leaving {esc(provider)}*\n\nSince {clock(running[provider]['start'])} {len(gone)} of them with {pct(sum(x for _, x in running[provider]['gone'].values()))} of all stake have gone to other "
                   f"providers: {ways(gone.values())}.\nWe see that they went, not why.\n\n{link('What the provider says', '/datacenter/', provider=slug(provider), cluster=MAINNET)}")
    return out


def offline(memory, ts, cluster, share, who, count=0):
    """share: per cent of stake that does not vote, who: [(provider, its part of that share)], the largest first, count: how many validators."""
    levels, name = LEVELS.get(cluster, LEVELS_ELSE), NAMES[cluster]
    level = max((x for x in levels if share >= x), default=0)
    if "level" not in memory:                                     # the first look: what is so already is known
        memory.update(level=level, since=ts, peak=share, silent=bool(level))
    told = memory["level"]
    if told:
        memory["peak"] = max(memory["peak"], share)
    if level > told:
        memory.setdefault("higher", ts)
        memory["low"] = min(memory.get("low", level), level)      # the level that has held all the time
        if ts - memory["higher"] < LEVEL_S:
            return []
        level = memory.pop("low")
        begun = memory.pop("higher")
        if not told:
            memory.update(since=begun, peak=share)
        memory.update(level=level, silent=False)
        text = f"⚠️ *{name}: {pct(share)} of stake does not vote*\n\nSince {clock(memory['since'])}{f', {count} validator' + 's' * (count > 1) if count else ''}."
        if who:
            text += f" Most of it at {esc(both([f'{p} ({pct(x)})' for p, x in who[:3]]))}."
        if level >= 20:
            text += "\nBlocks cannot become final now." if level >= 40 else "\nBlocks need a second round of votes to become final now."
        return [f"{text}\n\n{link('How the cluster is doing', '/', cluster=cluster)}"]
    memory.pop("higher", None), memory.pop("low", None)
    if told and share < levels[0] - MARGIN:
        memory.setdefault("calm", ts)
        if ts - memory["calm"] >= CALM_S:
            end, silent = memory.pop("calm"), memory.pop("silent", False)
            memory["level"] = 0
            return [] if silent else [f"🟢 *{name}: the stake votes again*\n\nIt was {pct(memory['peak'])} at most, for {span(end - memory['since'])}."]
    else:
        memory.pop("calm", None)
    return []


def endpoints(memory, ts, cluster, rows):
    """rows: {"provider|service|region": answers, does not (or None: nobody knows)}. All services of one provider that fail together
    are one message, and there is one more when all of them have answered again for a quarter of an hour."""
    if "endpoints" not in memory:                                 # what fails at the first look is known
        memory.update(endpoints={}, old=[k for k, answer in rows.items() if answer is False])
    endpoint_history.judge(memory, datetime.fromtimestamp(ts, timezone.utc).isoformat(), rows)
    known, told, back = memory["endpoints"], memory.setdefault("told", {}), memory.setdefault("back", {})
    for e in known.values():
        e["outages"] = []                                         # epochs.py keeps them
    down = {k: e["from"] for k, e in known.items() if e["failed"] >= endpoint_history.FAILED}
    limit, out, seen = ENDPOINT_S if cluster == MAINNET else ENDPOINT_ELSE_S, [], link("When it did not answer before", "/endpoints/", cluster=cluster)
    memory["old"] = old = [k for k in memory["old"] if rows.get(k) is not True]

    def renamed(k):
        """It is no longer offered, and another region of the service has appeared since."""
        service = k.rsplit("|", 1)[0]
        return k not in rows and any(x != k and x.rsplit("|", 1)[0] == service and e["since"] >= down[k] - 120 for x, e in known.items())

    new = [k for k, t in down.items() if ts - t >= limit and k not in told and k not in old]
    old += [k for k in new if renamed(k)]
    for provider in dict.fromkeys(k.split("|")[0] for k in new if k not in old):
        part = {k: t for k, t in down.items() if k.startswith(provider + "|") and ts - t >= limit / 2 and k not in told and k not in old and not renamed(k)}
        told.update(part)
        name, several, lines = described(part)
        out.append(f"🔴 *{NAMES[cluster]}: {name} {'do' if several else 'does'} not answer*\n\n{lines}Since {clock(min(part.values()))}, seen from our server.\n\n{seen}")
    for k in told:
        if k in down or rows.get(k) is None:
            back.pop(k, None)
        else:
            back.setdefault(k, ts)
    for provider in dict.fromkeys(k.split("|")[0] for k in told):
        part = {k: t for k, t in told.items() if k.startswith(provider + "|")}
        if all(k in back and ts - back[k] >= CALM_S for k in part):
            name, several, lines = described(part)
            out.append(f"🟢 *{NAMES[cluster]}: {name} {'answer' if several else 'answers'} again*\n\n{lines}It took {span(max(back[k] for k in part) - min(part.values()))}.\n\n{seen}")
            for k in part:
                del told[k], back[k]
        elif ts - max(part.values()) > 7 * DAY:                   # it is not coming back
            old += part
            for k in part:
                told.pop(k), back.pop(k, None)
    return out


def described(keys):
    """(name, is it a plural, lines with the rest) of what fails at one provider: "Jito BAM in Tokyo", "Harmonic in Singapore" and its services."""
    by_region, by_service, provider = defaultdict(list), defaultdict(list), None
    for k in sorted(keys):
        provider, service, region = k.split("|")
        by_region[REGIONS.get(region, region.replace("-", " ").title())].append(SERVICES.get(service, service))
        by_service[SERVICES.get(service, service)].append(REGIONS.get(region, region.replace("-", " ").title()))
    if provider == "solana":                                      # "entrypoint 2", "the public RPC"
        names = [where.lower() for where in by_service.get("entrypoint", [])] + ["the public RPC"] * ("public RPC" in by_service)
        return both(names), len(names) > 1, ""
    name = PROVIDERS.get(provider, provider)
    if len(by_service) == 1:
        (what, where), = by_service.items()
        return (f"{name} {what} in {where[0]}", False, "") if len(where) == 1 else (f"{name} {what} in {len(where)} regions", False, both(where, 8) + "\n")
    if len(by_region) == 1:
        (where, what), = by_region.items()
        return f"{name} in {where}", False, f"{both(what)[0].upper()}{both(what)[1:]}\n"
    return f"{name} in {len(by_region)} regions", False, "".join(f"{where}: {both(what)}\n" for where, what in by_region.items())


def gates(memory, ts, cluster, upgrades, epoch, hours):
    """upgrades: metrics.upgrades; hours: how long this epoch still lasts, None when nobody knows."""
    waiting = {g["id"]: g for g in [*(upgrades.get("queue") or []), *(upgrades.get("later") or [])] if g.get("waits")}
    opened = {g["id"]: g for g in upgrades.get("opened") or [] if g.get("epoch") == epoch}
    out, told = [], memory.setdefault("told", {})
    if "epoch" not in memory:
        told.update({i: "opened" for i in opened})
    memory["epoch"] = epoch
    for i, g in waiting.items():
        if i in told:
            continue
        told[i] = "waits"
        text = f"🗝 *{NAMES[cluster]}: a new rule begins with the next epoch*\n\n{rule(g)} opens with epoch {epoch + 1}{f', in about {hours} hours' if hours else ''}."
        if g.get("ready_stake_pct") is not None:
            text += f"\nSoftware that knows it runs {pct(g['ready_stake_pct'])} of stake."
        needs = " or ".join(f"{side.capitalize()} {v}" for side, v in (g.get("min") or {}).items() if v)
        if needs:
            text += f" Everybody else needs {needs}."
        out.append(f"{text}\n\n{link('The next upgrades', '/upgrades/')}")
    for i, g in opened.items():
        if told.get(i) != "opened":
            told[i] = "opened"
            out.append(f"✅ *{NAMES[cluster]}: a new rule is in force*\n\n{rule(g)}, from epoch {epoch}.")
    return out


def program(memory, ts, metrics):
    """metrics: metrics.sfdp, see delegation_program.py. What concerns nobody is no news. told: epochs, and the day on which announced rules begin"""
    told, out = memory.setdefault("told", []), []
    for v in delegation_program.coming(metrics):
        left = datetime.fromisoformat(v["begins"]).timestamp() - ts if v["begins"] else None
        if left is None or left > PROGRAM_S or not v["not_ready"] or v["epoch"] in told:
            continue
        told.append(v["epoch"])
        out.append(f"📋 *Mainnet: the delegation program needs newer software*\n\nFrom epoch {v['epoch']}, in about {max(1, round(left / 3600))} hours, the program of the Solana Foundation takes {v['words']}.\n"
                   f"{v['not_ready']} of its {metrics['validators']} validators run something older. What counts is the release at the beginning of the epoch.\n\n[The rules]({metrics['url']})")
    rules, soon, judged = metrics.get("rules") or {}, metrics.get("will_fail") or {}, metrics.get("official")
    day = rules.get("metrics_from")
    if day and judged and day not in told and metrics["will_fail_any"] and 0 < datetime.fromisoformat(f"{day}T00:00+00:00").timestamp() - ts <= PROGRAM_S:
        told.append(day)
        out.append(f"📋 *Mainnet: the delegation program will ask for metrics and votes*\n\nFrom {datetime.fromisoformat(day).strftime('%-d %B')} on the program of the Solana Foundation takes its stake away from validators that report no metrics "
                   f"for more than {rules['metrics_missed']} hours of an epoch, or have less than {rules['votes_pct']}% of the votes of the validator in the middle.\n"
                   f"Of its {metrics['validators']} validators {soon['metrics']} reported too little in epoch {judged['epoch']}, {soon['testnet_metrics']} with their node on testnet, and {soon['votes']} had too few votes in the last epoch.\n\n[The rules]({metrics['url']})")
    del told[:-10]
    return out


def limits(memory, metrics):
    """The Foundation has judged an epoch by other limits than the one before. metrics: metrics.sfdp; as long as nothing is known from the Foundation nothing is said"""
    if not metrics.get("official"):
        return []
    now, before = {k: metrics["rules"][k] for k in LIMITS}, memory.get("limits") or {}
    memory["limits"] = now
    out = []
    for k, (words, fails) in LIMITS.items():
        if k in before and before[k] != now[k]:
            n, of = metrics["fail"][fails], f"of its {metrics['validators']} validators"
            who = f"{n} {of} {'does' if n == 1 else 'do'} not meet that today" if n else f"All {of} meet that today"
            out.append(f"📋 *Mainnet: the delegation program has another limit*\n\nIn epoch {metrics['official']['epoch']} the program of the Solana Foundation asked for {words.format(now[k])}. Until now it was {before[k]:,}.\n{who}.\n\n"
                       f"[The rules]({metrics['url']})")
    return out


def taken(memory, ts, metrics):
    """The Foundation has taken the stake of its program back from several validators, once an epoch. metrics: metrics.sfdp, stake: see program_stake.py"""
    stake = metrics.get("stake") or {}
    gone, back = stake.get("leaves") or {}, stake.get("comes") or {}
    if not stake.get("acted") or gone["validators"] < TAKEN_MIN or memory.get("taken") == stake["epoch"]:
        return []
    acted = datetime.fromisoformat(stake["acted"])
    since = ts - acted.timestamp()
    if since < TAKEN_S or not gone["issues"] and since < TAKEN_WHY_S:
        return []
    memory["taken"] = stake["epoch"]
    until = datetime.fromisoformat(stake["until"]) if stake.get("until") else None
    why = [f"{x['validators']} {TAKEN_WHY[x['code']]}" for x in gone["issues"] or gone.get("ours") or () if x["code"] in TAKEN_WHY]
    much = f"{gone['sol'] / 1e6:.2f}M" if gone["sol"] >= 1e6 else f"{gone['sol']:,}"
    return [f"💸 *Mainnet: the Foundation took its stake back from {gone['validators']} validators*\n\n"
            f"On {acted:%-d %B} at {acted:%H:%M} UTC the Solana Foundation deactivated {much} SOL of its delegation program. It counts until epoch {stake['epoch'] + 1} begins"
            + (f", {until:%-d %B} about {until:%H:%M} UTC" if until else "") + ".\n"
            + (f"Of these validators {', '.join(why)}.\n" if why else "")
            + (f"{back['validators']} {'other that had none gets' if back['validators'] == 1 else 'others that had none get'} its stake from then on.\n" if back.get("validators") else "")
            + f"\n[What the program asks for]({SITE}/sfdp/)"]


def terms(memory, metrics):
    """DoubleZero asks whoever it pays for a yes to terms of use, or begins to hold the pay of those who have not given it. metrics: metrics.doublezero_pay"""
    now, before = metrics.get("terms"), memory.get("terms")
    memory["terms"] = [now["sha256"], now["hold"]] if now else None
    if not now or now["agreed"] == now["of"]:
        return []
    fresh = not before or before[0] != now["sha256"]
    if not fresh and (before[1] or not now["hold"]):
        return []
    head = f"DoubleZero has {'other' if before else ''}{' ' if before else ''}terms of use for the validators that it pays" if fresh else "DoubleZero holds the pay of validators that have not accepted its terms"
    who = f"validators that have said where they want to be paid {'has' if now['agreed'] < 2 else 'have'} accepted them"
    much = f"{now['agreed']} of the {now['of']} {who}" if now["agreed"] else f"None of the {now['of']} {who} yet"
    held = "Whoever has not is not paid until then." if now["hold"] else "The program can hold back the pay of whoever has not, and does not do that yet."
    return [f"📜 *Mainnet: {head}*\n\n{much}. {held}\nThe newest `doublezero-solana feeds publisher-rewards configure` prints the terms and says how to accept them.\n\n"
            + link("What a validator earns", "/validator-earnings/")]


def rule(g):
    simds, name = ", ".join(f"SIMD-{n}" for n in g.get("simds") or []), g.get("title") or g["id"]
    return esc(f"{simds} ({name})" if simds else name)


def raised(now, before):
    """A raise of the commission counts for the rewards of the epoch after the one in which it is first there at the start, so
    whoever delegates has this whole epoch to leave. Nobody is named."""
    old, new = before.get("fees") or {}, now.get("fees") or {}
    up = sorted((fee, old[v][0], stake) for v, (fee, stake) in new.items() if v in old and fee > old[v][0])
    if not up or before["epoch"] != now["epoch"] - 1:
        return []
    (top, was, _), many, stake = up[-1], len(up), sum(x[2] for x in up)
    who = f"1 validator with {pct(stake)} of stake raised the commission from {was:g}% to {top:g}%" if many == 1 else f"{many} validators with {pct(stake)} of stake raised the commission, the highest to {top:g}%"
    return [f"⚠️ {who}. The rewards of epoch {now['epoch'] + 1} are the first to pay it: stake that is deactivated during this epoch does not."]


def epoch_begins(memory, now):
    """now: the figures of facts(). The first epoch that is seen says nothing: there is nothing to compare it with."""
    before = memory.get("figures")
    if before and before["epoch"] == now["epoch"]:
        return []
    memory["figures"] = {k: x for k, x in now.items() if k != "pairs"}
    if not before:
        return []
    was = lambda key: before.get(key) if before["epoch"] == now["epoch"] - 1 else None
    then = set(before["votes"])
    came, left = len(set(now["votes"]) - then), len(then - set(now["votes"]))
    people = [f"{came} joined"] * bool(came) + [f"{left} left"] * bool(left)
    lines = [f"🏁 *Mainnet, epoch {now['epoch']}*", "", f"{now['voting']} validators vote{': ' + both(people) if people else ''}."]
    ways = {v: (list(before["homes"][v]), list(p)) for v, p in now["homes"].items() if v in before["homes"] and list(before["homes"][v]) != list(p)}
    own = {v for v, (a, b) in ways.items() if v in (now.get("pairs") or {}) and a in now["pairs"][v] and b in now["pairs"][v]}       # from one of its two servers to the other
    moved = [(sum(a[k] != b[k] for v, (a, b) in ways.items() if v not in own), what) for k, what in ((0, "another host"), (1, "another country"))]
    if any(n for n, _ in moved):
        lines.append(f"Moved: {both([f'{n} to {what}' for n, what in moved if n])}.")
    if own:
        lines.append(f"{len(own)} went over to {'its' if len(own) == 1 else 'their'} other server, in another place.")
    if now.get("missed"):
        lines.append(f"In the last epoch {now['missed'][0]} missed no votes and {now['missed'][1]} missed more than 1%.")
    if now.get("unheard"):
        lines.append(f"{now['unheard'][0]} pairs of servers do not hear each other, which cost them {now['unheard'][1]:.0f} SOL of vote rewards.")
    lines.append("")
    networks = [f"{name} {now[key]:.1f}%{change(now[key], was(key))}" for key, name in (("dz", "DoubleZero"), ("bam", "BAM"), ("firedancer", "Firedancer and its forks")) if now.get(key)]
    if networks:
        lines.append(f"Share of stake: {', '.join(networks)}.")
    if now.get("hosts"):
        lines.append(f"Largest hosts: {', '.join(f'{esc(name)} {x:.1f}%' for name, x in now['hosts'][:3])}.")
    if now.get("release"):
        name, x = now["release"]
        old = dict([before["release"]]).get(name) if before.get("release") and before["epoch"] == now["epoch"] - 1 else None
        lines.append(f"Most common version: {esc(name)} on {x:.1f}% of stake{change(x, old)}.")
    if now.get("stoppers"):
        lines.append(f"The largest {now['stoppers']} validators hold 40% together, enough to stop finality{change(now['stoppers'], was('stoppers'), 0)}.")
    lines += [x for line in raised(now, before) for x in ("", line)]
    return ["\n".join([*lines, "", link("The whole picture", "/", cluster=MAINNET)])]


# ---------------------------------------------------------------------------
# From a snapshot to figures
# ---------------------------------------------------------------------------
def staked(snapshot):
    return [r for r in snapshot.get("records") or [] if r.get("role") in VALIDATORS and r.get("vote_account") and r.get("activated_stake_lamports")]


def home(r):
    g = r.get("geolocation") or {}
    return (g.get("provider") or g.get("asn_name"), g.get("country_code"), g.get("metro") or g.get("city")) if g.get("country_code") and (g.get("provider") or g.get("asn_name")) else None


def two_homes(r):
    """[provider, country] of the two servers of a validator, see second_server.py; None when we are not sure that it has two"""
    x = r.get("second_server") or {}
    return [[x[k]["provider"], x[k]["country_code"]] for k in ("main", "second")] if x.get("kind") in ("spare", "by_turns") and x["main"] and x["second"] else None


def checks(snapshot):
    rows = {}
    for r in snapshot.get("records") or []:
        e = r.get("endpoint")
        if not e or (r.get("ip_address") or "").startswith(endpoint_history.NOT_THEIRS) or e.get("shared"):
            continue
        key, answer = f"{e.get('provider')}|{e.get('service')}|{e.get('label')}", None if e.get("reachable") is None else bool(e["reachable"])
        rows[key] = answer if rows.get(key) is None else rows[key] or bool(answer)
    return rows


def facts(snapshot, validators, firedancer):
    metrics = snapshot["metrics"]
    hosts, releases = Counter(), Counter()
    for r in validators:
        x = r.get("stake_percentage") or 0
        if home(r):
            hosts[home(r)[0]] += x
        if r.get("version"):
            releases[r["version"]] += x
    held, stoppers = 0, 0
    for x in sorted((r.get("stake_percentage") or 0 for r in validators), reverse=True):
        held, stoppers = held + x, stoppers + 1
        if held > 40:
            break
    missed = [(r.get("votes") or {}).get("previous") or {} for r in validators if r["role"] != "validator-inactive"]
    missed = [p["missed_own_pct"] for p in missed if p.get("missed_own_pct") is not None]
    way = ((metrics.get("votes") or {}).get("previous") or {}).get("on_the_way") or {}          # see unheard.py; of a whole epoch only
    return {"epoch": snapshot["epoch"], "votes": sorted(r["vote_account"] for r in validators), "homes": {r["vote_account"]: home(r)[:2] for r in validators if home(r)},
            "pairs": {r["vote_account"]: two_homes(r) for r in validators if two_homes(r)},
            "fees": {r["vote_account"]: [r["commission"], round(r.get("stake_percentage") or 0, 4)] for r in validators if r.get("commission") is not None},
            "voting": sum(not r.get("delinquent") for r in validators), "missed": [sum(x == 0 for x in missed), sum(x > 1 for x in missed)] if len(missed) >= 100 else None,
            "unheard": [way["couples"], way["cost_sol"]] if way.get("turns", 0) >= WAY_TURNS and way.get("couples", 0) > 1 and way.get("cost_sol") else None,
            "dz": (metrics.get("doublezero") or {}).get("validators_stake_percent") if (metrics.get("doublezero") or {}).get("source") in (None, "malbec") else None,
            "bam": (metrics.get("bam") or {}).get("stake_percentage"),
            "firedancer": round(sum(r.get("stake_percentage") or 0 for r in validators if any(f in (r.get("client_type") or "").lower() for f in firedancer)), 2),
            "hosts": hosts.most_common(3), "release": releases.most_common(1)[0] if releases else None,
            "stoppers": stoppers if held > 40 else None}


class NetworkEvents:
    """One for the service. send(text): to the public channel, tell(text): to the private bot."""

    def __init__(self, path, send, tell, firedancer=()):
        self.path, self.send, self.tell, self.firedancer, self.lock = str(path), send, tell, firedancer, threading.Lock()
        self.saved, self.learned, self.ill = 0, (None, None), {}
        try:
            with open(self.path, encoding="utf-8") as f:
                self.memory = json.load(f)
        except (OSError, ValueError):
            self.memory = {}

    def cycle(self, cluster, snapshot, ts):
        """How many messages this snapshot was worth. The clusters are watched by threads of their own."""
        if cluster not in NAMES:
            return 0
        with self.lock:
            texts = self.look(cluster, snapshot, ts)
            letters = [self.address(text, ts) for text in texts]
            if texts or ts - self.saved >= SAVE_S:
                self.save()
                self.saved = ts
            ill = [name for name, said in self.ill.items() if not said]
            self.ill.update(dict.fromkeys(ill, True))
        for name in ill:
            self.tell(f"Messages of the public channel: the rule {name} fails, the others go on. The reason is in the log")
        for send, text in letters:
            if send:
                send(text)
        return len(texts)

    def look(self, cluster, snapshot, ts):
        memory, metrics = self.memory.setdefault(cluster, {}), snapshot.get("metrics") or {}
        own, chain, out = (lambda key: memory.setdefault(key, {})), metrics.get("chain") or {}, []
        validators = staked(snapshot)

        def ask(name, work):                                      # a rule that fails does not silence the others, nor what they have just found
            try:
                out.extend(work())
            except Exception as e:
                if name not in self.ill:
                    self.ill[name] = False
                    logger.warning(f"network events, {cluster}: the rule {name} fails", exc_info=e)

        ask("halt", lambda: halt(own("halt"), ts, cluster, chain))
        if validators and chain.get("status") in ("live", "degraded") and not chain.get("snapshot_rpc_stale"):
            if cluster == MAINNET:
                ask("places", lambda: places(own("places"), ts, {r["vote_account"]: (bool(r.get("delinquent")), home(r), r.get("stake_percentage") or 0, r.get("version")) for r in validators}))
                ask("leaving", lambda: leaving(own("leaving"), ts, {r["identity_pubkey"]: (home(r)[0], r.get("stake_percentage") or 0, r.get("ip_address"))
                                                                   for r in validators if home(r) and r.get("ip_address") and not r.get("delinquent")}, self.operators()))       # not in gossip: a place of before
                rate, done = (metrics.get("cluster_health") or {}).get("average_stake_weighted_skip_rate"), snapshot.get("epoch_completed_percent")
                if rate is not None and done is not None:
                    ask("skipped", lambda: skipped(own("skipped"), ts, snapshot.get("epoch"), done, rate))
            known, who = own("known"), Counter()                  # a node that is off for a while is no longer in gossip, and has no place then
            for r in validators:
                if home(r):
                    known[r["vote_account"]] = home(r)[0]
                elif r.get("delinquent") and r["vote_account"] in known:
                    who[known[r["vote_account"]]] += r.get("stake_percentage") or 0
                if home(r) and r.get("delinquent"):
                    who[home(r)[0]] += r.get("stake_percentage") or 0
            share = (metrics.get("cluster_health") or {}).get("delinquent_stake_percent")
            if share is not None:
                ask("offline", lambda: offline(own("offline"), ts, cluster, share, who.most_common(3), sum(bool(r.get("delinquent")) for r in validators)))
            if metrics.get("upgrades") and snapshot.get("epoch") is not None:
                slot, done = chain.get("slot_time_ms_typical"), snapshot.get("epoch_completed_percent")
                hours = max(1, round((100 - done) / 100 * 432000 * slot / 3.6e6)) if slot and done is not None else None
                ask("gate", lambda: gates(own("gates"), ts, cluster, metrics["upgrades"], snapshot["epoch"], hours))
            if metrics.get("sfdp"):
                ask("program", lambda: program(own("program"), ts, metrics["sfdp"]))
                ask("limits", lambda: limits(own("program"), metrics["sfdp"]))
                ask("taken", lambda: taken(own("program"), ts, metrics["sfdp"]))
            if metrics.get("doublezero_pay"):
                ask("terms", lambda: terms(own("doublezero"), metrics["doublezero_pay"]))
            if cluster == MAINNET and snapshot.get("epoch") is not None and (snapshot.get("epoch_completed_percent") or 0) >= EPOCH_PCT:
                ask("epoch", lambda: epoch_begins(own("epoch"), facts(snapshot, validators, self.firedancer)))
        rows = checks(snapshot)
        if rows:
            ask("endpoint", lambda: endpoints(own("endpoints"), ts, cluster, rows))
        return out

    def operators(self):
        """Who moves together, from the file that epochs.py writes once an epoch."""
        path = os.path.join(os.path.dirname(self.path), "epochs", MAINNET, "operators.json")
        stamp = os.path.getmtime(path) if os.path.exists(path) else None
        if stamp != self.learned[0]:
            self.learned = stamp, departures.load(path)
        return self.learned[1]

    def address(self, text, ts):
        """(who gets it, the text): the channel, and beyond the limit of a day nobody but the private bot, once."""
        today = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")
        sent = self.memory.get("sent") or {}
        if sent.get("day") != today:
            sent = self.memory["sent"] = {"day": today, "n": 0}
        sent["n"] += 1
        if sent["n"] <= MOST:
            return self.send, text
        return (self.tell if sent["n"] == MOST + 1 else None), f"More than {MOST} messages for the public channel today, for the rest of the day it is quiet. The next one was:\n\n{text}"

    def save(self):
        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(self.path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(self.memory, f, separators=(",", ":"))
            os.replace(self.path + ".tmp", self.path)
        except OSError as e:
            logger.warning(f"network events were not saved: {type(e).__name__}")
