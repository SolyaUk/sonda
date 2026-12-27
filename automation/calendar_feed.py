#!/usr/bin/env python3
"""
calendar_feed.py - what comes next on Solana, as a calendar that one can subscribe to (v1.0, 2026-12-25)

An operator has to know a few days in advance: when testnet moves to the next release and is restarted for practice, when a
release is recommended to everybody on mainnet and when its new rules begin to open, when the Jito stake pool counts its scores.
The dates are public, in different places, and nobody puts them into the calendar where people look. Once an hour, from what
SONDA reads anyway:

  calendar.ics              everything, for Google Calendar, Apple Calendar, Outlook and others
  calendar/<cluster>.ics    only what concerns one cluster
  calendar/epochs.ics       the next epochs of mainnet, by the pace of the last 24 hours: stake moves when an epoch begins
  calendar/providers/<slug>.ics   the work that a hosting provider has announced for its places, one file for each: provider_notices.py
  calendar.json             the same as calendar.ics, for the site

Where a date comes from:
  release   the schedule that Anza keeps for every release of Agave (upgrades.py reads it). A target date can move, then the
            entry moves with it; a date that has passed without a word that it has happened is left out after some days
  rule      a feature gate that waits on the chain and opens when the next epoch begins
  pool      the epoch in which the Jito stake pool counts the scores of the validators (jito.json)
  program   the epoch from which the delegation program of the Solana Foundation takes no older release, and the day from which
            it asks for votes (delegation_program.py)
The time at which an epoch begins is an estimate: the slots that are left, times what a slot has taken lately.

Started by run_sonda.py after link_cards.py. By hand: calendar_feed.py --config config.yaml [--print]
"""

import argparse
import hashlib
import json
import logging
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "analyzer"))
import bam_registry                                                       # noqa: E402
import delegation_program                                                 # noqa: E402
import provider_series                                                    # noqa: E402
import series_upload                                                      # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("calendar")

SITE, DATA = "https://sonda.network", "https://data.sonda.network"
CLUSTERS = {"testnet": "Testnet", "devnet": "Devnet", "mainnet-beta": "Mainnet"}
SCHEDULE = "https://github.com/anza-xyz/agave/wiki/v{}-Release-Schedule"
SLOTS = 432_000                  # of an epoch
OVERDUE_DAYS = 3                 # a target date that has passed and nobody says that it has happened
KEEP_DAYS = 45                   # what has happened stays in the calendar for a while
EPOCHS = 10                      # how many of the next ones are in epochs.ics

# milestones in plain words: {0} is the cluster, {1} the release, {2} a number of the milestone
PLAIN = (
    (r"recommend nodes running agave adopt", "{0}: time to move to Agave {1}"),
    (r"recommend .*for general adoption", "{0}: Agave {1} is recommended to everybody"),
    (r"^upgrade to", "{0} moves to Agave {1}"),
    (r"(?:begin|resume).*feature activation", "{0}: the new rules of Agave {1} begin to open"),
    (r"cluster restart and downgrade", "{0} is restarted, and downgraded and upgraded for practice"),
    (r"volunteers to take (\d+)% of stake", "{0}: volunteers take the first {2}% of the stake to Agave {1}"),
)


def plain(cluster, milestone, line):
    for words, text in PLAIN:
        found = re.search(words, milestone, re.I)
        if found:
            return text.format(cluster, line, *found.groups())
    return f"{cluster}: {milestone}"


def slug(text):
    return re.sub(r"[^a-z0-9]+", "-", re.sub(r"\bv?\d+\.\d+(\.\d+)?\b", "", text.lower())).strip("-")


def from_schedule(calendar, today):
    """The milestones of the releases. calendar: {release: read_calendar()} of upgrades.json"""
    out = []
    for line, d in calendar.items():
        for cluster, milestone, planned, done in d.get("rows") or ():
            when = done or planned
            if cluster not in CLUSTERS or not when:
                continue
            age = (today - date.fromisoformat(when)).days
            if age > (KEEP_DAYS if done else OVERDUE_DAYS):
                continue
            words = f"In the words of Anza: \"{milestone}\"."
            out.append({"id": f"agave-{line}-{cluster}-{slug(milestone)}", "cluster": cluster, "kind": "release", "start": when, "title": plain(CLUSTERS[cluster], milestone, line),
                        "text": words + (" It was done on this day." if done else " This is the target date, it can still move."), "url": SCHEDULE.format(line), "done": bool(done)})
    return out


def next_epoch(summary):
    """When the next epoch of this cluster begins, or None."""
    seen, chain = summary.get("epoch_completed_percent"), (summary.get("metrics") or {}).get("chain") or {}
    pace = chain.get("slot_time_ms_typical") or chain.get("slot_time_ms")
    if seen is None or not pace or chain.get("status") != "live":
        return None
    return datetime.fromisoformat(summary["timestamp"]) + timedelta(milliseconds=(100 - seen) / 100 * SLOTS * pace)


def about(when, minutes=5):
    """An estimate, without pretending to know the second."""
    step = minutes * 60
    return datetime.fromtimestamp(round(when.timestamp() / step) * step, timezone.utc).isoformat(timespec="minutes")


def from_rules(cluster, summary):
    """The feature gates that wait for the next epoch."""
    start, upgrades = next_epoch(summary), (summary.get("metrics") or {}).get("upgrades") or {}
    if start is None or cluster not in CLUSTERS:
        return []
    out = []
    for g in [*(upgrades.get("queue") or ()), *(upgrades.get("later") or ())]:
        if not g.get("waits"):
            continue
        need = [f"{name} {g['min'][side]}" for side, name in (("agave", "Agave"), ("firedancer", "Firedancer")) if (g.get("min") or {}).get(side)]
        ready = g.get("ready_stake_pct")
        out.append({"id": f"rule-{cluster}-{g['id'][:16]}", "cluster": cluster, "kind": "rule", "start": about(start), "url": f"{SITE}/upgrades/?cluster={cluster}", "done": False,
                    "title": f"{CLUSTERS[cluster]}: {' '.join(f'SIMD-{x}' for x in g.get('simds') or ()) or 'a new rule'} opens with epoch {summary['epoch'] + 1}",
                    "text": f"{g['title']}." + (f" Needs {' or '.join(need)} or later." if need else "") + (f" {ready}% of the stake is ready." if ready is not None else "") + " A validator whose software does not know the rule stops following the cluster."})
    return out


def from_program(metrics, today):
    """What the delegation program of the Foundation is about to ask for. metrics: metrics.sfdp"""
    out, common = [], {"cluster": "mainnet-beta", "kind": "program", "url": delegation_program.RULES_URL, "done": False}
    for v in delegation_program.coming(metrics):
        if v["begins"]:
            out.append({**common, "id": f"program-{v['epoch']}", "start": v["begins"], "title": f"Mainnet: the Foundation's program needs Agave {v['agave']} (epoch {v['epoch']})",
                        "text": f"From epoch {v['epoch']} on the delegation program of the Solana Foundation takes {v['words']}. What counts is the release at the beginning of the epoch. The time is an estimate."})
    rules = (metrics or {}).get("rules") or {}
    if rules and today.isoformat() < rules["votes_from"]:
        out.append({**common, "id": f"program-votes-{rules['votes_from']}", "start": rules["votes_from"], "title": f"Mainnet: the Foundation's program asks for metrics and {rules['votes_pct']}% of the votes",
                    "text": f"From this day on a validator in the delegation program of the Solana Foundation with {rules['votes_from_sol']:,} SOL of stake or more needs at least {rules['votes_pct']}% of the votes of the validator in the middle, "
                            f"and a node may miss {rules['metrics_missed']} hours of metrics in an epoch, on testnet too."})
    return out


def from_jito(doc):
    """The next time that the Jito pool decides who has a place."""
    if not (doc.get("scoring_at") and doc.get("scoring_epoch") and doc.get("rows")):
        return []
    last = (doc.get("forecast") or {}).get("last_place") or {}
    price = f" The last place is expected to go to a validator with a commission of at most {last['commission_max']}% and an average of {last['mev_commission_avg']}% on MEV over 30 epochs." if last.get("mev_commission_avg") is not None else ""
    return [{"id": f"jito-scoring-{doc['scoring_epoch']}", "cluster": "mainnet-beta", "kind": "pool", "start": about(datetime.fromtimestamp(doc["scoring_at"], timezone.utc), 30), "url": f"{SITE}/jito-stake-pool/", "done": False,
             "title": f"Mainnet: the Jito stake pool counts its scores (epoch {doc['scoring_epoch']})",
             "text": f"{doc['places']} validators get a place until it counts again.{price} The time is an estimate."}]


def from_bam(today, doc):
    """The day on which BAM can no longer be reached by its old addresses. doc: metrics.bam.registry"""
    if (today - date.fromisoformat(bam_registry.UNTIL)).days > KEEP_DAYS:
        return []
    late = f" {doc['not_ready']} of {doc['validators']} validators on BAM still run something older." if doc and doc["not_ready"] else ""
    needs = " or ".join(f"{name} {version}" for name, version in bam_registry.NAMES.values())
    return [{"id": "bam-addresses", "cluster": "mainnet-beta", "kind": "release", "start": bam_registry.UNTIL, "url": bam_registry.RULES_URL, "done": today.isoformat() >= bam_registry.UNTIL,
             "title": "Mainnet: the old addresses of BAM go away",
             "text": f"The names such as ams.mainnet.bam.jito.wtf and port 50055 are switched off, on testnet too. From then on a validator finds BAM through the registry of Jito, and that takes {needs} or later.{late}"}]


def from_epochs(summary):
    """The next epochs of mainnet."""
    start = next_epoch(summary)
    if start is None:
        return []
    length = timedelta(milliseconds=SLOTS * summary["metrics"]["chain"].get("slot_time_ms_typical", summary["metrics"]["chain"].get("slot_time_ms")))
    return [{"id": f"epoch-{summary['epoch'] + 1 + k}", "cluster": "mainnet-beta", "kind": "epoch", "start": about(start + k * length), "url": f"{SITE}/", "done": False,
             "title": f"Epoch {summary['epoch'] + 1 + k} begins (about)", "text": f"Stake that was activated or deactivated during epoch {summary['epoch'] + k} moves now, and the rewards of that epoch are paid. The time is an estimate from the pace of the last 24 hours."}
            for k in range(EPOCHS)]


def from_providers(notices):
    """{slug of a provider: (its name, events)}: work at its places, not at its panel or its virtual servers. notices: of notices.json"""
    out = {}
    for n in notices:
        if n["kind"] == "maintenance" and n["part"] in ("site", "rack") and n["to"]:
            cities = ", ".join(c["city"] for c in n["cities"])
            out.setdefault(provider_series.slug(n["provider"]), (n["provider"], []))[1].append({
                "id": f"work-{n['id']}", "cluster": n["provider"], "kind": "work", "start": n["from"], "end": n["to"], "title": n["title"], "url": n["url"], "done": n["state"] == "over",
                "text": f"Announced by {n.get('by') or n['provider']}" + (f" for {cities}." if cities else ".") + (" It concerns single racks." if n["part"] == "rack" else "")})
    return out


# ----- the files -----

def stamped(events, known, now):
    """Every event with "changed", the time since when it says what it says. known: {id: [mark, changed]}, also the new state"""
    state = {}
    for e in events:
        mark = hashlib.sha256(json.dumps(e, sort_keys=True).encode()).hexdigest()[:12]
        old = known.get(e["id"])
        state[e["id"]] = old if old and old[0] == mark else [mark, now]
        e["changed"] = state[e["id"]][1]
    return state


def fold(line):
    """Lines of an iCalendar file have at most 75 bytes, the rest goes on in the next one after a space."""
    raw, out = line.encode(), []
    while len(raw) > (75 if not out else 74):
        cut = 75 if not out else 74
        while raw[cut] & 0xC0 == 0x80:                       # not in the middle of a letter
            cut -= 1
        out.append(raw[:cut]); raw = raw[cut:]
    return b"\r\n ".join([*out, raw]).decode()


def as_ics(events, name, words, key):
    clean = lambda s: s.replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,").replace("\n", "\\n")
    utc = lambda text: datetime.fromisoformat(text).astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    rows = ["BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//SONDA//sonda.network//EN", "CALSCALE:GREGORIAN", "METHOD:PUBLISH", f"X-WR-CALNAME:{clean(name)}", f"X-WR-CALDESC:{clean(words)}",
            f"SOURCE;VALUE=URI:{DATA}/{key}", "REFRESH-INTERVAL;VALUE=DURATION:PT6H", "X-PUBLISHED-TTL:PT6H"]
    for e in events:
        if len(e["start"]) == 10:
            day = date.fromisoformat(e["start"])
            when = [f"DTSTART;VALUE=DATE:{day:%Y%m%d}", f"DTEND;VALUE=DATE:{day + timedelta(days=1):%Y%m%d}"]
        else:
            when = [f"DTSTART:{utc(e['start'])}", f"DTEND:{utc(e.get('end') or (datetime.fromisoformat(e['start']) + timedelta(minutes=15)).isoformat())}"]
        rows += ["BEGIN:VEVENT", f"UID:{e['id']}@sonda.network", f"DTSTAMP:{utc(e['changed'])}", f"LAST-MODIFIED:{utc(e['changed'])}", *when, f"SUMMARY:{clean(e['title'])}",
                 f"DESCRIPTION:{clean(e['text'])}\\n{e['url']}", f"URL:{e['url']}", f"CATEGORIES:{e['cluster']}", "TRANSP:TRANSPARENT", "END:VEVENT"]
    return "\r\n".join(map(fold, [*rows, "END:VCALENDAR", ""]))


def build(data_dir, now, known):
    """({name: text of an .ics file}, calendar.json, state)"""
    data = Path(data_dir)

    def read(*parts):
        try:
            return json.loads(data.joinpath(*parts).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    summaries = {c: read("current", c, "network_summary.json") for c in CLUSTERS}
    events = from_schedule(read("upgrades.json").get("calendar") or {}, now.date()) + from_jito(read("current", "mainnet-beta", "jito.json"))
    events += from_program((summaries["mainnet-beta"].get("metrics") or {}).get("sfdp"), now.date())
    for cluster, summary in summaries.items():
        events += from_rules(cluster, summary) if summary else []
    events += from_bam(now.date(), ((summaries["mainnet-beta"].get("metrics") or {}).get("bam") or {}).get("registry")) if summaries["mainnet-beta"] else []
    events.sort(key=lambda e: (e["start"], e["id"]))
    epochs = from_epochs(summaries["mainnet-beta"]) if summaries["mainnet-beta"] else []
    stamp = now.isoformat(timespec="seconds")
    providers = {s: (name, sorted(rows, key=lambda e: (e["start"], e["id"]))) for s, (name, rows) in from_providers(read("notices", "notices.json").get("notices") or ()).items()}
    state = stamped([*events, *epochs, *(e for _, rows in providers.values() for e in rows)], known, stamp)
    words = "Releases, new rules and the days that a validator operator should know. From sonda.network, updated every hour."
    files = {"calendar": as_ics(events, "Solana: what comes next", words, "calendar.ics"),
             "calendar/epochs": as_ics(epochs, "Solana epochs", "When the next epochs of mainnet begin, estimated from the pace of the last 24 hours.", "calendar/epochs.ics")}
    for cluster, name in CLUSTERS.items():
        files[f"calendar/{cluster}"] = as_ics([e for e in events if e["cluster"] == cluster], f"Solana {name.lower()}: what comes next", words, f"calendar/{cluster}.ics")
    for s, (name, rows) in providers.items():
        files[f"calendar/providers/{s}"] = as_ics(rows, f"{name}: announced work", f"What {name} has announced on its status page, read by sonda.network every hour.", f"calendar/providers/{s}.ics")
    return files, {"meta": {"updated": stamp, "format": 1}, "events": events}, state


def main():
    ap = argparse.ArgumentParser(description="What comes next on Solana, as a calendar")
    ap.add_argument("--config", required=True)
    ap.add_argument("--print", action="store_true", help="show the calendar and write nothing")
    args = ap.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    folder = Path(config["paths"]["data_dir"]) / "calendar"
    files, doc, state = build(config["paths"]["data_dir"], datetime.now(timezone.utc), series_upload.remembered(folder / "state.json"))
    if args.print:
        print(files["calendar"].replace("\r\n", "\n"))
        return
    folder.mkdir(parents=True, exist_ok=True)
    part = folder / "state.part"
    part.write_text(json.dumps(state), encoding="utf-8")
    os.replace(part, folder / "state.json")
    sent, failed = series_upload.send(files, "", folder / "uploaded.json", config, "ics")
    same = {**doc, "meta": {k: v for k, v in doc["meta"].items() if k != "updated"}}            # a new time alone is no news
    mark = hashlib.sha256(json.dumps(same, sort_keys=True).encode()).hexdigest()[:16]
    if series_upload.remembered(folder / "json.json").get("mark") != mark:
        more, bad = series_upload.send({"calendar": doc}, "", folder / "uploaded_json.json", config)
        sent, failed = sent + more, failed + bad
        if not bad:
            (folder / "json.json").write_text(json.dumps({"mark": mark}))
    logger.info(f"calendar: {len(doc['events'])} events, {sent} files sent" + (f", {len(failed)} not uploaded ({failed[0]})" if failed else ""))


if __name__ == "__main__":
    main()
