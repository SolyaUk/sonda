#!/usr/bin/env python3
"""
provider_notices.py - what hosting providers say about their own work and troubles (v1.0, 2026-12-26)

Planned work can take a validator down as surely as an accident, and it is public days before: on the status page of the
provider, where no operator looks every morning. Once an hour SONDA reads the pages of the providers with most of the stake,
in the way that these pages offer to programs:

  atom       the feed of a page made with Atlassian Statuspage or something like it: TeraSwitch, OVHcloud, Latitude.sh
  statusio   the public interface of Status.io: Cherry Servers, Servers.com
  vultr      the alerts of Vultr, on whose network all servers of Edgevana stand

notices.json (for all clusters): {"meta": {"updated", "pages": {provider: {"url", "read", "ok"}}}, "notices": [
  {"id", "provider", "by", "kind": "maintenance" | "incident", "state": "now" | "ahead" | "over", "part", "title", "from", "to", "cities": [{"city", "country_code"}],
   "validators": {cluster: how many stand there now}, "note", "warning", "url", "changed"}, ...]}, what goes on now first, then what is ahead, then the last 60 days.

  part   site      the network or the power of a place: a validator there can lose votes
         rack      one rack or room of it: most validators there will not notice
         backbone  a line between places: the way of the packets gets longer
         service   the panel, the interface for programs, virtual servers and the like: a server that runs does not care
  cities empty: the provider names none
  by     the company that says it, when that is not the provider itself
  note, warning   by SONDA, from notices_by_hand.json: what it means for a validator, and what its operator has to do now

The words are those of the provider, the place and the part are read out of the title by the rules below. What was seen once is
kept in <data_dir>/notices/seen.json, because the pages forget; epochs.py puts it next to common outages, timeline.py warns the
validators of the place, and calendar_feed.py makes a calendar for every provider.

Started by run_sonda.py before calendar_feed.py. By hand: provider_notices.py --config config.yaml [--print]
"""

import argparse
import html
import json
import logging
import os
import re
import sys
import unicodedata
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "analyzer")]
import geo_route                                                          # noqa: E402
import series_upload                                                      # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("notices")

PAGES = {
    "TeraSwitch": ("atom", "https://www.teraswitchstatus.com", "https://www.teraswitchstatus.com/history.atom"),
    "OVHcloud": ("atom", "https://bare-metal-servers.status-ovhcloud.com", "https://bare-metal-servers.status-ovhcloud.com/history.atom"),
    "Latitude.sh": ("atom", "https://status.latitude.sh", "https://status.latitude.sh/history.atom"),
    "Cherry Servers": ("statusio", "https://status.cherryservers.com", "https://api.status.io/1.0/status/5a7d5ffb7f1f9904e159a3de"),
    "Servers.com": ("statusio", "https://status-servers.com", "https://api.status.io/1.0/status/5d5c057aa53b160f21cce2ec"),
    "Edgevana": ("vultr", "https://status.vultr.com", "https://status.vultr.com/alerts.json"),
}
BY = {"Edgevana": "Vultr"}
CLUSTERS = ("mainnet-beta", "testnet", "devnet", "alpenglow-community")
AGENT = {"User-Agent": "SONDA (https://sonda.network)"}
SHOWN_DAYS = 60                  # how long something that is over stays in notices.json
WHOLE = 20                       # a feed with fewer entries than this has not been cut off
MOST_BYTES = 4_000_000

ATOM = "{http://www.w3.org/2005/Atom}"
MONTHS = {m: i + 1 for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())}
ZONES = {"UTC": 0, "GMT": 0, "CET": 1, "CEST": 2, "BST": 1, "EST": -5, "EDT": -4, "CST": -6, "CDT": -5, "PST": -8, "PDT": -7}
MONTH, ZONE = "|".join(MONTHS), r"GMT[+-]\d{1,2}|[A-Z]{3,4}"
WORK, OVER = ("scheduled", "in progress", "verifying", "completed"), ("completed", "resolved", "postmortem")
UPDATE = re.compile(rf"\b({MONTH})[a-z]*\.?\s+(\d{{1,2}})\s*,?\s*(?:(\d{{4}})\s*,?\s*(?:at\s*)?)?(\d{{1,2}}):(\d{{2}})(?::\d{{2}})?\s*({ZONE})\W+"
                    r"(Completed|In progress|Scheduled|Verifying|Resolved|Monitoring|Identified|Investigating|Update|Postmortem)\b")
POINT = rf"(?:({MONTH})\s+(\d{{1,2}})\s*,\s*(?:(\d{{4}})\s*,\s*)?)?(\d{{1,2}}):(\d{{2}})(?:\s*({ZONE}))?"
WINDOW = re.compile(r"\b(Start|End) Time:\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2})(?::\d{2})?\s*UTC")
PLANNED = re.compile(rf"SCHEDULED EVENT\s+{POINT}\s*-\s*{POINT}")

SERVICE = re.compile(r"\b(portal|api|dashboard|panel|manager|vps|virtual|storage|backups?|cloud|kubernetes|images?|website|billing|support|e-?mail|dns|domains?|hosting|sql|databases?|vmware|"
                     r"nutanix|tickets?|phone|orders?|deployments?|installations?|service degradation)\b", re.I)
RACK = re.compile(r"\b(racks?|single server|cage)\b", re.I)
BACKBONE = re.compile(r"^\W*backbone\b|\b(detours?|undersea|subsea|submarine|fib(?:er|re) cut|peering|transit)\b", re.I)
OWN_CODES = {"OVHcloud": {"eri": ("GB", "London"), "hil": ("US", "Portland"), "vin": ("US", "Ashburn"), "syd": ("AU", "Sydney"), "yyz": ("CA", "Toronto")},
             "TeraSwitch": {"van": ("CA", "Vancouver"), "ny": ("US", "New York")}}
SHORT = {"frankfurt": ("DE", "Frankfurt am Main"), "newark": ("US", "New York")}      # names of towns that are not the first one in metros.yaml


# ----- where and what -----

def plain(text):
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


class Places:
    """Which places a title names. homes: {provider: {(country, city): Counter({cluster: validators})}}"""

    def __init__(self, homes):
        import solana_analyzer as analyzer
        self.homes = homes
        self.codes = {code: (country, city) for country, cities in geo_route.CODES.items() for city, codes in cities.items() for code in codes.split()}
        metros = yaml.safe_load((HERE.parent / "analyzer" / "metros.yaml").read_text(encoding="utf-8"))["metros"]
        self.names = {plain(m["name"]).lower(): (m["country"], m["name"]) for m in metros} | SHORT
        self.countries = {plain(name).lower(): code for code in {m["country"] for m in metros} if (name := analyzer.country_name_from_code(code))}

    def named(self, provider, text):
        """[(country, city)], in the order of the text. A country without a city stands for all cities of the provider there."""
        text, found = plain(text), []
        words = {**self.codes, **OWN_CODES.get(provider, {})}
        for m in re.finditer(r"(?<![A-Za-z])([A-Z]{2,4})(?=\d{0,2}(?![A-Za-z\d]))", text):
            code = m.group(1)
            if code.lower() in words:
                found.append((m.start(), words[code.lower()]))
            elif len(code) == 2 and code in self.countries.values() and code != "IT":                 # "LT Module 6"
                found += [(m.start(), place) for place in self.of_country(provider, code)]
        low = text.lower()
        for name, place in self.names.items():
            found += [(m.start(), place) for m in re.finditer(rf"\b{re.escape(name)}\b", low)]
        for name, code in self.countries.items():
            found += [(m.start(), place) for m in re.finditer(rf"\b{re.escape(name)}\b", low) for place in self.of_country(provider, code) if name not in self.names]
        return list(dict.fromkeys(place for _, place in sorted(found)))

    def of_country(self, provider, code):
        return sorted(place for place in self.homes.get(provider) or () if place[0] == code)

    def validators(self, provider, cities):
        total = sum((self.homes.get(provider, {}).get(place, Counter()) for place in cities), Counter())
        return {c: total[c] for c in CLUSTERS if total[c]}


def part(title):
    return "rack" if RACK.search(title) else "backbone" if BACKBONE.search(title) else "service" if SERVICE.search(title) else "site"


# ----- the pages -----

def moment(month, day, year, hour, minute, zone, near):
    """The time that a status page writes without a year is the one closest to near."""
    shift = int(zone[3:]) if zone[:4] in ("GMT+", "GMT-") else ZONES.get(zone, 0)
    options = [int(year)] if year else [near.year - 1, near.year, near.year + 1]
    when = [datetime(y, MONTHS[month], int(day), int(hour), int(minute), tzinfo=timezone.utc) - timedelta(hours=shift) for y in options if not (month == "Feb" and int(day) == 29 and y % 4)]
    return min(when, key=lambda w: abs(w - near))


def planned(text, near):
    """(begin, end) out of "THIS IS A SCHEDULED EVENT Jan 5, 2027, 21:30 UTC - Jan 6, 2027, 05:30 UTC" or "... Dec 28, 14:00 - 20:00 UTC"."""
    m = PLANNED.search(text)
    if not m or not m.group(1):
        return None
    a, b = m.groups()[:6], m.groups()[6:]
    zone = b[5] or a[5] or "UTC"
    begin = moment(*a[:5], a[5] or zone, near)
    end = moment(*(b[:3] if b[0] else a[:3]), *b[3:5], zone, begin)
    return begin, end + timedelta(days=1) * (end < begin)


def from_atom(text, now):
    """[(id, title, kind, begin, end, over, url)] of a feed. begin None = the feed does not say when it began"""
    out = []
    for entry in ET.fromstring(text).iter(f"{ATOM}entry"):
        get = lambda name: (entry.findtext(f"{ATOM}{name}") or "").strip()
        url = next((x.get("href") for x in entry.iter(f"{ATOM}link") if x.get("rel", "alternate") == "alternate"), "") or ""
        said = datetime.fromisoformat((get("updated") or get("published")).replace("Z", "+00:00"))
        node = next((x for name in ("content", "summary") if (x := entry.find(f"{ATOM}{name}")) is not None), None)
        words = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", "".join(node.itertext()) if node is not None else "")).split())
        updates = [(moment(*u[:6], said), u[6].lower()) for u in UPDATE.findall(words)]
        plan, states = planned(words, said), [word for _, word in updates]
        work = bool(plan or set(states) & set(WORK) or "Maintenance/" in get("id"))
        done = next((when for when, word in updates if word in OVER), None)
        if done is None and not updates and re.match(r"\W*(?:status\W+)?(?:resolved|completed)\b", words, re.I):
            done = said
        started = [when for when, word in updates if word == "in progress"] if work else [when for when, _ in updates]
        begin = plan[0] if plan else min(started, default=None)
        if work and begin is None:                                        # announced, or done without a word on when it began
            begin = done or (datetime.fromisoformat(get("published").replace("Z", "+00:00")) if get("published") else None)
        out.append((re.sub(r"[^A-Za-z0-9]", "", re.split(r"[/#]", url)[-1]), " ".join(html.unescape(get("title")).split()), "maintenance" if work else "incident", begin, done or (plan and plan[1]), done is not None, url))
    return out


def from_statusio(doc, page):
    """The same out of the public interface of Status.io, with the names of the places that it keeps apart."""
    out, when = [], lambda x: datetime.fromisoformat(x.replace("Z", "+00:00")) if x else None
    result, ident = doc["result"], page.rsplit("/", 1)[-1]
    for item in [*result["maintenance"]["active"], *result["maintenance"]["upcoming"]]:
        where = ", ".join(x["name"] for x in item.get("containers_affected") or ())
        out.append((item["_id"], item["name"], "maintenance", when(item["datetime_planned_start"]), when(item["datetime_planned_end"]), False, ("maintenance", ident), where))
    for item in result["incidents"]:
        where = ", ".join(x["name"] for x in item.get("containers_affected") or ())
        out.append((item["_id"], item["name"], "incident", when(item["datetime_open"]), None, False, ("incident", ident), where))
    return out


def from_vultr(doc, page):
    """The same out of the alerts of Vultr. It lists what goes on and what is ahead; what is no longer there is over, see remember()"""
    out, when = [], lambda x: datetime.fromisoformat(x.replace("Z", "+00:00")) if x else None
    for x in doc["service_alerts"]:
        said = sorted(x.get("entries") or (), key=lambda e: e.get("updated_at") or "")                 # the last word on the time counts
        plan = {which: datetime.fromisoformat(time).replace(tzinfo=timezone.utc) for e in said for which, time in WINDOW.findall(e.get("message") or "")}
        over = x.get("status") == "resolved"
        out.append((x["id"], re.sub(r"\s*-\s*\d{4}-\d{2}-\d{2}$", "", x["subject"]), "maintenance" if plan else "incident", plan.get("Start") or when(x["start_date"]),
                    plan.get("End") or (when(said[-1]["updated_at"]) if over and said else None), over, page, (x.get("region") or "").upper()))
    return out


def read(provider, places, get, now):
    """{id: notice} of one page. get(url) -> text"""
    way, home, address = PAGES[provider]
    text = get(address)
    rows = from_atom(text, now) if way == "atom" else from_statusio(json.loads(text), address) if way == "statusio" else from_vultr(json.loads(text), home)
    out = {}
    for key, title, kind, begin, end, over, url, *where in rows:
        url = url if isinstance(url, str) else f"{home}/pages/{url[0]}/{url[1]}/{key}"
        cities = places.named(provider, title) or places.named(provider, " ".join(where))
        iso = lambda t: t and t.astimezone(timezone.utc).isoformat(timespec="minutes")
        out[key] = {"id": key, "provider": provider, "by": BY.get(provider), "kind": kind, "part": part(title), "title": title, "from": iso(begin), "to": iso(end), "over": over,
                    "cities": [{"city": city, "country_code": country} for country, city in cities], "url": url}
    return out


# ----- what we know after it -----

def state(notice, now):
    """now, ahead or over"""
    if notice["over"] or (notice["kind"] == "maintenance" and notice["to"] and notice["to"] <= now):
        return "over"
    return "ahead" if notice["from"] and notice["from"] > now else "now"


def remember(seen, provider, found, now):
    """seen: {provider: {id: notice}} of all time. What is no longer on a page is over, and what was only announced has been called off."""
    known = seen.setdefault(provider, {})
    for key, notice in found.items():
        old = known.get(key) or {}
        if notice["from"] is None:
            notice["from"] = old.get("from") or now
        body = {k: v for k, v in old.items() if k not in ("changed", "first_seen")}
        known[key] = {**notice, "first_seen": old.get("first_seen", now), "changed": old["changed"] if body == notice else now}
    since = "" if len(found) < WHOLE else min(n["from"] for n in found.values())      # a long feed ends somewhere: what is older than that is not in it
    for key, notice in list(known.items()):
        if key in found or notice["over"] or notice["from"] < since:
            continue
        if notice["from"] > now:
            del known[key]
        else:
            notice.update(over=True, to=min(notice["to"] or now, now), changed=now)
    return seen


def document(seen, pages, places, by_hand, now):
    out, since = [], (datetime.fromisoformat(now) - timedelta(days=SHOWN_DAYS)).isoformat(timespec="minutes")
    for provider, notices in seen.items():
        for notice in notices.values():
            hand = by_hand.get(notice["id"]) or {}
            n = {**notice, **{k: v for k, v in hand.items() if k in ("from", "title", "cities", "part", "url")}}
            n["state"] = state(n, now)
            if n["state"] == "over" and (n["to"] or n["from"]) < since:
                continue
            cities = [(c["country_code"], c["city"]) for c in n["cities"]]
            n["validators"] = places.validators(provider, cities or places.homes.get(provider) or ())
            n["note"], n["warning"] = (hand.get(k) if n["state"] == "now" else None for k in ("note", "warning"))
            out.append({k: n.get(k) for k in ("id", "provider", "by", "kind", "state", "part", "title", "from", "to", "cities", "validators", "note", "warning", "url", "first_seen", "changed")})
    order = {"now": 0, "ahead": 1, "over": 2}
    late = sorted((n for n in out if n["state"] != "ahead"), key=lambda n: n["from"], reverse=True)
    out = sorted([*late, *sorted((n for n in out if n["state"] == "ahead"), key=lambda n: n["from"])], key=lambda n: order[n["state"]])
    return {"meta": {"updated": now, "format": 1, "pages": pages}, "notices": out}


def homes(data):
    """{provider: {(country, city): Counter({cluster: validators})}}, by the last snapshot of every cluster."""
    out = defaultdict(lambda: defaultdict(Counter))
    for cluster in CLUSTERS:
        try:
            doc = json.loads((data / "current" / cluster / "cards.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        for row in doc["rows"]:
            card = dict(zip(doc["fields"], row))
            if card["provider"] and (card.get("metro") or card["city"]):
                out[card["provider"]][card["country_code"], card.get("metro") or card["city"]][cluster] += 1
    return out


def fetch(url):
    import requests
    r = requests.get(url, headers=AGENT, timeout=20)
    r.raise_for_status()
    if len(r.content) > MOST_BYTES:
        raise ValueError("too long")
    return r.content.decode("utf-8", "replace")


def main():
    ap = argparse.ArgumentParser(description="What hosting providers say about their own work and troubles")
    ap.add_argument("--config", required=True)
    ap.add_argument("--print", action="store_true", help="read the pages, show what was found and write nothing")
    args = ap.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    data = Path(config["paths"]["data_dir"])
    folder, now = data / "notices", datetime.now(timezone.utc).isoformat(timespec="minutes")
    seen, pages = series_upload.remembered(folder / "seen.json"), series_upload.remembered(folder / "pages.json")
    places, failed = Places(homes(data)), []
    for provider, (_, page, _) in PAGES.items():
        try:
            found = read(provider, places, fetch, datetime.now(timezone.utc))
            remember(seen, provider, found, now)
            pages[provider] = {"url": page, "read": now, "ok": True}
        except Exception as e:                                            # one page that is down does not silence the others
            failed.append(f"{provider}: {type(e).__name__}")
            pages[provider] = {"url": page, "read": (pages.get(provider) or {}).get("read"), "ok": False}
    doc = document(seen, pages, places, json.loads((HERE / "notices_by_hand.json").read_text(encoding="utf-8")), now)
    if args.print:
        print(json.dumps(doc, indent=1, ensure_ascii=False))
        return
    folder.mkdir(parents=True, exist_ok=True)
    for name, content in (("seen", seen), ("pages", pages), ("notices", doc)):
        part_file = folder / f"{name}.part"
        part_file.write_text(json.dumps(content, ensure_ascii=False), encoding="utf-8")
        os.replace(part_file, folder / f"{name}.json")
    sent, bad = series_upload.send({"notices": doc}, "", folder / "uploaded.json", config)
    count = Counter(n["state"] for n in doc["notices"])
    logger.info(f"notices: {count['now']} now, {count['ahead']} ahead, {count['over']} over" + (f", not read: {', '.join(failed)}" if failed else "") + (f", not uploaded ({bad[0]})" if bad else ""))


if __name__ == "__main__":
    main()
