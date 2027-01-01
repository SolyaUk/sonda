#!/usr/bin/env python3
"""
datasets.py - the history of mainnet as tables, for spreadsheets and notebooks (v1.0, 2026-12-26)

The files that the site reads are made for a program. For everybody else the same numbers are here as plain CSV, one row for
one fact, every column explained in datasets/index.json. epochs.py calls publish() once an epoch, after its own files.

  datasets/network.csv            one row per epoch since May 2021: validators, stake, how concentrated it is
  datasets/providers.csv          the share of every hosting provider in every epoch since May 2021
  datasets/countries.csv          the same for countries
  datasets/cities.csv             the same for cities, since May 2024
  datasets/clients.csv            the same for the validator software, since May 2024
  datasets/validators.csv         everybody who has a vote account, at the beginning of this epoch
  datasets/validator_places.csv   where every validator stood and until when, since May 2024
  datasets/commissions.csv        every change of a commission of the validators of today, since May 2024
  datasets/outages.csv            when validators at one provider went dark together, since December 2024
  datasets/halts.csv              when a cluster made no blocks: mainnet since its launch, the others since April 2026
  datasets/feature_gates.csv      new rules of the network since May 2024 and how much of the stake was ready for them

A cell that begins like a formula (names are written by the operators) gets an apostrophe in front, so that a spreadsheet
shows it and does not run it.

  python3 datasets.py --data /home/solya/sonda_data --out DIR      the same without an upload
"""

import argparse
import csv
import io
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
import income                                                             # noqa: E402
import solana_analyzer as analyzer                                        # noqa: E402
import stake_flow                                                         # noqa: E402

logger = logging.getLogger("datasets")
CREDIT = "SONDA, https://sonda.network"              # please name it as the source; no word about a license until DB-IP has answered what holds for places
CONTAINS = "IP geolocation by DB-IP, https://db-ip.com, CC BY 4.0"
SOURCE = "where the row comes from: sonda = our own snapshots, chain = the ValidatorHistory program and the routing tables of the time, records = what the Solana Foundation and Marinade Finance wrote down at the time"
SHARE = {"stake_pct": "share of the active stake whose place is known, percent", "validators": "number of validators; empty before epoch 220", "source": SOURCE}
WHEN = {"epoch": "number of the epoch", "date": "day on which it began, UTC"}

TABLES = {
    "network": ("Solana mainnet by epoch", "How many validators vote, how much is staked and how concentrated the stake is, one row per epoch since May 2021.", {
        **WHEN, "validators": "validators that voted; empty before epoch 220", "stake_sol": "active stake, SOL",
        "nakamoto_validators": "smallest number of validators that together hold more than a third of the stake", "nakamoto_providers": "the same for hosting providers",
        "nakamoto_countries": "the same for countries", "nakamoto_cities": "the same for cities; only a guide before May 2024",
        "hhi_validators": "Herfindahl-Hirschman index of the stake by validator, 0 to 10000", "hhi_providers": "the same by hosting provider", "hhi_countries": "the same by country",
        "shared_fate_pct": "share of the stake that stands at the provider or in the country of the average staked SOL: how much disappears with it",
        "centre_lat": "latitude of the point where the stake balances", "centre_lon": "its longitude", "half_within_km": "radius around Frankfurt that holds half of the stake, km",
        "located_stake_pct": "share of the stake whose place is known, percent", "source": SOURCE,
        "block_fees_sol": "what the fees in all blocks of the epoch brought to the validators, SOL; since epoch 553, for the last epoch a day later", "block_fees_sol_a_day": "the same for a day: an epoch took more than two days in 2024 and takes one since October 2026",
        "stake_coming_sol": "stake that was put to work during this epoch and counts from the next one, SOL; since epoch 616, of the chain, for the last epoch a day later", "stake_leaving_sol": "stake that was taken out during it, SOL; who moves to another validator is in both, first here",
        "sol_usd": "what a SOL was worth in this epoch, in dollars, of Trillium; since epoch 700, for the last epoch a day later"}),
    "providers": ("Hosting providers of Solana validators by epoch", "The share of every hosting provider in the stake and its number of validators, epoch by epoch since May 2021. Small ones are together in the row (others).", {
        **WHEN, "provider": "hosting provider; AS and a number when the network has no better known name", **SHARE}),
    "countries": ("Countries of Solana validators by epoch", "The share of every country in the stake and its number of validators, epoch by epoch since May 2021. Small ones are together in the row (others).", {
        **WHEN, "country_code": "ISO 3166-1 alpha-2", "country": "its name in English", "continent": "Europe, North America, Asia, South America, Africa or Oceania", **SHARE}),
    "cities": ("Cities of Solana validators by epoch", "The share of every city in the stake and its number of validators, epoch by epoch since May 2024. Suburbs belong to their city, small ones are together in the row (others).", {
        **WHEN, "city": "city with its suburbs", "country_code": "ISO 3166-1 alpha-2", **SHARE}),
    "clients": ("Software of Solana validators by epoch", "The share of every validator client in the stake, epoch by epoch since May 2024. From January to March 2026 Jito with and without BAM cannot be told apart, so there is one row for both.", {
        **WHEN, "client": "validator client, as it announces itself", **SHARE}),
    "validators": ("Solana validators today", "Everybody with a vote account on mainnet: where it stands and what proves that, its stake, commissions, votes and what it earns.", {}),
    "validator_places": ("Where every Solana validator stood", "One row for every stay of a validator in one place, since May 2024. A place is a provider in a city; short visits to a spare server are left out.", {
        "vote_account": "the validator", "from_epoch": "first epoch there", "to_epoch": "last epoch there; empty = still there", "from_date": "day on which the first epoch began, UTC",
        "to_date": "day on which the last epoch began", "provider": "hosting provider", "country_code": "ISO 3166-1 alpha-2", "city": "city with its suburbs", "lat": "latitude of the city", "lon": "longitude of the city",
        "known_before": "true = it was there already when the record began, in May 2024"}),
    "commissions": ("Commission changes of Solana validators", "Every change of the commission on inflation rewards and on MEV tips of the validators of today, since May 2024.", {
        "vote_account": "the validator", **WHEN, "commission": "inflation or mev", "from_pct": "before, percent", "to_pct": "after, percent"}),
    "outages": ("Common outages of Solana validators by hosting provider", "When validators at one provider went dark together, since December 2024. What we see is that their votes were missing, not why.", {
        "begin": "UTC; for events counted from vote credits the beginning of the epoch in which it happened", "end": "UTC; the end of that epoch in this case", "provider": "hosting provider", "cities": "cities, separated by semicolons",
        "validators": "validators that went dark", "of": "validators that the provider had there", "stake_pct": "their share of all stake, percent", "minutes": "minutes without votes of the validator in the middle",
        "seen_by": "minute = watched minute by minute, credits = counted from the vote credits of an epoch, both = we were blind for a part of it, and that part is counted from the vote credits", "announced": "what the provider wrote on its status page: maintenance, incident or repair", "announced_url": "where it says so"}),
    "halts": ("Halts of Solana clusters", "When a cluster made no blocks. Mainnet: every stop since its launch in March 2020. Testnet, devnet and the community cluster: since April 2026, as we saw it.", {
        "cluster": "mainnet-beta, testnet, devnet or alpenglow-community", "begin": "UTC", "end": "UTC; empty where the report gives only the length", "minutes": "minutes without blocks, as in the report where there is one",
        "epoch": "number of the epoch", "report": "what happened, by those who looked into it; empty = seen by our own minute by minute record"}),
    "feature_gates": ("Feature gates opened on Solana mainnet", "New rules of the network since May 2024 and how much of the stake ran software that knew them at that moment.", {
        "feature_gate": "account of the gate", "simds": "numbers of the proposals, separated by semicolons", "title": "what it does", **WHEN, "ready_stake_pct": "share of the stake that was ready, among the stake whose software is known, percent"}),
}
CARD = {                              # validators.csv from cards.json: (name there, name here, what it is)
    "vote": ("vote_account", "vote account"), "identity": ("identity", "identity of the node"), "name": ("name", "name that the operator has given"),
    "provider": ("provider", "hosting provider"), "country_code": ("country_code", "ISO 3166-1 alpha-2"), "metro": ("city", "city with its suburbs"), "lat": ("lat", "latitude of the town"), "lon": ("lon", "longitude of the town"),
    "basis": ("place_known_by", "what proves the place: ping, neighbours, route, only_site (the word of the provider) or databases"),
    "stake_sol": ("stake_sol", "active stake, SOL"), "stake_rank": ("stake_rank", "1 = the largest"), "stake_pct": ("stake_pct", "share of the active stake, percent"), "delinquent": ("delinquent", "true = it does not vote now"),
    "commission_pct": ("commission_pct", "commission on inflation rewards, percent"), "mev_commission_pct": ("mev_commission_pct", "commission on Jito tips, percent"),
    "kept_pct": ("rewards_kept_pct", "how much of the possible inflation rewards of the last 30 epochs reached the stakers, percent"), "apy_pct": ("apy_pct", "what that is in a year, percent"),
    "shared_fate_pct": ("shared_fate_pct", "share of the stake that stands at the same provider or in the same country, percent"), "online_90d_pct": ("online_90d_pct", "time that it voted in the last 90 days, percent"),
    "missed_votes_pct": ("missed_votes_pct", "votes that it missed in the last finished epoch, percent"), "net_sol": ("net_sol_per_epoch", "what an epoch brings to the operator less the admission ticket, SOL; without the cost of the server"),
}
STOPS = [                             # mainnet before our own record: begin, end, minutes, epoch, report
    ("2020-12-04T13:46+00:00", None, 360, None, "https://solana.com/news/mainnet-beta-stall---postmortem"),
    ("2021-09-14T12:11+00:00", "2021-09-15T05:30+00:00", 1020, 223, "https://solana.com/news/9-14-network-outage-initial-overview"),
    ("2022-04-30T20:30+00:00", "2022-05-01T03:30+00:00", 420, 305, "https://solana.com/news/04-30-22-solana-mainnet-beta-outage-report-mitigation"),
    ("2022-06-01T16:30+00:00", "2022-06-01T21:00+00:00", 270, 314, "https://solana.com/news/06-01-22-solana-mainnet-beta-outage-report-2"),
    ("2022-09-30T22:41+00:00", "2022-10-01T06:57+00:00", 496, 354, "https://solana.com/news/09-30-22-solana-mainnet-beta-outage-report"),
    ("2023-02-25T05:46+00:00", "2023-02-26T01:28+00:00", 1182, 415, "https://solana.com/news/02-25-23-solana-mainnet-beta-outage-report"),
    ("2024-02-06T09:53+00:00", "2024-02-06T14:57+00:00", 304, 570, "https://medium.com/@jeff.washington/2024-02-06-solana-mainnet-beta-outage-report-619bd75b3ce0"),
]
CONTINENTS = {"EU": "Europe", "NA": "North America", "AS": "Asia", "SA": "South America", "AF": "Africa", "OC": "Oceania"}      # "NA" is an empty cell for pandas and R
TABLES["validators"][2].update({**{column: text for column, text in CARD.values()}, "client": "validator client", "version": "its version"})


# ----- rows -----

def periods(records, chain, own):
    """[(document in the form of trends.json, name of the source)], the oldest first"""
    return [(records, "records"), (chain, "chain"), (own, "sonda")]


def network(documents, flow=None, blocks=None):
    """flow: stake_flow.json, blocks: of income.json"""
    def of(doc, key, epoch):
        line = (doc or {}).get(key)                          # the file of an older version has no such line until it is written again
        return line[epoch - doc["from_epoch"]] if line and doc["from_epoch"] <= epoch <= doc["to_epoch"] else None

    for doc, source in documents:
        line = lambda key, i: (doc["lines"].get(key) or {i: None})[i]
        for i, (epoch, date) in enumerate(zip(doc["epochs"], doc["dates"])):
            centre = line("centre", i) or (None, None)
            yield (epoch, date, *(line(key, i) for key in ("validators", "stake_sol", "nakamoto_validator", "nakamoto_provider", "nakamoto_country", "nakamoto_city", "hhi_validator", "hhi_provider", "hhi_country", "shared_fate")),
                   *centre, line("half_km", i), line("located_stake_pct", i), source,
                   of(blocks, "fees_sol", epoch), of(blocks, "fees_sol_a_day", epoch), of(flow, "coming_sol", epoch), of(flow, "leaving_sol", epoch), of(blocks, "sol_usd", epoch))


def shares(documents, kind, cells):
    """The rows of one group of trends.json. cells: name of the group -> cells of the table"""
    for doc, source in documents:
        groups, whole = doc["by"].get(kind) or {}, doc["lines"]["located_stake_pct"]
        unsure = doc["meta"].get("unsure") if kind == "client" else None
        for i, (epoch, date) in enumerate(zip(doc["epochs"], doc["dates"])):
            rows = [(name, group["stake_pct"][i], group["validators"][i]) for name, group in groups.items() if group["stake_pct"][i] is not None and (group["validators"][i] or group["stake_pct"][i])]
            if unsure and unsure["from_epoch"] <= epoch <= unsure["to_epoch"]:
                rows.append((" or ".join(unsure["clients"]), unsure["together_pct"][epoch - unsure["from_epoch"]], None))
            rest = (100 if kind == "client" else whole[i]) - sum(r[1] for r in rows)
            if rest >= 0.01 and rows:
                rows.append(("(others)", round(rest, 2), None))
            for name, stake, count in sorted(rows, key=lambda r: (r[0] == "(others)", -r[1], r[0])):
                yield (epoch, date, *cells(name), stake, count, source)


def country(code):
    return (None, "(others)", None) if code == "(others)" else (code, analyzer.country_name_from_code(code), CONTINENTS.get(analyzer.continent_from_code(code)))


def city(name):
    return (name, None) if name == "(others)" else tuple(name.rsplit(", ", 1))


def validators(cards, full):
    """cards: cards.json, full: records of validators.json"""
    known = lambda x: None if str(x).lower() == "unknown" else x
    software = {r.get("vote_account"): (known(r.get("client_type")), known(r.get("version"))) for r in full}
    for row in cards["rows"]:
        card = dict(zip(cards["fields"], row))
        yield (*(card.get(key) for key in CARD), *software.get(card["vote"], (None, None)))


def stays(before, now):
    """before: past_stays.json, now: moves.json. Who was in the same place when our own snapshots began has one stay, not two."""
    days = {**dict(zip(before["epochs"], before["dates"])), **dict(zip(now["epochs"], now["dates"]))}
    place = lambda doc, k: tuple(doc["places"][k].get(x) for x in ("provider", "country_code", "city"))
    at = {place(doc, k): (p.get("lat"), p.get("lon")) for doc in (before, now) for k, p in enumerate(doc["places"])}
    for vote in dict.fromkeys([*now["stays"], *before["stays"]]):
        line = [[a, b, place(before, k)] for a, b, k in before["stays"].get(vote, ())]
        for a, b, k in now["stays"].get(vote, ()):
            if line and line[-1][1] is None and line[-1][2] == place(now, k):
                line[-1][1] = b if b is not None else "now"
            else:
                if line and line[-1][1] is None:
                    line[-1][1] = before["epochs"][-1]
                line.append([a, b if b is not None else "now", place(now, k)])
        for a, b, where in line:
            last = before["epochs"][-1] if b is None else None if b == "now" else b
            yield (vote, a, last, days[a], days.get(last), *where, *at[where], a == before["epochs"][0])


def commissions(record, days):
    for vote, v in record["validators"].items():
        for key, name in (("commission", "inflation"), ("mev_commission", "mev")):
            for epoch, a, b in v.get(key) or ():
                yield vote, epoch, days.get(epoch), name, a, b


def outages(before, now):
    stamp = lambda ts: datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="minutes")
    towns = lambda event: "; ".join(f"{c['city']}, {c['country_code']}" for c in event["cities"])
    told = lambda event: ((event.get("announced") or {}).get("kind"), (event.get("announced") or {}).get("url"))
    out = [(e["from"], e["to"], e["provider"], towns(e), e["validators"], e["of"], e["stake_pct"], e["minutes_of_votes"], "credits", *told(e)) for e in before["events"]]
    for e in now["events"]:
        whole = e.get("chain")                                            # counted from the vote credits, because we saw only a part of it
        start = (whole or {}).get("start", e["start"])
        if whole:
            row = (whole["validators"], sum(n["of"] for n in whole["networks"]), whole["stake_pct"], whole["minutes_of_votes"], "both")
        else:
            row = (e["validators"], e["of"], e["stake_pct"], e["minutes"], "minute")
        out.append((stamp(start), stamp(start + 60 * (whole or e)["minutes"]), e["provider"], towns(whole or e), *row, *told(e)))
    return sorted(out, key=lambda r: r[:3])


def halts(documents):
    """documents: {cluster: halts.json}"""
    stamp = lambda ts: datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="minutes")
    rows = [("mainnet-beta", *stop) for stop in STOPS]
    rows += [(cluster, stamp(h["start"]), stamp(h["end"]), h["minutes"], h.get("epoch"), None) for cluster, doc in documents.items() for h in doc["halts"]]
    return sorted(rows, key=lambda r: r[:2])


def gates(opened):
    return sorted(((g["id"], "; ".join(g["simds"]), g["title"], g["epoch"], g["date"], g["ready_pct"]) for g in opened), key=lambda r: (r[3], r[0]))


# ----- files -----

def cell(x):
    if x is None:
        return ""
    if isinstance(x, bool):
        return "true" if x else "false"
    if isinstance(x, str):
        x = " ".join(x.split())
        return "'" + x if x[:1] in ("=", "+", "-", "@") else x
    return x


def table(name, rows):
    """(text of the file, its entry in index.json)"""
    title, text, columns = TABLES[name]
    out, n, days = io.StringIO(), 0, []
    write = csv.writer(out, lineterminator="\n")
    write.writerow(columns)
    when = [i for i, c in enumerate(columns) if c in ("date", "from_date", "begin")]
    for row in rows:
        if len(row) != len(columns):
            raise ValueError(f"{name}: {len(row)} cells for {len(columns)} columns")
        write.writerow(map(cell, row))
        n += 1
        days += [row[i][:10] for i in when if row[i]]
    body = out.getvalue()
    return body, {"name": name, "file": f"datasets/{name}.csv", "title": title, "description": text, "rows": n, "bytes": len(body.encode()),
                  "from": min(days, default=None), "to": max(days, default=None), "columns": [{"name": c, "description": d} for c, d in columns.items()]}


def build(docs):
    """({name: text}, index). docs: {"records", "chain", "trends", "stays", "moves", "record", "past_outages", "outages", "halts", "opened", "flow", "blocks", "cards", "validators"},
    what is missing gives no table"""
    have = lambda *keys: all(docs.get(k) is not None for k in keys)
    files, entries = {}, []
    history = periods(docs["records"], docs["chain"], docs["trends"])
    days = {e: d for doc, _ in history for e, d in zip(doc["epochs"], doc["dates"])}
    for a, b in zip(sorted(days), sorted(days)[1:]):                      # an epoch without a snapshot began somewhere between its neighbours
        first, last = (datetime.fromisoformat(days[e]) for e in (a, b))
        days.update({e: (first + (last - first) * (e - a) / (b - a)).date().isoformat() for e in range(a + 1, b)} if b - a <= 5 else {})
    plan = {
        "network": lambda: network(history, docs.get("flow"), docs.get("blocks")), "providers": lambda: shares(history, "provider", lambda name: (name,)), "countries": lambda: shares(history, "country", country),
        "cities": lambda: shares(history[1:], "city", city), "clients": lambda: shares(history[1:], "client", lambda name: (name,)),
        "validators": lambda: validators(docs["cards"], docs["validators"]) if have("cards", "validators") else None,
        "validator_places": lambda: stays(docs["stays"], docs["moves"]), "commissions": lambda: commissions(docs["record"], days),
        "outages": lambda: outages(docs["past_outages"], docs["outages"]), "halts": lambda: halts(docs["halts"]), "feature_gates": lambda: gates(docs["opened"]) if have("opened") else None}
    for name in TABLES:
        rows = plan[name]()
        if rows is not None:
            files[name], entry = table(name, rows)
            entries.append(entry)
    meta = {"cluster": "mainnet-beta", "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "epoch": docs["trends"]["epochs"][-1], "credit": CREDIT, "contains": CONTAINS,
            "more": "https://github.com/SolyaUk/sonda#readme"}
    return files, {"meta": meta, "datasets": entries}


def documents(data, past, spots, trends=None, moves=None, record=None, outages=None):
    """docs for build() from the data folder of the service. past: epochs.past, spots: epochs.atlas()"""
    mine = Path(data) / "epochs" / "mainnet-beta"

    def read(path, key=None):
        try:
            doc = json.loads(Path(path).read_text(encoding="utf-8"))
            return doc[key] if key else doc
        except (OSError, ValueError, KeyError):
            return None

    places = past("stays")
    for p in places["places"]:
        p["lat"], p["lon"] = spots.get((p["country_code"], p["city"])) or (None, None)
    return {"records": past("since_2021"), "chain": past("trends"), "trends": trends or read(mine / "trends.json"), "stays": places, "moves": moves or read(mine / "moves.json"),
            "record": record or read(mine / "record.json"), "past_outages": past("outages"), "outages": outages or read(mine / "outages.json"),
            "halts": {path.parent.name: doc for path in sorted((Path(data) / "epochs").glob("*/halts.json")) if (doc := read(path))}, "opened": read(mine / "releases.json", "opened"),
            "flow": stake_flow.Flow(data).read({}), "blocks": read(mine / "income.json", "blocks") or income.every_block({}, {}, income.past_blocks()),       # the first hour
            "cards": read(Path(data) / "current" / "mainnet-beta" / "cards.json"), "validators": read(Path(data) / "current" / "mainnet-beta" / "validators.json", "records")}


def publish(docs, config, memory):
    """Uploads all tables and the index. Returns (number of files, [why one has failed])"""
    import series_upload
    files, index = build(docs)
    sent, failed = series_upload.send(files, "datasets/", memory, config, "csv")
    more, bad = series_upload.send({"index": index}, "datasets/", Path(memory).with_name("datasets_index_uploaded.json"), config)
    return sent + more, failed + bad


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, type=Path); ap.add_argument("--out", required=True, type=Path)
    args = ap.parse_args()
    import epochs
    files, index = build(documents(args.data, epochs.past, epochs.atlas()))
    args.out.mkdir(parents=True, exist_ok=True)
    for name, text in files.items():
        (args.out / f"{name}.csv").write_text(text, encoding="utf-8")
    (args.out / "index.json").write_text(json.dumps(index, indent=1, ensure_ascii=False), encoding="utf-8")
    for entry in index["datasets"]:
        logger.info(f"{entry['file']}: {entry['rows']} rows, {entry['bytes'] // 1024} KB, {entry['from']} to {entry['to']}")


if __name__ == "__main__":
    main()
