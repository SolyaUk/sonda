#!/usr/bin/env python3
"""
past_from_chain.py - where the validators of mainnet stood before SONDA was there (v1.2, 2026-12-25)

SONDA has snapshots of its own since 24 April 2026, epoch 961. The ValidatorHistory program of Jito writes down for
every validator and epoch, among other things, its stake, its address in gossip and its client, and keeps the last
512 epochs: on 25 December 2026 back to epoch 613, 9 May 2024. This program turns that into providers, countries,
cities and clients, epoch by epoch, once. One epoch a day falls out of the account, so it cannot be done again later
for the whole time; the results are kept in past/ and epochs.py publishes them:

  past/trends.json.gz      as trends.json, epochs 613..960 -> epochs/mainnet-beta/past.json
  past/stays.json.gz       where everybody stood and until when -> epochs/mainnet-beta/past_stays.json
  past/voted.json.gz       the epochs in which everybody voted -> epochs/mainnet-beta/past_voted.json
  past/providers.json.gz   the years before for the files of the providers (provider_series.py)
  past/versions.json.gz    how much of the stake ran which release (release_history.py)
  past/addresses.json.gz   the addresses of the first month of our own snapshots, which had none (epochs.py)

A validator at the address at which our own snapshots know it is the same server, so it stands where they say, and with
the same provider: networks change their owners and names. How any other address becomes a place:
  provider   the network that announced it in that month (iptoasn.com, public domain), under the name that SONDA uses
             for this network today
  country,   what our own snapshots say about the same address, or about its /24 when all known addresses there are in
  city       one place (many of them were proven by ping since), otherwise the DB-IP Lite table of that month; then the
             proven neighbours and the only site of the provider in that country correct the city, see proven_places.py
  client     the number of the client in gossip, the same list as in the analyzer

An epoch without an address or a client (all of 645, 666, 825 and 826, single entries elsewhere) has those of the epoch
before. Whoever is back at the very same address within a week or so has not moved: it was a spare server, or the
provider changed the addresses for a while, as TeraSwitch did for 18 validators from 18 to 26 January 2026.

How good it is, measured by --check on the epochs that SONDA has seen itself, without what it knows about the address
in question: the provider is right for 99.3 to 100% of the stake, the country for 98.1 to 99.7%, the city for 96.6 to 98%.

Who is missing: nobody lists a vote account that was closed, but its history stays on the chain, for whoever knows the
address. 730 of them were found, with the addresses from public archives of that time (github.com/marinade-finance,
staking-status and delegation-strategy-pipeline) and from our own snapshots; a longer list comes from the server, see --also.
The program also wrote down the rank of every validator by stake, so the gaps between the ranks say how many are still
missing (lines.unnamed) and about how much stake they had (covered_stake_pct): nobody until early 2025, at most ten
validators and 0.35% of the stake later in 2025, nobody since April 2026. The gaps can be trusted: before the closed ones
were found they said 329 for May 2024 and 143 for January 2025, and 321 and 156 turned up.

Who counts as a validator (lines.validators): whoever voted in that epoch, and the few who are missing. Stake can stay for
months with somebody who has stopped, and in some epochs the program wrote down more of these than in others. For epoch
961 that makes 756, our own snapshot of that day has 760.

What is not known: the versions 3.0.14 to 3.1.9 of the Jito client told everybody that they run BAM, with or without
it, so between the epochs that meta.unsure names there is no figure for Jito and JitoBAM, only for both together.

Needs: maxminddb, a copy of the database, npm packages of github.com/sapics/ip-location-db (old versions stay in the
registry), and an RPC node that gives getVoteAccounts and accounts of 65 KB.

  past_from_chain.py --db timeseries.db --work DIR [--rpc URL] [--watched geo.json] [--also closed.json] [--check]

--watched is the file of geo_watch.py from the server, sonda_data/watch/geo.json.
--also names closed vote accounts: epochs/mainnet-beta/closed_accounts.json of source_watch.py, or a plain list.
"""

import argparse
import bisect
import csv
import functools
import gzip
import io
import json
import logging
import pickle
import re
import socket
import sqlite3
import struct
import sys
import tarfile
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "analyzer"), str(HERE)]
import epochs                                                             # noqa: E402
import provider_series                                                    # noqa: E402
import solana_analyzer as analyzer                                        # noqa: E402
import steward_rules as chain                                             # noqa: E402
import upgrades                                                           # noqa: E402
import validator_age                                                      # noqa: E402
import validator_series                                                   # noqa: E402

logger = logging.getLogger("past")
CLUSTER_HISTORY = "2FC547gLsf91DH83Ajs8xU32V18gNz5NEvdkSSptZ7t7"
NO_ADDRESSES = 961, 977           # epochs whose snapshots of ours have no addresses
REGISTRY = "https://registry.npmjs.org/@ip-location-db/"
NETWORKS, PLACES = "iptoasn-asn", ("dbip-city-mmdb", "dbip-city")        # the second one for the months before August 2024
ENTRY = struct.Struct("<QHHIBBBBH4sBBI96x")     # stake, epoch, MEV commission, credits, commission, client, version, address, .., .., rank
NO_ADDRESS = (b"\xff" * 4, b"\0" * 4)
GAP, BACK = 5, 8                                  # epochs
JITO, BAM, NOT_BAM = 1, 6, ((3, 0, 14), (3, 1, 9))   # numbers of the clients, and the versions that say BAM without it
AGREE = 0.8                                       # a /24 counts as one place when so many of its known addresses are there
NAMES = {                                         # networks that no validator uses any more, or that changed their name
    54825: "Equinix Metal", 199610: "Marbis", 1828: "Unitas Global", 44066: "firstcolo", 19527: "Google Cloud", 20773: "GoDaddy",
    215457: "DCS", 51369: "Fiord", 28917: "Fiord", 61003: "GlobalTeleHost", 35598: "Inetcom", 25248: "Bluetone", 22439: "Perfect International",
    40339: "Jump Trading", 400309: "Vault Host", 397086: "Vault Host", 46573: "Vault Host", 48314: "IP-Projects", 20485: "TransTelecom",
    16143: "Radionet", 49981: "Worldstream", 16019: "Vodafone", 49505: "Selectel", 152117: "Edgevana", 35592: "Coolhousing", 46346: "Orangefin",
    40676: "Psychz Networks", 212027: "PebbleHost", 42831: "UK Dedicated Servers", 26548: "PureVoltage", 47692: "Nessus", 31034: "Aruba",
    56655: "GigaHost", 55286: "ServerMania", 202656: "XServer", 27566: "Equinix",
    # before May 2024, for past_from_records.py
    12430: "Vodafone", 14576: "Hosting Solutions", 15598: "IP Exchange", 11404: "Wave", 201730: "DataSpring", 56694: "SmartApe", 29182: "FirstVDS",
    13830: "Nexril", 3255: "UARNet", 13737: "Incx", 396477: "DNS Networks", 59577: "LinkCom", 41668: "ER-Telecom", 59713: "ER-Telecom",
    41661: "ER-Telecom", 51604: "ER-Telecom", 56981: "ER-Telecom", 35320: "Eurotranstelecom", 39927: "E-Light Telecom", 20278: "Nexeon",
    30823: "aurologic", 33438: "StackPath", 138982: "China Telecom", 23881: "UDomain", 15440: "Baltneta", 2588: "Latnet", 50304: "Blix",
    26914: "Synoptek", 57487: "Mixtelecom", 28725: "CETIN", 5610: "O2 Czech Republic", 50867: "Hostkey", 3216: "Beeline", 12212: "Ravand",
    133296: "Web Werks", 55081: "24Shells", 8220: "Colt", 37963: "Alibaba Cloud", 4766: "Korea Telecom", 12389: "Rostelecom", 12876: "Scaleway",
    54600: "Peg Tech", 209: "Lumen", 136958: "China Unicom", 399820: "Atomic Networks", 200000: "Hosting Ukraine", 21127: "TransTelecom",
    397373: "H4Y Technologies", 22612: "Namecheap", 212853: "RedFoxCloud", 8560: "IONOS", 39737: "Prime Telecom", 27176: "DataWagon",
    49453: "Global Layer", 20055: "Ziply Fiber",
}


class Entry:
    __slots__ = ("stake", "client", "version", "address", "credits", "commission", "mev", "rank")

    def __init__(self, stake, mev, credits, commission, client, version, address, rank):
        self.stake, self.client, self.address = stake if stake != chain.NONE64 else 0, client, None if address in NO_ADDRESS else address
        self.version = version
        self.credits, self.commission = None if credits == chain.NONE32 else credits, None if commission > 100 else commission
        self.mev, self.rank = None if mev > 10000 else mev, None if rank == chain.NONE32 else rank


# ----- 1. the accounts -----

def histories(work, rpc, also=()):
    """({vote: account}, ClusterHistory). Hundreds of megabytes; public nodes want pauses, so what has come is kept.
    also: vote accounts that nobody lists any more, because they are closed. Their history stays."""
    path = work / "histories.pkl"
    kept = pickle.loads(path.read_bytes()) if path.exists() else {"accounts": {}, "none": set(), "cluster": None}
    ask = lambda method, params: requests.post(rpc, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=120).json()["result"]
    if kept["cluster"] is None:
        import base64
        kept["cluster"] = base64.b64decode(ask("getAccountInfo", [CLUSTER_HISTORY, {"encoding": "base64"}])["value"]["data"][0])
        sets = ask("getVoteAccounts", [{"keepUnstakedDelinquents": True}])
        kept["votes"] = [v["votePubkey"] for v in sets["current"] + sets["delinquent"]]
    kept["votes"] = list(dict.fromkeys([*kept["votes"], *also]))
    left, refused = [v for v in kept["votes"] if v not in kept["accounts"] and v not in kept["none"]], 0
    while left:
        try:
            got = validator_age.fetch_vh_accounts(rpc, left[:10])
        except Exception as e:                    # the text of the error can contain the key of the node
            refused += 1
            logger.info(f"{type(e).__name__}, {len(left)} accounts left")
            time.sleep(min(60, 3 * refused))
            continue
        kept["accounts"].update({v: raw for v, raw in got.items() if raw})
        kept["none"].update(v for v, raw in got.items() if not raw)
        left, refused = left[10:], 0
        if len(left) % 500 < 10:
            path.write_bytes(pickle.dumps(kept))
            logger.info(f"{len(kept['accounts'])} accounts, {len(left)} to ask for")
        time.sleep(0.5)
    path.write_bytes(pickle.dumps(kept))
    return kept["accounts"], kept["cluster"]


def entries(raw):
    """{epoch: Entry} of one account. What was not written down in an epoch is taken from the nearest one, at most GAP away."""
    out = {}
    for x in ENTRY.iter_unpack(raw[chain.HISTORY_AT:chain.HISTORY_AT + chain.HISTORY_LEN * chain.ROW]):
        stake, epoch, mev, credits, commission, client, major, minor, patch, address, _, _, rank = x
        if epoch != chain.NONE16:
            out[epoch] = Entry(stake, mev, credits, commission, client, (major, minor, patch), address, rank)
    told = [e for e in sorted(out) if out[e].address]
    for epoch, e in out.items():
        if not e.address and told:
            near = min(told, key=lambda t: (abs(t - epoch), t))
            if abs(near - epoch) <= GAP:
                e.address, e.client, e.version = out[near].address, out[near].client, out[near].version
    runs = []
    for epoch in sorted(out):
        if runs and runs[-1][0] == out[epoch].address:
            runs[-1][1].append(epoch)
        else:
            runs.append([out[epoch].address, [epoch]])
    for (before, _), (_, away), (after, _) in zip(runs, runs[1:], runs[2:]):
        if before == after and before and away[-1] - away[0] < BACK:
            for epoch in away:
                out[epoch].address = before
    return out


# ----- 2. the tables of every month -----

def month(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y%m")


def apart(a, b):
    return abs((int(a[:4]) - int(b[:4])) * 12 + int(a[4:]) - int(b[4:]))


def package(name, version):
    """{file name: content} of a package in the npm registry."""
    r = requests.get(f"{REGISTRY}{name}/-/{name}-{version}.tgz", timeout=600)
    r.raise_for_status()
    plain = lambda content: gzip.decompress(content) if content[:2] == b"\x1f\x8b" else content
    with tarfile.open(fileobj=io.BytesIO(r.content), mode="r:gz") as t:
        return {m.name.split("/")[-1]: plain(t.extractfile(m).read()) for m in t if m.isfile() and "ipv4" in m.name and "num" not in m.name}


def tables(name):
    """{month: its first version}"""
    out = {}
    for v in requests.get(REGISTRY + name, timeout=120).json()["versions"]:
        found = re.search(r"\.(20\d{4})\d{4,}$", v)
        if found:
            out.setdefault(found.group(1), v)
    return out


number = lambda address: struct.unpack(">I", address)[0]


class Networks:
    """Which network announced an address in a month."""

    def __init__(self, work):
        self.folder, self.tables = work / "networks", {}
        self.folder.mkdir(parents=True, exist_ok=True)
        self.known = tables(NETWORKS) if not any(self.folder.iterdir()) else {p.name[:6]: None for p in self.folder.iterdir()}

    def table(self, key):
        if key not in self.tables:
            path = self.folder / f"{key}.csv.gz"
            if not path.exists():
                path.write_bytes(gzip.compress(next(iter(package(NETWORKS, self.known[key]).values()))))
            starts, ends, networks = [], [], []
            with gzip.open(path, "rt") as f:
                for start, end, asn, _ in csv.reader(f):
                    starts.append(number(socket.inet_aton(start))); ends.append(number(socket.inet_aton(end))); networks.append(int(asn))
            self.tables[key] = starts, ends, networks
        return self.tables[key]

    @functools.lru_cache(None)
    def of(self, address, when):
        """The network, from the nearest month in which anybody announced the address."""
        x = number(address)
        for key in sorted(self.known, key=lambda k: apart(k, when))[:7]:
            starts, ends, networks = self.table(key)
            i = bisect.bisect_right(starts, x) - 1
            if i >= 0 and ends[i] >= x:
                return networks[i]
        return None


def locations(work, wanted):
    """{month: {address: (country, city, latitude, longitude)}} from the DB-IP Lite tables. wanted: {month: {address}}"""
    import maxminddb
    path = work / "locations.pkl"
    out = pickle.loads(path.read_bytes()) if path.exists() else {}
    have = {}
    for when in sorted(m for m in wanted if not wanted[m] <= set(out.get(m, ()))):
        have = have or {name: tables(name) for name in PLACES}
        name, key = min(((n, k) for n in PLACES for k in have[n]), key=lambda x: (apart(x[1], when), PLACES.index(x[0])))
        content, found = next(iter(package(name, have[name][key]).items()))[1], {}
        if name == PLACES[0]:
            (work / "table.mmdb").write_bytes(content)
            with maxminddb.open_database(str(work / "table.mmdb")) as table:
                for a in wanted[when]:
                    r = table.get(socket.inet_ntoa(a)) or {}
                    found[a] = r.get("country_code"), r.get("city"), r.get("latitude"), r.get("longitude")
        else:
            todo = sorted(wanted[when], key=number)
            for r in csv.reader(io.StringIO(content.decode())):
                while todo and number(todo[0]) < number(socket.inet_aton(r[0])):
                    todo.pop(0)
                while todo and number(todo[0]) <= number(socket.inet_aton(r[1])):
                    found[todo.pop(0)] = r[2], r[5], r[7], r[8]
        out[when] = found
        path.write_bytes(pickle.dumps(out))
        logger.info(f"{when}: {len(found)} addresses in {name} of {key}")
    return out


# ----- 3. from an address to a place -----

class Places:
    def __init__(self, names, networks, tables, own, table, proven):
        """own: Cluster of epochs.py, our own snapshots. Until 25 May 2026 they have no addresses, table has them.
        proven: Places of proven_places.py"""
        self.names, self.networks, self.tables, self.proven = names, networks, tables, proven
        self.known, self.near, self.servers = {}, defaultdict(Counter), {}
        for epoch, rows in zip(own.epochs, own.rows):
            for vote, r in rows.items():
                around = [getattr(table.get(vote, {}).get(e), "address", None) for e in (epoch - 1, epoch, epoch + 1)]
                address = socket.inet_aton(r.ip) if r.ip else around[1] if len(set(around)) == 1 else None
                if address and r.place:
                    self.known.setdefault(address, r.place)          # the first word: the address can have moved since
                    self.servers.setdefault((vote, address), r.place)
        for address, place in self.known.items():
            self.near[address[:3]][place] += 1

    @functools.lru_cache(None)
    def provider(self, network, city):
        for key in (f"AS{network}_{city}", f"AS{network}_{self.names.city(city or '')}", f"AS{network}"):
            name = (self.names.dc.get(key) or {}).get("display_name")
            if name:
                return name
        return NAMES.get(network) or f"AS{network}"

    @functools.lru_cache(None)
    def metro(self, city, country, latitude, longitude):
        return self.names.metros.of(city, country, *(float(x) if x else None for x in (latitude, longitude)))

    def neighbours(self, address, blind):
        """The place that at least AGREE of the known addresses in the same /24 share."""
        seen = Counter(self.near.get(address[:3]) or ())
        if blind and address in self.known:
            seen[self.known[address]] -= 1
        where = Counter()
        for place, n in seen.items():
            where[place[1:]] += n
        (best, n), = where.most_common(1) or ((None, 0),)
        if not n or n < AGREE * sum(where.values()):
            return None, None
        return max((p for p in seen if p[1:] == best), key=seen.get)[0], best

    @functools.lru_cache(None)
    def of(self, address, when, blind=False):
        """(provider, country, city). blind: without what our snapshots say about this very address."""
        country, city, latitude, longitude = self.tables[when].get(address) or (None,) * 4
        network, (host, place) = self.networks.of(address, when), self.neighbours(address, blind)
        if address in self.known and not blind:
            host, place = self.known[address][0], self.known[address][1:]
        provider = self.provider(network, city) if network else host or "Unknown"
        if provider.startswith("AS") and host:            # a network without a name whose neighbours have one
            provider = host
        if not place:
            place = (country, self.metro(city or "", country, latitude, longitude)) if country else None
        return (provider, *self.proven.then(socket.inet_ntoa(address), provider, *place, blind=blind)) if place else None


# ----- 4. epochs as epochs.py knows them -----

class Past(epochs.Cluster):
    def __init__(self, table, starts, places, first, last, blind=False):
        """table: {vote: {epoch: Entry}}"""
        self.cluster, self.genesis = "mainnet-beta", None
        self.epochs, self.dates, self.snaps, self.rows, self.covered, self.unsure, self.unnamed = [], [], [], [], [], [], []
        for epoch in range(first, last + 1):
            here = {vote: rows[epoch] for vote, rows in table.items() if epoch in rows and rows[epoch].stake}
            found, missing, lost = sum(e.stake for e in here.values()), *gaps(here.values())
            when, rows, unsure = month(starts[epoch]), {}, sum(e.stake for e in here.values() if e.client == BAM and NOT_BAM[0] <= e.version <= NOT_BAM[1])
            for vote, e in here.items():
                if not (e.credits or e.address):                     # nothing but stake that somebody has forgotten
                    continue
                address = socket.inet_ntoa(e.address) if e.address else None
                place = (not blind and places.servers.get((vote, e.address)) or places.of(e.address, when, blind)) if e.address else None
                rows[vote] = epochs.Row(None, address, place, 100 * e.stake / found,
                                        analyzer.CLIENT_ID_BY_CODE.get(e.client, "Unknown"), False, e.commission, e.mev)
            if unsure > 0.02 * found:
                self.unsure.append(epoch)
            self.epochs.append(epoch); self.rows.append(rows); self.covered.append(round(100 * found / (found + lost), 2))
            self.dates.append(datetime.fromtimestamp(starts[epoch], timezone.utc).isoformat())
            self.unnamed.append(missing)
            self.snaps.append({"validators": {"active": sum(1 for e in here.values() if e.credits) + missing}, "stake": {"total_active_lamports": found + lost}})
        self.settle()


def voted(table, first, last):
    """{vote: [[first epoch, last epoch], ...]}: when everybody voted. Whoever was off for a whole epoch has no credits in it."""
    out = {}
    for vote, rows in table.items():
        for epoch in sorted(e for e, x in rows.items() if first <= e <= last and x.stake and x.credits):
            if vote in out and out[vote][-1][1] == epoch - 1:
                out[vote][-1][1] = epoch
            else:
                out.setdefault(vote, []).append([epoch, epoch])
    return out


def versions(table, starts, first, last):
    """How much of the stake ran which release, epoch by epoch: {"agave 3.1.13": %}, Frankendancer under the number of the Agave
    inside. What is missing to 100% did not tell: until August 2026 every Firedancer called itself 0.1.1."""
    out = {"epochs": list(range(first, last + 1)), "dates": [], "software": []}
    for epoch in out["epochs"]:
        here = [rows[epoch] for rows in table.values() if epoch in rows and rows[epoch].stake]
        found, line = sum(e.stake for e in here), Counter()
        for e in here:
            side, r = upgrades.software(analyzer.CLIENT_ID_BY_CODE.get(e.client, "Unknown"), ".".join(map(str, e.version)))
            if r and e.version[0] != 255:         # 255 = nothing was written down
                line[f"{side} {r[0]}.{r[1]}.{r[2]}"] += 100 * e.stake / found
        out["dates"].append(datetime.fromtimestamp(starts[epoch], timezone.utc).strftime("%Y-%m-%d"))
        out["software"].append({k: round(x, 3) for k, x in line.most_common() if x >= 0.001})
    return out


def unnamed(entries):
    """The stake of everybody who is missing, one number each: as much as their neighbours have in the list of the ranks."""
    ranks = sorted((e.rank, e.stake) for e in entries if e.rank is not None)
    if not ranks:
        return []
    top = max((r for r, stake in ranks if stake >= 1000 * 10**9), default=0)      # far down the ranks mean nothing
    out = [ranks[0][1]] * ranks[0][0]
    for (a, more), (b, less) in zip(ranks, ranks[1:]):
        if b <= top:
            out += [(more + less) // 2] * (b - a - 1)
    return out


def gaps(entries):
    """(how many validators are missing, about how much stake they had), from the ranks that nobody has."""
    missing = unnamed(entries)
    return len(missing), sum(missing)


def addresses(table, first, last):
    """{vote: [[first epoch, last epoch, address], ...]} of these epochs."""
    out = {}
    for vote, rows in table.items():
        line = []
        for epoch in range(first, last + 1):
            address = getattr(rows.get(epoch), "address", None)
            if not address:
                continue
            address = socket.inet_ntoa(address)
            if line and line[-1][1] == epoch - 1 and line[-1][2] == address:
                line[-1][1] = epoch
            else:
                line.append([epoch, epoch, address])
        if line:
            out[vote] = line
    return out


class NoUptime:
    """Nobody has looked at that time, so provider_series.py finds no answer."""

    def __init__(self, starts):
        self.starts, self.now = starts, starts[-1]

    def dark(self, vote):
        return [], []

    def lost(self, a, b):
        return 0


def check(table, starts, places, own):
    """Places rebuilt without what is known about the address itself, against our own snapshots."""
    for epoch in range(own.epochs[0], own.epochs[-1] + 1, 20):
        if epoch not in own.epochs:
            continue
        right, seen = Counter(), 0
        for vote, r in own.rows[own.epochs.index(epoch)].items():
            e = table.get(vote, {}).get(epoch)
            if not e or not e.address or not r.place or not r.stake or r.ip and r.ip != socket.inet_ntoa(e.address):
                continue                          # not known to both, or moved during the epoch
            found = places.of(e.address, month(starts[epoch]), True) or (None,) * 3
            seen += r.stake
            for what, a, b in zip(("provider", "country", "city"), found, r.place):
                right[what] += r.stake * (a == b)
        logger.info(f"epoch {epoch}: {seen:.1f}% of the stake compared, right for " + ", ".join(f"{k} {100 * x / seen:.1f}%" for k, x in right.items()))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True); ap.add_argument("--work", required=True, type=Path)
    ap.add_argument("--rpc", default="https://solana-rpc.publicnode.com"); ap.add_argument("--out", type=Path, default=HERE / "past")
    ap.add_argument("--watched", type=Path, help="geo.json of geo_watch.py: what is proven by ping")
    ap.add_argument("--also", type=Path, action="append", default=[], help="JSON with closed vote accounts: a list, or closed_accounts.json of source_watch.py")
    ap.add_argument("--check", action="store_true", help="compare with our own snapshots and stop")
    args = ap.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)

    closed = [json.loads(path.read_text()) for path in args.also]
    accounts, cluster = histories(args.work, args.rpc, [vote for x in closed for vote in (x["votes"] if isinstance(x, dict) else x)])
    starts, table = validator_series.epoch_starts(cluster), {vote: entries(raw) for vote, raw in accounts.items()}
    names = epochs.Names(analyzer, HERE.parent / "analyzer")
    proven, early = epochs.proven(names, analyzer, HERE.parent / "analyzer", args.watched or ""), addresses(table, *NO_ADDRESSES)
    own = epochs.Cluster(sqlite3.connect(f"file:{args.db}?mode=ro", uri=True), "mainnet-beta", names, proven, early)
    first, last = min(e for rows in table.values() for e in rows if e in starts), own.epochs[0] - 1
    wanted = defaultdict(set)
    for rows in table.values():
        for epoch, e in rows.items():
            if e.stake and e.address and epoch in starts:
                wanted[month(starts[epoch])].add(e.address)
    places = Places(names, Networks(args.work), locations(args.work, wanted), own, table, proven)
    if args.check:
        return check(table, starts, places, own)

    past = Past(table, starts, places, first, last)
    note = {"source": "chain", "own_from_epoch": own.epochs[0]}
    trends = past.trends(analyzer, epochs.atlas())
    trends["meta"].update(note); trends["lines"].update(covered_stake_pct=past.covered, unnamed=past.unnamed)
    trends["lines"] = {k: v for k, v in trends["lines"].items() if any(x is not None for x in v)}
    if past.unsure:
        both, a, b = [trends["by"]["client"][analyzer.CLIENT_ID_BY_CODE[n]] for n in (JITO, BAM)], past.unsure[0], past.unsure[-1]
        span = range(a - first, b - first + 1)
        trends["meta"]["unsure"] = {"from_epoch": a, "to_epoch": b, "clients": [analyzer.CLIENT_ID_BY_CODE[n] for n in (JITO, BAM)],
                                    "together_pct": [round(sum(x["stake_pct"][i] for x in both), 2) for i in span]}
        for x in both:
            for row in x.values():
                row[span.start:span.stop] = [None] * len(span)
    moves = past.moves()
    stays = {k: moves[k] for k in ("meta", "epochs", "dates", "places", "stays")}
    stays["meta"].update(note)
    docs, _ = validator_series.build(accounts, cluster, chain.ALPENGLOW_MIGRATION_EPOCH, max(starts))
    earned = {v: {d["from_epoch"] + k: x for k, x in enumerate(d["performance_pct"]) if x is not None} for v, d in docs.items()}
    files, axis = provider_series.build(past, NoUptime([starts[e] for e in past.epochs]), earned)
    args.out.mkdir(exist_ok=True)
    for name, doc in (("trends", trends), ("stays", stays), ("voted", {"meta": stays["meta"], "voted": voted(table, first, last)}), ("providers", {"axis": axis, "files": files}),
                      ("versions", versions(table, starts, first, last)), ("addresses", early)):
        body = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode()
        (args.out / f"{name}.json.gz").write_bytes(gzip.compress(body, 9, mtime=0))
        logger.info(f"{name}: {len(body) // 1024} KB, packed {(args.out / f'{name}.json.gz').stat().st_size // 1024} KB")
    logger.info(f"epochs {first}..{last}, {len(stays['stays'])} validators, {len(files)} providers, {min(past.covered)}% to {max(past.covered)}% of the stake")


if __name__ == "__main__":
    main()
