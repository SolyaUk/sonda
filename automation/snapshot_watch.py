#!/usr/bin/env python3
"""
snapshot_watch.py - how to get into a cluster today, and who gives a snapshot (v1.2, 2026-12-27)

A node that starts does not replay the chain from its first block. It takes a snapshot of all accounts from
another node and replays only what came after. For that its operator has to know three things, and all of
them change without notice:

  - the shred version, a number that is new after every restart of a cluster: nodes with another one are
    not heard. No document has it; here it is the one that most of the stake runs on, from gossip;
  - entrypoints that answer (the analyzer checks them every cycle). Where the documentation names none, as for
    the community cluster, the ones that people pass on in a chat go silent after a while. But any node in
    gossip can be an entrypoint, so three that are in the cluster the longest and answer like one are listed;
  - whom to take the snapshot from. A starting node asks those that announce an open RPC port in gossip, and
    with --only-known-rpc only the ones that its operator has named with --known-validator. The documentation
    of Agave names a few for every cluster, but does not say whether they are still there.

So every ten minutes these nodes are asked what a starting node would ask them: HEAD /snapshot.tar.bz2 and
/incremental-snapshot.tar.bz2. The answer is a redirect to the newest file, and its name tells the slot and
the hash (Agave: rpc/src/rpc_service.rs, Firedancer: src/discof/backup/fd_snapsv_tile.c). Nothing is
downloaded. Who has no snapshot is asked again after six hours, who does not answer after one hour and then
less and less often.

Nobody can check a snapshot before using it. But all nodes make the full ones at the same slots, and then the
hash has to be the same too, so for every source it is counted how many others have the same file, and how
many have another hash for that slot.

Published as current/<cluster>/snapshots.json, with every node that gives one: all of them announce their
address to the whole cluster themselves, and a starting node picks from the same list. Since v1.1 this is so
on mainnet as well. For a cluster in COUNTED_ONLY only the nodes that the documentation recommends are listed,
the others are counted by city.

Run by run_sonda.py, one thread per cluster. By hand (prints the report, writes and publishes nothing):
  python3 snapshot_watch.py --config config.yaml --cluster testnet
"""

import argparse
import ipaddress
import json
import logging
import os
import re
import socket
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

import requests
import yaml

from vote_watch import Watch, iso

logger = logging.getLogger("snapshot_watch")

POLL_S = 600
ANSWER_S = 4.0                    # for the whole answer of a node, connecting included
AT_ONCE = 24
AGENT = "SONDA (https://sonda.network)"
NOTHING_S = 6 * 3600              # answers, but has no snapshot: asked again after this time
SILENT_S = (3600, 3 * 3600, 6 * 3600)      # does not answer: after the first time, the second, every next one
KEEP_DAYS = 14                    # how long a node is remembered, and its answers by day
SHARE_DAYS = 7                    # gave_pct is over so many days
FRESH_S = 3600                    # "fresh": no more than an hour of blocks to replay
AHEAD_SLOTS = 5000                # a snapshot from the future is not from this chain
MORE = 3                          # so many nodes as entrypoints, where the documentation names none
MORE_ASKED = 12                   # and so many are asked for it at most
DOCS_URL = "https://raw.githubusercontent.com/anza-xyz/docs.anza.xyz/main/src/clusters/available.md"
DOCS_PAGE = "https://docs.anza.xyz/clusters/available"
DOCS_S = 6 * 3600
DOCS_NAMES = {"Mainnet Beta": "mainnet-beta", "Testnet": "testnet", "Devnet": "devnet"}
COUNTED_ONLY = frozenset()        # see above
FULL = re.compile(r"/?snapshot-(\d+)-([1-9A-HJ-NP-Za-km-z]{32,44})\.tar(\.\w+)?$")
INCREMENTAL = re.compile(r"/?incremental-snapshot-(\d+)-(\d+)-([1-9A-HJ-NP-Za-km-z]{32,44})\.tar(\.\w+)?$")


# ---------------------------------------------------------------------------
# One node
# ---------------------------------------------------------------------------
def head(host, port, path, limit=ANSWER_S):
    """(status, headers) of a HEAD request. By hand, because the time limit has to hold for all of it."""
    until = time.monotonic() + limit
    with socket.create_connection((host, port), timeout=limit) as s:
        s.sendall(f"HEAD {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUser-Agent: {AGENT}\r\nAccept: */*\r\nConnection: close\r\n\r\n".encode())
        data = b""
        while b"\r\n\r\n" not in data and len(data) < 16384:
            left = until - time.monotonic()
            if left <= 0:
                raise socket.timeout("no answer in time")
            s.settimeout(left)
            part = s.recv(4096)
            if not part:
                break
            data += part
    first, *rows = data.split(b"\r\n\r\n")[0].decode("latin-1").split("\r\n")
    m = re.match(r"HTTP/1\.[01] (\d{3})", first)
    if not m:
        raise ValueError("not HTTP")
    return int(m.group(1)), {k.strip().lower(): v.strip() for k, _, v in (row.partition(":") for row in rows)}


def file_of(answer, pattern):
    """The match of the file name that a redirect leads to, None if there is no snapshot. Only the name is used, never the address."""
    status, headers = answer
    return pattern.match("/" + headers.get("location", "").rsplit("/", 1)[-1]) if 300 <= status < 400 else None


def size_of(host, port, name):
    status, headers = head(host, port, "/" + name.lstrip("/"))
    size = headers.get("content-length", "")
    return int(size) if status == 200 and size.isdigit() and int(size) > 0 else None


def ask(address, before=None):
    """What a node has: {"kind": "gives", "ms", "full": [slot, hash, bytes], "incremental": [base, slot, hash, bytes] or None},
    or only a kind: "nothing" = it answers and has no snapshot, "silent" = no answer. before: the last row, to ask the size of a file once."""
    host, port = split(address)
    started = time.monotonic()
    try:
        full = file_of(head(host, port, "/snapshot.tar.bz2"), FULL)
    except ValueError:
        return {"kind": "nothing"}
    except OSError:
        return {"kind": "silent"}
    ms = round((time.monotonic() - started) * 1000)
    if not full:
        return {"kind": "nothing"}
    out = {"kind": "gives", "ms": ms, "full": [int(full.group(1)), full.group(2), None], "incremental": None}
    try:
        known = (before or {}).get("full")
        out["full"][2] = known[2] if known and known[:2] == out["full"][:2] and known[2] else size_of(host, port, full.group(0))
        inc = file_of(head(host, port, "/incremental-snapshot.tar.bz2"), INCREMENTAL)
        if inc and int(inc.group(1)) == out["full"][0]:          # one on top of another full snapshot is of no use
            out["incremental"] = [int(inc.group(1)), int(inc.group(2)), inc.group(3), size_of(host, port, inc.group(0))]
    except (OSError, ValueError):
        pass                                                      # the full one is known, that is enough
    return out


def split(address):
    host, _, port = address.rpartition(":")
    return host.strip("[]"), int(port)


def reachable(address):
    """Is it an address of the open internet: nobody makes us ask our own machines."""
    try:
        host, port = split(address)
        return ipaddress.ip_address(host).is_global and 0 < port < 65536
    except ValueError:
        return False


def knock(address):
    """The first thing a starting node asks an entrypoint, over TCP on its gossip port: what is my address, and which shred
    version has the cluster (Agave: net-utils/src/ip_echo_server.rs). The answer to the second, None if there is none.
    The eight ports that it could ask to be tried are all 0, so the other side does nothing more."""
    try:
        with socket.create_connection(split(address), timeout=ANSWER_S) as s:
            s.sendall(bytes(20) + b"\n")
            got = b""
            while len(got) < 27:
                part = s.recv(27 - len(got))
                if not part:
                    break
                got += part
    except OSError:
        return None
    at = 12 if got[4:8] == bytes(4) else 24                       # behind an address of 4 or of 16 bytes
    return int.from_bytes(got[at + 1:at + 3], "little") if got[:4] == bytes(4) and got[at:at + 1] == b"\1" and len(got) >= at + 3 else None


# ---------------------------------------------------------------------------
# The documentation
# ---------------------------------------------------------------------------
def read_docs(text):
    """{cluster: {"genesis", "entrypoints": [...], "validators": [[identity, operator or None], ...]}} from the page "Available Solana Clusters"."""
    out = {}
    for part in re.split(r"^## ", text, flags=re.M)[1:]:
        cluster = DOCS_NAMES.get(part.split("\n", 1)[0].strip())
        ids = list(dict.fromkeys(re.findall(r"--known-validator\s+([1-9A-HJ-NP-Za-km-z]{32,44})", part)))
        if not cluster or not ids:
            continue
        names = {i: name.strip() for i, name in re.findall(r"^- `([1-9A-HJ-NP-Za-km-z]{32,44})` - (.+)$", part, flags=re.M)}
        anza = "Anza" if re.search(r"operated by\s+Anza", part) else None
        genesis = re.search(r"--expected-genesis-hash\s+(\w+)", part)
        out[cluster] = {"genesis": genesis.group(1) if genesis else None, "validators": [[i, names.get(i, anza)] for i in ids],
                        "entrypoints": list(dict.fromkeys(re.findall(r"--entrypoint\s+([\w.-]+:\d+)", part)))}
    return out


# ---------------------------------------------------------------------------
# The report
# ---------------------------------------------------------------------------
def share(row, today):
    """In how many percent of the last days' questions the node gave a snapshot, None after less than an hour."""
    days = [v for d, v in (row.get("days") or {}).items() if days_between(d, today) < SHARE_DAYS]
    asked = sum(v[0] for v in days)
    return round(100 * sum(v[1] for v in days) / asked, 1) if asked >= 6 else None


def days_between(a, b):
    return (datetime.fromisoformat(b) - datetime.fromisoformat(a)).days


def report(cluster, now, tip, slot_ms, genesis, shred, versions, rows, nodes, records, entrypoints, docs, docs_ts, live, total, more=()):
    """The published file. rows: {address: what ask() said and when}, nodes: {address: identity} in gossip now, records: {identity: record of the analyzer}."""
    today = iso(now)[:10]
    giving = {a: r for a, r in rows.items() if r["kind"] == "gives" and a in nodes}
    same = defaultdict(Counter)
    for r in giving.values():
        same[r["full"][0]][r["full"][1]] += 1
    recommended = {i: name for i, name in (docs or {}).get("validators", [])}
    hosts = {f"entrypoint-{n}": host for n, host in enumerate((docs or {}).get("entrypoints", []), 1)}

    def source(address, r):
        identity, rec = nodes[address], records.get(nodes[address]) or {}
        geo, inc, full = rec.get("geolocation") or {}, r["incremental"], r["full"]
        behind = max(0, tip - (inc[1] if inc else full[0]))
        return {"identity": identity, "vote_account": rec.get("vote_account"), "name": rec.get("name"), "role": rec.get("role"), "address": address,
                "provider": geo.get("provider"), "city": geo.get("metro") or geo.get("city"), "country_code": geo.get("country_code"),
                "lat": geo.get("latitude"), "lon": geo.get("longitude"), "version": rec.get("version"), "client": rec.get("client_type"),
                "behind_slots": behind, "behind_min": round(behind * slot_ms / 60000, 1) if slot_ms else None,
                "full_slot": full[0], "full_hash": full[1], "full_bytes": full[2], "incremental_slot": inc[1] if inc else None, "incremental_bytes": inc[3] if inc else None,
                "same_hash": same[full[0]][full[1]] - 1, "other_hash": sum(same[full[0]].values()) - same[full[0]][full[1]],
                "answer_ms": r["ms"], "gave_pct": share(r, today), "since": iso(r["since"]), "asked": iso(r["asked"]), "in_docs": identity in recommended}

    sources = [source(a, r) for a, r in giving.items()]
    sources.sort(key=lambda s: (s["behind_slots"] // 1000, -(s["gave_pct"] or 0), s["answer_ms"]))
    fresh = [s for s in sources if slot_ms and s["behind_slots"] * slot_ms <= FRESH_S * 1000]
    places = {}
    for s in sources:
        p = places.setdefault((s["country_code"], s["city"]), {"city": s["city"], "country_code": s["country_code"], "lat": s["lat"], "lon": s["lon"], "give": 0, "fresh": 0, "behind_slots": s["behind_slots"]})
        p["give"] += 1
        p["fresh"] += s in fresh
        p["behind_slots"] = min(p["behind_slots"], s["behind_slots"])
    by_identity, addresses = {s["identity"]: s for s in sources}, {i: a for a, i in nodes.items()}

    def named(identity, operator):
        """A validator from the documentation: is it still there, and does it help."""
        s, rec, address = by_identity.get(identity), records.get(identity) or {}, addresses.get(identity)
        return {"identity": identity, "operator": operator, "online": bool(rec.get("ip_address")), "rpc": address is not None,
                "gives": True if s else (False if address is None or (rows.get(address) or {}).get("kind") else None), "behind_slots": s["behind_slots"] if s else None}

    if cluster in COUNTED_ONLY:
        sources = [s for s in sources if s["in_docs"]]
    asked = [r for a, r in rows.items() if a in nodes]
    return {"meta": {"generated": iso(now), "cluster": cluster, "every_minutes": POLL_S // 60, "listed": "docs" if cluster in COUNTED_ONLY else "all"},
            "genesis_hash": genesis, "live": live, "slot": tip, "slot_ms": slot_ms,
            "shred_version": shred.get("version"), "shred_since": iso(shred["since"]) if shred.get("since") else None, "shred_versions": versions,
            "entrypoints": [{"host": hosts.get(e["name"]), **e} for e in entrypoints], "more_entrypoints": list(more),
            "docs": {"url": DOCS_PAGE, "read": iso(docs_ts), "same_genesis": docs["genesis"] == genesis,
                     "validators": [named(i, name) for i, name in docs["validators"]]} if docs else None,
            "counts": {"nodes": total, "rpc": len(nodes), "asked": len(asked), "give": len(giving), "fresh": len(fresh),
                       "nothing": sum(r["kind"] == "nothing" for r in asked), "silent": sum(r["kind"] == "silent" for r in asked)},
            "places": sorted(places.values(), key=lambda p: (-p["fresh"], -p["give"], p["behind_slots"])), "sources": sources}


class SnapshotWatch(Watch):

    name_ = "snapshots"
    format_ = 1

    def __init__(self, cluster, rpc_urls, data_dir, stop, publish=None, tell=None, poll_s=POLL_S, persist=True):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.home, self.publish, self.tell = os.path.join(data_dir, "current", cluster), publish, tell
        self.docs, self.docs_ts, self.docs_try = None, 0, 0
        self.reset()

    def reset(self):
        self.rows, self.shred = {}, {}

    def state(self):
        return {"rows": self.rows, "shred": self.shred, "docs": self.docs, "docs_ts": self.docs_ts} if self.shred else None

    def restore(self, doc):
        self.rows, self.shred, self.docs, self.docs_ts = doc["rows"], doc["shred"], doc["docs"], doc["docs_ts"]

    def look_up_docs(self, now):
        if now - self.docs_try < DOCS_S:
            return
        self.docs_try = now
        try:
            r = requests.get(DOCS_URL, timeout=20, headers={"User-Agent": AGENT})
            r.raise_for_status()
            found = read_docs(r.text)
            if not found:
                raise ValueError("the page has another form now")
            self.docs, self.docs_ts = found.get(self.cluster), now
        except (requests.RequestException, ValueError) as e:      # the last one stays
            self.docs_try = now - DOCS_S + 1800
            logger.warning(f"[{self.cluster}] documentation of the clusters: {type(e).__name__}")

    def files(self):
        """{identity: record}, entrypoints and the summary, from the files that the last cycle has written."""
        def read(name):
            with open(os.path.join(self.home, name), encoding="utf-8") as f:
                return json.load(f)

        def rows(name):
            doc = read(name)
            return doc if isinstance(doc, list) else next((v for v in doc.values() if isinstance(v, list)), [])

        records = {r["identity_pubkey"]: r for name in ("rpc.json", "validators.json") for r in rows(name)}
        entrypoints = []
        for r in rows("infrastructure.json"):
            if r.get("role") == "solana-entrypoint":
                e = r.get("endpoint") or {}
                entrypoints.append({"name": e.get("label"), "address": f"{r['ip_address']}:{e.get('port') or 8001}", "reachable": e.get("reachable")})
        return records, entrypoints, read("network_summary.json")

    def shred_versions(self, nodes, records, now):
        """Which shred version is that of the cluster: the one with most of the stake. A new one means that the cluster was restarted."""
        stake, count = Counter(), Counter()
        for n in nodes:
            count[n.get("shredVersion")] += 1
            stake[n.get("shredVersion")] += int((records.get(n["pubkey"]) or {}).get("activated_stake_lamports") or 0)
        total = sum(stake.values())
        order = sorted((v for v in count if v), key=lambda v: (-stake[v], -count[v]))       # 0 or nothing: a node that is only starting
        if order and order[0] != self.shred.get("version") and (not total or stake[order[0]] * 2 > total):
            old = self.shred.get("version")
            self.shred = {"version": order[0], "since": now if old else None}
            for row in self.rows.values():
                row["next"] = 0                                       # everybody has started anew: ask all of them again
            if old:
                logger.info(f"[{self.cluster}] shred version {old} -> {order[0]}")
                if self.tell:
                    self.tell(f"{self.cluster}: the shred version has changed from {old} to {order[0]}, the cluster was restarted.")
        return [{"version": v, "nodes": count[v], "stake_pct": round(100 * stake[v] / total, 2) if total else None} for v in order[:10]]

    def more_entrypoints(self, records, entrypoints):
        """Validators that answer like an entrypoint right now, those first that are in the cluster the longest. Nobody has to keep a list of them up to date."""
        known, out = {e["address"] for e in entrypoints}, []
        there = [r for r in records.values() if r.get("role") == "validator" and not r.get("delinquent") and r.get("ip_address") and r.get("gossip_port")]
        there.sort(key=lambda r: (-(r.get("age_epochs") or 0), -int(r.get("activated_stake_lamports") or 0)))
        for r in there[:MORE_ASKED]:
            address, geo = f"{r['ip_address']}:{r['gossip_port']}", r.get("geolocation") or {}
            if address in known or not reachable(address) or knock(address) != self.shred.get("version"):
                continue
            out.append({"address": address, "identity": r["identity_pubkey"], "name": r.get("name"), "provider": geo.get("provider"), "city": geo.get("metro") or geo.get("city"),
                        "country_code": geo.get("country_code"), "age_epochs": r.get("age_epochs")})
            if len(out) == MORE:
                break
        return out

    def step(self):
        now = time.time()
        records, entrypoints, summary = self.files()
        nodes = self.rpc("getClusterNodes")
        if not nodes:
            raise RuntimeError("getClusterNodes: the RPC sees nobody in gossip")
        tip = self.rpc("getSlot", [{"commitment": "finalized"}])
        self.look_up_docs(now)
        versions = self.shred_versions(nodes, records, now)
        at = {n["rpc"]: n["pubkey"] for n in nodes if n.get("rpc") and n.get("shredVersion") == self.shred.get("version") and reachable(n["rpc"])}
        self.ask_all([a for a in at if (self.rows.get(a) or {}).get("next", 0) <= now], now, tip)
        self.rows = {a: r for a, r in self.rows.items() if a in at or now - r["asked"] < KEEP_DAYS * 86400}
        chain = (summary.get("metrics") or {}).get("chain") or {}
        doc = report(self.cluster, now, tip, chain.get("slot_time_ms_typical"), self.genesis or summary.get("genesis_hash"), self.shred, versions, self.rows, at, records,
                     entrypoints, self.docs, self.docs_ts, chain.get("status") == "live", len(nodes),
                     [] if self.docs or not self.docs_ts else self.more_entrypoints(records, entrypoints))
        self.save()
        if self.persist:
            path = os.path.join(self.home, "snapshots.json")
            self.write(path, doc)
            if self.publish:
                self.publish(path, f"current/{self.cluster}/snapshots.json")
        return doc

    def ask_all(self, addresses, now, tip):
        today = iso(now)[:10]
        with ThreadPoolExecutor(AT_ONCE) as pool:
            for address, got in zip(addresses, pool.map(lambda a: ask(a, self.rows.get(a)), addresses)):
                old = self.rows.get(address) or {}
                if got["kind"] == "gives" and (got["full"][0] > tip + AHEAD_SLOTS or got["incremental"] and got["incremental"][1] > tip + AHEAD_SLOTS):
                    got = {"kind": "nothing"}
                days = {d: v for d, v in (old.get("days") or {}).items() if days_between(d, today) < KEEP_DAYS}
                has_given = got["kind"] == "gives" or any(v[1] for v in days.values())
                if has_given:                                          # only of these the share of good answers is kept
                    count = days.setdefault(today, [0, 0])
                    count[0] += 1
                    count[1] += got["kind"] == "gives"
                tries = 0 if got["kind"] == "gives" else old.get("tries", 0) + 1 if old.get("kind") == got["kind"] else 1
                wait = 0 if has_given else NOTHING_S if got["kind"] == "nothing" else SILENT_S[min(tries, len(SILENT_S)) - 1]
                self.rows[address] = {**got, "since": old["since"] if old.get("kind") == got["kind"] else now, "asked": now, "next": now + wait, "tries": tries, "days": days}


def main():
    ap = argparse.ArgumentParser(description="Who gives a snapshot of one cluster now: one round, nothing is written")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="testnet")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with open(args.config, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    c = (config.get("clusters") or {})[args.cluster]
    urls = c.get("rpc_urls") or [c["rpc_url"]]
    w = SnapshotWatch(args.cluster, [urls] if isinstance(urls, str) else urls, config["paths"]["data_dir"], threading.Event(), persist=False)
    print(json.dumps(w.step(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
