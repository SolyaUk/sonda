#!/usr/bin/env python3
"""
upgrades.py - what Solana is about to switch on, and whose software is ready for it (v1.1, 2026-12-30)

A new feature comes to a cluster in two steps. First its code ships in a release, switched off behind a
feature gate. Later one transaction opens the gate, and the feature begins to work for everybody at the
start of the next epoch. From then on a validator whose software does not know the gate counts differently
from the others and falls off the network. So before every activation one figure matters: how much of the
stake runs software that knows it.

Every node announces a number in gossip, its feature set: the first four bytes of a SHA-256 hash, over the
addresses of all gates that the software knows (Agave and everything built on it) or over their names
(Firedancer). Here the same numbers are calculated from the source code of the releases, so the number of
a node tells exactly which gates it knows, whatever it calls itself. On 25 December 2026 this identified
99.5% of the stake of mainnet.

What is published by Anza in the wiki of Agave and read from there:
  - the queue: the gates to be opened next, each with the lowest release of every client that is ready,
  - the version floor: the oldest release that is still supported on a cluster,
  - the calendar: when the next release is recommended to everybody.
And from the Solana Foundation, for every epoch: the lowest release that its delegation program takes, see delegation_program.py.
Most gates carry the number of a proposal (SIMD), and the file of a proposal says when it was written. proposals.json has the days of all that were
there on 30 December 2026; a number that comes later is looked up in the repository of the proposals.

A validator is ready for a gate when its software knows the gate and its release is not below the lowest
one in the queue: a release can know a gate and still have a mistake in what is behind it. When the number
is not known, the release alone decides. When that says nothing either, nobody can tell, and the stake is
counted as unknown.

Run once an hour by run_sonda.py, writes <data_dir>/upgrades.json, read by the analyzer and by epochs.py:
  python3 upgrades.py --config config.yaml [--dry-run]
"""

import argparse
import hashlib
import json
import logging
import os
import re
import struct
import time
from collections import Counter
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

logger = logging.getLogger("upgrades")

CACHE_FILE = "upgrades.json"
RAW = "https://raw.githubusercontent.com/"
WIKI = RAW + "wiki/anza-xyz/agave/"
QUEUE_URL, FLOOR_URL = WIKI + "feature-gate-tracker-schedule.json", WIKI + "version-floor.json"
CALENDAR_URL = WIKI + "v{}-Release-Schedule.md"
AGAVE_URL = RAW + "{}/{}/feature-set/src/lib.rs"
FIREDANCER_URL = RAW + "{}/{}/src/flamenco/features/feature_map.json"
PROPOSALS_URL = "https://api.github.com/repos/solana-foundation/solana-improvement-documents/contents/proposals"
PROPOSAL_URL = RAW + "solana-foundation/solana-improvement-documents/main/proposals/{}"
AGAVE, FIREDANCER = "anza-xyz/agave", "firedancer-io/firedancer"
# builds of test clusters that are not in the main repositories
OTHER_BUILDS = {"alpenglow-community": [("apfitzge/agave", "6f54b247b0a5ebcf26bf4ed6cc4bca1f69ffb5d7")]}
HEADS_S = 6 * 3600           # how often the development branches are read: builds of testers are made from them
RETRY_S = 24 * 3600          # a number that no release explains is tried again after a day
HEAD_KEEP_S = 120 * 86400    # and the state of a development branch is kept for so long
FIRST_CALENDAR = (4, 0)      # older pages have another form
ENOUGH_GATES = 100           # fewer gates than that in a source file: the file has changed its form

# the queue lists the clusters in the order in which a gate goes through them, the last one first
QUEUE_LISTS = {"Pending Mainnet Beta Activation": "mainnet-beta", "Pending Devnet Activation": "devnet", "Pending Testnet Activation": "testnet"}
DONE_LIST = "Fully Activated"
FLOOR_NAMES = {"Mainnet Beta": "mainnet-beta", "Testnet": "testnet", "Devnet": "devnet"}
# clients that are Firedancer; everything else with a release number of Agave is Agave inside
FIREDANCER_CLIENTS = {"Firedancer", "FireBAM", "HarmonicFiredancer", "FireYuca"}
# Firedancer has these first and gives no SIMD numbers to its gates
FIREDANCER_SIMDS = {"validator_location_registration": "0674", "enforce_validator_location_registration": "0674", "geo_aware_leader_schedule": "0675"}
B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
PRE = {"alpha": 0, "beta": 1, "rc": 2}
RECENT = 10                  # gates that were opened last, in the report


# ---------------------------------------------------------------------------
# Releases
# ---------------------------------------------------------------------------
def release(text):
    """(4, 5, 0, 3, 0) for "v4.5.0", (4, 5, 0, 2, 1) for "4.5.0-rc.1", None for anything else. Compares as releases do."""
    m = re.match(r"v?(\d+)\.(\d+)(?:\.(\d+))?(?:-(alpha|beta|rc)\.?(\d*))?$", (text or "").strip())
    if not m:
        return None
    return int(m[1]), int(m[2]), int(m[3] or 0), PRE.get(m[4], 3), int(m[5] or 0)


def software(client, text):
    """("agave" or "firedancer", release) of a node; the release is None for a build that does not tell it (0.1.1)."""
    r = release(text)
    if r and r[0] < 2 and r[2] >= 10000:       # Frankendancer has Agave inside and says which one: 0.808.30014 is 3.0.14
        return "agave", (r[2] // 10000, r[2] // 100 % 100, r[2] % 100, 3, 0)
    side = "firedancer" if client in FIREDANCER_CLIENTS or (r and r[0] >= 20) else "agave"
    return side, r if r and r[0] else None


def reaches(r, lowest):
    """Is this release ready? lowest: the first ready release of every line, [(4, 0, 2, 3, 0), (4, 1, 0, 1, 3)]."""
    line = [m for m in lowest if m[:2] == r[:2]]
    return r >= max(line or lowest)


# ---------------------------------------------------------------------------
# Feature sets
# ---------------------------------------------------------------------------
def b58decode(s):
    n = 0
    for c in s:
        n = n * 58 + B58.index(c)
    return b"\0" * (len(s) - len(s.lstrip("1"))) + n.to_bytes((n.bit_length() + 7) // 8, "big")


def number(parts):
    return struct.unpack("<I", hashlib.sha256(b"".join(sorted(parts))).digest()[:4])[0]


def agave_gates(text, parse):
    """(number, {gate: description}) from feature-set/src/lib.rs."""
    names = parse(text)
    if len(names) < ENOUGH_GATES:
        raise ValueError(f"only {len(names)} gates")
    return number(b58decode(k) for k in names), names


def firedancer_gates(text):
    """The same from feature_map.json. A gate that Firedancer only lists and has not implemented is not known to it."""
    rows = json.loads(text)
    if len(rows) < ENOUGH_GATES:
        raise ValueError(f"only {len(rows)} gates")
    names = {}
    for r in rows:
        if r.get("implemented"):
            simd, words = FIREDANCER_SIMDS.get(r["name"]), r["name"].replace("_", " ").capitalize()
            names[r["pubkey"]] = f"SIMD-{simd}: {words}" if simd else words
    return number(r["name"].encode() for r in rows), names


def split_title(text):
    """(["0437"], "Set lamports per byte to 1322") of "SIMD-0437-4: Set lamports per byte to 1322"."""
    one = r"(?:SIMD[- ]?)?\d{2,4}(?:-\d+)?"
    m = re.match(rf"(?=SIMD)({one}(?:\s*(?:/|,|and|&)\s*{one})*)(?: Amendment)?[:\s]\s*(.*)", text or "", re.S)
    clean = lambda title: re.sub(r"\s*Feature Gate:?\s*$", "", title).strip()        # one text ends like the next one begins
    if not m:
        return [], clean(text or "")
    return [x.zfill(4) for x in re.findall(r"(?<![\d-])(?:SIMD[- ]?)?(\d{2,4})", re.sub(r"(\d{2,4})-\d+", r"\1", m[1]))], clean(m[2])


@lru_cache
def shipped():
    return json.loads(Path(__file__).with_name("proposals.json").read_text())


def written(text):
    """The day on which a proposal was written, out of the head of its file; None when that does not say."""
    m = re.search(r"^created:\s*['\"]?(\d{4}-\d\d-\d\d)", text[:3000], re.M)
    return m[1] if m else None


def proposed(simds, doc):
    """The day on which the first of these proposals was written. None: the gate has no number, or the proposal is not in the repository yet."""
    days = {**shipped(), **(doc.get("proposals") or {})}
    return min((days[n] for n in simds if days.get(n)), default=None)


def placeholder(gate):
    """An address like TxV2Dev1111...: nobody has its key, so it can be opened only in the genesis of a test cluster."""
    return bool(re.search("1{8,}$", gate))


# ---------------------------------------------------------------------------
# The wiki
# ---------------------------------------------------------------------------
def read_queue(doc):
    """(the queue, the next gate of mainnet first; the gates opened everywhere that have a lowest release)."""
    def row(g, cluster=None):
        lowest = {}
        for side, keys in (("agave", ("Min Agave Versions",)), ("firedancer", ("Min FD Versions",))):
            found = [v.strip().lstrip("v") for k in keys for text in g.get(k) or [] for v in text.split("/")]
            lowest[side] = [v for v in found if release(v)]
        simds, title = split_title(g.get("Title"))
        out = {"id": g["Feature ID"], "simds": [str(n).zfill(4) for n in g.get("SIMDs") or simds], "title": title or g.get("Title"), "min": lowest}
        return {**out, "next": cluster} if cluster else out
    queue = [row(g, cluster) for name, cluster in QUEUE_LISTS.items() for g in doc[name]]
    return queue, [r for r in map(row, doc[DONE_LIST]) if r["min"]["agave"]]


def read_floor(doc):
    side = lambda d: {"agave": (d.get("Agave") or "").lstrip("v") or None, "firedancer": (d.get("FD") or "").lstrip("v") or None}
    return {cluster: {"now": side(doc[name]["current"]), "next": side(doc[name].get("next") or {})} for name, cluster in FLOOR_NAMES.items() if name in doc}


def read_calendar(text, line):
    """{"recommended": [planned, done], "activations": [planned, done]} of one release line on mainnet, days or None, and
    "rows": [[cluster, milestone, planned, done], ...], everything that the schedule says about a cluster."""
    out, rows, day = {}, [], lambda cell: (re.findall(r"\d{4}-\d\d-\d\d", cell) or [None])[-1]
    for row in text.splitlines():
        cells = re.sub("~+[^~|]*~+", "", row).split("|")
        for name, words in ("recommended", rf"mainnet.*recommend v?{re.escape(line)} for general adoption"), ("activations", "mainnet.*(begin|resume).*feature activation"):
            at = next((i for i, cell in enumerate(cells) if re.search(words, cell, re.I)), None)
            if at is not None:
                out[name] = [day(cell) for cell in (cells[at + 1:] + ["", ""])[:2]]
        for at, cell in enumerate(cells):
            found = re.match(r"\s*(testnet|devnet|mainnet)(-beta)?\s*:\s*(\S.*?)\s*$", cell, re.I)
            if found:
                cluster = found.group(1).lower()
                rows.append(["mainnet-beta" if cluster == "mainnet" else cluster, found.group(3), *(day(x) for x in (cells[at + 1:] + ["", ""])[:2])])
                break
    return {**out, "rows": rows} if rows else out


# ---------------------------------------------------------------------------
# Who is ready
# ---------------------------------------------------------------------------
def ready(gate, side, r, known):
    """True, False or None = nobody can tell. known: the gates of the feature set of the node, None = a number that no source explains."""
    if known is not None and gate["id"] not in known:
        return False
    lowest = [x for x in map(release, (gate.get("min") or {}).get(side) or []) if x]
    if r and lowest:
        return reaches(r, lowest)
    return None if known is None else True


def report(doc, nodes, state, cluster):
    """What the snapshot says about the next activations.
    doc: upgrades.json. nodes: [(vote, stake, client, release text, feature set)]. state: {gate: epoch in which it opened here, None = waits}.
    Returns (metrics.upgrades, {vote: record.upgrades})."""
    sets = {int(k): set(v["gates"]) for k, v in doc["sets"].items()}
    total = sum(n[1] for n in nodes) or 1
    people = [(vote, stake, *software(client, text), sets.get(fs)) for vote, stake, client, text, fs in nodes]
    queue = [g for g in doc["queue"] if state.get(g["id"]) is None] if cluster in FLOOR_NAMES.values() else []
    texts, queued = doc["texts"], {g["id"] for g in queue}
    newest = set().union(*(sets.get(int(k), ()) for k in doc["heads"].values()))
    later = [{"id": g, "simds": split_title(texts[g])[0], "title": split_title(texts[g])[1]} for g in newest
             if g in texts and state.get(g) is None and g not in queued and not placeholder(g) and split_title(texts[g])[0]]
    later.sort(key=lambda g: (g["simds"], g["title"]))
    pct = lambda x: round(100.0 * x / total, 2)
    misses, rows = {p[0]: [] for p in people if p[4] is not None or p[3]}, []

    def count(gate):
        yes = unknown = n = 0
        for vote, stake, side, r, known in people:
            answer = ready(gate, side, r, known)
            if answer:
                yes += stake; n += 1
            elif answer is None:
                unknown += stake
            elif gate["id"] in queued:
                misses[vote].append(gate["id"])
        return {"ready_stake_pct": pct(yes), "ready_validators": n, "unknown_stake_pct": pct(unknown)}

    for g in queue:
        rows.append({**g, "min": {k: v[-1] if v else None for k, v in g["min"].items()}, "waits": g["id"] in state, **count(g), "proposed": proposed(g["simds"], doc)})
    floor, below = (doc["floor"] or {}).get(cluster), {}
    if floor:
        lowest = {k: release(v) for k, v in floor["now"].items()}
        below = {p[0]: p[1] for p in people if p[3] and lowest.get(p[2]) and p[3] < lowest[p[2]]}
    opened = sorted(((e, g) for g, e in state.items() if e is not None and g in texts), reverse=True)[:RECENT]
    metrics = {
        "updated": doc["generated"], "identified_stake_pct": pct(sum(p[1] for p in people if p[4] is not None)),
        "queue": rows, "later": [{**g, "waits": g["id"] in state, **count(g), "proposed": proposed(g["simds"], doc)} for g in later],
        "opened": [{"id": g, "simds": split_title(texts[g])[0], "title": split_title(texts[g])[1], "epoch": e, "proposed": proposed(split_title(texts[g])[0], doc)} for e, g in opened],
        "floor": {**floor, "below_validators": len(below), "below_stake_pct": pct(sum(below.values()))} if floor else None,
        "calendar": [{"release": k, **{name: days for name, days in v.items() if name != "rows"}} for k, v in sorted(doc["calendar"].items(), key=lambda x: release(x[0]))][-2:],
    }
    records = {vote: {"ready": len(queue) - len(m), "of": len(queue), "misses": m, "below_floor": vote in below} for vote, m in misses.items()} if queue else {}
    return metrics, records


def gate_support(doc, nodes, gate):
    """(share of the stake in percent, validators) whose software knows this gate, whether or not anybody plans to open it."""
    sets = {int(k): set(v["gates"]) for k, v in doc["sets"].items()}
    total = sum(n[1] for n in nodes) or 1
    who = [n for n in nodes if gate and gate in sets.get(n[4], ())]
    return round(100.0 * sum(n[1] for n in who) / total, 2), len(who)


# ---------------------------------------------------------------------------
# The hourly run
# ---------------------------------------------------------------------------
def load(data_dir):
    """upgrades.json or None."""
    try:
        with open(Path(data_dir) / CACHE_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return None


def announced(data_dir):
    """{cluster: {feature set: Counter of (client, release text)}} of the validators with stake in the last snapshots."""
    out = {}
    for path in sorted(Path(data_dir).glob("current/*/validators.json")):
        seen = out[path.parent.name] = {}
        with open(path) as f:
            for r in json.load(f)["records"]:
                if r.get("activated_stake_lamports") and r.get("feature_set"):
                    seen.setdefault(r["feature_set"], Counter())[r.get("client_type"), r.get("version")] += 1
    return out


def running_epochs(data_dir):
    """{cluster: epoch} by the last snapshots."""
    out = {}
    for path in Path(data_dir).glob("current/*/network_summary.json"):
        try:
            out[path.parent.name] = int(json.loads(path.read_text(encoding="utf-8"))["epoch"])
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return out


def update(old, seen, get, parse, now, epochs=None):
    """The next upgrades.json. old: the last one or None. seen: announced(). get(url) -> text. epochs: running_epochs(). What cannot be read stays as it was."""
    doc = old or {"queue": [], "done": [], "floor": {}, "calendar": {}, "texts": {}, "heads": {}, "heads_ts": 0, "sets": {}, "tried": {}}
    def step(name, work):
        try:
            work()
        except Exception as e:
            logger.warning(f"{name}: {type(e).__name__}: {str(e)[:120]}")

    def add(repo, ref, keep_until=None):
        """Read one state of the source code; returns its number."""
        side = "firedancer" if repo == FIREDANCER else "agave"
        k, names = firedancer_gates(get(FIREDANCER_URL.format(repo, ref))) if side == "firedancer" else agave_gates(get(AGAVE_URL.format(repo, ref)), parse)
        known = doc["sets"].get(str(k))
        if not known or known.get("until"):            # a release says more than a branch did
            doc["sets"][str(k)] = {"client": side, "ref": ref if repo in (AGAVE, FIREDANCER) else f"{repo} {ref[:10]}", "gates": sorted(names),
                                   **({"until": keep_until} if keep_until else {})}
        for g, text in names.items() if repo in (AGAVE, FIREDANCER) else ():     # not what a test build calls its gates
            if text and (g not in doc["texts"] or side == "agave"):               # the words of Agave carry the number of the proposal
                doc["texts"][g] = text
        return k

    def queue():
        doc["queue"], doc["done"] = read_queue(json.loads(get(QUEUE_URL)))
    def floor():
        doc["floor"] = read_floor(json.loads(get(FLOOR_URL)))
    def heads():
        doc["heads"] = {repo: add(repo, ref, now + HEAD_KEEP_S) for repo, ref in ((AGAVE, "master"), (FIREDANCER, "main"))}
        doc["heads_ts"] = now
    def proposals():
        """What is known stays; for a new number there is one question, and one for each file."""
        numbers = {n for g in doc["queue"] + doc["done"] for n in g["simds"]} | {n for text in doc["texts"].values() for n in split_title(text)[0]}
        new = numbers - set(shipped()) - set(doc.get("proposals") or {})
        if new:
            names = {x["name"][:4]: x["name"] for x in json.loads(get(PROPOSALS_URL)) if x["name"].endswith(".md")}
            doc["proposals"] = {**(doc.get("proposals") or {}), **{n: written(get(PROPOSAL_URL.format(names[n]))) for n in sorted(new & set(names))}}
    def program():
        import delegation_program as rules                     # it takes release() and software() from here
        doc["program"] = rules.read(doc.get("program"), {c: e for c, e in (epochs or {}).items() if c in rules.CLUSTERS}, get,
                                    lambda cluster, e: logger.warning(f"delegation program, {cluster}: {type(e).__name__}: {str(e)[:120]}"))
    step("queue", queue)
    step("version floor", floor)
    step("delegation program", program)
    if now - doc["heads_ts"] >= HEADS_S or not any("rows" in d for d in doc["calendar"].values()):      # files from before 25 December 2026 have none
        step("development branches", heads)
        step("proposals", proposals)
        a, b = FIRST_CALENDAR
        while True:                                    # 4.0, 4.1 ... until there is no page, then 5.0 and so on
            line = f"{a}.{b}"
            try:
                if (doc["calendar"].get(line) or {}).get("activations", [None, None])[1] is None:
                    doc["calendar"][line] = read_calendar(get(CALENDAR_URL.format(line)), line)
            except Exception as e:
                if line not in doc["calendar"]:
                    if not b:
                        break
                    a, b = a + 1, 0
                    continue
                logger.warning(f"calendar {line}: {type(e).__name__}")
            b += 1
    for cluster, numbers in seen.items():
        for k, versions in numbers.items():
            if str(k) in doc["sets"] or now - doc["tried"].get(str(k), 0) < RETRY_S:
                continue
            refs = [(FIREDANCER if side == "firedancer" else AGAVE, f"v{text}") for (client, text), _ in versions.most_common(3)
                    for side, r in [software(client, text)] if r] + OTHER_BUILDS.get(cluster, [])
            for repo, ref in dict.fromkeys(refs):
                try:
                    if add(repo, ref) == k:
                        break
                except Exception as e:
                    logger.info(f"{repo} {ref}: {type(e).__name__}")
            if str(k) not in doc["sets"]:
                doc["tried"][str(k)] = now
    used = {str(k) for numbers in seen.values() for k in numbers} | {str(k) for k in doc["heads"].values()}
    doc["sets"] = {k: v for k, v in doc["sets"].items() if k in used or not v.get("until") or v["until"] > now}
    doc["tried"] = {k: t for k, t in doc["tried"].items() if k in used and k not in doc["sets"]}
    doc["generated"] = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
    return doc


def main():
    import requests
    import yaml
    from solana_analyzer import parse_agave_feature_names
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description="What Solana is about to switch on")
    ap.add_argument("--config", required=True)
    ap.add_argument("--dry-run", action="store_true", help="read and report, do not write")
    args = ap.parse_args()
    with open(args.config) as f:
        data_dir = yaml.safe_load(f)["paths"]["data_dir"]

    def get(url):
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        return r.text
    seen = announced(data_dir)
    doc = update(load(data_dir), seen, get, parse_agave_feature_names, time.time(), running_epochs(data_dir))
    if not args.dry_run:
        path = Path(data_dir) / CACHE_FILE
        with open(f"{path}.tmp", "w") as f:
            json.dump(doc, f, separators=(",", ":"))
        os.replace(f"{path}.tmp", path)
    numbers = {k for n in seen.values() for k in n}
    logger.info(f"upgrades: {len(doc['queue'])} gates in the queue, {len(doc['sets'])} feature sets known, "
                f"{sum(str(k) not in doc['sets'] for k in numbers)} of {len(numbers)} announced ones unknown")


if __name__ == "__main__":
    main()
