"""
doublezero_pay.py - what DoubleZero pays for the blocks of a validator, who does not get it, and whose blocks do not arrive (v1.2, 2026-12-29)

DoubleZero sells a feed of fresh blocks. A validator that sends its blocks there gets a part of what the customers pay, by the
number of its leader slots that have arrived. Since August 2026 a program on Solana pays that once a month, some days after
its end. Of what the feeds of Solana have brought, half goes to those who send blocks: a tenth of that is burned, 35% of the
rest is for the makers of the client, and 29.25% of all is left for the validators.

The money of a month is in the accounts of the program (feeds()), the slots are in the public export of the DoubleZero Foundation,
one file for every epoch. An epoch counts in the month in which it ends. Both say the same, to the slot: the slots of a month
in the export, times ten thousand, are the weights on the chain, for every month from August to November 2026. A month for
which that is not so gets no amounts here until it is.

Three things that an operator easily misses:

  no address   the program cannot pay a validator that has not said where to, once, with the key of its identity:
               doublezero-solana feeds publisher-rewards configure --node-id ... --rewards-token-owner ... -k ...
               The money waits, by the code of the program for three months. Who said it on 15 December 2026 had the money of
               four months three minutes later
  terms        since December 2026 the program can ask for a yes to terms of use, and hold the pay of whoever has not given it.
               On 29 December it did not do that yet: no terms are set, and none of the 368 validators with an address has
               accepted any. When it does, all of them have to run the command again: terms_of(), agreed()
  silence      a validator can be set up to send its blocks, with its tunnel up, and nothing arrives: on 27 December 2026 that
               was so for 35 of 356. From August to December there were 122 times in which nothing arrived from a validator for
               three epochs or longer although it led blocks. 62 of them began in the very epoch of an update, 13 would be chance

DoubleZero knows only identities. A validator that has changed its identity gets here what all of them have got, and hears about the
money that waits for one of before: the address has to be given with the key of that identity (by_validator()).

Kept in <data_dir>/doublezero/: slots_<epoch>.json.gz, the export as it is; pay.json, the months, who has an address and the terms, asked
every six hours; set_up.json, since which epoch a validator is seen as set up to send, and the last one in which it was: who has
been set up a moment ago is not called silent; now.json for the analyzer. Called by source_watch.py, which publishes epochs/mainnet-beta/doublezero.json and puts the months of a validator into its file in income/.
"""

import base64
import gzip
import hashlib
import json
import logging
import os
import struct
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
import identities                                                         # noqa: E402
from validator_age import b58decode, b58encode, find_program_address      # noqa: E402

logger = logging.getLogger("source_watch")

EXPORT = "https://doublezero-foundation-public.s3.us-east-2.amazonaws.com/exports/multicast_validator_leader_slots/{}.json"
PROGRAM = "J9gupbyffs4XAoKn5NrJ4hrbdqW5ZfvMDaaas3FtH8yC"
NODES = ("https://api.mainnet-beta.solana.com",)
AGENT = "SONDA (https://sonda.network)"
SOLANA = 1                                 # the feeds of the chain Solana, there are others
USDC = 1e6
BURNED, WHOLE = 0.1, 10000
FROM = 1010                                # the first epoch of August 2026: before that another program paid, its accounts are gone
AT_ONCE, PAUSE_S, ASK_S = 30, 1.0, 6 * 3600
AGAIN = 4                                  # so many of the last epochs are read again once a day: DoubleZero has corrected some
KEPT_S = 92 * 86400                        # three months: so long the program keeps what it cannot pay
QUIET_FROM, LED = 2, 8                     # silent: nothing has arrived in so many epochs, with so many leader slots together
BACK = 10                                  # so many archived snapshots are asked who was set up then, once
WINDOW = 60                                # epochs in which we look for the last block that did arrive


def kind(name):
    """The first eight bytes of the accounts of this kind."""
    return hashlib.sha256(name).digest()[:8]


FEED, JOURNAL, WHERE = kind(b"dz::account::feed_distribution::v2"), kind(b"dz::account::feed_distribution_journal"), kind(b"dz::account::feed_publisher_rewards")
SETTINGS = kind(b"dz::account::program_config")
HOLDS = 1 << 18                            # the flag of the settings with which the program holds the pay of whoever has not accepted the terms


def journal_of(feed):
    return b58encode(find_program_address([b"feed_distribution_journal", b58decode(feed)], b58decode(PROGRAM))[0])


# ---------------------------------------------------------------------------
# What the chain says
# ---------------------------------------------------------------------------
def feeds(accounts):
    """[(account, month, USDC, share of those who send blocks)] of the feeds of Solana. accounts: {account: bytes}"""
    out = []
    for key, data in accounts.items():
        if data[:8] == FEED and len(data) >= 66 and struct.unpack_from("<H", data, 64)[0] == SOLANA:
            year, month = struct.unpack_from("<HB", data, 40)
            share, usdc = struct.unpack_from("<H", data, 44)[0], struct.unpack_from("<Q", data, 48)[0]
            if usdc:
                out.append((key, f"{year}-{month:02}", usdc / USDC, share / WHOLE))
    return out


def months(found, journals):
    """{month: {"usdc", "feeds", "pays": what the validators get of it, "weight", "own", "posted"}}. found: feeds(), journals: {account of a feed: bytes}.
    weight None: the month has not been counted yet."""
    out = {}
    for key, month, usdc, share in found:
        row = out.setdefault(month, {"usdc": 0, "feeds": 0, "pays": 0, "weight": None, "own": None, "posted": None})
        row["usdc"] += usdc
        row["feeds"] += 1
        data = journals.get(key)
        if data and data[:8] == JOURNAL and len(data) >= 144:
            own, others = struct.unpack_from("<QQ", data, 72)
            posted = struct.unpack_from("<q", data, 120)[0]
            if own and row["weight"] not in (None, own + others):
                raise ValueError(f"{month}: two weights")
            if own:
                row.update(weight=own + others, own=own, posted=min(posted, row["posted"] or posted))
                row["pays"] += usdc * share * (1 - BURNED) * own / (own + others)
    return {m: {**row, "usdc": round(row["usdc"], 2), "pays": round(row["pays"], 2) if row["weight"] else None} for m, row in sorted(out.items())}


def addressed(accounts):
    """The validators that have said where they want to be paid."""
    nobody = bytes(32)
    return {b58encode(data[8:40]) for data in accounts.values() if data[:8] == WHERE and len(data) >= 72 and data[40:72] != nobody}


def terms_of(accounts):
    """The terms of use that the program asks for, {"sha256", "hold": does it hold the pay without a yes to them, "before", "until": the ones of before still
    count up to this time}, None while there are none. accounts: {account: bytes} of the settings (malbeclabs/doublezero, feed_subscription/state.rs)"""
    data = next((x for x in accounts.values() if x[:8] == SETTINGS and len(x) >= 344), None)
    if data is None:
        raise ValueError("the settings of the program are not there")
    now, before = data[272:304], data[304:336]
    if not any(now):
        return None
    return {"sha256": now.hex(), "hold": bool(struct.unpack_from("<Q", data, 8)[0] & HOLDS), "before": before.hex() if any(before) else None, "until": struct.unpack_from("<q", data, 336)[0] or None}


def agreed(accounts, terms, now):
    """The validators whose yes to the terms counts now."""
    good = {terms["sha256"]} | ({terms["before"]} if terms["before"] and now < (terms["until"] or 0) else set())
    return {b58encode(data[8:40]) for data in accounts.values() if data[:8] == WHERE and len(data) >= 184 and data[152:184].hex() in good}


# ---------------------------------------------------------------------------
# What follows from it
# ---------------------------------------------------------------------------
def epochs_of(month, days, have, total=None, slots=None):
    """[first, last] epoch of a month: those that end in it. With the weight of the month from the chain (total) the slots of the export have to agree,
    and an epoch at the edge can also belong to the other month. None when they do not agree. days: {epoch: date of its beginning}"""
    inside = [e for e in have if days.get(e + 1, "")[:7] == month]
    if not inside:
        return None
    first, last = inside[0], inside[-1]
    if total is None:
        return [first, last]
    for a, b in ((0, 0), (-1, 0), (1, 0), (0, 1), (0, -1), (-1, -1), (1, 1), (-1, 1), (1, -1)):
        if first + a in slots and last + b in slots and sum(slots.get(e, 0) for e in range(first + a, last + b + 1)) * WHOLE == total:
            return [first + a, last + b]
    return None


def shares(ledger, exports, days):
    """{month: {**row of ledger, "epochs": [first, last] or None, "slots": {identity: slots}, "usdc_of": {identity: USDC}}}. ledger: months(),
    exports: {epoch: {identity: slots}}"""
    out, have, sums = {}, sorted(exports), {e: sum(rows.values()) for e, rows in exports.items()}
    for month, row in ledger.items():
        epochs = epochs_of(month, days, have, row["weight"], sums)
        each = Counter()
        for e in range(epochs[0], epochs[1] + 1) if epochs else ():
            each.update(exports.get(e) or {})
        whole = sum(each.values())
        out[month] = {**row, "epochs": epochs, "slots": dict(each), "usdc_of": {i: row["pays"] * n / whole for i, n in each.items()} if row["pays"] and whole else {}}
    return out


def quiet(last, led, since):
    """In how many epochs it has led blocks and none has arrived, None when that says nothing. last: the last epoch in which one did arrive, None = never,
    led: {epoch: leader slots}, since: the first epoch in which the validator was seen as set up to send: only the ones after it count"""
    silent = [n for e, n in led.items() if n and e > max(since, last or 0)]
    return len(silent) if len(silent) >= QUIET_FROM and sum(silent) >= LED else None


def of_everybody(money, known, exports, blocks, set_up, now, yes=None):
    """{identity: row} for the analyzer and the files. money: shares(), known: addressed(), blocks: {epoch: {identity: leader slots}}, set_up: {identity: first epoch},
    yes: agreed(), None = there are no terms"""
    epochs, out = sorted(exports), {}
    if not epochs:
        return out
    end, recent = epochs[-1], [e for e in epochs[-WINDOW:] if e in blocks]
    kept = {m for m, x in money.items() if x["posted"] and now < x["posted"] + KEPT_S}
    for i in {i for e in epochs[-WINDOW:] for i in exports[e]} | {i for x in money.values() for i in x["usdc_of"]} | set(set_up):
        paid = {m: x["usdc_of"][i] for m, x in money.items() if x["usdc_of"].get(i)}
        last = next((e for e in reversed(epochs) if exports[e].get(i)), None)
        out[i] = {"slots": exports[end].get(i, 0), "led": (blocks.get(end) or {}).get(i), "last": last, "address": i in known,
                  "months": [[m, money[m]["slots"][i], round(x, 2)] for m, x in sorted(paid.items())], "waits": [] if i in known else [[m, round(x, 2)] for m, x in sorted(paid.items()) if m in kept],
                  "silent": quiet(last, {e: blocks[e].get(i, 0) for e in recent}, set_up[i]) if i in set_up else None, "agreed": None if yes is None else i in yes}
    return out


def by_validator(rows, known):
    """{vote account: row} from of_everybody(): all identities of a validator together. "former": {identity of before: USDC that wait for it}; whether
    it is silent, has an address and has agreed to the terms says the identity of today. known: {vote account: [[first epoch, last epoch, identity], ...]}"""
    whose, parts, out = identities.owners(known), defaultdict(dict), {}
    now = max((spans[-1][1] for spans in known.values() if spans), default=0)
    for i, row in rows.items():
        if i in whose:
            parts[identities.owner(whose[i], now)][i] = row
    for vote, mine in parts.items():
        today = mine.get(known[vote][-1][2]) or {}
        months, waits = defaultdict(lambda: [0, 0.0]), Counter()
        for row in mine.values():
            for m, slots, usdc in row["months"]:
                months[m][0] += slots
                months[m][1] += usdc
            waits.update(dict(row["waits"]))
        led, last = [row["led"] for row in mine.values() if row["led"] is not None], [row["last"] for row in mine.values() if row["last"] is not None]
        out[vote] = {"slots": sum(row["slots"] for row in mine.values()), "led": sum(led) if led else None, "last": max(last, default=None), "address": today.get("address", False),
                     "months": [[m, n, round(x, 2)] for m, (n, x) in sorted(months.items())], "waits": [[m, round(x, 2)] for m, x in sorted(waits.items())], "silent": today.get("silent"), "agreed": today.get("agreed"),
                     "former": {i: round(sum(x for _, x in row["waits"]), 2) for i, row in sorted(mine.items()) if row["waits"] and i != known[vote][-1][2]}}
    return out


def of_one(row):
    """What stands in income/<vote>.json, None for a validator that DoubleZero has never paid nor owes anything. row: of by_validator()"""
    return {"fields": ["month", "slots", "usdc"], "months": row["months"], "address": row["address"], "waits_usdc": round(sum(x for _, x in row["waits"]), 2)} if row and row["months"] else None


def summary(money, exports, blocks, rows, month):
    """epochs/mainnet-beta/doublezero.json without meta: all together, month by month and epoch by epoch. month: this one, as in 2026-12"""
    epochs = sorted(exports)
    led = {e: sum(blocks[e].values()) for e in epochs if e in blocks}
    lines = []
    for m, x in money.items():
        if not x["epochs"] and x["weight"] or m > month:                   # not the same as on the chain yet, or paid for a time that has not come
            continue
        without = [i for i in x["slots"] if i in rows and not rows[i]["address"]]
        lines.append({"month": m, "epochs": x["epochs"], "feeds": x["feeds"], "usdc": round(x["usdc"]), "validators_usdc": x["pays"] and round(x["pays"]), "validators": len(x["slots"]),
                      "no_address": len(without), "no_address_usdc": round(sum(x["usdc_of"].get(i, 0) for i in without)) if x["pays"] else None,
                      "posted": datetime.fromtimestamp(x["posted"], timezone.utc).date().isoformat() if x["posted"] else None})
    return {"epochs": epochs, "slots": [sum(exports[e].values()) for e in epochs], "slots_pct": [round(100 * sum(exports[e].values()) / led[e], 2) if led.get(e) else None for e in epochs],
            "validators": [sum(bool(n) for n in exports[e].values()) for e in epochs], "months": lines}


# ---------------------------------------------------------------------------
# Asking and keeping
# ---------------------------------------------------------------------------
class Payments:

    def __init__(self, data_dir):
        self.data, self.folder = Path(data_dir), Path(data_dir) / "doublezero"
        self.tried = {}

    def path(self, epoch):
        return self.folder / f"slots_{epoch}.json.gz"

    def load(self, name, empty):
        try:
            return json.loads((self.folder / name).read_text())
        except (OSError, ValueError):
            return empty

    def keep(self, name, doc):
        self.folder.mkdir(parents=True, exist_ok=True)
        part = self.folder / f"{name}.part"
        part.write_text(json.dumps(doc, separators=(",", ":"), sort_keys=True))
        os.replace(part, self.folder / name)

    def due(self, last, now):
        """The epochs of the export to ask for, the latest first."""
        out = []
        for e in range(last, FROM - 1, -1):
            try:
                old = self.path(e).stat().st_mtime
            except OSError:
                old = 0
            if (not old or e > last - AGAIN and now - old > 86400) and now - self.tried.get(e, 0) > 3600:
                out.append(e)
        return out

    def export(self, epoch):
        """Read one epoch. False when it is not there yet."""
        r = requests.get(EXPORT.format(epoch), timeout=40, headers={"User-Agent": AGENT})
        if r.status_code in (403, 404):
            return False
        r.raise_for_status()
        rows = Counter()
        for x in r.json():
            if x.get("epoch") != epoch:
                raise ValueError("the answer is not this epoch")
            rows[x["node_identity"]] += int(x["number_of_leader_slots"])           # a validator that has changed its client has two lines
        if not rows:
            return False
        self.folder.mkdir(parents=True, exist_ok=True)
        part = self.path(epoch).with_suffix(".part")
        part.write_bytes(gzip.compress(json.dumps(dict(rows), separators=(",", ":"), sort_keys=True).encode(), 9, mtime=0))
        os.replace(part, self.path(epoch))
        return True

    def rpc(self, method, params):
        for url in NODES:
            r = requests.post(url, timeout=90, headers={"User-Agent": AGENT}, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            r.raise_for_status()
            return r.json()["result"]

    def accounts(self, mark, *more):
        filters = [{"memcmp": {"offset": at, "bytes": b58encode(data)}} for at, data in ((0, mark), *more)]
        return {x["pubkey"]: base64.b64decode(x["account"]["data"][0]) for x in self.rpc("getProgramAccounts", [PROGRAM, {"encoding": "base64", "filters": filters}])}

    def ledger(self, now):
        """pay.json from the chain: four questions"""
        found = feeds(self.accounts(FEED, (64, struct.pack("<H", SOLANA))))
        keys, journals = {journal_of(key): key for key, *_ in found}, {}
        names = list(keys)
        for i in range(0, len(names), 100):
            got = self.rpc("getMultipleAccounts", [names[i:i + 100], {"encoding": "base64"}])["value"]
            journals.update({keys[n]: base64.b64decode(a["data"][0]) for n, a in zip(names[i:i + 100], got) if a})
        where = self.accounts(WHERE)
        doc = {"at": now, "months": months(found, journals), "addresses": sorted(addressed(where)), "terms": None, "agreed": []}
        if not doc["months"] or not doc["addresses"]:
            raise ValueError("the program has nothing to say")
        try:
            doc["terms"] = terms_of(self.accounts(SETTINGS))
            doc["agreed"] = sorted(agreed(where, doc["terms"], now)) if doc["terms"] else []
        except Exception as e:                                                    # the money does not wait for that
            old = self.load("pay.json", {})
            doc.update(terms=old.get("terms"), agreed=old.get("agreed") or [])
            logger.warning(f"DoubleZero: the terms of use: {type(e).__name__}: {e}" if isinstance(e, ValueError) else f"DoubleZero: the terms of use: {type(e).__name__}")
        self.keep("pay.json", doc)

    def before(self):
        """What set_up.json begins with: who was set up at the end of the last epochs, from the snapshots that epochs.py archives"""
        out, still, at = {}, None, lambda path: int(path.name[6:-8])
        for path in sorted((self.data / "epochs" / "mainnet-beta").glob("*/epoch-*.json.gz"), key=at, reverse=True)[:BACK]:
            with gzip.open(path, "rt") as f:
                then = senders(json.load(f)["records"])
            still = then if still is None else still & then
            out.update({i: [at(path), out.get(i, [0, at(path)])[1]] for i in still})
        return out

    def look(self, epoch):
        """set_up.json, {identity: [the first epoch in which we have seen it set up to send, the last one]}. From the last snapshot of the analyzer."""
        try:
            now = senders(json.loads((self.data / "current" / "mainnet-beta" / "validators.json").read_text())["records"])
        except (OSError, ValueError, KeyError):
            return
        old = self.load("set_up.json", None)
        old = self.before() if old is None else old
        kept = {i: x for i, x in old.items() if x[1] >= epoch - 1}                # away for a moment is not away
        if len(now) * 2 >= len(kept):                                             # half of them gone at once: the list is not there, not they
            self.keep("set_up.json", {**kept, **{i: [kept.get(i, [epoch])[0], epoch] for i in now}})

    def step(self, last, now=None):
        """A few questions. True when something is new. last: the last finished epoch"""
        now, new = now or time.time(), False
        for i, e in enumerate(self.due(last, now)[:AT_ONCE]):
            self.tried[e] = now
            if i:
                time.sleep(PAUSE_S)
            new = self.export(e) or new
        if now - self.load("pay.json", {"at": 0})["at"] > ASK_S and now - self.tried.get("pay", 0) > 1800:
            self.tried["pay"] = now
            self.ledger(now)
            self.look(last + 1)
            new = True
        return new

    def exports(self, days):
        out = {}
        for path in self.folder.glob("slots_*.json.gz"):
            e = int(path.name[6:-8])
            if e in days or e + 1 in days:
                with gzip.open(path, "rt") as f:
                    out[e] = json.load(f)
        return out

    def count(self, days, blocks, known, now=None):
        """(the file for all, {vote account: row}) and now.json for the analyzer; (None, {}) while there is not enough. blocks: {epoch: {identity: leader
        slots}}, known: {vote account: [[first epoch, last epoch, identity], ...]}"""
        pay, exports, now = self.load("pay.json", None), self.exports(days), now or time.time()
        if not pay or not exports:
            return None, {}
        money = shares(pay["months"], exports, days)
        for m, x in money.items():
            if x["weight"] and not x["epochs"] and min(exports) <= FROM:
                logger.warning(f"DoubleZero: the slots of {m} are not those on the chain yet, no amounts for it")
        terms, yes = pay.get("terms"), set(pay.get("agreed") or ())
        rows = of_everybody(money, set(pay["addresses"]), exports, blocks, {i: first for i, (first, _) in self.load("set_up.json", {}).items()}, now, yes if terms else None)
        every = summary(money, exports, blocks, rows, time.strftime("%Y-%m", time.gmtime(now)))
        votes = by_validator(rows, known)
        self.keep("now.json", {"at": pay["at"], "epoch": max(exports), "votes": votes, "all": {"slots_pct": every["slots_pct"][-1], "validators": every["validators"][-1], "months": every["months"][-5:]},
                               "terms": {"sha256": terms["sha256"], "hold": terms["hold"], "agreed": len(yes & set(pay["addresses"])), "of": len(pay["addresses"])} if terms else None})
        return every, votes


def senders(records):
    """The validators of a snapshot that are set up to send their blocks to DoubleZero"""
    return {r["identity_pubkey"] for r in records if r.get("dz_multicast_publisher") and r.get("vote_account")}


def by_epoch(blocks, identities):
    """{epoch: {identity: leader slots}} from {epoch: {vote: leader slots}}. identities: {vote: [[first epoch, last epoch, identity], ...]}"""
    out = defaultdict(dict)
    for e, rows in blocks.items():
        for vote, n in rows.items():
            spans = identities.get(vote) or ()
            who = next((i for a, b, i in spans if a <= e <= b), None) or (spans[0][2] if spans and e < spans[0][0] else spans[-1][2] if spans else None)
            if who:
                out[e][who] = out[e].get(who, 0) + n
    return dict(out)
