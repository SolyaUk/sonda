"""
income.py - what every epoch has brought to every validator, source by source (v1.6, 2027-01-01)

earnings.py says whether a validator pays for itself, with one average over ten epochs. This keeps the epochs apart, as far
back as there are figures, so that an operator sees what has changed and since when:

  commission   its part of the inflation rewards, from the chain. Since Alpenglow (epoch 1064): before that the chain did not
               write down what a validator had earned
  fees         priority fees and the half of the signature fees that is not burned
  tips         its part of the Jito tips
  gravity, rakurai, landx, preconf
               what is paid next to the block: Harmonic Gravity, Rakurai, LandX, preconfirmations of BAM
  bam          the subsidy of Jito for validators that run BAM (JIP-31), paid in JitoSOL and counted here in SOL. It becomes
               smaller step by step in 2027 (JIP-39)
  cost         the admission ticket, one for every epoch in which the validator was admitted and voted. Before Alpenglow every
               vote was a transaction and had its own fee, which we have not counted: then there is no cost and no net

What the stake pools charge for their stake stands behind the net, as pool_fees_sol, and is not taken off it; what each of them has charged
is in pool_fees, for every epoch since August 2024: see pool_fees.py. What
DoubleZero pays comes once a month and stands beside the epochs, see doublezero_pay.py. A private agreement is not in it, nor what the
server costs.

The blocks: files of source_watch.py, every epoch since 1080 and every fourth one from May 2024 to there. What the blocks of all validators
together have brought is known for the epochs between as well, and back to the last days of 2023, from the totals of Trillium
(past/blocks.json.gz, v1.5): a day of which everybody spoke is mostly over before the fourth epoch. Next to them is what a SOL was worth in
every epoch (v1.6), so that an operator can count what came in by the price of that day. Inflation, stake and
the commission on MEV: <data_dir>/series/earned.json, written by validator_series.py once an epoch with entries(). The subsidy:
the open API of Jito, one question per epoch, kept in <data_dir>/income/. Jito pays it to the identity, and to the old one for some epochs
after a change, so every identity that a validator ever had counts (identities.py). A validator has to claim it, and what is not claimed after
twenty epochs goes back: the last epoch for that stands on the chain, in the account of every epoch (last_claim). Who still has something
to claim is in <data_dir>/income/waiting.json for the analyzer. Published by source_watch.py:

  epochs/mainnet-beta/income/<vote>.json   one validator, a row per epoch
  epochs/mainnet-beta/income.json          all of them together by source, and the validator in the middle among those with as
                                           much stake
"""

import base64
import gzip
import json
import logging
import os
import statistics
import struct
import time
from collections import defaultdict
from pathlib import Path

import requests

import earnings
import identities
import pool_fees
import steward_rules as chain

logger = logging.getLogger("source_watch")

URL = "https://kobe.mainnet.jito.network/api/v1/"
AGENT = "SONDA (https://sonda.network)"
SUBSIDY_FROM = 912                         # the first epoch of the subsidy, January 2026
CLAIM_EPOCHS = 20                          # so long it can be claimed, and so long we ask again who has
AT_ONCE, PAUSE_S, AGAIN_S = 30, 1.5, 20 * 3600
SOON, SOON_S = 5, 2 * 3600                 # who has so many epochs left is reminded, so we ask more often whether it has claimed
BOOST = "BoostxbPp2ENYHGcTLYt1obpcY13HE4NojdqNWdzqSSb"             # the program that pays the subsidy out, one account per epoch
CLAIM_AT = 105                             # in this account: the epoch, and the last one in which it can be claimed
NODES = ("https://api.mainnet-beta.solana.com", "https://solana-rpc.publicnode.com")
PAST_FROM, PAST_EVERY = 613, 4             # which epochs before Alpenglow source_watch.py has
BESIDE = {"gravity": "gravity_payments", "rakurai": "total_rakurai_tips", "landx": "landx_fees", "preconf": "bam_preconf_fees"}
SOURCES = ("commission", "fees", "tips", *BESIDE, "bam")
FIELDS = ("epoch", "stake_sol", "slots", "skipped", *(f"{k}_sol" for k in SOURCES), "cost_sol", "net_sol", "pool_fees_sol")
GONE = 10                                  # epochs without stake, then a validator has no file any more
TOTALS = "https://api.trillium.so/epoch_data/"                            # CC BY 4.0
PAST = Path(__file__).resolve().parent / "past" / "blocks.json.gz"        # of TOTALS: fees_sol = total_validator_fees, starts = min_block_time, sol_usd = sol_price_usd, which it has since epoch 700


# ---------------------------------------------------------------------------
# What the chain says, for validator_series.py
# ---------------------------------------------------------------------------
def entries(histories, epoch, migration, old=None):
    """{vote: [[epoch, stake, rewards, commission, commission on MEV], ...]} as earnings.paid(), for all epochs since Alpenglow. Before,
    [epoch, stake, None, None, commission on MEV], only for the epochs of PAST_FROM. The accounts forget an epoch a day, old has them."""
    out = {}
    for vote, line in earnings.paid(histories, epoch, epoch - migration).items():
        out[vote] = {row[0]: row for row in line}
    for vote, rows in histories.items():
        for e, row in rows.items():
            if PAST_FROM <= e < migration and (e - PAST_FROM) % PAST_EVERY == 0 and row[10] != chain.NONE64:
                out.setdefault(vote, {})[e] = [e, round(row[10] / 1e9), None, None, row[1] / 100 if row[1] <= 10000 else 0]
    for vote, line in (old or {}).items():
        out[vote] = {**{row[0]: row for row in line}, **out.get(vote, {})}
    return {vote: [rows[e] for e in sorted(rows)] for vote, rows in out.items()}


# ---------------------------------------------------------------------------
# What Jito says
# ---------------------------------------------------------------------------
class Subsidy:
    """The subsidy for BAM by epoch, and what a JitoSOL was worth, day by day."""

    def __init__(self, data_dir):
        self.folder, self.tried = Path(data_dir) / "income", {}

    def path(self, epoch):
        return self.folder / f"bam_{epoch}.json.gz"

    def write(self, path, doc):
        self.folder.mkdir(parents=True, exist_ok=True)
        part = path.with_name(path.name + ".part")
        part.write_bytes(gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9, mtime=0))
        os.replace(part, path)

    def claims(self):
        """{epoch: the last epoch in which its subsidy can be claimed}"""
        try:
            return {int(e): until for e, until in json.loads((self.folder / "claims.json").read_text()).items()}
        except (OSError, ValueError):
            return {}

    def last_claim(self, epoch, identity):
        """The same from the chain, None when nobody answers. identity: any validator that gets the subsidy of this epoch"""
        r = requests.get(URL + f"claim/mainnet/{epoch}/{identity}", timeout=30, headers={"User-Agent": AGENT})
        r.raise_for_status()
        account = r.json()["distributor_address"]
        for url in NODES:
            try:
                r = requests.post(url, timeout=30, headers={"User-Agent": AGENT},
                                  json={"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo", "params": [account, {"encoding": "base64"}]})
                r.raise_for_status()
                found = r.json()["result"]["value"]
                own, until = struct.unpack_from("<QQ", base64.b64decode(found["data"][0]), CLAIM_AT)
                if found["owner"] == BOOST and own == epoch and epoch <= until <= epoch + 100:
                    return until
            except (requests.RequestException, ValueError, KeyError, TypeError, struct.error):
                continue
        return None

    def due(self, last, now):
        """The epochs to ask for, the latest first: those that we do not have, once a day those that can still be claimed, and more often those
        for which there is not much time left."""
        out, claims = [], self.claims()
        for e in range(last, SUBSIDY_FROM - 1, -1):
            try:
                old = self.path(e).stat().st_mtime
            except OSError:
                old = 0
            again = SOON_S if 0 < claims.get(e, 0) - last <= SOON else AGAIN_S
            if (not old or e > last - CLAIM_EPOCHS and now - old > again) and now - self.tried.get(e, 0) > 3600:
                out.append(e)
        return out

    def step(self, last, now=None):
        """A few questions. True when something is new."""
        now = now or time.time()
        new, todo, claims = False, self.due(last, now)[:AT_ONCE], self.claims()
        for i, e in enumerate(todo):
            self.tried[e] = now
            if i:
                time.sleep(PAUSE_S)
            r = requests.get(URL + f"bam_boost_validators?epoch={e}", timeout=30, headers={"User-Agent": AGENT})
            r.raise_for_status()
            rows = r.json()["bam_boost_validators"]
            if rows and all(x["epoch"] == e for x in rows):                   # none: Jito has not counted this epoch yet
                self.write(self.path(e), {x["identity_account"]: [x["amount"], int(bool(x["claimed"]))] for x in rows})
                new = True
                if e > last - CLAIM_EPOCHS and e not in claims:
                    until = self.last_claim(e, rows[0]["identity_account"])
                    if until:
                        claims[e] = until
                        (self.folder / "claims.json").write_text(json.dumps(claims))
        if new:
            r = requests.post(URL + "jitosol_sol_ratio", timeout=30, headers={"User-Agent": AGENT},
                              json={"range_filter": {"start": "2026-01-01T00:00:00Z", "end": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))}})
            r.raise_for_status()
            rates = {x["date"][:10]: x["data"] for x in r.json()["ratios"] if x.get("data")}
            if rates:
                self.write(self.folder / "jitosol.json.gz", rates)
        return new

    def read(self, days):
        """{epoch: {identity: (SOL, claimed)}} for the epochs that we have. days: {epoch: date}"""
        def load(path):
            with gzip.open(path, "rt") as f:
                return json.load(f)

        try:
            rates = sorted(load(self.folder / "jitosol.json.gz").items())
        except OSError:
            return {}
        out = {}
        for e in days:
            if self.path(e).exists():
                rate = next((x for day, x in reversed(rates) if day <= days.get(e + 1, "9")[:10]), rates[0][1])        # when it was paid
                out[e] = {i: (amount / 1e9 * rate, claimed) for i, (amount, claimed) in load(self.path(e)).items()}
        return out


    def amounts(self, epochs):
        """{epoch: {identity: (JitoSOL, claimed)}}"""
        out = {}
        for e in epochs:
            if self.path(e).exists():
                with gzip.open(self.path(e), "rt") as f:
                    out[e] = {i: (amount / 1e9, claimed) for i, (amount, claimed) in json.load(f).items()}
        return out


def waiting(gifts, claims, now, known):
    """For the analyzer: what every validator got last, and what it still can claim. gifts: by_vote() of amounts(), claims: {epoch: the last
    epoch for it}, now: the epoch that runs, known: {vote: [[first epoch, last epoch, identity], ...]}. {vote: {"epoch", "jitosol", "claimed",
    "waits": [[epoch, JitoSOL, last epoch for it], ...], "former": {identity of before: what of it waits for this one}}}"""
    out = {}
    for e in sorted(gifts):
        for vote, parts in gifts[e].items():
            row = out.setdefault(vote, {"waits": [], "former": {}})
            left = [(amount, who) for amount, claimed, who in parts if not claimed]
            row.update(epoch=e, jitosol=round(sum(x[0] for x in parts), 4), claimed=not left)
            if left and claims.get(e, 0) >= now:
                row["waits"].append([e, round(sum(x[0] for x in left), 4), claims[e]])
                for amount, who in left:
                    if who != known[vote][-1][2]:
                        row["former"][who] = round(row["former"].get(who, 0) + amount, 4)
    return out


class Prices:
    """What a SOL was worth in every epoch, in dollars. The past is in the repository, what came after it in <data_dir>/income/sol_usd.json.
    Since December 2026 our own snapshots have the price of Pyth as well: at the end of an epoch the two differ by less than 1%."""

    def __init__(self, data_dir):
        self.path, self.tried = Path(data_dir) / "income" / "sol_usd.json", {}

    def read(self):
        try:
            return {int(e): usd for e, usd in json.loads(self.path.read_text()).items()}
        except (OSError, ValueError):
            return {}

    def step(self, last, now=None):
        """Ask for the latest epoch that is missing, once an hour for each. True when there is a new price."""
        now, known = now or time.time(), self.read()
        todo = [e for e in range(last, max(past_blocks()[2]), -1) if e not in known and now - self.tried.get(e, 0) > 3600]
        if not todo:
            return False
        self.tried[todo[0]] = now
        r = requests.get(TOTALS + str(todo[0]), timeout=30, headers={"User-Agent": AGENT})
        if r.status_code == 404:                                          # Trillium has not counted this epoch yet
            return False
        r.raise_for_status()
        doc = r.json()
        doc = doc[0] if isinstance(doc, list) else doc
        if str(doc.get("epoch")) != str(todo[0]) or not doc.get("sol_price_usd"):
            return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        part = self.path.with_suffix(".part")
        part.write_text(json.dumps({**known, todo[0]: doc["sol_price_usd"]}, sort_keys=True))
        os.replace(part, self.path)
        return True


# ---------------------------------------------------------------------------
# The files
# ---------------------------------------------------------------------------
def blocks(folder, epochs):
    """(epoch, {vote: (stake, slots, skipped, fees, tips, {source: SOL})}), the oldest first; None for the slots of a validator that led none."""
    for epoch in sorted(epochs):
        with gzip.open(Path(folder) / f"{epoch}.json.gz", "rt") as f:
            doc = json.load(f)
        names, out = doc.get("blocks") or (), {}
        for vote, row in doc["rows"].items():
            x = dict(zip(names, row[3])) if len(row) > 3 else {}
            if x.get("leader_slots") and x.get("total_block_rewards_after_burn") is not None:
                out[vote] = (row[0], x["leader_slots"], x["leader_slots"] - min(x.get("blocks_produced") or 0, x["leader_slots"]),
                             x["total_block_rewards_after_burn"], x.get("mev_earned") or 0, {k: x.get(name) or 0 for k, name in BESIDE.items()})
            else:
                out[vote] = (row[0], 0, 0, 0, 0, {})
        if any(row[1] for row in out.values()):
            yield epoch, out


def by_vote(subsidy, known):
    """{epoch: {vote: [(SOL, claimed, identity), ...]}}, mostly one of them. After a change of the identity Jito goes on paying the old one for some
    epochs, for one or two of them both. known: {vote: [[first epoch, last epoch, identity], ...]}"""
    out, whose = {}, identities.owners(known)
    for e, rows in subsidy.items():
        out[e] = mine = {}
        for who, (amount, claimed) in rows.items():
            if who in whose:
                mine.setdefault(identities.owner(whose[who], e), []).append((amount, claimed, who))
    return out


def by_pool(rows):
    """pool_fees of a validator: rows [epoch, SOL for each of POOLS], what each has charged in all these epochs, and in how many of them nobody knows"""
    columns = list(zip(*rows))[1:]
    return {"fields": ["epoch", *(f"{k}_sol" for k in pool_fees.POOLS)], "rows": rows, "total_sol": [round(sum(x or 0 for x in each), 3) for each in columns], "unknown": [sum(x is None for x in each) for each in columns]}


def past_blocks():
    """({epoch: SOL}, {epoch: unix time at which it began}, {epoch: dollars for a SOL}) of the epochs before our own files"""
    doc = json.loads(gzip.decompress(PAST.read_bytes()))
    return tuple({doc["from_epoch"] + i: x for i, x in enumerate(doc[key]) if x is not None} for key in ("fees_sol", "starts", "sol_usd"))


def every_block(own, starts, past, prices=None):
    """blocks of income.json: what the fees in all blocks of an epoch have brought to the validators, every epoch since the last days of 2023, and
    what that is for a day. An epoch took more than two days in 2024 and takes one since October 2026, so only the figure for a day can be compared
    over the years. own: {epoch: SOL} of our own files, starts: {epoch: unix time}, past: past_blocks(), prices: read() of Prices"""
    fees, starts, usd = {**past[0], **own}, {**past[1], **starts}, {**past[2], **(prices or {})}
    span = range(min(fees), max(fees) + 1)
    length = lambda e: starts[e + 1] - starts[e] if e in starts and e + 1 in starts else 0
    return {"from_epoch": span[0], "to_epoch": span[-1], "fees_sol": [fees.get(e) for e in span],
            "fees_sol_a_day": [round(fees[e] / length(e) * 86400, 1) if e in fees and length(e) > 0 else None for e in span],
            "starts": [starts.get(e) for e in span], "sol_usd": [usd.get(e) for e in span]}


def build(figures, earned, subsidy, days, price=earnings.PRICE, prices=None, bills=None, starts=None, past=None, usd=None):
    """({vote: document}, the document of all). figures: blocks(), earned: entries(), subsidy: by_vote(), days: {epoch: date},
    prices: {epoch: SOL} of a ticket where it was another one than price. bills: read() of pool_fees.py, what the stake pools have charged;
    an epoch that is not there is not known yet. starts: {epoch: unix time}, past: past_blocks(), usd: read() of Prices"""
    entry = {vote: {row[0]: row for row in line} for vote, line in earned.items()}
    lines, epochs, sums, middle = defaultdict(list), [], defaultdict(list), defaultdict(list)
    first = min((e for line in entry.values() for e, row in line.items() if row[2] is not None), default=None)          # of Alpenglow
    bills = bills or {}
    billed = lambda e, vote: pool_fees.total(bills[e].get(vote, [0])) if e in bills else 0 if e < pool_fees.FROM else None
    for e, rows in figures:
        alpenglow = first is not None and e >= first
        if alpenglow and sum(e in line and line[e][2] is not None for line in entry.values()) <= len(rows) / 2:
            continue                                                      # the chain has not been read for this epoch yet
        gifts, ticket, each = subsidy.get(e), (prices or {}).get(e, price), []
        for vote in set(rows) | {v for v, line in entry.items() if e in line}:
            stake, slots, skipped, fees, tips, beside = rows.get(vote) or (0, 0, 0, 0, 0, {})
            _, own, rewards, rate, mev = entry.get(vote, {}).get(e) or (e, None, None, None, None)
            voted = rewards is not None
            money = {"commission": rewards * rate / 100 if voted else 0 if alpenglow else None, "fees": fees, "tips": tips * (mev or 0) / 100, **{k: beside.get(k, 0) for k in BESIDE},
                     "bam": sum(x[0] for x in gifts.get(vote, ())) if gifts is not None else None if e >= SUBSIDY_FROM else 0}
            cost = ticket if voted else None                              # who was admitted and has not voted paid too, but nobody can tell that from here
            net = sum(x or 0 for x in money.values()) - cost if voted else None
            each.append((vote, own if own is not None else stake, slots, skipped, money, cost, net))
        epochs.append(e)
        for k in SOURCES:
            known = [x[4][k] for x in each if x[4][k] is not None]
            sums[k].append(round(sum(known), 2) if known else None)
        sums["cost"].append(round(sum(x[5] for x in each if x[5]), 1) if alpenglow else None)
        sums["pool_fees"].append(round(sum(pool_fees.total(x) or 0 for x in bills[e].values()), 2) if e in bills else billed(e, None))
        for low, high in zip(earnings.BANDS, earnings.BANDS[1:]):
            inside = [x for x in each if low <= x[1] and (high is None or x[1] < high) and (x[6] is not None if alpenglow else x[2])]
            put = lambda name, values: middle[name, low].append(round(statistics.median(values), 3) if values else None)
            put("income", [sum(y or 0 for y in x[4].values()) for x in inside])
            put("net", [x[6] for x in inside if x[6] is not None])
            middle["validators", low].append(len(inside))
            for name, some in (("free", [x for x in inside if x[4]["commission"] == 0]), ("paid", [x for x in inside if x[4]["commission"]])):      # most of the difference between two of the same size
                put(f"{name}_income", [sum(y or 0 for y in x[4].values()) for x in some])
                middle[f"{name}_validators", low].append(len(some) if alpenglow else None)
        for vote, stake, slots, skipped, money, cost, net in each:
            fees = billed(e, vote)
            lines[vote].append([e, round(stake), slots, skipped, *(None if x is None else round(x, 4) for x in money.values()), cost, None if net is None else round(net, 4), None if fees is None else round(fees, 4)])
    if not epochs:
        return {}, None
    charged = defaultdict(list)                                            # every epoch with a bill, also those that have no row above
    for e in sorted(bills):
        for vote, three in bills[e].items():
            row = [None if x is None else round(x, 4) for x in three]
            if any(x is None or x for x in row):
                charged[vote].append([e, *row])
    docs = {}
    for vote, line in lines.items():
        if line[-1][0] < epochs[-1] - GONE:
            continue
        left = {e: sum(amount for amount, claimed, _ in rows[vote] if not claimed) for e, rows in subsidy.items() if vote in rows}
        waits = [[e, round(left[e], 4)] for e in sorted(left) if left[e] and e > epochs[-1] - CLAIM_EPOCHS]
        lost = sum(x for e, x in left.items() if e <= epochs[-1] - CLAIM_EPOCHS)
        docs[vote] = {"vote": vote, "format": 1, "fields": list(FIELDS), "rows": line, "bam": {"unclaimed": waits, "never_claimed_sol": round(lost, 4)} if any(vote in x for x in subsidy.values()) else None,
                      "pool_fees": by_pool(charged[vote]) if vote in charged else None}
    every = {
        "meta": {"cluster": "mainnet-beta", "format": 1, "from_epoch": epochs[0], "to_epoch": epochs[-1], "ticket_sol": price, "subsidy_from_epoch": SUBSIDY_FROM, "claim_epochs": CLAIM_EPOCHS,
                 "pools": pool_fees.POOLS, "not_counted": ["doublezero"], "sources": ["ValidatorHistory of Jito", "Trillium", "Jito"]},
        "epochs": epochs, "dates": [days[e][:10] for e in epochs], "all": {f"{k}_sol": sums[k] for k in (*SOURCES, "cost", "pool_fees")},
        "blocks": every_block(dict(zip(epochs, sums["fees"])), starts or {}, past or ({}, {}, {}), usd),
        "by_stake": [{"from_sol": low, "to_sol": high, "validators": middle["validators", low], "median_income_sol": middle["income", low], "median_net_sol": middle["net", low],
                      **{k: {"validators": middle[f"{k}_validators", low], "median_income_sol": middle[f"{k}_income", low]} for k in ("free", "paid")}}
                     for low, high in zip(earnings.BANDS, earnings.BANDS[1:])]}
    return docs, every
