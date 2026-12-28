"""
earnings.py - does a validator pay for itself (v1.1, 2026-12-27)

Since Alpenglow (epoch 1064) every epoch costs a validator the admission ticket, 0.8 SOL in December 2026, however small its
stake is. record.ticket says who runs out of money for it, this says who earns it. What an epoch brings to the operator:

  commission   its part of the inflation rewards. The chain writes down what the validator has earned, and the commission that
               counts is the one from the start of the epoch before (SIMD-0249). It arrives in the first block of the next
               epoch, and there it was what we count for 417 of 422 validators
  blocks       priority fees and the half of the signature fees that is not burned. All of it is the operator's, until
               SIMD-0123 (block revenue sharing) opens
  others       what is paid next to the block, see block_income.py
  tips         its part of the Jito tips
  bam          the subsidy of Jito for validators that run BAM, which becomes smaller step by step in 2027, see income.py

Averages over the last WINDOW epochs that are over, for those in which the validator was admitted and voted. What the server
costs is not in it, and neither is what an operator gives back to its stakers of its own accord: nobody can see that on the
chain.

validator_series.py keeps what the accounts of the chain say (paid(), <data_dir>/series/paid.json); source_watch.py adds what
the blocks have brought and publishes epochs/mainnet-beta/earnings.json; the analyzer puts the row of a validator on its record.

without_foundation: what would come in without the stake of the Solana Foundation. Everything that a validator earns follows its
stake, so with half of it gone half of the income is gone, and the ticket costs the same.
"""

import statistics
from collections import defaultdict

import block_income
import stake_sources
import steward_rules as chain

WINDOW, LEAST = 10, 3            # epochs; a validator with less than three of them is left out
KEEP = 16                        # epochs in paid.json: the figures of the blocks come a day or two later than those of the chain
PRICE = 0.8                      # SOL, when nobody has seen the price of a ticket (ticket_watch.py)
BANDS = (0, 25_000, 50_000, 100_000, 250_000, 1_000_000, None)
RATES = (0, 5, 10)               # per cent: with how much stake does such a commission pay for the ticket
OTHER = (0.25, 0.5, 1, 2)        # times the price of today: operators have asked for a cheaper ticket (discussion 730 of the SIMDs)
FIELDS = ("vote", "epochs", "stake_sol", "slots", "commission_sol", "blocks_sol", "others_sol", "tips_sol", "net_sol", "without_foundation_sol", "bam_sol")


def paid(histories, epoch, keep=KEEP):
    """{vote: [[epoch, stake, rewards, commission, commission on MEV], ...]} for so many epochs before this one, SOL and percent.
    histories: {vote: rows of steward_rules.read_history()}. Epochs without rewards are left out: it was not admitted or did not vote."""
    out = {}
    for vote, rows in histories.items():
        line = []
        for e in range(epoch - keep, epoch):
            if e in rows and rows[e][9] not in (0, chain.NONE64) and rows[e][10] != chain.NONE64:
                rate = next((rows[k][3] for k in (e - 2, e - 1, e) if k in rows and rows[k][3] <= 100), 0)       # a new account takes a later one
                line.append([e, round(rows[e][10] / 1e9), round(rows[e][9] / 1e9, 6), rate, rows[e][1] / 100 if rows[e][1] <= 10000 else 0])
        if line:
            out[vote] = line
    return out


def given(rows):
    """{vote: which part of its stake the Foundation delegates} for those to whom it does. rows: those of a file of stake_sources.py"""
    out = {}
    for vote, (stake, _, labels, *_) in rows.items():
        sol = sum(labels.get(x, 0) for x in stake_sources.GROUPS[stake_sources.FOUNDATION])
        if sol >= stake_sources.SUPPORTED:
            out[vote] = min(1, sol / stake)
    return out


def supported(rows, part, price, continent):
    """What the stake of the Foundation means for the ticket. part: given(), continent(vote) -> code or None"""
    mine = [(r[0], r[-1] + price, (r[-1] + price) * (1 - part[r[0]])) for r in rows if r[0] in part]
    count = lambda some: {"validators": len(some), "covered": sum(now >= price for _, now, _ in some), "covered_without": sum(rest >= price for _, _, rest in some)}
    lands = defaultdict(list)
    for x in mine:
        lands[continent(x[0])].append(x)
    return {**count(mine), "by_continent": {k: count(some) for k, some in sorted(lands.items(), key=lambda x: -len(x[1])) if k}} if mine else None


def build(paid, kept, price=PRICE, part=None, continent=lambda vote: None, subsidy=None):
    """The document, or None when there is too little. kept: [(epoch, rows of block_income.figures())], the oldest first; part: given(),
    subsidy: income.by_vote()"""
    voted = defaultdict(int)
    for line in paid.values():
        for e, *_ in line:
            voted[e] += 1
    kept = [(e, rows) for e, rows in kept if voted[e] > len(rows) / 2][-WINDOW:]         # epochs that both sides know
    if len(kept) < LEAST:
        return None
    figures, rows, gross = dict(kept), [], defaultdict(float)
    for vote, line in paid.items():
        line = [x for x in line if x[0] in figures]
        gross["stake"] += sum(x[1] for x in line)
        gross["inflation"] += sum(x[2] for x in line)
        if len(line) < LEAST:
            continue
        sums = [0.0] * 7
        for e, stake, rewards, rate, mev in line:
            slots, _, fees, tips, others, _ = figures[e].get(vote) or (0, 0, 0, 0, 0, False)
            for i, x in enumerate((stake, slots, rewards * rate / 100, fees, others, tips * mev / 100, sum(x[0] for x in (subsidy or {}).get(e, {}).get(vote, ())))):
                sums[i] += x / len(line)
        rows.append([vote, len(line), *sums, sum(sums[2:]) - price])
    if not rows:
        return None
    for _, each in kept:
        for name, sol in zip(("blocks", "tips", "others"), block_income.network(each)[2:]):
            gross[name] += sol
    per_sol = {k: gross[k] / gross["stake"] for k in ("blocks", "others", "tips", "inflation")}
    stake = sum(r[2] for r in rows)
    pays = lambda at: [r for r in rows if r[-1] + price >= at]
    share = lambda some: round(100 * (1 - sum(r[2] for r in some) / stake), 2)
    enough = pays(price)
    middle = lambda xs: round(statistics.median(xs), 2) if xs else None
    bands = []
    for low, high in zip(BANDS, BANDS[1:]):
        inside = [r for r in rows if low <= r[2] and (high is None or r[2] < high)]
        bands.append({"from_sol": low, "to_sol": high, "validators": len(inside), "covered": sum(r[-1] >= 0 for r in inside),
                      "median_income_sol": middle([r[-1] + price for r in inside]), "median_net_sol": middle([r[-1] for r in inside])})
    rows.sort(key=lambda r: -r[2])
    return {
        "meta": {"cluster": "mainnet-beta", "format": 1, "from_epoch": kept[0][0], "to_epoch": kept[-1][0], "epochs": len(kept), "ticket_sol": price, "sources": ["ValidatorHistory of Jito", "Trillium"]},
        "validators": len(rows), "covered": len(enough), "covered_by_commission_alone": sum(r[4] >= price for r in rows),
        "not_covered": {"validators": len(rows) - len(enough), "stake_pct": share(enough)},
        "at_other_prices": [{"ticket_sol": round(k * price, 3), "covered": len(pays(k * price)), "not_covered": len(rows) - len(pays(k * price)), "not_covered_stake_pct": share(pays(k * price))} for k in OTHER],
        "per_100k_sol": {f"{k}_sol": round(1e5 * x, 3) for k, x in per_sol.items()},
        "needed": [{"commission_pct": c, "stake_sol": round(price / (per_sol["blocks"] + per_sol["others"] + per_sol["inflation"] * c / 100), -2)} for c in RATES],
        "by_stake": bands, "foundation": supported(rows, part or {}, price, continent), "fields": list(FIELDS),
        "rows": [[r[0], r[1], round(r[2]), round(r[3], 1), *(round(x, 3) for x in (*r[4:8], r[-1])), round((r[-1] + price) * (1 - part[r[0]]), 3) if r[0] in (part or ()) else None, round(r[8], 3)]
                 for r in rows],
    }
