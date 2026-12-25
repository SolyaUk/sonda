#!/usr/bin/env python3
"""
stake_sources.py - how much of the stake hangs on few decisions, and where these put it (v1.0, 2026-12-25)

Trillium (https://trillium.so) sorts the stake accounts of mainnet by their authorities and says for every validator, as soon as
an epoch is over, how much of its stake comes from the Solana Foundation and from stake pools. What is left are accounts of
single owners: who they are nobody says, and one owner can have many of them.

Of a validator SONDA says how much of its stake the Foundation, all pools together and everybody else give, and how large the
largest source is: what one decision has given, one decision can take. Of the network it says the same, and what the stake of a
source does to it. The labels of Trillium become names for that, programs of one house are added up, and for a source that
delegates to several validators we count where in the world it puts its stake:

  shared_fate_pct   how much of all stake stands at the same provider or in the same country as the average SOL of this source,
                    see shared_fate.py. Lower than the number of the network: it goes where others are not
  effect            what the source does to the shared fate of the whole network, in points: the number of today minus the
                    number that the network would have without the stake of this source. Below zero: it spreads the network

The analyzer puts the short form on every validator, automation/source_watch.py keeps every epoch.
"""

import gzip
import json
import os
from array import array
from collections import Counter
from pathlib import Path

from shared_fate import shared_fate

# what belongs together: name -> labels of Trillium
GROUPS = {
    "Solana Foundation": ("FOUNDATION", "FOUNDATION_2"),
    "Jito": ("JITO", "JITO_DIRECTED"),
    "Marinade": ("MARINADE", "MARINADE_NATIVE", "MARINADE_NATIVE_2", "MARINADE_NATIVE_3", "MARINADE_BOND"),
    "Firedancer": ("FIREDANCER", "JUMP_FIREDANCER"),
    "Hylo": ("HYLO", "HYLO_SOL_PLUS"),
}
NAMES = {
    "AERO": "AeroPool", "BACKPACK": "Backpack", "BGSOL": "Bitget", "BINANCE": "Binance", "BLAZESTAKE": "BlazeStake", "BONK": "BONK",
    "BYBIT": "Bybit", "COGENT": "Cogent", "COMPASS": "Solana Compass", "CRYPTO": "Crypto.com", "DAOPOOL": "DAOPool",
    "DEFIDEVCORP": "DeFi Development Corp", "DEFINITY": "Definity", "DOUBLEZERO": "DoubleZero", "DYNOSOL": "DynoSOL", "EVERSOL": "Eversol",
    "FWDI": "Forward Industries", "GATE": "Gate", "HELIUS": "Helius", "JAGPOOL": "JagPool", "JPOOL": "JPool", "LAYER33": "Layer33",
    "LIDO": "Lido", "MEXC": "MEXC", "MONKEDAO": "MonkeDAO", "MOONPAY": "MoonPay", "MRGNFI": "marginfi", "PHASE_LABS": "Phase Labs",
    "PICOSOL": "picoSOL", "STAKINGFACILITIES": "Staking Facilities", "STKESOL": "SOL Strategies", "VAULT": "The Vault", "XANDEUM": "Xandeum",
}
GROUP_OF = {label: name for name, labels in GROUPS.items() for label in labels}
FOUNDATION = "Solana Foundation"
DUST = 10                        # SOL; pools leave crumbs with validators that they have left
SPREAD_VALIDATORS = 5            # to say where a source puts its stake it must have had a choice
LISTED_SOL = 10_000              # smaller sources are added up


UNNAMED = "Unnamed "


def name_of(label):
    """The name of a source. Unknown authorities keep the beginning of their address: "Unnamed 59L2"."""
    if label in GROUP_OF:
        return GROUP_OF[label]
    if label.startswith(("UNK_", "UNKNOWN_")):
        return UNNAMED + label.split("_", 1)[1]
    return NAMES.get(label) or label.replace("_", " ").title()


def is_pool(name):
    return name != FOUNDATION and not name.startswith(UNNAMED)


def of_row(row):
    """(stake in SOL, {source: SOL}) from one row of Trillium, or None when it has no such figures."""
    total, labels = row.get("activated_stake") or 0, row.get("stake_pools")
    if not isinstance(labels, dict) or not total:
        return None
    parts = Counter()
    for label, sol in labels.items():
        parts[name_of(label)] += sol or 0
    given = sum(parts.values())
    if given > total:            # before 2026 accounts that were on their way out were counted as well
        parts = Counter({k: v * total / given for k, v in parts.items()})
    return total, {k: v for k, v in parts.most_common() if v >= 1}


def short(epoch, stake, parts):
    """record.stake_sources. pools_pct: stake pools and other sources with a name, exchanges and companies too. others_pct: all
    the other owners, nobody knows how many they are. largest: [name, percent], the name is null for one owner without a name."""
    pools, given = sum(v for k, v in parts.items() if is_pool(k)), parts.get(FOUNDATION, 0)
    share, top = lambda sol: round(100 * sol / stake, 2), max(parts, key=parts.get, default=None)
    return {"epoch": epoch, "foundation_pct": share(given), "pools_pct": share(pools), "others_pct": share(max(0, stake - given - pools)),
            "largest": [None if top.startswith(UNNAMED) else top, share(parts[top])] if top else None}


def network(rows):
    """What all sources together look like. rows: [{"stake": SOL, "parts": {source: SOL}, "participant": in the program of the
    Foundation, "top": in the superminority, "place": (provider, country code, city, continent) or None}]. Returns (summary,
    sources)."""
    total = sum(r["stake"] for r in rows)
    placed = [r for r in rows if r["place"]]
    fate = lambda source=None: shared_fate([(max(0, r["stake"] - r["parts"].get(source, 0)), *r["place"][:2]) for r in placed])
    each, net = fate()
    pct = lambda part, whole: round(100 * part / whole, 2) if whole else None
    middle = lambda xs: sorted(xs)[len(xs) // 2] if xs else None

    def spread(weight, members):
        """Where the stake stands that weight(row) gives out."""
        where = [Counter() for _ in range(4)]
        for r in members:
            for counter, name in zip(where, r["place"] or ()):
                counter[name] += weight(r)
        known = sum(where[1].values())
        first = lambda counter: [counter.most_common(1)[0][0], pct(counter.most_common(1)[0][1], known)] if counter else None
        given = sum(weight(r) for r in members)
        return {"median_validator_sol": round(middle([r["stake"] for r in members])), "superminority_pct": pct(sum(weight(r) for r in members if r["top"]), given),
                "shared_fate_pct": round(100 * sum(weight(r) * x for r, x in zip(placed, each)) / known, 2) if known else None,
                "providers": len(where[0]), "countries": len(where[1]), "cities": len(where[2]),
                "largest_provider": first(where[0]), "largest_country": first(where[1]), "largest_city": first(where[2]),
                "continents": {k: pct(v, known) for k, v in where[3].most_common()}}

    members = {}
    for r in rows:
        for name, sol in r["parts"].items():
            if sol >= DUST:
                members.setdefault(name, []).append(r)
    sums, out = {name: sum(r["parts"][name] for r in ms) for name, ms in members.items()}, []
    for name in sorted(sums, key=lambda n: -sums[n]):
        if sums[name] < LISTED_SOL:
            break
        ms, line = members[name], {"name": name, "stake_sol": round(sums[name]), "stake_pct": pct(sums[name], total), "validators": len(members[name])}
        if len(ms) >= SPREAD_VALIDATORS:
            line.update(spread(lambda r: r["parts"].get(name, 0), ms))
            line["effect"] = round(100 * (net - fate(name)[1]), 3) if net is not None else None
        out.append(line)

    foundation, inside = [r for r in rows if r["parts"].get(FOUNDATION, 0) >= DUST], [r for r in rows if r["participant"]]
    spreads = next((line for line in out if line["name"] == FOUNDATION), {})
    given = lambda rs: sum(r["parts"].get(FOUNDATION, 0) for r in rs)
    pools, small = sum(v for k, v in sums.items() if is_pool(k)), [n for n in sums if sums[n] < LISTED_SOL]
    summary = {
        "foundation": {"validators": len(foundation), "stake_sol": round(given(rows)), "stake_pct": pct(given(rows), total),
                       "more_than_half_of": sum(r["parts"][FOUNDATION] * 2 > r["stake"] for r in foundation),
                       "under_50k_without_it": sum(r["parts"][FOUNDATION] >= SUPPORTED and r["stake"] - r["parts"][FOUNDATION] < INDEPENDENT for r in foundation),
                       "shared_fate_pct": spreads.get("shared_fate_pct"), "effect": spreads.get("effect")},
        # everybody who is in the program today, with all of their stake: what of it is not from the Foundation
        "participants": {"validators": len(inside), "stake_sol": round(sum(r["stake"] for r in inside)), "stake_pct": pct(sum(r["stake"] for r in inside), total),
                         "from_foundation_sol": round(given(inside)), "from_others_sol": round(sum(r["stake"] for r in inside) - given(inside))},
        # all sources with a name: stake pools, exchanges, companies; the unnamed ones belong to the others
        "pools": {"sources": sum(map(is_pool, sums)), "stake_sol": round(pools), "stake_pct": pct(pools, total)},
        "others": {"stake_sol": round(total - pools - given(rows)), "stake_pct": pct(total - pools - given(rows), total)},
    }
    rest = {"sources": len(small), "stake_sol": round(sum(sums[n] for n in small))}
    return summary, {"network": {"stake_sol": round(total), "validators": len(rows), **spread(lambda r: r["stake"], rows)}, "sources": out, "smaller": rest}


# ----- epoch by epoch, from the files that source_watch.py keeps -----

FEW = 300                        # an answer with fewer validators than that is not a whole epoch of mainnet
SUPPORTED = 5_000                # SOL of the Foundation; less than that is what was left behind
SETTLED = 2                      # records in a row without it, then the validator has left the program
OWN = ((0, 1_000), (1_000, 10_000), (10_000, 25_000), (25_000, 50_000), (50_000, 100_000), (100_000, None))
INDEPENDENT = 50_000             # SOL without the Foundation: from here on it calls a validator not dependent (its case study, January 2026)
AFTER = {"30d": 30, "90d": 90, "365d": 365}
# from the same rows, so that nobody has to be asked twice: the blocks of a validator and what they brought, under the names
# of Trillium. SOL of the whole epoch, milliseconds, millions of compute units; what an epoch does not have is null
BLOCKS = ("leader_slots", "blocks_produced", "total_block_rewards_after_burn", "total_priority_fees", "validator_signature_fees", "mev_earned", "total_jito_tips",
          "gravity_payments", "total_rakurai_tips", "landx_fees", "bam_preconf_fees", "avg_cu_per_block", "avg_user_tx_per_block", "slot_duration_mean",
          "shred_span_mean_ms", "votor_notar_latency_ms", "votor_finalize_latency_ms", "votor_finalize_ratio", "mean_vote_latency")


def of_blocks(row):
    """[the figures of BLOCKS], None for a validator without a leader slot. Some numbers come as texts."""
    def number(key):
        try:
            x = round(float(row.get(key)) / (1e6 if key == "avg_cu_per_block" else 1), 4)
            return int(x) if x == int(x) else x
        except (TypeError, ValueError, OverflowError):
            return None
    return [number(k) for k in BLOCKS] if row.get("leader_slots") else None


def keep(rows):
    """What we keep of the rows of one epoch: {vote: [stake, 1 when it voted, {label: SOL}, of_blocks() or nothing]}. Validators
    without votes are not on the list of Trillium before Alpenglow, since then they have empty fields."""
    votes = lambda r: any(r.get(k) for k in ("vote_credits", "votor_votes_cast", "votes_cast"))
    known = any(votes(r) for r in rows)
    return {r["vote_account_pubkey"]: [round(r["activated_stake"]), int(votes(r) or not known), {k: round(v, 1) for k, v in r["stake_pools"].items() if v and v >= 1},
                                       *(x for x in [of_blocks(r)] if x)]
            for r in rows if r.get("vote_account_pubkey") and r.get("activated_stake") and isinstance(r.get("stake_pools"), dict)}


def save(folder, epoch, rows):
    """<folder>/<epoch>.json.gz from the rows of Trillium. False when they are not a whole epoch. A file that is there is
    written anew only when the figures have changed."""
    kept, path = keep(rows), Path(folder) / f"{int(epoch)}.json.gz"
    if len(kept) < FEW or not any(x[2] for x in kept.values()):
        return False
    body = gzip.compress(json.dumps({"epoch": int(epoch), "blocks": BLOCKS, "rows": kept}, separators=(",", ":"), sort_keys=True).encode(), 9, mtime=0)
    if not path.exists() or path.read_bytes() != body:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{os.getpid()}.tmp")
        tmp.write_bytes(body)
        os.replace(tmp, path)
    return True


def kept(folder):
    """The epochs of which there is a file, the oldest first."""
    return sorted(int(p.name.split(".")[0]) for p in Path(folder).glob("*.json.gz") if p.name.split(".")[0].isdigit())


def read(folder, epochs=None):
    """(epoch, rows of keep()) one after the other."""
    for epoch in kept(folder) if epochs is None else epochs:
        with gzip.open(Path(folder) / f"{epoch}.json.gz", "rt") as f:
            yield epoch, json.load(f)["rows"]


class Past:
    """All epochs that were kept, one after the other: add() them from the oldest to the latest, then ask."""

    def __init__(self):
        self.epochs, self.dates, self.sums, self.count, self.total = [], [], [], [], []
        self.voted, self.half, self.weak, self.now = [], [], [], {}
        self.fate, self.effect, self.net = [], [], []          # of the stake of the Foundation, and of all stake
        self.track = {}                  # vote -> number of the record, stake, stake of the Foundation, again and again

    def add(self, epoch, date, rows, places=None):
        """rows: what keep() has kept; places: {vote: (provider, country code)} in that epoch, to say where the Foundation puts its stake."""
        sums, count, half, weak, i, placed = Counter(), Counter(), 0, 0, len(self.epochs), []
        for vote, (stake, voted, labels, *_) in rows.items():    # stake counts wherever it lies, also with somebody who is off
            if voted:
                self.track.setdefault(vote, array("q")).extend((i, round(stake), round(sum(labels.get(x, 0) for x in GROUPS[FOUNDATION]))))
            known = of_row({"activated_stake": stake, "stake_pools": labels})
            if not known:
                continue
            for name, sol in known[1].items():
                if sol >= DUST:
                    sums[name] += sol; count[name] += 1
            if places and vote in places:
                placed.append((stake, *places[vote], known[1]))
            given = known[1].get(FOUNDATION, 0)
            half += 2 * given > stake; weak += given >= SUPPORTED and stake - given < INDEPENDENT
        self.epochs.append(epoch); self.dates.append(date); self.sums.append(sums); self.count.append(count); self.half.append(half); self.weak.append(weak)
        self.total.append(sum(x[0] for x in rows.values())); self.voted.append(sum(x[1] for x in rows.values()))
        self.now = {vote: x[0] for vote, x in rows.items() if x[1]}
        each, net = shared_fate([x[:3] for x in placed])
        fate = effect = None
        weight = [x[3].get(FOUNDATION, 0) for x in placed]
        if net is not None and sum(w > 0 for w in weight) >= SPREAD_VALIDATORS:
            fate = round(100 * sum(w * e for w, e in zip(weight, each)) / sum(weight), 1)
            effect = round(100 * (net - shared_fate([(max(0, x[0] - w), x[1], x[2]) for x, w in zip(placed, weight)])[1]), 2)
        self.net.append(round(100 * net, 1) if net is not None else None); self.fate.append(fate); self.effect.append(effect)

    def history(self):
        """How much the Foundation, all pools together and everybody else delegated in every epoch."""
        given, pools = [s[FOUNDATION] for s in self.sums], [sum(v for k, v in s.items() if is_pool(k)) for s in self.sums]
        return {"epochs": self.epochs, "dates": self.dates, "stake_sol": [round(t) for t in self.total], "validators": self.voted, "shared_fate_pct": self.net,
                "foundation": {"stake_sol": [round(x) for x in given], "validators": [c[FOUNDATION] for c in self.count], "shared_fate_pct": self.fate, "effect": self.effect,
                               "more_than_half_of": self.half, "under_50k_without_it": self.weak},
                "pools": {"stake_sol": [round(x) for x in pools]}, "others": {"stake_sol": [round(t - g - p) for t, g, p in zip(self.total, given, pools)]}}

    def left_alone(self, day_of):
        """What became of the validators to which the Foundation stopped delegating. One row for each: [vote, the first record without
        it, the stake that it had then, what the Foundation had given before, stake now (0: it does not vote any more), the last
        epoch in which it voted]. day_of(epoch) = days since some day; between two records nobody looked, so an epoch here can be
        a few epochs late. Who left and came back counts from the last time.
        Whether the money left because the server had been switched off or the other way round, the figures do not say:
        "together" are those who did not vote any more in the next record, and they are not part of the shares below."""
        epochs, rows = self.epochs, []
        for vote, flat in self.track.items():
            seen = {flat[k]: (flat[k + 1], flat[k + 2]) for k in range(0, len(flat), 3)}
            with_it = [i for i, (_, given) in seen.items() if given >= SUPPORTED]
            if not with_it or with_it[-1] > len(epochs) - 1 - SETTLED:
                continue
            last = with_it[-1]
            given = max(g for i, (_, g) in seen.items() if last - 5 <= i <= last)          # the program takes it back in steps
            # the first record without it says best what the others gave: before that, stake on its way out was counted as well
            stake, crumbs = seen[min((i for i in seen if i > last), default=last)]
            rows.append([vote, epochs[last + 1], max(0, stake - crumbs), given, self.now.get(vote, 0), epochs[max(seen)]])
        rows.sort(key=lambda r: (-r[1], r[0]))

        def share(part, days):
            """Of those who left at least that long ago and did not stop at once: how many still voted that many days later."""
            old = [r for r in part if day_of(epochs[-1]) - day_of(r[1]) >= days]
            alive = [r for r in old if day_of(r[5]) - day_of(r[1]) >= days]
            return {"of": len(old), "vote_pct": round(100 * len(alive) / len(old), 1) if old else None}

        stayed = [r for r in rows if r[5] >= r[1]]
        table = []
        for low, high in OWN:
            part = [r for r in stayed if r[2] >= low and (high is None or r[2] < high)]
            table.append({"own_from_sol": low, "own_to_sol": high, "validators": len(part), "vote_now": sum(r[4] > 0 for r in part),
                          **{k: share(part, d) for k, d in AFTER.items()}})
        alive = sorted(r[4] for r in stayed if r[4])
        return {"fields": ["vote", "epoch", "own_sol", "foundation_sol", "stake_now_sol", "last_epoch"], "rows": rows, "left": len(rows),
                "together": len(rows) - len(stayed), "stayed": len(stayed), "vote_now": len(alive), "median_stake_now_sol": alive[len(alive) // 2] if alive else None,
                "all": {k: share(stayed, d) for k, d in AFTER.items()}, "by_own_stake": table}


def of_foundation(files, votes):
    """{vote: [(epoch, SOL of the Foundation), ...]} for the validators to which it ever delegated. files: read()"""
    seen = {}
    for epoch, rows in files:
        for vote, (_, _, labels, *_) in rows.items():
            if vote in votes:
                seen.setdefault(vote, []).append((epoch, sum(labels.get(x, 0) for x in GROUPS[FOUNDATION])))
    return {vote: line for vote, line in seen.items() if any(sol for _, sol in line)}
