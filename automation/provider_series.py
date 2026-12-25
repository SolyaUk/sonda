"""
provider_series.py - a hosting provider epoch by epoch (v1.1, 2026-12-25)

Used by epochs.py, for every cluster. Results:
  epochs/<cluster>/providers/<slug>.json   one provider, from its first to its last epoch with a validator
  epochs/<cluster>/providers/axis.json     dates of the epochs, the whole network to compare with, all files

On mainnet the files begin in May 2024: the epochs before our own snapshots come from past/, see past_from_chain.py.
axis.own_from_epoch is the first of our own, came and left are not known for it.

The slug is the one of the site: lower case, everything that is not a letter or a digit becomes one "-".
All rows have one value per epoch, null = not known:
  stake_pct, stake_sol, rank    its share of all stake at the start of the epoch, and its place by stake
  validators, cities            validators there, and in how many cities (metros)
  came, left                    validators that were not there an epoch ago, and those that are not there any more;
                                short switches to a spare server do not count
  offline_pct                   share of the time in which its validators were delinquent. A validator that stays
                                dark for more than a day was given up by its operator, that time is left out. Since
                                25 May 2026
  performance_pct               mainnet: how much of the possible rewards for voting the validator in the middle
                                earned, see validator_series.py; the last epoch follows an epoch later
"""

import logging
import re
import statistics
import unicodedata
from bisect import bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timezone

logger = logging.getLogger("epochs")

FORMAT = 1
DAY = 86400
ROWS = ("stake_pct", "stake_sol", "rank", "validators", "cities", "came", "left", "offline_pct", "performance_pct")


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", unicodedata.normalize("NFKD", name.lower())).strip("-")


def visits(runs):
    """[(provider, first, last)] of one validator, positions in the list of epochs; a move to another city of the
    same provider is not a new visit."""
    out = []
    for a, b, place, _ in runs:
        if out and out[-1][0] == place[0]:
            out[-1][2] = b
        else:
            out.append([place[0], a, b])
    return out


def offline(cluster, up):
    """Per epoch {provider: [seconds watched, seconds dark]}, None for the whole network as the provider."""
    out, size, known = [defaultdict(lambda: [0, 0]) for _ in cluster.epochs], len(cluster.epochs), {}
    ends = up.starts[1:] + [up.now]

    def running(a, b):                        # the service itself may have stood still for a part of it
        if (a, b) not in known:
            known[a, b] = b - a - up.lost(a, b)
        return known[a, b]

    for vote in cluster.runs:
        seen, dark = up.dark(vote)
        for part, spans in ((0, seen), (1, [(a, b) for a, b in dark if b - a <= DAY])):
            for a, b in spans:
                k = max(0, bisect_right(up.starts, a) - 1)
                while k < size and up.starts[k] < b:
                    x, y, home = max(a, up.starts[k]), min(b, ends[k]), cluster.homes[k].get(vote)
                    if home and x < y:
                        for name in (home[0], None):
                            out[k][name][part] += running(x, y)
                    k += 1
    return out


def prepend(docs, axis, past):
    """Puts the epochs before our own snapshots in front of the files. past: {"axis", "files"} as from build()."""
    before, own = past["axis"], axis["from_epoch"]
    if before["to_epoch"] != own - 1:
        raise ValueError(f"the past ends with epoch {before['to_epoch']}, our own snapshots begin with {own}")
    nobody = {"stake_pct": 0, "stake_sol": 0, "validators": 0, "cities": 0}
    for key, old in past["files"].items():
        new = docs.get(key)
        if new and new["provider"] != old["provider"]:
            logger.warning(f"no past for {new['provider']!r}: the file {key!r} belonged to {old['provider']!r}")
            continue
        if not new:
            docs[key] = old
        else:
            between = new["from_epoch"] - old["to_epoch"] - 1
            docs[key] = {**new, "from_epoch": old["from_epoch"], **{row: old[row] + [nobody.get(row)] * between + new[row] for row in ROWS}}
        axis["files"][key] = {k: docs[key][k] for k in ("provider", "from_epoch", "to_epoch")}
    for name, line in axis.items():
        if isinstance(line, list):
            line[:0] = before[name]
    axis.update(from_epoch=before["from_epoch"], own_from_epoch=own)


def build(cluster, up, performance=None, alpenglow=None):
    """({slug: document}, axis). performance: {vote: {epoch: percent}} on mainnet."""
    first, last = cluster.epochs[0], cluster.epochs[-1]
    at = {epoch: k for k, epoch in enumerate(cluster.epochs)}
    size, dark = len(cluster.epochs), offline(cluster, up)
    pct = lambda pair: round(100 * pair[1] / pair[0], 3) if pair[0] else None
    table, came, left = [], [Counter() for _ in range(size)], [Counter() for _ in range(size)]
    for runs in cluster.runs.values():
        for provider, a, b in visits(runs):
            if a:
                came[a][provider] += 1
            if b + 1 < size:
                left[b + 1][provider] += 1
    sol = [((s.get("stake") or {}).get("total_active_lamports") or 0) / 1e9 for s in cluster.snaps]
    middle = []
    for k, (epoch, rows, homes) in enumerate(zip(cluster.epochs, cluster.rows, cluster.homes)):
        stake, count, cities, earned = Counter(), Counter(), defaultdict(set), defaultdict(list)
        for vote, r in rows.items():
            done = (performance or {}).get(vote, {}).get(epoch)
            if done is not None:
                earned[None].append(done)
            if vote not in homes:
                continue
            provider = homes[vote][0]
            stake[provider] += r.stake; count[provider] += 1; cities[provider].add(homes[vote][1:])
            if done is not None:
                earned[provider].append(done)
        order = {name: i for i, name in enumerate(sorted(count, key=lambda n: (-stake[n], n)), 1)}
        table.append({name: {
            "stake_pct": round(stake[name], 3), "stake_sol": round(stake[name] * sol[k] / 100) if sol[k] else None, "rank": order[name],
            "validators": count[name], "cities": len(cities[name]), "came": came[k][name] if k else None, "left": left[k][name] if k else None,
            "offline_pct": pct(dark[k][name]) if name in dark[k] else None,
            "performance_pct": round(statistics.median(earned[name]), 2) if earned[name] else None} for name in count})
        middle.append(round(statistics.median(earned[None]), 2) if earned[None] else None)

    docs, files = {}, {}
    for name in sorted({n for row in table for n in row}, key=lambda n: -sum(row[n]["stake_pct"] for row in table if n in row)):
        here = [k for k, row in enumerate(table) if name in row]
        a, b, key = cluster.epochs[here[0]], cluster.epochs[here[-1]], slug(name)
        if not key or key in docs:            # two names with one slug: the larger provider has the file
            logger.warning(f"{cluster.cluster}: no file of epochs for {name!r}, its slug {key!r} is taken")
            continue
        empty = {**dict.fromkeys(ROWS), "stake_pct": 0, "stake_sol": 0, "validators": 0, "cities": 0}
        def value(epoch, row):
            if epoch not in at:
                return None
            k = at[epoch]
            return table[k][name][row] if name in table[k] else {**empty, "came": came[k][name], "left": left[k][name]}[row]
        docs[key] = {"provider": name, "format": FORMAT, "from_epoch": a, "to_epoch": b, "left_after": left[here[-1] + 1][name] if here[-1] + 1 < size else None,
                     **{row: [value(e, row) for e in range(a, b + 1)] for row in ROWS}}
        files[key] = {"provider": name, "from_epoch": a, "to_epoch": b}
    line = lambda xs: [xs[at[e]] if e in at else None for e in range(first, last + 1)]
    axis = {"cluster": cluster.cluster, "genesis": cluster.genesis, "format": FORMAT, "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "from_epoch": first, "to_epoch": last, "alpenglow_from_epoch": alpenglow, "starts": line([round(t) for t in up.starts]),
            "validators": line([len(rows) for rows in cluster.rows]), "stake_sol": line([round(x) or None for x in sol]),
            "providers": line([len(row) for row in table]), "offline_pct": line([pct(d[None]) if None in d else None for d in dark]),
            "median_performance_pct": line(middle), "files": files}
    return docs, axis
