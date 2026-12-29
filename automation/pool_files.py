"""
pool_files.py - the stake pools with a public ranking, one small file each (v1.1, 2026-12-29)

  current/mainnet-beta/pools/xshin.json, pools/sol-strategies.json, pools/jpool.json

One row for every validator that the pool ranks, in the order of its rank: whether it has a place, what the pool has against it, and where
it stands. It is what pools_fetch.py has read and the analyzer has put on the records (pool_ranks), without the other three megabytes of
validators.json. The ranks are those of the pools themselves, SONDA does not rate anybody here. How much stake a pool has given to
one validator is not in the files.

JagPool has jagpool.json with the proof of every place, the pool of Jito jito.json with a forecast.
"""

import statistics

POOLS = {"xshin": "shinobi", "sol-strategies": "solstrategies", "jpool": "jpool_perf"}
FIELDS = ("vote", "identity", "name", "logo_v", "rank", "score", "place", "status", "member", "waits", "why", "cost", "country_code", "city", "provider", "lat", "lon",
          "shared_fate_pct", "stake_sol", "delinquent", "commission_pct", "mev_commission_pct", "kept_pct", "rank_30d", "score_30d", "days_30d")
MONTH = ("rank_30d", "score_30d", "days_30d")                              # SOL Strategies: what the pool goes by, see wiz_days.py
FROM_CARD = ("country_code", "metro", "provider", "lat", "lon", "shared_fate_pct", "stake_sol", "delinquent", "commission_pct", "mev_commission_pct", "kept_pct")
WAITS_SOL = 2                              # JPool and xSHIN: a place with less than that behind it is still waiting for its stake
COUNTS_SOL = 1000                          # what a place is worth: without those whose stake is only coming or going
COSTS = {"network": "asn_concentration_score", "city": "city_concentration_score", "both": "asncity_concentration_score"}


def score_of(name, entry):
    """0 to 100, None where the pool only says the rank."""
    score = entry.get("score")
    return None if score is None else round(score * 100 if name == "xshin" else score, 1)


def place_of(name, entry):
    """Does the pool give it stake for its rank? In JPool a validator can have stake for other reasons, that is no place. xSHIN decides once an epoch:
    who is joining has the place and waits for the stake, and who is leaving has lost it although the stake is still there."""
    if name == "xshin":
        return entry.get("status") in ("staked", "joining")
    return bool(entry.get("has_perf_stake") if name == "jpool" else entry.get("has_stake"))


def cost_of(entry):
    """SOL Strategies: the points that the place of a validator costs, because much stake stands in its network, in its city, or in both at once."""
    if entry.get("location_penalty") is None:
        return None
    parts = entry.get("components") or {}
    return {"all": abs(round(entry["location_penalty"], 2)), **{k: abs(round(parts.get(key) or 0, 2)) for k, key in COSTS.items()}}


def why_not(entry):
    """xSHIN: why it cannot get in, in the words of the pool. What the pool has against somebody on its black list is not repeated."""
    return ["blacklisted by the pool" if reason.lower().startswith("blacklisted") else reason for reason in entry.get("noneligibility") or []]


def tables(validators, pools, cards, meta):
    """{"pools/<name>.json": document}. cards: {vote: a row of cards.json as a dict}, pools: metrics.pools.pools"""
    known = [((r.get("activated_stake_lamports") or 0), r["shared_fate"]["pct"]) for r in validators if (r.get("shared_fate") or {}).get("pct") is not None]
    risk = round(sum(w * pct for w, pct in known) / sum(w for w, _ in known), 1) if sum(w for w, _ in known) else None
    out = {}
    for name, key in POOLS.items():
        about = pools.get(key) or {}
        mine = [(r["vote_account"], r["pool_ranks"][key]) for r in validators if r.get("vote_account") in cards and (r.get("pool_ranks") or {}).get(key)]
        if not mine or not about.get("updated"):
            continue
        rows, shares = [], []
        for vote, entry in sorted(mine, key=lambda x: (x[1].get("rank") is None, x[1].get("rank") or 0, x[0])):
            card, place = cards[vote], place_of(name, entry)
            given = entry.get("perf_stake_sol" if name == "jpool" else "stake_sol") or 0
            if place and given >= COUNTS_SOL:
                shares.append(given)
            rows.append([vote, card["identity"], card["name"], card["logo_v"], entry.get("rank"), score_of(name, entry), place, entry.get("status") if name == "xshin" else None,
                         bool(entry.get("has_stake")), place and given < WAITS_SOL if name in ("jpool", "xshin") else None, why_not(entry) if name == "xshin" else None,
                         cost_of(entry) if name == "sol-strategies" else None, *(card[k] for k in FROM_CARD), *(entry.get(k) for k in MONTH)])
        out[f"pools/{name}.json"] = {
            "meta": {**meta, "count": len(rows), "source_epoch": about.get("source_epoch"), "updated": about["updated"]},
            "pool": {"stake_sol": about.get("pool_stake_sol"), "share_sol": round(statistics.median(shares)) if shares else None, "members": about.get("validators_with_stake"),
                     "places": sum(row[6] for row in rows), "eligible": about.get("total_eligible") if name == "xshin" else None,
                     "cut": None if about.get("cutoff_score") is None or name == "jpool" else round(about["cutoff_score"] * (100 if name == "xshin" else 1), 1), "network_risk_pct": risk},
            "fields": FIELDS, "rows": rows}
    return out
