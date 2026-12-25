"""
shared_fate.py - how much of the stake would go dark together (v1.0, 2026-12-25; until then a part of solana_analyzer.py)
"""

from collections import Counter


def shared_fate(rows):
    """v3.16: [(stake, provider, country)] -> for every row the share of stake at the same provider or in the same country, and
    the average of these shares over stake. Stake given to a row below the average lowers it, given to one above it raises it."""
    provider, country, both = Counter(), Counter(), Counter()
    for s, p, c in rows:
        provider[p] += s; country[c] += s; both[p, c] += s
    total = sum(country.values())
    if not total:
        return [], None
    each = [(provider[p] + country[c] - both[p, c]) / total for _, p, c in rows]
    return each, sum(s * x for (s, _, _), x in zip(rows, each)) / total
