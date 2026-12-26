#!/usr/bin/env python3
"""
delegation_program.py - what the delegation program of the Solana Foundation asks for, and who passes (v1.0, 2026-12-26)

Half of the validators of mainnet get stake from the Foundation, and for many of them it is more than half of all they have. The
program takes this stake away from everybody who does not meet its rules, and gives it back an epoch or two after they are met.
The rules are public, https://solana.org/delegation-criteria. The lowest releases are set for every epoch, some days ahead, so
everybody can know in time who is about to lose stake. On 26 December 2026 these were 106 of 331 validators, for epoch 1129.

What can be checked from outside:
  version         the release that a validator runs against the lowest one of this epoch and of the coming ones. What counts for
                  the program is the release at the beginning of an epoch
  commission      not more than 5% on inflation rewards
  mev_commission  not more than 10% on MEV
  votes           at least 95% of what the validator in the middle has, for everybody with 25,000 SOL of stake or more. Asked for from
                  4 January 2027 on. Under Alpenglow the votes of an epoch are seen in its rewards, the Foundation counts them so too
  testnet         everybody in the program runs a node on testnet as well, and it has to pass in five of the last ten epochs of
                  testnet. We see its release and whether it votes now, not how it stood in the epochs before
  place           less than 25% of all stake at its provider, and not more than 15% in its data centre. Here a data centre is what a
                  provider has in one city, and the counting is ours: the Foundation may come to other shares near these lines
What cannot: whether a node reports its metrics.

upgrades.py reads the releases once an hour, see read(); the analyzer judges the validators, see report().
"""

import json
from collections import Counter

from upgrades import release, software

RULES_URL = "https://solana.org/delegation-criteria"
URL = "https://api.solana.org/api/epoch/required_versions?cluster={}&epoch={}"
CLUSTERS = ("mainnet-beta", "testnet")
AHEAD = 5                                            # so many epochs after the running one are read
COMMISSION_PCT, MEV_PCT = 5, 10
VOTES_PCT, VOTES_FROM, VOTES_SOL = 95, "2027-01-04", 25000
TESTNET_EPOCHS, TESTNET_OF = 5, 10                   # the node on testnet has to pass in so many of so many epochs
PROVIDER_PCT, SITE_PCT = 25, 15                        # the most stake at one provider and in one data centre
LARGEST = 5                                            # so many of both are named
NOT_CHECKED = ("metrics",)


def number(text):
    """A release as text, or None: the program writes "client not allowed" where no release will do."""
    return text.strip().lstrip("v") if text and release(text) else None


def of_epoch(text):
    """The answer for one epoch: the lowest and the highest release of every client. Frankendancer is Firedancer with Agave inside."""
    row = json.loads(text)["data"][0]
    out = {"agave": number(row["agave_min_version"]), "agave_max": number(row.get("agave_max_version")),
           "firedancer": number(row.get("firedancer_full_min_version")), "firedancer_max": number(row.get("firedancer_full_max_version")),
           "frankendancer": number(row.get("firedancer_min_version"))}
    if not out["agave"]:
        raise ValueError("no release of Agave in the answer")
    return out


def read(old, epochs, get, failed=lambda cluster, e: None):
    """{cluster: {epoch as text: of_epoch()}} for the running epoch and the next ones. epochs: {cluster: running epoch}.
    What cannot be read stays as it was, epochs that are over go."""
    out = dict(old or {})
    for cluster, now in epochs.items():
        rows = out[cluster] = {k: v for k, v in (out.get(cluster) or {}).items() if int(k) >= now}
        try:
            for epoch in range(now, now + AHEAD + 1):
                rows[str(epoch)] = of_epoch(get(URL.format(cluster, epoch)))
        except Exception as e:                      # the others would not be answered either
            failed(cluster, e)
    return out


def side_of(client, text):
    """("agave", "firedancer" or "frankendancer", release); the release is None when the node does not tell it."""
    r = release(text)
    return ("frankendancer", r) if r and r[0] < 2 and r[2] >= 10000 else software(client, text)


def takes(need, client, text):
    """Does the program take this release? True, False, or None when the node does not tell its release. need: of_epoch()"""
    side, r = side_of(client, text)
    if not r:
        return None
    if not need.get(side):
        return False
    top = need.get(f"{side}_max")
    return r >= release(need[side]) and (not top or r <= release(top))


def steps(versions, epoch):
    """[(epoch, of_epoch())]: this epoch, and every coming one in which something changes."""
    out = []
    for e in sorted(int(k) for k in versions):
        if e >= epoch and (not out or versions[str(e)] != out[-1][1]):
            out.append((e, versions[str(e)]))
    return out


def judged(plan, client, text):
    """(first epoch for which this release is too old or None, the release that is enough for all epochs of the plan, [(epoch, takes())])"""
    taken = [(e, takes(need, client, text)) for e, need in plan]
    first = next((e for e, ok in taken if ok is False), None)
    return first, plan[-1][1].get(side_of(client, text)[0]) if first is not None else None, taken


def on_testnet(testnet, keys):
    """(metrics.sfdp.testnet, {identity on testnet: record.sfdp.testnet}). testnet: {"epoch", "versions": read() of testnet,
    "nodes": {identity: (client, release, delinquent)}} or None, keys: the identities of the participants there"""
    plan = steps((testnet or {}).get("versions") or {}, testnet["epoch"]) if testnet else []
    if not plan:
        return None, {}
    out, late = {}, Counter()
    for key in keys:
        client, text, dark = testnet["nodes"].get(key) or (None, None, None)
        first, need, taken = judged(plan, client, text) if key in testnet["nodes"] else (None, None, [])
        late.update(e for e, ok in taken if ok is False)
        out[key] = {"seen": key in testnet["nodes"], "client": client, "version": text, "delinquent": dark, "version_from_epoch": first, "version_needed": need}
    return {"epoch": testnet["epoch"], "versions": [{"epoch": e, "agave": need["agave"], "firedancer": need["firedancer"], "not_ready": late[e]} for e, need in plan],
            "not_seen": sum(not r["seen"] for r in out.values()), "delinquent": sum(bool(r["delinquent"]) for r in out.values()),
            "passes": TESTNET_EPOCHS, "of": TESTNET_OF}, out


def shares(places):
    """({provider: per cent of all stake}, {(provider, country code, city): the same}). places: [(place or None, per cent of all stake)] of all validators"""
    provider, site = Counter(), Counter()
    for place, pct in places:
        if place:
            provider[place[0]] += pct or 0
            site[place] += pct or 0
    return provider, site


def of_places(provider, site, people):
    """metrics.sfdp.places: the largest providers and data centres, and how many of the program are there."""
    here, there = Counter(p["place"][0] for p in people if p.get("place")), Counter(p["place"] for p in people if p.get("place"))
    return {"providers": [{"provider": name, "stake_pct": round(pct, 2), "participants": here[name], "over": pct >= PROVIDER_PCT} for name, pct in provider.most_common(LARGEST)],
            "sites": [{"provider": s[0], "country_code": s[1], "city": s[2], "stake_pct": round(pct, 2), "participants": there[s], "over": pct > SITE_PCT} for s, pct in site.most_common(LARGEST)]}


def near(place, provider, site):
    """record.sfdp.place: how much of all stake is where this validator is, and which of the two lines that crosses."""
    if place not in site:
        return None
    a, b = provider[place[0]], site[place]
    return {"provider_pct": round(a, 2), "site_pct": round(b, 2), "over": "provider" if a >= PROVIDER_PCT else "site" if b > SITE_PCT else None}


def report(versions, epoch, people, today, begins=lambda epoch: None, votes=None, testnet=None, places=()):
    """(metrics.sfdp, {vote: record.sfdp}) of the validators in the program.
    versions: read() of this cluster, people: [{"vote", "client", "version", "commission", "mev", "stake_sol", "stake_pct", "testnet",
    "place": (provider, country code, city) or None}], places: see shares(), of all validators,
    today: ISO date, begins(epoch): when an epoch begins, as text, votes: {"to_epoch", "validators": {vote: [percent of the
    validator in the middle, epoch by epoch, the last one is to_epoch]}} or None, testnet: see on_testnet().
    version_from_epoch: the first epoch for which its release is too old, version_needed: the release that is enough for all epochs known."""
    plan, out = steps(versions or {}, epoch), {}
    fails, late = Counter(), Counter()
    there, nodes = on_testnet(testnet, {p["testnet"] for p in people if p.get("testnet")})
    provider, site = shares(places)
    in_force = today >= VOTES_FROM
    for p in people:
        bad = []
        first, need, taken = judged(plan, p["client"], p["version"])
        if first == epoch:
            bad.append("version")
        for e, ok in taken:
            late[e] += ok is False
        if (p.get("commission") or 0) > COMMISSION_PCT:
            bad.append("commission")
        if (p.get("mev") or 0) > MEV_PCT:
            bad.append("mev_commission")
        rows = ((votes or {}).get("validators") or {}).get(p["vote"]) or []
        counts = (p.get("stake_sol") or 0) >= VOTES_SOL
        below = sum(x is not None and x < VOTES_PCT for x in rows)
        last = rows[-1] if rows else None
        if in_force and counts and last is not None and last < VOTES_PCT:
            bad.append("votes")
        fails.update(bad)
        out[p["vote"]] = {"fails": bad, "version_from_epoch": first, "version_needed": need,
                          "votes_pct": last, "votes_below": below if rows else None, "votes_of": len(rows) or None, "votes_count": counts,
                          "testnet": nodes.get(p.get("testnet")), "place": near(p.get("place"), provider, site)}
    if not out:
        return None, {}
    held = [r for r in out.values() if r["votes_pct"] is not None and r["votes_count"]]
    return {"validators": len(out), "stake_pct": round(sum(p.get("stake_pct") or 0 for p in people), 2),
            "versions": [{"epoch": e, "begins": begins(e) if e > epoch else None, "agave": need["agave"], "firedancer": need["firedancer"], "not_ready": late[e]} for e, need in plan],
            "rules": {"commission_pct": COMMISSION_PCT, "mev_commission_pct": MEV_PCT, "votes_pct": VOTES_PCT, "votes_from": VOTES_FROM, "votes_from_sol": VOTES_SOL,
                      "provider_pct": PROVIDER_PCT, "site_pct": SITE_PCT},
            "fail": {k: fails[k] for k in ("version", "commission", "mev_commission", "votes")}, "fail_any": sum(bool(r["fails"]) for r in out.values()),
            "votes_epoch": (votes or {}).get("to_epoch"), "votes_below": sum(r["votes_pct"] < VOTES_PCT for r in held) if held else None,
            "testnet": there, "places": of_places(provider, site, people) if site else None, "not_checked": list(NOT_CHECKED), "url": RULES_URL}, out


def coming(metrics):
    """The changes of the releases that are known already: [{"epoch", "begins", "agave", "firedancer", "not_ready", "words"}, ...]"""
    return [{**v, "words": f"no Agave older than {v['agave']}" + (f" and no Firedancer older than {v['firedancer']}" if v["firedancer"] else " and no Firedancer")}
            for v in ((metrics or {}).get("versions") or [])[1:]]
