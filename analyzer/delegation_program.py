#!/usr/bin/env python3
"""
delegation_program.py - what the delegation program of the Solana Foundation asks for, and who passes (v1.2, 2026-12-28)

Half of the validators of mainnet get stake from the Foundation, and for many of them it is more than half of all they have. The
program takes this stake away from everybody who does not meet its rules, and gives it back an epoch or two after they are met.
The rules are public, https://solana.org/delegation-criteria. The lowest releases are set for every epoch, some days ahead, so
everybody can know in time who is about to lose stake. On 26 December 2026 these were 106 of 331 validators, for epoch 1129.

What we compare ourselves, as it is now:
  version         the release that a validator runs against the lowest one of this epoch and of the coming ones. What counts for
                  the program is the release at the beginning of an epoch
  commission      not more than 5% on inflation rewards
  mev_commission  not more than 10% on MEV
  stake           not more than 1,000,000 SOL from others than the Foundation
  votes           at least 95% of the votes of the validator in the middle, for everybody with 25,000 SOL of stake or more. Asked for
                  from 4 January 2027 on. We count the votes that have arrived, see vote_watch.py in automation

What only the Foundation knows. It judges every epoch after its end and shows the result on a page for each validator, for example
https://solana.org/sfdp-validators/<identity>. program_watch.py in automation reads them, see together():
  metrics         a node has to report its metrics to the Foundation, and may miss five hours of an epoch. Asked for from 4 January
                  2027 on, for the node on testnet too
  testnet         everybody in the program runs a node on testnet as well, and it has to pass in five of the last ten epochs there.
                  Its release and whether it votes we see ourselves, so we know when it will have passed too seldom, see of_ten().
                  On 27 December 2026 three validators lost 206,820 SOL for that alone: on mainnet they had done nothing wrong
  provider, site  less than 25% of all stake at its provider, and not more than 15% in its data centre. We count that ourselves, a data centre
                  being what a provider has in one city, and call it missed when the Foundation has said so too. On 26 December 2026
                  both counts were the same: 30.73% at the largest provider
  skipped         a part of the stake matches what others have delegated. Only who has skipped at most 5 points more of its blocks than
                  all together in the last five epochs gets it, by the count of the Foundation: record.sfdp.official.skipped_pct
  issues          why a validator got less than all, or nothing

Whether a rule that was announced for a day is in force the Foundation says too, epoch by epoch, see in_force().

upgrades.py reads the releases once an hour, see read(); the analyzer judges the validators, see report().
"""

import json
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone

from upgrades import release, software

RULES_URL = "https://solana.org/delegation-criteria"
PAGES_URL = "https://solana.org/sfdp-validators/"             # and the identity of a validator
URL = "https://api.solana.org/api/epoch/required_versions?cluster={}&epoch={}"
CLUSTERS = ("mainnet-beta", "testnet")
AHEAD, BEHIND = 5, 3                                 # so many epochs after the running one are read, and so many before it are kept
VOTES_FROM, VOTES_SOL = "2027-01-04", 25000
METRICS_FROM, METRICS_MISSED = "2027-01-04", 5         # so many hours of an epoch may be without metrics
TESTNET_OF = 10                                        # the node on testnet has to pass in some of so many epochs
IDLE_EPOCHS = 10                                       # who gets nothing for so many epochs in a row is out of the program, by its rules: in December 2026 three had had nothing for longer
LARGEST = 5                                            # so many providers and data centres are named
# What the program asked for on 26 December 2026. The Foundation gives these limits with every epoch that it has judged, see of_limits()
LIMITS = {"commission_pct": 5, "mev_commission_pct": 10, "votes_pct": 95, "provider_pct": 25, "site_pct": 15, "others_sol": 1_000_000, "testnet_passes": 5}
RULES = ("version", "commission", "mev_commission", "stake", "votes", "metrics", "testnet", "provider", "site")
SOON = ("votes", "metrics", "testnet_metrics")         # what may be announced and not yet in force; the last one is about the node on testnet
GOT = ("Bonus", "Baseline")                            # the validator got stake in that epoch: all of it, or without the part that matches the stake of others
ISSUES = {                                             # the words of the Foundation for what was wrong, spelled as over there, and ours
    "INELIGIBLE_VERSION": "its release was too old",
    "INELIGIBILE_TESTNET_HISTORY": "its node on testnet had not passed often enough",
    "INELIGIBLE_METRIC_REPORTING": "it did not report its metrics",
    "LOW_VOTES_LANDED": "too few of its votes had arrived",
    "INELIGIBLE_COMMISSION_HISTORY": "its commission was too high",
    "INELIGIBLE_JITO_COMMISSION_HISTORY": "its commission on MEV was too high",
    "HIGH_THIRD_PARTY_STAKE": "it had more stake from others than the program allows",
    "HIGH_COMPANY_CONCENTRATION": "too much stake was at its provider",
    "HIGH_DCC": "too much stake was in its data centre",
    "BLOCKED_ASN": "the program does not accept its provider",
    "HIGH_SKIP_RATE": "it had skipped too many of its blocks",
    "LOW_CREDITS": "it had voted too little",
    "LOW_SELF_STAKE": "it had too little stake of its own",
    "RUNNING_JITO_ON_MAINNET_BUT_NOT_TESTNET": "it ran Jito on mainnet and not on testnet",
}


OURS = {"version": "INELIGIBLE_VERSION", "commission": "INELIGIBLE_COMMISSION_HISTORY", "mev_commission": "INELIGIBLE_JITO_COMMISSION_HISTORY", "stake": "HIGH_THIRD_PARTY_STAKE", "votes": "LOW_VOTES_LANDED",
        "metrics": "INELIGIBLE_METRIC_REPORTING", "testnet": "INELIGIBILE_TESTNET_HISTORY", "provider": "HIGH_COMPANY_CONCENTRATION", "site": "HIGH_DCC"}      # our rules in its words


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
    What cannot be read stays as it was, epochs that are over go as soon as the Foundation must have judged them."""
    out = dict(old or {})
    for cluster, now in epochs.items():
        rows = out[cluster] = {k: v for k, v in (out.get(cluster) or {}).items() if int(k) >= now - BEHIND}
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


def at(versions, epoch):
    """What the program asks for in an epoch: a limit stays until there is another one. versions: {epoch as text: of_epoch()}"""
    known = sorted(int(k) for k in versions)
    return versions[str(max([e for e in known if e <= epoch], default=known[0]))]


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


def on_testnet(testnet, keys, passes):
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
        out[key] = {"seen": key in testnet["nodes"], "client": client, "version": text, "delinquent": dark, "version_from_epoch": first, "version_needed": need,
                    "place": (testnet.get("places") or {}).get(key)}
    return {"epoch": testnet["epoch"], "versions": [{"epoch": e, "agave": need["agave"], "firedancer": need["firedancer"], "not_ready": late[e]} for e, need in plan],
            "not_seen": sum(not r["seen"] for r in out.values()), "delinquent": sum(bool(r["delinquent"]) for r in out.values()),
            "passes": passes, "of": TESTNET_OF}, out


def shares(places):
    """({provider: per cent of all stake}, {(provider, country code, city): the same}). places: [(place or None, per cent of all stake)] of all validators"""
    provider, site = Counter(), Counter()
    for place, pct in places:
        if place:
            provider[place[0]] += pct or 0
            site[place] += pct or 0
    return provider, site


def of_places(provider, site, people, limits):
    """metrics.sfdp.places: the largest providers and data centres by our own count, and how many of the program are there."""
    here, there = Counter(p["place"][0] for p in people if p.get("place")), Counter(p["place"] for p in people if p.get("place"))
    return {"providers": [{"provider": name, "stake_pct": round(pct, 2), "participants": here[name], "over": pct >= limits["provider_pct"]} for name, pct in provider.most_common(LARGEST)],
            "sites": [{"provider": s[0], "country_code": s[1], "city": s[2], "stake_pct": round(pct, 2), "participants": there[s], "over": pct > limits["site_pct"]} for s, pct in site.most_common(LARGEST)]}


def near(place, provider, site, limits):
    """record.sfdp.place: how much of all stake is where this validator is, and which of the two lines that crosses."""
    if place not in site:
        return None
    a, b = provider[place[0]], site[place]
    return {"provider_pct": round(a, 2), "site_pct": round(b, 2), "over": "provider" if a >= limits["provider_pct"] else "site" if b > limits["site_pct"] else None}


def arrived(rows):
    """{vote: how many of its votes have arrived, 100 = the validator in the middle}. rows: {vote: (possible, missed)} of all validators"""
    got = {vote: 1 - missed / possible for vote, (possible, missed) in rows.items() if possible}
    middle = statistics.median(got.values()) if got else 0
    return {vote: round(100 * x / middle, 2) for vote, x in got.items()} if middle else {}


# ----- what the Foundation has written down, see program_watch.py -----

def of_page(stats, middle=None):
    """What we use of the page of one validator for one epoch, None when there is no such page. stats: as the Foundation gives them,
    middle: the votes of the validator in the middle, by its count"""
    if not (stats or {}).get("state"):
        return None
    m, landed = stats.get("metric_reporting") or {}, stats.get("votes_landed") or {}
    votes, sol = landed.get("votes_landed") if landed.get("status") == "measured" else None, lambda key: float(stats.get(key) or 0) / 1e9
    return {"state": stats["state"], "issues": list(stats.get("issues") or ()), "missed": m.get("missed_hour_count"),
            "reported": max((x.get("reported_hours") or 0 for x in (m.get("source_results") or {}).values()), default=0),
            "votes_pct": round(100 * votes / middle, 2) if votes is not None and middle else None, "given_sol": round(sol("foundation_stake")),
            "others_sol": round(sol("activated_stake") - sol("foundation_stake")), "passed": stats.get("bonus_or_baseline_in_last_10_testnet_epochs"),
            "skipped_pct": of_share(stats.get("five_epoch_skip_rate"))}


def of_share(x):
    """0.0412 -> 4.12"""
    return round(100 * float(x), 2) if x not in (None, "") else None


def of_limits(stats):
    """LIMITS as the Foundation has applied them in one epoch, None where it asked for nothing, and for which program it asked for metrics.
    stats: what it says about the epoch"""
    c = stats.get("config") or {}

    def number(x):
        x = None if x in (None, "") else float(x)
        return int(x) if x is not None and x == int(x) else x
    votes, usual, more = number((stats.get("votes_landed") or {}).get("min_votes_landed_percent")), of_share(stats.get("five_epoch_skip_rate")), of_share(c.get("max_skip_rate"))
    return {"commission_pct": number(c.get("max_commission")), "mev_commission_pct": number(c.get("max_jito_commission_percent")),
            "votes_pct": round(100 * votes, 2) if votes is not None and votes <= 1 else votes, "provider_pct": number(c.get("max_company_concentration")), "site_pct": number(c.get("max_dcc")),
            "others_sol": number(c.get("max_third_party_stake")), "testnet_passes": number(c.get("min_epochs_with_testnet_stake")),
            "skipped_pct": round(usual + more, 2) if None not in (usual, more) else None,
            "metrics": {"agave": c.get("ignore_metric_reporting_requirement") is False, "firedancer": c.get("ignore_firedancer_metric_reporting_requirement") is False}}


def silent(page):
    """Its metrics were missing for more hours than the program accepts"""
    return bool(page) and (page["missed"] or 0) > METRICS_MISSED


def in_a_row(pages, bad):
    """In how many epochs in a row, up to the last one, it was bad. pages: of_page() epoch by epoch, None: not known"""
    n = 0
    for page in reversed(pages):
        if page is None or not bad(page):
            break
        n += 1
    return n


def together(epochs):
    """One cluster of official.json, which the analyzer reads: {"epoch", "begun", "limits", "hours", "epochs", "validators": {identity: of_page() of
    the last epoch, "votes", "misses", "states": votes_pct, missed and state epoch by epoch, "without": epochs in a row without stake, "silent": the
    same without enough metrics}}.
    epochs: {epoch: (what the Foundation says about it, {identity: stats or None})}; what comes before a gap is left out."""
    span = [max(epochs)]
    while span[0] - 1 in epochs and len(span) < IDLE_EPOCHS:
        span.insert(0, span[0] - 1)
    last, everybody = epochs[span[-1]]
    middle = {e: (epochs[e][0].get("votes_landed") or {}).get("median_votes_landed") for e in span}
    pages = {key: [of_page(epochs[e][1].get(key), middle[e]) for e in span] for key in everybody}
    pages, begun = {key: rows for key, rows in pages.items() if rows[-1]}, last.get("epoch_start_timestamp")
    hours = Counter(rows[-1]["missed"] + rows[-1]["reported"] for rows in pages.values() if rows[-1]["missed"] is not None)
    return {"epoch": span[-1], "begun": datetime.fromtimestamp(int(begun), timezone.utc).isoformat(timespec="minutes") if begun else None, "limits": of_limits(last),
            "hours": hours.most_common(1)[0][0] if hours else None, "epochs": span,
            "validators": {key: {**rows[-1], **{to: [x and x[k] for x in rows] for to, k in (("votes", "votes_pct"), ("misses", "missed"), ("states", "state"))},
                                 "without": in_a_row(rows, lambda x: x["state"] not in GOT), "silent": in_a_row(rows, silent)} for key, rows in pages.items()}}


def in_force(announced, today, begun, asked):
    """Does a rule count that was announced for a day? As soon as the Foundation has judged an epoch that began on that day or later,
    what it asked for there decides: a rule can be put off, and it can come early."""
    return bool(asked) or today >= announced and not (begun and begun[:10] >= announced)


def of_ten(states, epochs, running, holds, passes):
    """How often a node on testnet has passed in the last ten epochs, and what comes of it, None while we do not know all ten.
    states: how the epochs came out for it, epochs: which ones these are, the last one is the last that the Foundation has judged,
    running: the epoch of testnet that runs now, holds(epoch): does the program take its release in that epoch, for the coming ones the one of now,
    passes: so often it has to pass.
    passed        of the last ten that have been judged
    too_few_after with this release it has passed too seldom after this epoch, None: it has not
    enough_after  it has too few already, or nothing can change that any more: the first epoch after which it has enough again, when it passes
                  in every one from from_epoch on
    When the Foundation goes through its program it writes down how the running epoch stands, and gives or takes the stake one time later."""
    if len(epochs) < TESTNET_OF or not all(states[-TESTNET_OF:]):
        return None
    known, last = {e: s in GOT for e, s in zip(epochs, states)}, epochs[-1]
    start = running if holds(running) else running + 1                 # what counts is the release at the beginning of an epoch
    count = lambda end, else_: sum(known[e] if e in known else else_(e) for e in range(end - TESTNET_OF + 1, end + 1))
    few = next((e for e in range(last, start + TESTNET_OF) if count(e, holds) < passes), None)
    lost = few is not None and few < start
    enough = next((e for e in range(few, start + passes) if count(e, lambda e: e >= start or holds(e)) >= passes), None) if lost else None
    return {"passed": count(last, holds), "too_few_after": few, "enough_after": enough, "from_epoch": start if lost else None}


def record_of(own, node, ten=None):
    """record.sfdp.official: how the last epochs came out that the Foundation has judged, here and for its node on testnet. ten: of_ten()"""
    if not own:
        return None
    short = lambda x: {"state": x["state"], "issues": x["issues"], "metrics_missed": x["missed"], "metrics_epochs": x["silent"]}
    return {**short(own), "without": own["without"], "votes_pct": own["votes_pct"], "skipped_pct": own.get("skipped_pct"), "testnet": {**short(node), "passed": own["passed"], "of_ten": ten} if node else None}


def of_everybody(mainnet, testnet, pairs):
    """metrics.sfdp.official. mainnet, testnet: together(), pairs: [(page on mainnet or None, page on testnet or None)] of the participants"""
    here, nodes = [a for a, _ in pairs if a], [b for _, b in pairs if b]
    if not here:
        return None
    codes, late = Counter(code for x in here for code in x["issues"]), [x for x in here if silent(x)]
    # what the metrics can cost: a validator that got nothing for another reason has nothing left to lose, even if its stake went only with the next epoch
    with_stake, given = [x for x in late if x["state"] != "None" and x["given_sol"]], sum(x["given_sol"] for x in here if x["state"] != "None")
    before = [(e, [(x["states"][i], x["misses"][i], x["votes"][i]) for x in here if x["states"][i]]) for i, e in enumerate(mainnet["epochs"])]
    return {"epoch": mainnet["epoch"], "begun": mainnet["begun"], "testnet_epoch": testnet["epoch"] if nodes else None, "validators": len(here), "states": dict(Counter(x["state"] for x in here).most_common()),
            "testnet_states": dict(Counter(x["state"] for x in nodes).most_common()), "issues": [{"code": code, "text": ISSUES.get(code), "validators": n} for code, n in codes.most_common()],
            "metrics": {"hours": mainnet["hours"], "too_few": len(late), "none": sum(not x["reported"] for x in late), "testnet_too_few": sum(silent(x) for x in nodes),
                        "with_stake": len(with_stake), "stake_sol": sum(x["given_sol"] for x in with_stake),
                        "stake_pct": round(100 * sum(x["given_sol"] for x in with_stake) / given, 1) if given else None},
            "epochs": [{"epoch": e, "validators": len(rows), "states": dict(Counter(state for state, _, _ in rows).most_common()), "too_few_metrics": sum((missed or 0) > METRICS_MISSED for _, missed, _ in rows),
                        "too_few_votes": sum(pct is not None and pct < LIMITS["votes_pct"] for _, _, pct in rows)} for e, rows in before], "url": PAGES_URL}


# ----- where the stake of the program is right now -----

def reasons(codes):
    """[{"code", "text", "validators"}], the most frequent first. codes: the words of the Foundation, one for each validator and reason"""
    return [{"code": code, "text": ISSUES.get(code), "validators": n} for code, n in Counter(codes).most_common()]


def of_stake(stake, epoch, verdicts):
    """(metrics.sfdp.stake, {vote: "stays" | "leaves" | "comes"}). stake: the document of program_stake.py, None when it is not of this epoch.
    verdicts: {vote: issues} of the epoch before this one, None while the Foundation has not said it.
    until, added by report(): when this epoch ends, runs: when the Foundation went through its program in the last epochs, and how many hours
    after the beginning of the epoch. leaves.ours: the rules that they miss by our own count, there before the Foundation has said it.
    leaves: it took back all that it had given, and that counts until this epoch ends. comes: it had given nothing until now. Who has got a
    part more or less than before stays."""
    if not stake or stake.get("epoch") != epoch or not stake.get("votes"):
        return None, {}
    out, sums, count = {}, Counter(), Counter()
    for vote, (stays, leaves, comes) in stake["votes"].items():
        now, next_time = stays + leaves, stays + comes
        if max(now, next_time) < 1:                        # SOL: what is left over in an account that has been emptied
            continue
        out[vote] = state = "leaves" if next_time < 1 else "comes" if now < 1 else "stays"
        count[state] += 1
        sums.update({"now": now, "next": next_time, state: leaves if state == "leaves" else comes if state == "comes" else 0})
    gone = [verdicts[v] for v, state in out.items() if state == "leaves" and v in verdicts] if verdicts is not None else []
    return {"at": stake.get("at"), "epoch": epoch, "acted": stake.get("acted"), "sol": round(sums["now"]), "validators": count["stays"] + count["leaves"], "next_sol": round(sums["next"]),
            "leaves": {"validators": count["leaves"], "sol": round(sums["leaves"]), "issues": reasons(c for x in gone for c in x) or None, "ours": None},
            "comes": {"validators": count["comes"], "sol": round(sums["comes"])}}, out


# ----- together with what we see ourselves -----

def report(versions, epoch, people, today, begins=lambda epoch: None, testnet=None, places=(), official=None, stake=None, slot_ms=None):
    """(metrics.sfdp, {vote: record.sfdp}) of the validators in the program.
    versions: read() of this cluster, people: [{"vote", "identity", "client", "version", "commission", "mev", "stake_sol", "stake_pct", "others_sol",
    "votes": (arrived() of the last epoch, of this one so far), "testnet", "place": (provider, country code, city) or None}], None: not known,
    today: ISO date, begins(epoch): when an epoch begins, as text, testnet: see on_testnet(), places: see shares(), of all validators,
    official: {cluster: together()}, stake: the document of program_stake.py, slot_ms: how long a slot lasts.
    fails: the rules that a validator misses: release, commissions, stake and place as they are now, votes in the last epoch, metrics and testnet in the
    last one that the Foundation has judged. will_fail: the same for rules that are announced and not yet in force. version_from_epoch: the first
    epoch for which its release is too old, version_needed: the release that is enough for all epochs known."""
    plan, out, pairs = steps(versions or {}, epoch), {}, []
    here, there = ({"validators": {}, "limits": {}, **((official or {}).get(c) or {})} for c in CLUSTERS)
    limits = {k: v if here["limits"].get(k) is None else here["limits"][k] for k, v in LIMITS.items()}
    votes_asked = in_force(VOTES_FROM, today, here.get("begun"), here["limits"].get("votes_pct"))
    versions_there, ran = (testnet or {}).get("versions") or {}, {int(e): x for e, x in (there.get("ran") or {}).items()}

    def release_in(e, key):
        """(client, release) of a node on testnet when an epoch began, or the one of now as long as nobody knows better"""
        return (ran.get(e) or {}).get(key) or (testnet["nodes"].get(key) or (None, None))[:2]
    metrics_asked, metrics_there = ({side: in_force(METRICS_FROM, today, x.get("begun"), (x["limits"].get("metrics") or {}).get(side)) for side in ("agave", "firedancer")} for x in (here, there))
    fails, soon, late = Counter(), Counter(), Counter()
    about_testnet, nodes = on_testnet(testnet, {p["testnet"] for p in people if p.get("testnet")}, limits["testnet_passes"])
    provider, site = shares(places)
    verdicts = {p["vote"]: here["validators"][p["identity"]]["issues"] for p in people if p.get("identity") in here["validators"]} if here.get("epoch") == epoch - 1 else None
    held_now, where = of_stake(stake, epoch, verdicts)
    if held_now:
        held_now["until"] = begins(epoch + 1)
        held_now["runs"] = [{"epoch": e, "at": at, "hours": round(slots * slot_ms / 3.6e6, 1) if slot_ms else None} for e, at, slots in stake.get("runs") or ()]
    given, held = ({vote: row[0] + row[i] for vote, row in stake["votes"].items()} if held_now else {} for i in (2, 1))       # from the next epoch on, and now
    risk, risk_sol, soon_sol, gone, seldom, tens = Counter(), Counter(), Counter(), Counter(), defaultdict(list), 0
    for p in people:
        own, node = here["validators"].get(p.get("identity")), there["validators"].get(p.get("testnet"))
        pairs.append((own, node))
        first, need, taken = judged(plan, p["client"], p["version"])
        late.update(e for e, ok in taken if ok is False)
        side, counts, issues = "agave" if side_of(p["client"], p["version"])[0] == "agave" else "firedancer", (p.get("stake_sol") or 0) >= VOTES_SOL, own["issues"] if own else ()
        others = own["others_sol"] if p.get("others_sol") is None and own else p.get("others_sol")
        (last, now), place = p.get("votes") or (None, None), near(p.get("place"), provider, site, limits)
        few, over = counts and last is not None and last < limits["votes_pct"], place and place["over"]
        ten = of_ten(node["states"], there["epochs"], testnet["epoch"], lambda e: takes(at(versions_there, e), *release_in(e, p["testnet"])) is not False, limits["testnet_passes"]) if node and versions_there else None
        passed = ten["passed"] if ten else own["passed"] if own else None
        tens += bool(ten)
        bad = {"version": first == epoch, "commission": (p.get("commission") or 0) > limits["commission_pct"], "mev_commission": (p.get("mev") or 0) > limits["mev_commission_pct"],
               "stake": (others or 0) > limits["others_sol"], "votes": few and votes_asked, "metrics": silent(own) and metrics_asked[side],
               "testnet": passed is not None and passed < limits["testnet_passes"],
               "provider": over == "provider" and "HIGH_COMPANY_CONCENTRATION" in issues, "site": over == "site" and "HIGH_DCC" in issues}
        then = {"votes": few and not votes_asked, "metrics": silent(own) and not metrics_asked[side], "testnet_metrics": silent(node) and not any(metrics_there.values())}
        rows = [x for x in own["votes"] if x is not None] if own else []
        fails.update(k for k, x in bad.items() if x)
        soon.update(k for k, x in then.items() if x)
        mine = given.get(p["vote"], 0)
        if ten and ten["too_few_after"] is not None:
            seldom[ten["too_few_after"]].append(held.get(p["vote"], 0))
        if where.get(p["vote"]) == "leaves":
            gone.update(OURS[k] for k in RULES if bad[k])
        if mine >= 1:                                       # what it has to lose; whose release is too old today has lost it already or is about to
            soon_sol.update({k: mine for k, x in then.items() if x})
            if not bad["version"]:
                risk.update(e for e, ok in taken if ok is False)
                risk_sol.update({e: mine for e, ok in taken if ok is False})
        out[p["vote"]] = {"fails": [k for k in RULES if bad[k]], "will_fail": [k for k in SOON if then[k]], "version_from_epoch": first, "version_needed": need,
                          "votes_pct": last, "votes_now_pct": now, "votes_below": sum(x < limits["votes_pct"] for x in rows) if rows else None, "votes_of": len(rows) or None, "votes_count": counts,
                          "others_sol": None if others is None else round(others), "testnet": nodes.get(p.get("testnet")), "place": place, "official": record_of(own, node, ten), "stake": where.get(p["vote"], "none") if held_now else None}
    if not out:
        return None, {}
    if held_now:
        held_now["leaves"]["ours"] = reasons(gone) or None
    if about_testnet:                                       # with the stake that they have now, also those who lose it when this epoch ends
        about_testnet["too_few_after"] = [{"epoch": e, "validators": len(x), "with_stake": sum(sol >= 1 for sol in x), "sol": round(sum(x))} for e, x in sorted(seldom.items())] if tens else None
    judged_votes = [r for r in out.values() if r["votes_pct"] is not None and r["votes_count"]]
    return {"validators": len(out), "stake_pct": round(sum(p.get("stake_pct") or 0 for p in people), 2),
            "versions": [{"epoch": e, "begins": begins(e) if e > epoch else None, "agave": need["agave"], "firedancer": need["firedancer"], "not_ready": late[e],
                          "at_risk": {"validators": risk[e], "sol": round(risk_sol[e])} if held_now and e > epoch else None} for e, need in plan],
            "rules": {**limits, "skipped_pct": here["limits"].get("skipped_pct"), "votes_from": VOTES_FROM, "votes_from_sol": VOTES_SOL, "votes_in_force": votes_asked, "metrics_missed": METRICS_MISSED, "metrics_from": METRICS_FROM,
                      "metrics_in_force": any(metrics_asked.values()), "testnet_of": TESTNET_OF, "idle_epochs": IDLE_EPOCHS},
            "fail": {k: fails[k] for k in RULES}, "fail_any": sum(bool(r["fails"]) for r in out.values()),
            "will_fail": {k: soon[k] for k in SOON}, "will_fail_any": sum(bool(r["will_fail"]) for r in out.values()),
            "will_fail_sol": {k: round(soon_sol[k]) for k in SOON} if held_now else None, "stake": held_now,
            "votes_epoch": epoch - 1 if judged_votes else None, "votes_below": sum(r["votes_pct"] < limits["votes_pct"] for r in judged_votes) if judged_votes else None,
            "testnet": about_testnet, "places": of_places(provider, site, people, limits) if site else None, "official": of_everybody(here, there, pairs),
            "not_checked": [] if any(own for own, _ in pairs) else ["metrics", "testnet"], "url": RULES_URL}, out


def coming(metrics):
    """The changes of the releases that are known already: [{"epoch", "begins", "agave", "firedancer", "not_ready", "words"}, ...]"""
    return [{**v, "words": f"no Agave older than {v['agave']}" + (f" and no Firedancer older than {v['firedancer']}" if v["firedancer"] else " and no Firedancer")}
            for v in ((metrics or {}).get("versions") or [])[1:]]
