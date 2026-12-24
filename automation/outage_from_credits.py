#!/usr/bin/env python3
"""
outage_from_credits.py - an outage of one provider, counted from vote credits (v1.0, 2026-12-24)

A tool for the hand, not a part of the service. It fills a gap: when SONDA itself had no data, the
chain still knows who did not vote. Until epoch 1063 (TowerBFT) every slot paid vote credits, so the
credits that a validator is missing in an epoch, compared with its own epochs before and after, tell
for how long it was away. On 2026-08-12 the median error was half a minute in an epoch of 50 hours.

Everything is public: credits, stake and the length of the epoch from the accounts of the Jito
validator history program, places from https://data.sonda.network/epochs/mainnet-beta/moves.json.

  python3 outage_from_credits.py --epoch 1015 --provider TeraSwitch --start 2026-08-12T04:01:00Z

It prints the entry for outages_chain.json, which epochs.py attaches to the event of the same
provider. A network counts as hit together with the provider when at least two of its validators, and
at least half of them, lost more than --min minutes; so the customers with networks of their own
behind the provider are found as well. "minutes_of_votes" is what the validator in the middle lost.
The outage itself took longer, because the empty slots of the leaders that were down pay nobody:
"minutes" is that number divided by the share of stake that was still there. Only cities with at
least two hit validators are listed, a single one can be a mistake of a geolocation database.
"""

import argparse
import base64
import json
import statistics
import struct
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import datetime
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parent), str(Path(__file__).resolve().parent.parent / "analyzer")]
import steward_rules  # noqa: E402
import validator_age  # noqa: E402

MOVES = "https://data.sonda.network/epochs/mainnet-beta/moves.json"
CLUSTER_HISTORY = "2FC547gLsf91DH83Ajs8xU32V18gNz5NEvdkSSptZ7t7"
AROUND = (4, 5)                   # epochs before and after that show what is normal for a validator
LAST_TOWER_EPOCH = 1063


def rpc(url, method, params):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json", "User-Agent": "sonda/1.0"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)["result"]


def epoch_minutes(url, epoch):
    """Length of the epoch, from the starts that the ClusterHistory account has recorded."""
    raw = base64.b64decode(rpc(url, "getAccountInfo", [CLUSTER_HISTORY, {"encoding": "base64"}])["value"]["data"][0])
    starts = {}
    for i in range(steward_rules.HISTORY_LEN):
        at = steward_rules.CLUSTER_AT + steward_rules.CLUSTER_ROW * i
        e, start = struct.unpack_from("<4xH2xQ", raw, at)
        starts[e] = start
    return (starts[epoch + 1] - starts[epoch]) / 60


def credits_and_stake(raw):
    """{epoch: (vote credits, active stake in lamports)} of a ValidatorHistory account."""
    rows = struct.iter_unpack("<QH2xI112x", raw[steward_rules.HISTORY_AT:steward_rules.HISTORY_AT + steward_rules.HISTORY_LEN * steward_rules.ROW])
    return {epoch: (credits, stake) for stake, epoch, credits in rows
            if steward_rules.NONE16 != epoch and steward_rules.NONE32 != credits and steward_rules.NONE64 != stake}


def lost_minutes(histories, epoch, minutes):
    """{vote: (minutes of votes missing in the epoch, stake)}. histories: {vote: {epoch: (credits, stake)}}."""
    best = defaultdict(int)
    for h in histories.values():
        for e, (credits, _) in h.items():
            best[e] = max(best[e], credits)
    out = {}
    for vote, h in histories.items():
        share = {e: h[e][0] / best[e] for e in range(epoch - AROUND[0], epoch + AROUND[1] + 1) if e in h and best[e]}
        usual = [x for e, x in share.items() if e != epoch]
        if epoch in share and len(usual) >= 4:
            out[vote] = (statistics.median(usual) - share[epoch]) * minutes, h[epoch][1]
    return out


def networks(lost, place, least):
    """[(provider, [hit votes], all)] of the networks that were hit, the largest stake first."""
    by = defaultdict(list)
    for vote in lost:
        if place.get(vote):
            by[place[vote][0]].append(vote)
    out = []
    for provider, votes in by.items():
        hit = [v for v in votes if lost[v][0] > least]
        if len(hit) >= 2 and 2 * len(hit) >= len(votes):
            out.append((provider, hit, len(votes)))
    return sorted(out, key=lambda x: -sum(lost[v][1] for v in x[1]))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--epoch", type=int, required=True)
    ap.add_argument("--provider", required=True)
    ap.add_argument("--start", required=True, help="when it began, UTC, for example 2026-08-12T04:01:00Z")
    ap.add_argument("--rpc", default="https://api.mainnet-beta.solana.com")
    ap.add_argument("--min", type=float, default=15, help="minutes of votes from which a validator counts as hit")
    args = ap.parse_args()
    if args.epoch + AROUND[1] > LAST_TOWER_EPOCH:
        sys.exit(f"only for epochs up to {LAST_TOWER_EPOCH - AROUND[1]}: later credits are lamports and follow stake")
    with urllib.request.urlopen(urllib.request.Request(MOVES, headers={"User-Agent": "sonda/1.0"}), timeout=60) as r:
        moves = json.load(r)
    place = {}
    for vote, stays in moves["stays"].items():
        for a, b, p in stays:
            if a <= args.epoch and (b is None or args.epoch <= b):
                place[vote] = tuple(moves["places"][p][k] for k in ("provider", "country_code", "city"))
    votes, histories = sorted(place), {}
    for i in range(0, len(votes), 10):
        for k in range(8):
            try:
                got = validator_age.fetch_vh_accounts(args.rpc, votes[i:i + 10])
                break
            except Exception as e:
                time.sleep(5 * (k + 1))
        else:
            sys.exit(f"the RPC node does not answer ({type(e).__name__})")
        for vote, raw in got.items():
            if raw:
                histories[vote] = credits_and_stake(raw)
        print(f"\r{min(i + 10, len(votes))} of {len(votes)} accounts", end="", file=sys.stderr)
        time.sleep(0.3)
    print(file=sys.stderr)
    lost = lost_minutes(histories, args.epoch, epoch_minutes(args.rpc, args.epoch))
    total = sum(s for _, s in lost.values())
    hit = networks(lost, place, args.min)
    if not any(p == args.provider for p, _, _ in hit):
        sys.exit(f"{args.provider} was not hit in epoch {args.epoch}")
    everybody = [v for _, vs, _ in hit for v in vs]
    cities = defaultdict(int)
    for v in everybody:
        cities[place[v][1:]] += 1
    pct = lambda vs: round(100 * sum(lost[v][1] for v in vs) / total, 2)
    middle = statistics.median(lost[v][0] for v in everybody)
    print(json.dumps({"cluster": "mainnet-beta", "provider": args.provider, "start": int(datetime.fromisoformat(args.start.replace("Z", "+00:00")).timestamp()), "epoch": args.epoch,
                      "minutes": round(middle / (1 - pct(everybody) / 100)), "minutes_of_votes": round(middle),
                      "validators": len(everybody), "stake_pct": pct(everybody),
                      "networks": [{"provider": p, "validators": len(vs), "of": n, "stake_pct": pct(vs)} for p, vs, n in hit],
                      "cities": [{"city": c, "country_code": cc, "validators": n} for (cc, c), n in sorted(cities.items(), key=lambda x: -x[1]) if n > 1],
                      "votes": sorted(everybody, key=lambda v: -lost[v][1])}, indent=1))


if __name__ == "__main__":
    main()
