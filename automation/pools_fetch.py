#!/usr/bin/env python3
"""
pools_fetch.py - performance stake pool ranks and pool stake for SONDA (v1.8, 2026-12-29)

Writes <paths.data_dir>/pools_cache.json, which the analyzer (v3.13 step 3)
glues onto validator records as `pool_ranks` and into `metrics.pools`.
Run by run_sonda.py every 30 minutes (and by hand).

Sources (mainnet only):
  jito          the steward's own account on chain: scores, raw scores and
                shares of the running cycle, by position in the pool's
                ValidatorList (both read in one call). Scored once a cycle,
                every ten epochs. Rank = position by (score desc, raw_score
                desc); eligible = score > 0.
  check         why a score is zero, what the next scoring of Jito will say and
                what a validator can change: steward_rules.py on the
                ValidatorHistory accounts of all validators, every six hours.
  shinobi       xSHIN pool files https://xshin.fi/data/pool/<ts>/pool.bin,
                non_pool_voters.bin, overview.bin (bincode, versions 0..3;
                layout ported from 1000xsh/xshin-data xshin.js, version 3 from
                the parser of xshin.fi itself). Rank = position by total_score
                desc over pool and non-pool voters. Downloaded only when
                `newest` reports a new timestamp.
  solstrategies Stakewiz https://api.stakewiz.com/validators (rank, wiz_score,
                four concentration components, first_epoch_with_stake).
  jpool_perf    svt.one jpool-scores/<epoch> (perfRank, 0 = not ranked; tries
                the current epoch, then the previous one).
  stake         on-chain SPL stake pool ValidatorList accounts of the four
                pools (owner SPoo1Ku8WFXoNDMHPsrGSTSG1Y47rzgn41SLUNakuHy,
                73-byte entries): active and transient lamports per vote
                account. Layout checked against solana-program/stake-pool
                program/src/state.rs.

Every source is independent: on an error the previous cache entry of that
source is kept (with an `error` field) and the rest is refreshed.

v1.7:
  check         also says when the stake of a validator without a place goes. The
                accounts of the pool, its list and the stake that holders direct
                are read for it (read_spread); without them the rest stays.

v1.5:
  jagpool       api-v2.jagpool.xyz; rank by performance score inside a region.
The accounts that "check" reads also become files for the site, see
validator_series.py.

v1.4:
  check         new. The program keeps no reasons, and the API with its events
                is not needed for them any more.

v1.3:
  jito          read from the chain. The event API had no scores after epoch
                1110 although the steward scored again in epoch 1120, so for
                days the ranks were those of the cycle before. New: in_set (has
                a share of the pool in this cycle), places = validators with a
                share now, steward.next_cycle_epoch and next_places (the
                parameter that the next scoring will use).

v1.2:
  shinobi       file version 3 (Shinobi Frontier Pool): one more f64, the
                frontier score, at the end of every score and of every weights
                struct. The pool now ranks by location alone, funds a fixed
                number of seats and keeps validators on their way out in
                pool.bin, so per validator:
                  status         staked | joining | leaving | eligible |
                                 not_eligible (from in_pool, target stake and
                                 the pool's own reasons)
                  rank_eligible  position among validators without a reason
                                 against them, null for the others
                  pool_rank      position among the funded ones (counted here,
                                 the file lists only the best few now)
                and per pool: places = validators with a target stake,
                cutoff_score = the lowest score among them, total_eligible,
                joining, leaving, ranked_by (non-zero ranking weights).
  solstrategies location_penalty and components are null when Stakewiz counted
                nothing (score 0 and every component 0: validators that are
                down came out with a penalty of 0).
                v1.8: score_30d, days_30d, rank_30d, the average of 30 days by
                which the pool chooses (wiz_days.py); cutoff_score = that of
                the last place.
  stake         with_stake counts validators holding more than POOL_DUST_SOL:
                Jito and JPool keep about 1 SOL on accounts they do not fund.

v1.1: "places" per pool (how many validators the pool funds right now):
  jito          see v1.3 above; the parameters of the next scoring come from
                the steward Config (layout from stakenet
                programs/steward/src/state/parameters.rs)
  shinobi       see v1.2 above
  solstrategies validators with stake in the on-chain list
  jpool_perf    validators with a performance stake pot; per validator
                perf_stake_sol and has_perf_stake

Usage:
  pools_fetch.py --config /home/solya/sonda/automation/config.yaml [--out PATH]
                 [--only jito,shinobi,solstrategies,jpool_perf,jagpool,stake,check] [--force]
                 [--dry-run] [--rpc URL]
"""
import argparse
import base64
import json
import logging
import os
import struct
import sys
import tempfile
import time
from datetime import datetime, timezone

import requests
import yaml

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "analyzer"))
import steward_rules
import validator_series
import validator_age
import wiz_days

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("pools_fetch")

CACHE_VERSION = 1
CACHE_FILE = "pools_cache.json"
UA = {"User-Agent": "SONDA pools_fetch/1.4 (sonda.network)"}
HTTP_TIMEOUT = 60

XSHIN_BASE = "https://xshin.fi/data/pool"
XSHIN_MAX_VERSION = 3      # pool.bin and non_pool_voters.bin; a newer one stops the source instead of being misread
STAKEWIZ_URL = "https://api.stakewiz.com/validators"
SVT_JPOOL = "https://api.validators.svt.one/jpool-scores/{epoch}?select=actualStakeDetails,perfRank,voteId"

SPL_STAKE_POOL_PROGRAM = "SPoo1Ku8WFXoNDMHPsrGSTSG1Y47rzgn41SLUNakuHy"
STEWARD_CONFIG = "jitoVjT9jRUyeXHzvCwzPgHj7yWNRhLcUoXtes4wtjv"   # JitoSOL steward Config (stakenet README)
STEWARD_STATE = "9BAmGVLGxzqct6bkgjWmKSv3BFB6iKYXNBQp8GWG1LDY"    # its StewardStateAccountV2
STEWARD_PROGRAM = "Stewardf95sJbmtcZsyagb2dg4Mo8eVQho8gpECvLx8"
STEWARD_DIRECTED = "FyH1b7MhsgLoLCsFeYGcCaSDaTDwmUWZ7TxNAfhcpw9p"  # its DirectedStakeMeta, the PDA of ("meta", Config)
STEWARD_DIRECTED_SIZE = 560088
POOL_TOTAL_AT = 258                           # total_lamports in the account of an SPL stake pool
STAKE_ACCOUNT_BASE = 10**9 + 2282880          # what a pool leaves in every stake account: the minimum delegation and the rent
CLUSTER_HISTORY = "2FC547gLsf91DH83Ajs8xU32V18gNz5NEvdkSSptZ7t7"  # ClusterHistory of the validator history program
STEWARD_STATE_SIZE = 182616
STEWARD_MAX = 5000                            # MAX_VALIDATORS, the length of every array in the state
STEWARD_SCORING = (0, 1)                      # state tags ComputeScores and ComputeDelegations: the arrays are half done
EPOCH_SLOTS = 432000                          # mainnet, every epoch since genesis
STEWARD_PARAMS_OFF = 8 + 5 * 32 + 313 * 8     # discriminator, five pubkeys, LargeBitMask(20000 bits)
STEWARD_LAYOUT = {   # offset inside Parameters (repr(C)), struct format
    "epoch_credits_range": (2, "<H"), "num_delegation_validators": (32, "<I"),
    "num_epochs_between_scoring": (72, "<Q"), "minimum_stake_lamports": (80, "<Q"), "minimum_voting_epochs": (88, "<Q"),
}
CHECK_EVERY_S = 6 * 3600   # v1.6: settings change during an epoch; before a scoring eight validators a day cut their MEV commission
POOL_DUST_SOL = 1.5    # v1.2: up to this much a pool only keeps the stake account open (same limit in the analyzer)
VL_HEADER = 5          # account_type u8 + max_validators u32
VL_ENTRY = 73
POOLS = {
    # key: (stake pool account, validator list account) - solanacompass 2026-09-22
    "jito": ("Jito4APyf642JPZPx3hGc6WWJ8zPKtRbRs4P815Awbb", "3R3nGZpQs2aZo5FDQvd2MUQ6R7KhAPainds6uT6uE2mn"),
    "shinobi": ("spp1mo6shdcrRyqDK2zdurJ8H5uttZE6H6oVjHxN1QN", "3At6ZhUsTshb7Nf9Vebf5LTJG49K9X4aqGQ7PEw1NGSq"),
    "solstrategies": ("StKeDUdSu7jMSnPJ1MPqDnk3RdEwD2QbJaisHMebGhw", "StkemQE9eEzPZViA52YwYQqZU5cnYLvVfvch4p4Lsez"),
    "jpool": ("CtMyWsrUtAwXWiGr9WjHT5fC3p3fgV8cyGpLTo2LJzG1", "Ei2LhH2tDKPERnoNjQV5darTToZmbg45vDvftFFLNNWd"),
}
RANK_SOURCES = ("jito", "shinobi", "solstrategies", "jpool_perf", "jagpool")
JAGPOOL = "https://api-v2.jagpool.xyz/api/v2/pool-validators"
JAGPOOL_PARTS = ("perf", "goods", "partners", "snapshot", "directed", "shred", "baseline", "grant")   # alloc_<part> in the API

STAKEWIZ_COMPONENTS = ("asn_concentration_score", "city_concentration_score",
                       "asncity_concentration_score", "tpu_ip_concentration_score")

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58encode(b):
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    return "1" * (len(b) - len(b.lstrip(b"\x00"))) + out


def clean(e):
    """An error in words that may be published: `error` of a pool goes into a public file, and the text of a
    network error contains the address, the address of an RPC node its API key."""
    if isinstance(e, requests.RequestException):
        code = getattr(e.response, "status_code", None)
        return type(e).__name__ + (f" {code}" if code else "")
    return f"{type(e).__name__}: {str(e)[:160]}"


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def lamports_to_sol(x):
    return round(int(x) / 1e9, 3)


# ---------------------------------------------------------------------------
# bincode (varint integer encoding) reader for the xSHIN files
# ---------------------------------------------------------------------------
class Bincode:
    def __init__(self, buf):
        self.buf = buf
        self.off = 0

    def u8(self):
        v = self.buf[self.off]; self.off += 1
        return v

    def uint(self):
        """Varint: <251 = the byte; 251 = u16; 252 = u32; 253 = u64; 254 = u128."""
        b = self.buf[self.off]
        if b < 251:
            self.off += 1; return b
        if b == 251:
            v = struct.unpack_from("<H", self.buf, self.off + 1)[0]; self.off += 3; return v
        if b == 252:
            v = struct.unpack_from("<I", self.buf, self.off + 1)[0]; self.off += 5; return v
        if b == 253:
            v = struct.unpack_from("<Q", self.buf, self.off + 1)[0]; self.off += 9; return v
        v = int.from_bytes(self.buf[self.off + 1:self.off + 17], "little"); self.off += 17
        return v

    def boolean(self):
        v = self.u8()
        if v not in (0, 1):
            raise ValueError(f"bad bool {v} at {self.off - 1}")
        return v == 1

    def f32(self):
        v = struct.unpack_from("<f", self.buf, self.off)[0]; self.off += 4
        return v

    def f64(self):
        v = struct.unpack_from("<d", self.buf, self.off)[0]; self.off += 8
        return v

    def string(self):
        n = self.uint()
        s = self.buf[self.off:self.off + n].decode("utf-8", "replace"); self.off += n
        return s

    def opt_string(self):
        return self.string() if self.boolean() else None

    def pubkey(self):
        s = b58encode(bytes(self.buf[self.off:self.off + 32])); self.off += 32
        return s

    def uint_list(self):
        return [self.uint() for _ in range(self.uint())]


SCORE_KEYS = ("skip_rate", "prior_skip_rate", "subsequent_skip_rate", "cu", "latency", "llv", "cv",
              "vote_inclusion", "apy", "pool_extra_lamports", "city_concentration", "country_concentration", "frontier")


def x_score(r, version):
    s = {}
    s["skip_rate"] = r.f64(); s["prior_skip_rate"] = r.f64(); s["subsequent_skip_rate"] = r.f64()
    s["cu"] = r.f64(); s["latency"] = r.f64(); s["llv"] = r.f64(); s["cv"] = r.f64()
    s["vote_inclusion"] = r.f64() if version >= 1 else 0.0
    s["apy"] = r.f32()
    s["pool_extra_lamports"] = r.f64(); s["city_concentration"] = r.f64(); s["country_concentration"] = r.f64()
    s["frontier"] = r.f64() if version >= 3 else 0.0
    return s


def x_stake(r):
    return {"active": r.uint(), "activating": r.uint(), "deactivating": r.uint()}


def x_best(r, f32=False):
    out = []
    for _ in range(r.uint()):
        pk = r.pubkey(); metric = r.f32() if f32 else r.f64(); ranking = r.uint()
        out.append((pk, metric, ranking))
    return out


def x_reason(r):
    idx = r.uint()
    if idx == 0:
        return f"Blacklisted ({r.string()})"
    if idx == 1:
        return "In superminority"
    if idx == 2:
        return "Not leader in recent epochs (" + ", ".join(str(e) for e in r.uint_list()) + ")"
    if idx == 3:
        return "Low credits in recent epochs (" + ", ".join(str(e) for e in r.uint_list()) + ")"
    if idx == 4:
        return "Excessive delinquency in recent epochs (" + ", ".join(str(e) for e in r.uint_list()) + ")"
    if idx == 5:
        return "Shared vote accounts"
    if idx == 6:
        return f"Commission too high: {r.u8()}"
    if idx == 7:
        return "APY too low in recent epochs (" + ", ".join(str(e) for e in r.uint_list()) + ")"
    if idx == 8:
        return "Insufficient branding"
    if idx == 9:
        return "Insufficient non-pool stake"
    raise ValueError(f"unknown noneligibility reason {idx}")


def x_voter_details(r, version):
    d = {}
    d["name"] = r.opt_string(); d["icon_url"] = r.opt_string(); d["details"] = r.opt_string()
    d["website_url"] = r.opt_string(); d["city"] = r.opt_string(); d["country"] = r.opt_string()
    d["stake"] = x_stake(r)
    d["target_pool_stake"] = r.uint()
    d["raw_score"] = x_score(r, version)
    d["normalized_score"] = x_score(r, version) if version >= 2 else {k: 0.0 for k in SCORE_KEYS}
    d["total_score"] = r.f64()
    return d


def x_weights(r, version):
    keys = ("skip_rate", "prior_skip_rate", "subsequent_skip_rate", "cu", "latency", "llv", "cv",
            "vote_inclusion", "apy", "city_concentration", "country_concentration")
    if version >= 3:
        keys += ("frontier",)
    return {k: r.f64() for k in keys}


def parse_xshin_pool(buf):
    """pool.bin -> dict(version, pool_validator_count, best_overall, pool_voters{pubkey: {...}}, weights)."""
    r = Bincode(buf)
    version = r.u8()
    if version > XSHIN_MAX_VERSION:
        raise ValueError(f"pool.bin version {version} not supported")
    out = {"version": version, "pool_validator_count": r.uint()}
    for _ in range(5):            # best_skip_rate, best_cu, best_latency, best_llv, best_cv
        x_best(r)
    if version >= 1:
        x_best(r)                 # best_vote_inclusion
    x_best(r, f32=True)           # best_apy
    for _ in range(3):            # best_pool_extra_lamports, best_city_concentration, best_country_concentration
        x_best(r)
    out["best_overall"] = x_best(r)
    for _ in range(2):            # compare_by_current, compare_by_target
        x_score(r, version); x_score(r, version)
    voters = {}
    for _ in range(r.uint()):
        pk = r.pubkey()
        d = x_voter_details(r, version)
        d["pool_stake"] = x_stake(r)
        d["noneligibility_reasons"] = [x_reason(r) for _ in range(r.uint())]
        voters[pk] = d
    out["pool_voters"] = voters
    if version >= 1:
        out["inclusion_weights"] = x_weights(r, version); out["ranking_weights"] = x_weights(r, version)
    out["bytes_left"] = len(buf) - r.off
    return out


def parse_xshin_non_pool(buf):
    r = Bincode(buf)
    version = r.u8()
    if version > XSHIN_MAX_VERSION:
        raise ValueError(f"non_pool_voters.bin version {version} not supported")
    voters = {}
    for _ in range(r.uint()):
        pk = r.pubkey()
        d = x_voter_details(r, version)
        d["noneligibility_reasons"] = [x_reason(r) for _ in range(r.uint())]
        voters[pk] = d
    return {"version": version, "voters": voters, "bytes_left": len(buf) - r.off}


def parse_xshin_overview(buf):
    r = Bincode(buf)
    version = r.u8()
    if version != 0:
        raise ValueError(f"overview.bin version {version} not supported")
    return {"price": r.f32(), "epoch": r.uint(), "epoch_start": r.uint(), "epoch_duration": r.uint(),
            "pool_stake": x_stake(r), "reserve": r.uint(), "apy": r.f32()}


# ---------------------------------------------------------------------------
# SPL stake pool ValidatorList
# ---------------------------------------------------------------------------
def parse_validator_list(raw):
    """{vote: {"active": lamports, "transient": lamports, "status": int, "last_update_epoch": int}}.
    Raises on a wrong account type."""
    if len(raw) < VL_HEADER + 4:
        raise ValueError("account too short")
    account_type = raw[0]
    if account_type != 2:
        raise ValueError(f"account_type {account_type} is not ValidatorList (2)")
    max_validators = struct.unpack_from("<I", raw, 1)[0]
    n = struct.unpack_from("<I", raw, VL_HEADER)[0]
    out = {}
    off = VL_HEADER + 4
    for _ in range(n):
        if off + VL_ENTRY > len(raw):
            break
        active, transient, last_epoch, _seed, _unused, _vseed, status = struct.unpack_from("<QQQQIIB", raw, off)
        vote = b58encode(raw[off + 41:off + 73])
        out[vote] = {"active": active, "transient": transient, "status": status, "last_update_epoch": last_epoch}
        off += VL_ENTRY
    return {"max_validators": max_validators, "entries": out}


# ---------------------------------------------------------------------------
# RPC
# ---------------------------------------------------------------------------
class Rpc:
    def __init__(self, urls):
        self.urls = [u for u in urls if u]

    def call(self, method, params, timeout=HTTP_TIMEOUT):
        last = None
        for url in self.urls:
            try:
                r = requests.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                                  timeout=timeout, headers=UA)
                r.raise_for_status()
                j = r.json()
                if "error" in j:
                    raise RuntimeError(j["error"])
                return j.get("result")
            except Exception as e:
                last = clean(e)
                logger.warning(f"rpc {method} on {url.split('?')[0]}: {last}")
        raise RuntimeError(f"{method}: no RPC node answered, the last one: {last}")

    def epoch(self):
        return int(self.call("getEpochInfo", [])["epoch"])

    def account_raw(self, pubkey):
        res = self.call("getAccountInfo", [pubkey, {"encoding": "base64"}], timeout=120)
        v = (res or {}).get("value")
        if not v:
            return None, None
        data = v.get("data")
        b64 = data[0] if isinstance(data, list) else data
        return base64.b64decode(b64 or ""), v.get("owner")

    def accounts_raw(self, pubkeys):
        """v1.3: several accounts as they were at one slot."""
        res = self.call("getMultipleAccounts", [pubkeys, {"encoding": "base64"}], timeout=120)
        return [(base64.b64decode(v["data"][0]), v["owner"]) if v else (None, None) for v in res["value"]]


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------
def parse_steward_state(raw, votes):
    """v1.3: the running cycle from the StewardStateAccountV2 of the Jito steward (stakenet
    programs/steward/src/state/steward_state.rs). Position i of its arrays is entry i of the pool's
    ValidatorList, given here as votes. None while the program is scoring: the arrays are half done."""
    if len(raw) != STEWARD_STATE_SIZE:
        raise RuntimeError(f"steward state has {len(raw)} bytes, the layout has changed")
    start_slot, _epoch, next_cycle, scored = struct.unpack_from("<4Q", raw, 142544)
    added = struct.unpack_from("<H", raw, 142604)[0]
    if scored + added != len(votes):          # the program checks the same before it changes either of them
        raise RuntimeError(f"steward state of {scored} + {added} validators, list of {len(votes)}")
    if struct.unpack_from("<Q", raw, 8)[0] in STEWARD_SCORING:
        return None
    scores = struct.unpack_from(f"<{STEWARD_MAX}Q", raw, 40016)
    shares = struct.unpack_from(f"<{2 * STEWARD_MAX}I", raw, 100016)[::2]     # numerators of the target shares
    raws = struct.unpack_from(f"<{STEWARD_MAX}Q", raw, 142608)
    return {"epoch": start_slot // EPOCH_SLOTS, "next_cycle_epoch": next_cycle, "listed": votes,
            "validators": {votes[i]: (scores[i], raws[i], shares[i] > 0) for i in range(scored)}}


def decode_steward_score(raw):
    """The four tiers of a raw score, highest bits first (encode_validator_score in stakenet score.rs)."""
    return {"commission_max": 100 - min(100, raw >> 56), "mev_commission_avg": 10000 - min(10000, raw >> 42 & 0x3FFF),
            "validator_age": raw >> 25 & 0x1FFFF, "vote_credits_avg": raw & 0x1FFFFFF}


def fetch_jito(prev, force, rpc):
    """Scores and shares of the running cycle from the chain (v1.3)."""
    (state, owner), (vlist, _) = rpc.accounts_raw([STEWARD_STATE, POOLS["jito"][1]])
    if not state or owner != STEWARD_PROGRAM or not vlist:
        raise RuntimeError("steward state or validator list missing")
    cycle = parse_steward_state(state, list(parse_validator_list(vlist)["entries"]))
    prev = prev or {}
    if cycle is None:
        if not prev.get("ranked"):
            raise RuntimeError("the steward is scoring right now")
        logger.info("jito: the steward is scoring right now, keeping the last cycle")
        return prev
    epoch, same = cycle["epoch"], prev.get("source_epoch") == cycle["epoch"]
    ranked = {}
    for i, (vote, (score, raw, in_set)) in enumerate(sorted(cycle["validators"].items(), key=lambda x: (-x[1][0], -x[1][1], x[0])), 1):
        ranked[vote] = {"rank": i, "score": score, "raw_score": raw, "eligible": score > 0, "in_set": in_set, **decode_steward_score(raw)}
    eligible, places = sum(v["eligible"] for v in ranked.values()), sum(v["in_set"] for v in ranked.values())
    logger.info(f"jito: scored in epoch {epoch}, {len(ranked)} ranked, {eligible} eligible, {places} with a share, "
                f"next scoring in epoch {cycle['next_cycle_epoch']}")
    return {"source": "steward state on chain", "source_epoch": epoch, "updated": prev["updated"] if same and prev.get("updated") else now_iso(),
            "total_ranked": len(ranked), "eligible": eligible, "places": places, "next_cycle_epoch": cycle["next_cycle_epoch"],
            "listed_later": [v for v in cycle["listed"] if v not in ranked], "ranked": ranked, "check": prev.get("check")}


def read_spread(rpc):
    """v1.7: the stake that the steward of the Jito pool spreads itself, for steward_rules.queue(): {"stake": {vote: lamports},
    "spread": all of it, "taken": what it has taken back for the score since the last scoring}. The rest, stake that holders of
    the token direct to a validator of their choice, is not touched by the scoring."""
    (state, owner), (vlist, _), (pool, _), (directed, theirs) = rpc.accounts_raw(
        [STEWARD_STATE, POOLS["jito"][1], POOLS["jito"][0], STEWARD_DIRECTED])
    if not (state and vlist and pool and directed) or not owner == theirs == STEWARD_PROGRAM:
        raise RuntimeError("an account of the pool or its steward is missing")
    if (len(state), len(directed)) != (STEWARD_STATE_SIZE, STEWARD_DIRECTED_SIZE):
        raise RuntimeError(f"steward accounts of {len(state)} and {len(directed)} bytes, the layout has changed")
    entries = parse_validator_list(vlist)["entries"]
    chosen = struct.unpack_from(f"<{STEWARD_MAX}Q", directed, 88 + 96 * STEWARD_MAX)                     # by index in the list
    applied = sum(struct.unpack_from("<Q", directed, 88 + 96 * i + 40)[0] for i in range(STEWARD_MAX))   # total_staked_lamports
    stake = {v: max(0, e["active"] - STAKE_ACCOUNT_BASE - chosen[i]) for i, (v, e) in enumerate(entries.items())}
    spread = struct.unpack_from("<Q", pool, POOL_TOTAL_AT)[0] - applied - STAKE_ACCOUNT_BASE * len(entries)
    if not 0.8 * sum(stake.values()) <= spread <= 1.5 * sum(stake.values()) + 10**15:
        raise RuntimeError(f"the pool spreads {spread / 1e9:.0f} SOL, its validators have {sum(stake.values()) / 1e9:.0f}")
    return {"stake": stake, "spread": spread, "taken": struct.unpack_from("<Q", state, 142576)[0]}


def read_histories(votes, urls, raws):
    """{vote: steward_rules.read_history()}, ten accounts of 65 KB per request, nodes without an API key first.
    raws is filled with the accounts themselves.
    Public nodes stop answering for a while after a few megabytes, so a refusal is followed by a longer pause."""
    out, left = {}, list(votes)
    for url in sorted(filter(None, urls), key=lambda u: "key" in u.lower()):
        refused, i = 0, 0
        while i < len(left) and refused < 5:
            try:
                got = validator_age.fetch_vh_accounts(url, left[i:i + 10])
            except Exception as e:            # the text of the error can contain the key
                refused += 1
                logger.info(f"check: {type(e).__name__}, {len(left) - i} accounts left")
                time.sleep(5 * refused)
                continue
            raws.update({v: raw for v, raw in got.items() if raw})
            out.update({v: steward_rules.read_history(raw) for v, raw in got.items() if raw})
            refused, i = 0, i + 10
            time.sleep(0.3)
        left = left[i:]
        if not left:
            return out
    raise RuntimeError(f"{len(left)} of {len(votes)} ValidatorHistory accounts could not be read")


def fetch_check(jito, force, rpc, epoch, others, kept):
    """v1.4: the rules of the steward applied by us, see steward_rules.py. others: validators outside the pool.
    kept gets the accounts that were read: {"raws": {vote: ValidatorHistory}, "cluster": ClusterHistory}."""
    prev = jito.get("check") or {}
    if (prev.get("epoch"), prev.get("cycle"), prev.get("says")) == (epoch, jito["source_epoch"], steward_rules.SAYS) and time.time() - prev.get("at", 0) < CHECK_EVERY_S and not force:
        return prev
    listed = list(jito["ranked"]) + jito["listed_later"]
    raws = {}
    histories = read_histories(listed + sorted(set(others) - set(listed)), rpc.urls, raws)
    (config, owner), (cluster, _) = rpc.accounts_raw([STEWARD_CONFIG, CLUSTER_HISTORY])
    if not config or owner != STEWARD_PROGRAM or not cluster:
        raise RuntimeError("steward config or cluster history missing")
    kept.update(raws=raws, cluster=cluster)
    cycle = {"epoch": jito["source_epoch"], "next_cycle_epoch": jito["next_cycle_epoch"], "listed": listed,
             "validators": {v: (e["score"], e["raw_score"], e["in_set"]) for v, e in jito["ranked"].items()}}
    rules = steward_rules.read_rules(config)
    try:
        spread = read_spread(rpc)
    except Exception as e:                    # the forecast itself does not need it
        spread = None
        logger.warning(f"check: when the stake leaves: {clean(e)}")
    out = steward_rules.check(histories, steward_rules.read_cluster(cluster), rules, cycle, epoch, spread)
    out["at"], out["says"] = int(time.time()), steward_rules.SAYS
    if out["next"]:
        starts = validator_series.epoch_starts(cluster)
        out["next"]["scoring_at"] = moment(starts, epoch, cycle["next_cycle_epoch"] + rules["scoring_progress"])
        for c in (out["next"]["at_scoring"]["leaving"] or {}).get("cycles") or []:       # the stake counts until its epoch ends
            c["gone_epoch"], c["gone_at"] = c["scoring_epoch"] + 1, moment(starts, epoch, c["scoring_epoch"] + 1)
    logger.info(f"check: {len(histories)} accounts, {out['match_pct']}% of {out['compared']} scores of epoch {out['cycle']} came out the same"
                + (f"; today {out['next']['eligible']} would pass for {out['next']['places']} places, a forecast like this one was right about "
                   f"{out['next']['at_scoring']['tried']['right']} of {out['next']['at_scoring']['tried']['of']} last time" if out["next"] else ", no outlook"))
    return out


def moment(starts, epoch, target):
    """Unix time of `target`, an epoch with a fraction, at the pace of the last five epochs. None when it is not known."""
    known = [e for e in range(epoch - 5, epoch + 1) if e in starts]
    if len(known) < 2:
        return None
    first, last = known[0], known[-1]
    return round(starts[last] + (target - last) * (starts[last] - starts[first]) / (last - first))


def shinobi_status(in_pool, target, reasons):
    """What the pool is doing with a validator right now (v1.2)."""
    if in_pool:
        return "staked" if target > 0 else "leaving"
    if target > 0:
        return "joining"
    return "not_eligible" if reasons else "eligible"


def build_shinobi(ts, overview, pool, non_pool):
    """Cache entry of the xSHIN source from the parsed files (v1.2: split out of fetch_shinobi)."""
    rows = []
    for pk, d in pool["pool_voters"].items():
        rows.append((d["total_score"], pk, True, d))
    for pk, d in non_pool["voters"].items():
        if pk in pool["pool_voters"]:
            continue
        rows.append((d["total_score"], pk, False, d))
    rows.sort(key=lambda x: (-x[0], x[1]))
    if not rows or not all(-0.0001 <= x[0] <= 1.0001 for x in rows):
        raise RuntimeError("xSHIN total_score outside 0..1: the file layout has changed again")
    ranked = {}
    n_eligible = n_funded = 0
    cutoff = None
    counts = {"joining": 0, "leaving": 0}
    for i, (score, pk, in_pool, d) in enumerate(rows, 1):
        ps = d.get("pool_stake") or {}
        target = d.get("target_pool_stake") or 0
        reasons = d.get("noneligibility_reasons") or []
        status = shinobi_status(in_pool, target, reasons)
        if status in counts:
            counts[status] += 1
        rank_eligible = pool_rank = None
        if not reasons:
            n_eligible += 1; rank_eligible = n_eligible
        if target > 0:
            n_funded += 1; pool_rank = n_funded; cutoff = score
        ranked[pk] = {
            "rank": i, "score": round(score, 6), "in_pool": in_pool, "status": status,
            "rank_eligible": rank_eligible, "pool_rank": pool_rank,
            "pool_stake_sol": lamports_to_sol(ps.get("active", 0)) if in_pool else 0,
            "target_pool_stake_sol": lamports_to_sol(target),
            "noneligibility": reasons,
            "normalized": {k: round(v, 4) for k, v in (d.get("normalized_score") or {}).items()},
            "city": d.get("city"), "country": d.get("country"),
        }
    return {"source": "xshin.fi pool.bin + non_pool_voters.bin", "xshin_ts": ts, "format_version": pool["version"],
            "source_epoch": (overview or {}).get("epoch"), "updated": now_iso(), "total_ranked": len(ranked),
            "total_eligible": n_eligible, "pool_size": len(pool["pool_voters"]), "places": n_funded,
            "cutoff_score": round(cutoff, 6) if cutoff is not None else None,
            "joining": counts["joining"], "leaving": counts["leaving"],
            "ranked_by": {k: round(v, 4) for k, v in (pool.get("ranking_weights") or {}).items() if v},
            "ranked": ranked}


def fetch_shinobi(prev, force):
    r = requests.get(f"{XSHIN_BASE}/newest", timeout=HTTP_TIMEOUT, headers=UA)
    r.raise_for_status()
    ts = int(r.text.strip())
    if prev and prev.get("xshin_ts") == ts and not force and prev.get("ranked"):
        logger.info(f"shinobi: timestamp {ts} already cached ({len(prev['ranked'])} ranked)")
        return prev

    def get(name):
        rr = requests.get(f"{XSHIN_BASE}/{ts}/{name}", timeout=120, headers=UA)
        rr.raise_for_status()
        return rr.content

    overview = None
    try:
        overview = parse_xshin_overview(get("overview.bin"))
    except Exception as e:
        logger.warning(f"shinobi: overview.bin: {e}")
    pool = parse_xshin_pool(get("pool.bin"))
    non_pool = parse_xshin_non_pool(get("non_pool_voters.bin"))
    if pool["bytes_left"] or non_pool["bytes_left"]:
        raise RuntimeError(f"xSHIN parse did not consume the files (left {pool['bytes_left']}/{non_pool['bytes_left']} bytes)")
    out = build_shinobi(ts, overview, pool, non_pool)
    logger.info(f"shinobi: ts {ts}, format v{out['format_version']}, {out['pool_size']} in pool, {out['places']} funded "
                f"(cutoff {out['cutoff_score']}), +{out['joining']} joining, -{out['leaving']} leaving, "
                f"{out['total_eligible']} eligible of {out['total_ranked']} ranked by {out['ranked_by']}, epoch {out['source_epoch']}")
    return out


def fetch_solstrategies(prev, force, data_dir=None):
    r = requests.get(STAKEWIZ_URL, timeout=120, headers=UA)
    r.raise_for_status()
    rows = r.json()
    if not isinstance(rows, list) or len(rows) < 100:
        raise RuntimeError(f"unexpected Stakewiz payload ({type(rows).__name__}, {len(rows) if hasattr(rows, '__len__') else '?'})")
    ranked = {}
    epochs = set()
    for v in rows:
        vote = v.get("vote_identity")
        if not vote or v.get("rank") is None:
            continue
        comps = {k: v.get(k) for k in STAKEWIZ_COMPONENTS}
        penalty = round(sum(float(x) for x in comps.values() if isinstance(x, (int, float))), 4)
        if not v.get("wiz_score") and not penalty:   # v1.2: nothing was counted here, that is not a penalty of 0
            penalty = comps = None
        ranked[vote] = {
            "rank": v.get("rank"), "score": v.get("wiz_score"),
            "location_penalty": penalty, "components": comps,
            "first_epoch_with_stake": v.get("first_epoch_with_stake"),
            "is_jito": v.get("is_jito"), "score_version": v.get("score_version"),
        }
        if v.get("epoch") is not None:
            epochs.add(int(v["epoch"]))
    months = {}
    if data_dir:                                      # v1.8: the pool itself goes by the average of 30 days
        try:
            months = wiz_days.Days(data_dir).read({vote: e["score"] for vote, e in ranked.items()})
        except Exception as e:                        # the scores of this moment do not depend on it
            logger.warning(f"scores of 30 days: {clean(e)}")
    rank = wiz_days.places(months) if len(months) >= len(ranked) * 0.98 else {}     # a rank among a part of them says nothing
    for vote, e in ranked.items():
        (e["score_30d"], e["days_30d"]), e["rank_30d"] = months.get(vote, (None, None)), rank.get(vote)
    logger.info(f"solstrategies: {len(ranked)} ranked (Stakewiz epoch {max(epochs) if epochs else None}), {len(months)} with the scores of 30 days")
    return {"source": "api.stakewiz.com/validators", "source_epoch": max(epochs) if epochs else None,
            "updated": now_iso(), "total_ranked": len(ranked), "ranked": ranked}


def fetch_jpool(prev, force, epoch):
    for ep in (epoch, epoch - 1):
        if prev and prev.get("source_epoch") == ep and not force and prev.get("ranked"):
            logger.info(f"jpool_perf: epoch {ep} already cached ({len(prev['ranked'])} ranked)")
            for v in prev["ranked"].values():                          # kept by a version that took a 0 for a place
                v["has_perf_stake"] = bool(v.get("perf_stake_sol"))
            return {**prev, "places": sum(v["has_perf_stake"] for v in prev["ranked"].values())}
        r = requests.get(SVT_JPOOL.format(epoch=ep), timeout=HTTP_TIMEOUT, headers=UA)
        if r.status_code != 200:
            logger.info(f"jpool_perf: epoch {ep} -> http {r.status_code}")
            continue
        rows = (r.json() or {}).get("data") or []
        if not rows:
            logger.info(f"jpool_perf: epoch {ep} empty")
            continue
        ranked = {}
        for v in rows:
            vote = v.get("voteId")
            pr = v.get("perfRank")
            if not vote or not pr:
                continue
            details = v.get("actualStakeDetails") or {}
            perf = details.get("performance")                       # 0 for whom all of the stake has other reasons: that is no place
            ranked[vote] = {"rank": int(pr), "stake_details": details,
                            "has_perf_stake": bool(perf),
                            "perf_stake_sol": lamports_to_sol(perf) if perf else 0}
        places = sum(1 for v in ranked.values() if v["has_perf_stake"])
        logger.info(f"jpool_perf: epoch {ep}, {len(ranked)} ranked of {len(rows)} rows, {places} with performance stake")
        return {"source": "svt.one jpool-scores", "source_epoch": ep, "updated": now_iso(),
                "total_ranked": len(ranked), "places": places, "ranked": ranked}
    raise RuntimeError(f"no jpool-scores for epochs {epoch} and {epoch - 1}")


def fetch_jagpool(prev, force):
    """v1.5: the validators of JagPool. The pool funds two regions, so a rank is a rank in the region, by its performance score."""
    r = requests.get(JAGPOOL, timeout=HTTP_TIMEOUT, headers=UA)
    r.raise_for_status()
    rows = [v for v in r.json() if v.get("vote_account")]
    sol = lambda v, key: round(float(v.get(key) or 0), 2)
    total = sum(sol(v, "current") for v in rows)
    if len(rows) < 20 or not 1e4 < total < 2e7:
        raise RuntimeError(f"{len(rows)} validators with {total:.0f} SOL do not look like this pool")
    ranked, regions = {}, {}
    for v in sorted(rows, key=lambda v: -float(v.get("perf_score") or 0)):
        area = v.get("stake_area")
        regions[area] = regions.get(area, 0) + 1
        ranked[v["vote_account"]] = {"rank": regions[area], "score": round(float(v.get("perf_score") or 0), 4), "region": area,
                                     "stake_sol": sol(v, "current"), "target_sol": sol(v, "target"),
                                     "parts": {p: sol(v, "alloc_" + p) for p in JAGPOOL_PARTS if sol(v, "alloc_" + p) > 0}}
    logger.info(f"jagpool: {len(ranked)} validators, {regions}, {total:.0f} SOL")
    return {"source": "api-v2.jagpool.xyz pool-validators", "source_epoch": None, "updated": now_iso(), "total_ranked": len(ranked),
            "places": sum(v["target_sol"] > 0 for v in ranked.values()), "regions": regions, "ranked": ranked}


def fetch_steward(rpc):
    """Jito steward parameters from the on-chain Config account."""
    raw, _owner = rpc.account_raw(STEWARD_CONFIG)
    if not raw or len(raw) < STEWARD_PARAMS_OFF + 96:
        raise RuntimeError("steward config account missing or too short")
    pool = b58encode(raw[8:40]); vlist = b58encode(raw[40:72])
    if pool != POOLS["jito"][0] or vlist != POOLS["jito"][1]:
        raise RuntimeError(f"steward config layout check failed: pool {pool}, list {vlist}")
    out = {}
    for name, (off, fmt) in STEWARD_LAYOUT.items():
        out[name] = struct.unpack_from(fmt, raw, STEWARD_PARAMS_OFF + off)[0]
    out["minimum_stake_sol"] = lamports_to_sol(out.pop("minimum_stake_lamports"))
    out["updated"] = now_iso()
    logger.info(f"jito steward: places {out['num_delegation_validators']}, scoring every "
                f"{out['num_epochs_between_scoring']} epochs, min voting epochs {out['minimum_voting_epochs']}")
    return out


def fetch_stake(rpc):
    """On-chain ValidatorList of every pool: {pool: {"meta": {...}, "entries": {vote: {...}}}}."""
    out = {}
    for pool, (pool_acc, list_acc) in POOLS.items():
        try:
            raw, owner = rpc.account_raw(list_acc)
            if raw is None:
                raise RuntimeError("account missing")
            if owner != SPL_STAKE_POOL_PROGRAM:
                raise RuntimeError(f"owner {owner} is not the SPL stake pool program")
            parsed = parse_validator_list(raw)
            entries = {}
            for vote, e in parsed["entries"].items():
                entries[vote] = {"active_sol": lamports_to_sol(e["active"]), "transient_sol": lamports_to_sol(e["transient"]),
                                 "status": e["status"]}
            with_stake = sum(1 for e in parsed["entries"].values() if e["active"] + e["transient"] > POOL_DUST_SOL * 1e9)
            out[pool] = {"meta": {"pool": pool_acc, "validator_list": list_acc, "max_validators": parsed["max_validators"],
                                  "entries": len(entries), "with_stake": with_stake,
                                  "total_active_sol": round(sum(e["active"] for e in parsed["entries"].values()) / 1e9, 1),
                                  "updated": now_iso()},
                         "entries": entries}
            logger.info(f"stake {pool}: {len(entries)} entries, {with_stake} with stake, "
                        f"{out[pool]['meta']['total_active_sol']} SOL active")
        except Exception as e:
            logger.warning(f"stake {pool}: {clean(e)}")
            out[pool] = {"meta": {"pool": pool_acc, "validator_list": list_acc, "error": clean(e), "updated": now_iso()},
                         "entries": {}}
    return out


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
def load_cache(path):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}
    except Exception as e:
        logger.warning(f"cache unreadable, starting fresh: {e}")
        return {}


def known_validators(data_dir):
    """Vote accounts with stake of the last snapshot of mainnet, [] without one."""
    try:
        with open(os.path.join(data_dir, "current", "mainnet-beta", "validators.json")) as f:
            return [r["vote_account"] for r in json.load(f)["records"] if r.get("vote_account") and r.get("activated_stake_lamports")]
    except Exception:
        return []


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("--out", default=None, help="default <paths.data_dir>/pools_cache.json")
    ap.add_argument("--only", default=None, help="comma list of jito,shinobi,solstrategies,jpool_perf,jagpool,stake,check")
    ap.add_argument("--force", action="store_true", help="ignore 'already cached' checks")
    ap.add_argument("--dry-run", action="store_true", help="fetch and report, do not write")
    ap.add_argument("--rpc", default=None, help="override RPC url (default mainnet-beta rpc_urls from config)")
    args = ap.parse_args()

    cfg = yaml.safe_load(open(args.config))
    data_dir = (cfg.get("paths") or {}).get("data_dir") or "."
    out_path = args.out or os.path.join(data_dir, CACHE_FILE)
    mc = (cfg.get("clusters") or {}).get("mainnet-beta") or {}
    urls = [args.rpc] if args.rpc else (mc.get("rpc_urls") or [mc.get("rpc_url")])
    rpc = Rpc(urls)
    only = set(x.strip() for x in args.only.split(",")) if args.only else set(RANK_SOURCES) | {"stake", "check"}

    cache = load_cache(out_path)
    pools = dict(cache.get("pools") or {})
    stake = dict(cache.get("stake") or {})
    t0 = time.time()
    try:
        epoch = rpc.epoch()
    except Exception as e:
        epoch = cache.get("epoch")
        logger.warning(f"getEpochInfo failed ({clean(e)}); using cached epoch {epoch}")

    def run(name, fn, *a):
        if name not in only:
            return
        prev = pools.get(name)
        try:
            res = fn(prev, args.force, *a)
            res.pop("error", None)
            pools[name] = res
        except Exception as e:
            logger.warning(f"{name}: {clean(e)}")
            if prev:
                prev = dict(prev); prev["error"] = f"{now_iso()}: {clean(e)}"; pools[name] = prev
            else:
                pools[name] = {"source": name, "error": f"{now_iso()}: {clean(e)}", "updated": None, "total_ranked": 0, "ranked": {}}

    run("jito", fetch_jito, rpc)
    run("shinobi", fetch_shinobi)
    run("solstrategies", fetch_solstrategies, data_dir)
    if epoch is not None:
        run("jpool_perf", fetch_jpool, epoch)
    run("jagpool", fetch_jagpool)
    if "stake" in only:
        stake = fetch_stake(rpc)
    if "jito" in only and pools.get("jito"):
        try:
            steward = fetch_steward(rpc)     # v1.3: what the next scoring will go by; places come from the running cycle
            pools["jito"]["steward"] = {**steward, "next_cycle_epoch": pools["jito"].get("next_cycle_epoch"),
                                        "next_places": steward["num_delegation_validators"]}
        except Exception as e:
            logger.warning(f"jito steward config: {clean(e)}")
    # solstrategies funds whoever is in its on-chain list; that count is its live number of places
    if pools.get("solstrategies") and (stake.get("solstrategies") or {}).get("meta", {}).get("with_stake") is not None:
        pools["solstrategies"]["places"] = stake["solstrategies"]["meta"]["with_stake"]
        last = [e["score_30d"] for e in pools["solstrategies"]["ranked"].values() if e.get("rank_30d") == pools["solstrategies"]["places"]]
        pools["solstrategies"]["cutoff_score"] = last[0] if last else None      # v1.8: with so many places this is the last one, by the average of 30 days

    def write():
        doc = {"version": CACHE_VERSION, "generated": now_iso(), "epoch": epoch, "pools": pools, "stake": stake}
        tmp = tempfile.NamedTemporaryFile("w", dir=os.path.dirname(out_path) or ".", delete=False, suffix=".tmp")
        with tmp:
            json.dump(doc, tmp, separators=(",", ":"), default=str)
        os.replace(tmp.name, out_path)
        logger.info(f"written {out_path} ({os.path.getsize(out_path) // 1024} KB)")

    kept = {}
    if not args.dry_run:
        write()                               # the check reads 45 MB and may take minutes: the rest does not wait for it
    if "check" in only and epoch is not None and "listed_later" in (pools.get("jito") or {}):
        try:
            force = args.force or not validator_series.settled(cfg)      # new files and a new method do not wait for an epoch
            pools["jito"]["check"] = fetch_check(pools["jito"], force, rpc, epoch, known_validators(data_dir), kept)
        except Exception as e:                # the last one stays; the analyzer looks at its epoch
            logger.warning(f"check: {clean(e)}")
    summary = {k: (v.get("total_ranked"), v.get("places"), v.get("source_epoch"), "ERR" if v.get("error") else "ok") for k, v in pools.items()}
    summary["stake"] = {k: v["meta"].get("with_stake", "ERR") for k, v in stake.items()}
    logger.info(f"done in {time.time() - t0:.1f}s: {summary}")
    if args.dry_run:
        print(json.dumps({"epoch": epoch, "summary": summary}, default=str))
        return
    if "check" in only:
        write()
        try:                                  # v1.8: a minute while there is somebody left to ask about, then nothing
            ranked = (pools.get("solstrategies") or {}).get("ranked") or {}
            left = wiz_days.Days(data_dir).fill(sorted(ranked, key=lambda vote: ranked[vote]["rank"]))
            logger.info(f"scores of 30 days: {left} validators left to ask about") if left else None
        except Exception as e:
            logger.warning(f"scores of 30 days: {clean(e)}")
    if kept:                                  # v1.5: the same accounts once more, as files for the site
        try:
            validator_series.publish(kept["raws"], kept["cluster"], steward_rules.ALPENGLOW_MIGRATION_EPOCH, epoch, cfg)
        except Exception as e:
            logger.warning(f"series: {type(e).__name__}")


if __name__ == "__main__":
    main()
