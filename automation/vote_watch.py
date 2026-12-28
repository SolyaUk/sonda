#!/usr/bin/env python3
"""
vote_watch.py - missed votes and share in finalization, for every validator (v1.4, 2026-12-28)

Under Alpenglow a vote is paid in lamports, in proportion to stake. Vote credits
therefore tell how big a validator is, and say nothing about how well it votes.
The number of votes can still be read from them:

  Accepted votes. For every vote that the network paid for, the credits of a
  validator grow by the same whole number of lamports, all epoch long (SIMD-0326;
  agave, runtime/src/block_component_processor/vote_reward.rs). So between two
  getVoteAccounts samples
      accepted votes = growth of credits / lamports per vote
  Lamports per vote are found from pairs of intervals. Two growths of one
  validator relate as two numbers of votes, and these are small: 91 to 88 can be
  only 91 and 88 votes when the intervals had about 90 slots. Pairs like 90 to 60
  leave a choice between 90 and 60, 60 and 40, 30 and 20, and are passed over. (The
  stake gives only an estimate: rewards are counted from the stake of an epoch
  earlier.) How many votes there were to get is the most that a few validators got.

  Missed votes = votes there were to get minus accepted votes. A vote that came
  to the leader too late is not paid for, so it counts as missed. Now and then a
  leader writes few votes into its block, and hundreds of validators miss the same
  one. Such votes are counted apart as shared: they say nothing about a validator.

  Coverage. A validator that led a block in the interval was also paid half of
  everybody's votes. Such a growth does not divide by its vote, and the interval
  is left out for this validator. The shorter the interval, the fewer are lost:
  with 20 s a validator with 1% of stake is measured about three quarters of the time.
  A vote of a very small or a very new stake earns less than one lamport, that is
  nothing. Credits of such a validator stand still while lastVote moves on: it votes,
  and there is nothing to count (votes possible stay 0).

  Share in finalization. rootSlot of a vote account is the last final slot whose
  certificate, as written into a block, carries the signature of the validator.
  A certificate is closed as soon as it has enough stake, so distant validators
  are often not in it, with no loss of rewards. The share is counted over the
  samples: how often the validator was in the newest certificate.

  Admitted. epochVoteAccount tells whether the validator is in the set of this
  epoch at all: without a ticket (0.8 SOL on the vote account) or a BLS key it is
  not, and then it cannot vote whatever its server does.

  On the way. Whose votes a leader has left out of its blocks, see analyzer/unheard.py.
  This needs to know who leads when: one more call, of 3 MB, at the start of an epoch.

One getVoteAccounts call per sample, nothing else is needed. Checked on mainnet
against the per-slot data of Vortex, 2026-12-24: lamports per vote the same for 635
validators of 635, missed votes the same for 29 of 29 over 2576 slots (from 0 to
1449), correlation of the share in finalization 0.992.

Run by run_sonda.py, one thread per cluster. Writes to <data_dir>/watch/:
  <cluster>_votes.json            the epoch so far and the previous one; read by the analyzer
  votes/<cluster>/<chain>_<epoch>.json    result of every finished epoch, kept forever
  votes/<cluster>/<chain>_<epoch>.jsonl   when the votes were missed, packed to .gz at the end of the epoch:
      [from, to, from slot, to slot, votes possible, shared, {vote account: missed, with the shared ones}]
      [time, slot, "silent", [vote accounts that stopped voting], [those that are back]]
      (unix time, the first 8 characters of the vote account)

By hand, without the service (prints a summary, writes nothing):
  python3 vote_watch.py --config config.yaml --cluster testnet --minutes 3
"""

import argparse
import gzip
import json
import logging
import math
import os
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from fractions import Fraction
from functools import reduce
from pathlib import Path
from statistics import median

import requests
import yaml

sys.path.append(str(Path(__file__).resolve().parent.parent / "analyzer"))
import identities                                                         # noqa: E402
import unheard                                                            # noqa: E402

logger = logging.getLogger("vote_watch")

POLL_S = 20            # see "Coverage" above
SAVE_S = 120           # the analyzer reads the file once a minute
RPC_TIMEOUT_S = 15
RPC_PRIMARY_S = 1800   # a fallback RPC in use: how often the primary gets another chance
GENESIS_S = 900        # how often to look whether the cluster was started anew
LEADERS_S = 900        # the leaders of this epoch are not known: how often to ask
SUPPORT = 0.1          # share of voting validators that must agree on the first lamports per vote
MAX_SPAN = 20000       # slots; after a longer pause of the service the interval is not counted
ONE_ROUND = 0.79       # a block signed by 80% of stake is final in one round; 1% for the stake that changed since
MANY = 0.05            # a vote missed by this share of voting validators at once is a shared one
CHOICES = 3            # of the first pair for many validators together; for one validator a pair must leave no choice
ENOUGH, PLENTY = 10, 20  # clean intervals whose common divisor is trusted: together with the stake, and without it
STAKE_DRIFT = 1.4      # "with the stake": lamports per vote differ at most this many times from what it suggests
RELEARN = 15           # intervals in a row that do not divide: find the lamports per vote again
PENDING_KEEP = 100     # intervals that wait for the lamports per vote
RESTART_SLOTS = 2000   # finality this far back means the cluster was restarted, not a lagging RPC
GAP_SHARE = 0.1        # an outage: at least this share of the votes of an interval is missed,
GAP_MIN_VOTES = 5      #   and at least this many
GAPS_KEEP = 30         # outages kept per validator and epoch
MARKER = 2 ** 64 - 1   # epochCredits entry that marks the switch from TowerBFT


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# the measurement itself: pure functions, no network and no files
# ---------------------------------------------------------------------------

def read_sample(result, ts):
    """getVoteAccounts result -> one sample. votes: {vote account: (stake, credits, root slot, admitted, last vote)}."""
    votes, epochs, roots = {}, Counter(), Counter()
    for v in (result.get("current") or []) + (result.get("delinquent") or []):
        stake = int(v.get("activatedStake") or 0)
        if stake <= 0:
            continue
        entries = [e for e in v.get("epochCredits") or [] if e[0] < MARKER]
        epoch, credits = (entries[-1][0], entries[-1][1]) if entries else (-1, 0)
        root, admitted = int(v.get("rootSlot") or 0), v.get("epochVoteAccount") is not False
        votes[v["votePubkey"]] = (stake, credits, root, admitted, int(v.get("lastVote") or 0))
        if admitted:
            epochs[epoch] += stake; roots[root] += stake
    if not roots:
        raise ValueError("getVoteAccounts: no validators with stake")
    root, signed = roots.most_common(1)[0]
    return {"ts": ts, "epoch": epochs.most_common(1)[0][0], "root": root, "signed": signed / sum(roots.values()), "votes": votes}


def choices(ratio, span_a, span_b):
    """How many pairs of numbers of votes have this ratio and fit into intervals of these lengths."""
    return min((span_a + 8) // ratio.numerator, (span_b + 8) // ratio.denominator)


def first_sizes(a, span_a, b, span_b):
    """Lamports per vote of the validators that got the same numbers of votes in two intervals, {} if they do not tell.

    a, b: {vote account: growth of credits}; span: length of the interval in slots.
    """
    ratios = {v: Fraction(d, b[v]) for v, d in a.items() if d > 0 and b.get(v, 0) > 0}
    if not ratios:
        return {}
    ratio, count = Counter(ratios.values()).most_common(1)[0]
    most = choices(ratio, span_a, span_b)
    if count < max(3, SUPPORT * len(ratios)) or most > CHOICES:
        return {}
    same = [v for v, r in ratios.items() if r == ratio]
    for k in range(most, 0, -1):             # the right one divides all growths, twice the right one only a half of them
        votes = k * ratio.numerator
        fit = [v for v in same if a[v] % votes == 0]
        if len(fit) >= 0.7 * len(same):
            return {v: a[v] // votes for v in fit}
    return {}


def find_size(growths, about):
    """Lamports per vote of one validator, None if its growths do not tell yet.

    growths: [(growth of credits, length of the interval in slots)]; about: what the stake suggests.
    """
    a, span_a = growths[-1]
    clean = [a]
    for b, span_b in growths[:-1]:
        ratio = Fraction(a, b)
        most = choices(ratio, span_a, span_b)
        if most == 1:
            return a // ratio.numerator      # only one pair of numbers is possible
        if most > 1:
            clean.append(b)                  # 0 would mean that it led a block in one of the two
    # a validator that misses more than a half of its votes never leaves only one
    size = reduce(math.gcd, clean)
    sure = len(clean) >= PLENTY or (len(clean) >= ENOUGH and 1 / STAKE_DRIFT <= size / about <= STAKE_DRIFT)
    return size if sure else None


class VoteCounter:
    """Turns growths of credits into numbers of votes, for one epoch.

    Results are (interval, votes): interval = (tag, possible, shared), votes = {vote account: accepted
    votes}. Who is absent was not measured. An interval comes back again, with one more validator,
    when lamports per vote of that validator became known later.
    """

    def __init__(self, sizes=None):
        self.sizes = dict(sizes or {})       # {vote account: lamports per vote}
        self.waiting = []                    # intervals that came before the first sizes were known
        self.pending, self.odd = {}, Counter()

    def add(self, tag, span, growths, stakes):
        """Take in an interval. Returns ([results of new intervals], [additions to earlier ones])."""
        self.waiting.append((tag, span, growths))
        if not self.sizes:
            del self.waiting[:-PENDING_KEEP]
            if len(self.waiting) > 1:
                (_, span_a, a), (_, span_b, b) = self.waiting[-2:]
                self.sizes = first_sizes(a, span_a, b, span_b)
            if not self.sizes:
                return [], []
            about = self.per_stake(stakes)
            for vote in a:                   # the others, so that these two intervals are counted with everybody
                if vote not in self.sizes and a[vote] > 0 and b.get(vote, 0) > 0 and vote in stakes:
                    size = find_size([(a[vote], span_a), (b[vote], span_b)], about * stakes[vote])
                    if size:
                        self.sizes[vote] = size
        todo, self.waiting = self.waiting, []
        new, late = [], []
        for tag, span, growths in todo:
            self.count(tag, span, growths, stakes, new, late)
        return new, late

    def per_stake(self, stakes):
        """Lamports per vote for one lamport of stake, about: median of the biggest known."""
        return median(self.sizes[v] / stakes[v] for v in sorted((v for v in self.sizes if v in stakes), key=lambda v: -stakes[v])[:50])

    def votes(self, growths, span):
        """({vote account: accepted votes}, how many there were to get) with the sizes known so far."""
        got = {}
        for vote, d in growths.items():
            size = self.sizes.get(vote)
            if d == 0:
                got[vote] = 0
            elif size and d % size == 0 and d // size <= span + 8:
                got[vote] = d // size
        return got, most_of(Counter(got.values()), max(3, len(growths) // 100))

    def count(self, tag, span, growths, stakes, new, late):
        got, possible = self.votes(growths, span)
        if not possible:
            return
        for vote in growths:                 # a size that stopped to fit is found again
            if vote in self.sizes:
                self.odd[vote] = 0 if vote in got else self.odd[vote] + 1
                if self.odd[vote] >= RELEARN:
                    del self.sizes[vote], self.odd[vote]
        interval = (tag, possible, shared_misses(Counter(got.values()), possible))
        new.append((interval, {v: n for v, n in got.items() if n <= possible}))
        about = None
        for vote, d in growths.items():
            if d > 0 and vote not in self.sizes and vote in stakes:
                about = about or self.per_stake(stakes)
                late.extend((i, {vote: n}) for i, n in self.learn(vote, d, span, interval, about * stakes[vote]))

    def learn(self, vote, growth, span, interval, about):
        """One more growth of a validator without a size. Returns [(interval, accepted votes)] of all that waited, once it is found."""
        waiting = self.pending.setdefault(vote, [])
        waiting.append((interval, span, growth))
        del waiting[:-PENDING_KEEP]
        size = find_size([(d, s) for _, s, d in waiting], about)
        if not size:
            return []
        self.sizes[vote] = size
        del self.pending[vote]
        return [(i, d // size) for i, _, d in waiting if d % size == 0 and d // size <= i[1]]


def most_of(counts, need):
    """The largest number that at least `need` validators have reached."""
    seen = 0
    for n in sorted(counts, reverse=True):
        seen += counts[n]
        if seen >= need:
            return n
    return 0


def shared_misses(counts, possible):
    """How many votes of the interval many validators missed together: one leader has four slots in a row."""
    voting, missers = sum(c for n, c in counts.items() if n > 0), 0
    for k in range(4, 0, -1):
        missers += counts.get(possible - k, 0) if possible > k else 0
        if missers >= max(5, MANY * voting):
            return k
    return 0


# ---------------------------------------------------------------------------
# threads
# ---------------------------------------------------------------------------

class Watch(threading.Thread):
    """A thread that asks the RPC of one cluster every few seconds. Never raises, never blocks the shutdown."""

    name_ = "watch"
    format_ = 0        # of the state file; raise it when an older state must not be continued

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s, persist=True):
        super().__init__(name=f"{self.name_}-{cluster}", daemon=True)
        # RPC nodes that need no key go first: a sample every 20 s is 4,300 calls a day, too many for a plan with a limit
        self.cluster, self.urls = cluster, sorted(rpc_urls, key=lambda url: "?" in url)
        self.stop, self.poll_s, self.persist = stop, poll_s, persist
        self.data_dir, self.dir = data_dir, os.path.join(data_dir, "watch")
        self.path = os.path.join(self.dir, f"{cluster}_{self.name_}.json")
        self.active, self.since_primary = 0, time.time()
        self.genesis, self.genesis_ts = None, 0

    # what a watch has to define
    def step(self): raise NotImplementedError          # one sample
    def state(self): raise NotImplementedError         # dict for the file, None = nothing to save yet
    def restore(self, doc): raise NotImplementedError  # the same dict back after a restart
    def restore_old(self, doc): pass                   # a state of an older format: what of it is still true
    def reset(self): raise NotImplementedError         # a new chain

    def rpc(self, method, params=None):
        if self.active and time.time() - self.since_primary > RPC_PRIMARY_S:
            self.active, self.since_primary = 0, time.time()
        error = None
        for i in [(self.active + k) % len(self.urls) for k in range(len(self.urls))]:
            try:
                r = requests.post(self.urls[i], timeout=RPC_TIMEOUT_S,
                                  json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []})
                r.raise_for_status()
                body = r.json()
                if "result" not in body:
                    raise RuntimeError(str((body.get("error") or {}).get("message"))[:120])
                if i != self.active:
                    self.active, self.since_primary = i, time.time()
                return body["result"]
            except Exception as e:
                error = type(e).__name__ if isinstance(e, requests.RequestException) else e   # the text may carry the RPC key
        raise RuntimeError(f"{method}: no RPC answered ({error})")

    def check_genesis(self):
        """A new genesis is a new chain: its epochs start over and must not be mixed with the old ones."""
        if self.genesis and time.time() - self.genesis_ts < GENESIS_S:
            return
        try:
            genesis = self.rpc("getGenesisHash")
        except Exception:
            if self.genesis is None:
                raise
            return
        if self.genesis is None:
            self.genesis = genesis
            self.load()
        elif genesis != self.genesis:
            logger.warning(f"[{self.cluster}] {self.name_}: new genesis {genesis[:8]}, counting from zero")
            self.reset()
            self.genesis = genesis
        self.genesis_ts = time.time()

    @staticmethod
    def write(path, doc):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".tmp", "w") as f:
            json.dump(doc, f, separators=(",", ":"))
        os.replace(path + ".tmp", path)

    def save(self):
        state = self.state() if self.persist else None
        if state:
            self.write(self.path, {"format": self.format_, "cluster": self.cluster, "genesis": self.genesis, "updated": iso(time.time()), **state})

    def load(self):
        try:
            with open(self.path) as f:
                doc = json.load(f)
            if doc.get("genesis") == self.genesis:
                self.restore(doc) if doc.get("format") == self.format_ else self.restore_old(doc)
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"[{self.cluster}] {self.path} is unreadable, starting over: {e}")

    def run(self):
        logger.info(f"[{self.cluster}] {self.name_} watch started, a sample every {self.poll_s} s")
        saved, failures = time.time(), 0
        while not self.stop.is_set():
            t0 = time.time()
            try:
                self.check_genesis()
                self.step()
                if time.time() - saved >= SAVE_S:
                    self.save(); saved = time.time()
                if failures >= 5:
                    logger.info(f"[{self.cluster}] {self.name_} watch is back after {failures} failures")
                failures = 0
            except Exception as e:
                failures += 1
                if failures in (1, 5) or failures % 100 == 0:
                    logger.warning(f"[{self.cluster}] {self.name_} watch, {failures} failures in a row: {e}")
            self.stop.wait(max(1.0, self.poll_s - (time.time() - t0)))
        try:
            self.save()
        except Exception as e:
            logger.warning(f"[{self.cluster}] {self.name_} watch could not save on exit: {e}")


def new_epoch(number, sample):
    """Everything counted for one epoch. Plain data, goes to JSON as it is."""
    return {"epoch": number, "since": iso(sample["ts"]), "since_slot": sample["root"], "last_slot": sample["root"],
            "possible": 0, "intervals": 0, "samples": 0, "fast": 0, "signed_sum": 0.0, "validators": {}}


def row_of(ep, vote):
    # seen: votes possible in the measured intervals, missed: how many of them were not accepted, shared: of
    # these, missed together with many others; n: finality samples, fin: with the validator in the newest certificate
    return ep["validators"].setdefault(vote, {"admitted": True, "seen": 0, "missed": 0, "shared": 0, "fin": 0, "n": 0, "gaps": []})


class VoteWatch(Watch):

    name_ = "votes"
    format_ = 2        # 2: a validator that votes and is paid nothing is no longer taken for a silent one

    def __init__(self, cluster, rpc_urls, data_dir, stop, poll_s=POLL_S, persist=True):
        super().__init__(cluster, rpc_urls, data_dir, stop, poll_s, persist)
        self.archive = os.path.join(self.dir, "votes", cluster)
        self.now = self.previous = self.last = None
        self.counter, self.silent = VoteCounter(), set()
        self.turns, self.asked, self.lame = None, 0, False

    def step(self):
        result = self.rpc("getVoteAccounts", [{"commitment": "finalized"}])
        sample = read_sample(result, time.time())
        self.learn_leaders(sample["epoch"], result)
        self.add(sample)

    def learn_leaders(self, epoch, result):
        """Who leads when, once an epoch. Without it votes are counted as before, only nobody knows who has left them out."""
        if (self.turns and self.turns.epoch == epoch) or time.time() - self.asked < LEADERS_S:
            return
        self.asked = time.time()
        try:
            info = self.rpc("getEpochInfo", [{"commitment": "finalized"}])
            if info["epoch"] != epoch:
                self.asked = 0                                 # the epoch has just changed
                return
            nodes = {v["nodePubkey"]: v["votePubkey"] for v in (result.get("current") or []) + (result.get("delinquent") or []) if v.get("nodePubkey")}
            schedule = self.rpc("getLeaderSchedule", [info["absoluteSlot"], {"commitment": "finalized"}])
            self.turns = unheard.Turns(epoch, info["absoluteSlot"] - info["slotIndex"], schedule, identities.leaders(self.data_dir, self.cluster, nodes))
        except Exception as e:                                 # the text can contain the address of the RPC
            logger.warning(f"[{self.cluster}] no leaders of epoch {epoch}: {type(e).__name__}")

    def state(self):
        return self.now and {"now": self.now, "previous": self.previous, "last": self.last, "lamports_per_vote": self.counter.sizes}

    def restore(self, doc):
        """Go on from where the last run stopped: the pause becomes one longer interval."""
        self.now, self.previous, self.last = doc["now"], doc["previous"], doc["last"]
        self.counter = VoteCounter(doc["lamports_per_vote"])

    def restore_old(self, doc):
        """The count of this epoch starts anew, the finished epoch stays."""
        self.previous = doc.get("previous")

    def reset(self):
        if self.now:
            self.archive_epoch(self.now)
        self.now = self.previous = self.last = None
        self.counter, self.silent = VoteCounter(), set()

    def add(self, sample):
        """Take in one sample. No network and no clock here: tests replay recorded samples through it."""
        if self.last and sample["root"] <= self.last["root"]:
            if sample["root"] > self.last["root"] - RESTART_SLOTS and sample["epoch"] == self.last["epoch"]:
                return                     # the same state again, or an RPC node that is behind
            self.last = None               # the cluster was restarted from an earlier slot
        if self.now is None or sample["epoch"] != self.now["epoch"]:
            if self.now and sample["epoch"] > self.now["epoch"]:
                self.previous = self.now
                self.archive_epoch(self.now)
                logger.info(f"[{self.cluster}] votes of epoch {self.now['epoch']}: {summary(self.now)}")
            self.now, self.last = new_epoch(sample["epoch"], sample), None
            self.counter, self.silent = VoteCounter(), set()
        ep = self.now
        if sample["signed"] >= 0.5:        # share in finalization
            ep["samples"] += 1; ep["fast"] += sample["signed"] >= ONE_ROUND; ep["signed_sum"] += sample["signed"]
            for vote, (_, _, root, admitted, _) in sample["votes"].items():
                row = row_of(ep, vote)
                row["admitted"] = admitted; row["n"] += 1; row["fin"] += root >= sample["root"]
        if self.last:
            self.count(ep, self.last, sample)
        self.last = sample

    def count(self, ep, prev, cur):
        a, b = prev["votes"], cur["votes"]
        grew = {v: b[v][1] - a[v][1] for v in b if v in a and b[v][1] >= a[v][1]}
        grew = {v: d for v, d in grew.items() if d or b[v][4] <= prev["root"]}   # votes, but a vote of it earns nothing
        span, ep["last_slot"] = cur["root"] - prev["root"], cur["root"]
        if span > MAX_SPAN:
            return
        tag = (round(prev["ts"]), round(cur["ts"]), prev["root"], cur["root"])
        new, late = self.counter.add(tag, span, grew, {v: x[0] for v, x in b.items()})
        ep["intervals"] += len(new); ep["possible"] += sum(i[1] for i, _ in new)
        self.on_the_way(ep, tag, grew, new)
        lines = []
        for (when, possible, shared), votes in new + late:
            missed = {}
            for vote, n in votes.items():
                row, miss = row_of(ep, vote), possible - n
                common = min(miss, shared) if n else 0
                row["seen"] += possible; row["missed"] += miss; row["shared"] += common
                if miss - common >= max(GAP_MIN_VOTES, GAP_SHARE * possible):
                    self.outage(row["gaps"], when[0], when[1], miss - common)
                if n and miss > common:
                    missed[vote[:8]] = miss
            if missed:
                lines.append([*when, possible, shared, missed])
        silent = {v[:8] for v, d in grew.items() if d == 0}
        if silent != self.silent:
            lines.append([tag[1], tag[3], "silent", sorted(silent - self.silent), sorted(self.silent - silent)])
            self.silent = silent
        if self.persist and lines:
            with open(self.archive_path(ep["epoch"], "jsonl"), "a") as f:
                f.writelines(json.dumps(x, separators=(",", ":")) + "\n" for x in lines)

    def on_the_way(self, ep, tag, grew, new):
        """Whose votes the leaders of this interval have left out. Whatever goes wrong here, the votes are counted."""
        if not self.turns or self.turns.epoch != ep["epoch"] or tag[3] - tag[2] > unheard.LONGEST:
            return
        try:
            for (when, possible, _), votes in new:
                if when == tag:                                # not one that had to wait for the lamports per vote
                    way = ep.setdefault("way", {})
                    unheard.add(way, unheard.interval(self.turns, tag[2] + 2, tag[3] + 1, grew, self.counter.sizes, votes, possible, way.get("pairs")))
        except Exception as e:
            if not self.lame:
                self.lame = True
                logger.warning(f"[{self.cluster}] nobody knows who leaves out votes: {type(e).__name__}: {e}")

    def outage(self, gaps, start, end, miss):
        if gaps and 0 <= start - gaps[-1][1] <= 2 * self.poll_s:   # the same one goes on
            gaps[-1][1] = end; gaps[-1][2] += miss
        else:
            gaps.append([start, end, miss])
            gaps.sort()                                            # an interval may be counted late
            del gaps[:-GAPS_KEEP]

    def archive_path(self, epoch, ext):
        os.makedirs(self.archive, exist_ok=True)
        return os.path.join(self.archive, f"{(self.genesis or 'unknown')[:8]}_{epoch}.{ext}")

    def archive_epoch(self, ep):
        if not self.persist:
            return
        self.write(self.archive_path(ep["epoch"], "json"), {"format": self.format_, "cluster": self.cluster, "genesis": self.genesis, **ep})
        raw = self.archive_path(ep["epoch"], "jsonl")
        if os.path.exists(raw):
            with open(raw, "rb") as f, gzip.open(raw + ".gz", "ab") as g:   # "ab": the epoch may come back after a cluster restart
                g.write(f.read())
            os.remove(raw)


def summary(ep):
    rows = [r for r in ep["validators"].values() if r["seen"] and r["admitted"]]
    clean = sum(1 for r in rows if r["missed"] == r["shared"])
    return (f"{ep['intervals']} intervals, {ep['possible']} votes possible, {len(rows)} validators, "
            f"{clean} missed nothing of their own, {ep['samples']} finality samples")


def main():
    ap = argparse.ArgumentParser(description="Missed votes and share in finalization: a short look, nothing is written")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="testnet")
    ap.add_argument("--minutes", type=float, default=3)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with open(args.config) as f:
        c = (yaml.safe_load(f).get("clusters") or {})[args.cluster]
    urls = c.get("rpc_urls") or [c["rpc_url"]]
    stop = threading.Event()
    w = VoteWatch(args.cluster, [urls] if isinstance(urls, str) else urls, ".", stop, persist=False)
    w.start()
    time.sleep(args.minutes * 60)
    stop.set(); w.join(30)
    if not w.now:
        print("no samples")
        return
    print(f"epoch {w.now['epoch']}: {summary(w.now)}")
    voting = [(v, r) for v, r in w.now["validators"].items() if r["missed"] < r["seen"]]
    for vote, r in sorted(voting, key=lambda x: x[1]["shared"] - x[1]["missed"])[:10]:
        print(f"  {vote}  missed {r['missed'] - r['shared']} of {r['seen']} (and {r['shared']} shared), in the final certificate {r['fin']} of {r['n']}")


if __name__ == "__main__":
    main()
