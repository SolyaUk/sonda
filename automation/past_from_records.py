#!/usr/bin/env python3
"""
past_from_records.py - mainnet from May 2021 to May 2024 (v1.0, 2026-12-26)

The chain remembers 512 epochs, so past_from_chain.py begins with epoch 613, 9 May 2024. What was before was written down by
others at the time and is on GitHub. This program puts their records together, once by hand; epochs.py publishes the result:

  past/since_2021.json.gz    as trends.json, epochs 180..612 -> epochs/mainnet-beta/past_2021.json

The records:
  foundation  github.com/solana-labs/stake-o-matic.wiki, the delegation program of the Solana Foundation, epochs 180 to 572:
              every data center (network and town) with the stake that stood there and the identities of its validators
  scores      github.com/marinade-finance/staking-status (MIT): stake and vote credits of everybody, epochs 220 to 427
  pipeline    github.com/marinade-finance/delegation-strategy-pipeline: stake as an average over the epochs before and the name
              of the network, epochs 428 to 597; exact stake, credits and place, epochs 598 to 612

How much of this can be trusted:
  provider    the network was looked up from the address at the time: as good as our own figures
  country,    the names come from the location table of the time, and such tables are often wrong about servers. From epoch 500
  city        on the addresses of about 700 validators are known (ValidatorHistory of accounts that are closed today, and our
              own files of the participants of the Foundation's program). They show what a name really meant: "Los Angeles" of
              TeraSwitch was mostly Frankfurt, "Vilnius" of Cherry Servers is Siauliai or Amsterdam. A name stands for the place
              in which most of the servers with this name were; somebody who had the same network and the same name before his
              address is known stood where he stood later. For known_stake_pct of the stake the place follows from an address,
              6% in 2021 and 90% in 2024: there the country is right for about 94% of the stake and the city for 91%, for the
              rest 87% and 81% (--check)
  validators  who had vote credits in the epoch. From 428 to 597 the records look back over several epochs, so when somebody
              came or left is known to a few epochs only, and the number to about one percent. Nobody counted before epoch 220
  stake       exact until epoch 427 and from 598 on, in between an average over some epochs; before 220 exact for every place, but
              not for every validator
  dates       the beginning of an epoch to about half a day

The Solana Foundation published some figures of that time in its Validator Health Reports. They said, and this file says:
  1 August 2022      1,915 validators                              1,921 a day later
  7 August 2022      31 validators could have stopped the network  31
  6 September 2023   31; three networks; 29.2% of the stake in the United States, 34.3% together with Canada
                                                                   30; three providers; 29.7%, 33.0%
  13 September 2023  1,961 validators                              1,988

  past_from_records.py --work DIR --histories histories.pkl --db timeseries.db [--old DIR] [--watched geo.json] [--check]

DIR has the three repositories, cloned under the names above, and the tables of the months of past_from_chain.py; --old is a copy
of history/mainnet-beta/ of our storage.
"""

import argparse
import csv
import functools
import gzip
import io
import json
import logging
import pickle
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict, namedtuple
from datetime import datetime, timezone
from multiprocessing import Pool
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "analyzer"), str(HERE)]
import epochs                                                             # noqa: E402
import past_from_chain as chain_past                                      # noqa: E402
import solana_analyzer as analyzer                                        # noqa: E402
import validator_series                                                   # noqa: E402

logger = logging.getLogger("records")
FIRST, FIRST_SCORES, FIRST_AVERAGE, FIRST_EXACT, LAST = 180, 220, 428, 598, 612
LAST_PLACES = 585                    # until here the names of the places are those of the Foundation, from here on those of the pipeline
SCORES = {"scores.sqlite3.bk": (220, 348), "scores.sqlite3.bk2": (349, 349), "scores.sqlite3.bk3": (350, 407), "scores.sqlite3": (408, 427)}
SLOTS = 432_000
LATE = 4 * 3600                      # seconds from the beginning of an epoch to the first record of the Foundation, usually
LOOKS_BACK = ((428, 8, 9), (500, 6, 4))      # from this file on: epochs until a new validator is in it, epochs that one who left stays in it
MIDDLE = 5                           # epochs; the average stake of a file is about that of so many epochs before
TOGETHER = 3                         # so many servers with the same new name in one epoch: the table has changed, not the servers
SURE = 0.6                           # share of the servers with one name that must have stood in one place
CHECK = 30                           # epochs
WHOLE = {"SG": "Singapore", "HK": "Hong Kong"}       # a country that is one city
Validator = namedtuple("Validator", "sol credits", defaults=(None,))


# ----- 1. the records -----

def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, check=True).stdout


def base58(raw):
    n, text = int.from_bytes(raw, "big"), ""
    while n:
        n, r = divmod(n, 58)
        text = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"[r] + text
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + text


BYTE, PAIR = re.compile(rb"- (\d+)\n"), re.compile(rb"    : identity:\n((?:        - \d+\n){32})      vote_address:\n((?:        - \d+\n){32})")


def one_epoch(task):
    """(epoch, [(network, name of the place, SOL, [identity, ...])], {identity: vote account}) of one file of the Foundation"""
    repo, epoch = task
    keys = lambda text: (lambda raw: [base58(raw[i:i + 32]) for i in range(0, len(raw), 32)])(bytes(map(int, BYTE.findall(text))))
    text = git(repo, "show", f"HEAD:data-mainnet-beta/epoch-{epoch}.yml")
    begin = text.index(b"  data_center_info:\n")
    end, places = text.index(b"\n  validator_classifications:", begin), []
    for part in text[begin:end + 1].split(b"    - id:\n")[1:]:
        of = lambda key: re.search(rb"\n +" + key + rb": (.*)", b"\n" + part).group(1).decode().strip().strip('"')
        a, b = part.index(b"      validators:"), part.find(b"      validators_stake:")
        places.append((int(of(b"asn")), of(b"location"), int(of(b"stake")) / 1e9, keys(part[a:b if b > a else None])))
    return epoch, places, {keys(m.group(1))[0]: keys(m.group(2))[0] for m in PAIR.finditer(text, end)}


def foundation(repo):
    """({epoch: places}, {epoch: {identity: vote account}}, {epoch: time of the first record})"""
    first, when = {}, None
    for line in git(repo, "log", "--diff-filter=A", "--format=C %ct", "--name-only", "--reverse", "--", "data-mainnet-beta").decode().splitlines():
        found = re.search(r"data-mainnet-beta/epoch-(\d+)\.yml", line)
        when = int(line[2:]) if line.startswith("C ") else when
        if found:
            first.setdefault(int(found.group(1)), when)
    names = git(repo, "ls-tree", "-r", "--name-only", "HEAD", "data-mainnet-beta").decode()
    tasks = [(repo, int(e)) for e in re.findall(r"epoch-(\d+)\.yml", names)]
    places, pairs = {}, {}
    with Pool() as pool:
        for epoch, here, known in pool.imap_unordered(one_epoch, tasks, 4):
            places[epoch], pairs[epoch] = here, known
    return places, pairs, first


def scores(repo):
    """({epoch: {vote: Validator}}, {epoch: {identity: vote}})"""
    out, pairs = defaultdict(dict), defaultdict(dict)
    for name, span in SCORES.items():
        with tempfile.NamedTemporaryFile(suffix=".db") as f:
            f.write(git(repo, "show", f"HEAD:{name}"))
            f.flush()
            table = sqlite3.connect(f.name)
            for epoch, vote, identity, sol, credits in table.execute("SELECT epoch, vote_address, identity, active_stake, epoch_credits FROM scores WHERE epoch BETWEEN ? AND ?", span):
                out[epoch][vote], pairs[epoch][identity] = Validator(float(sol or 0), credits or 0), vote
            table.close()
    return dict(out), dict(pairs)


def pipeline(repo):
    """({epoch of the file: {vote: (average SOL, name of the network)}}, {epoch: {vote: (SOL, credits, network, country, city)}},
    {epoch: {identity: vote}}, {slot since genesis: time})"""
    runs, averages, exact, pairs = {}, {}, {}, defaultdict(dict)
    for path in git(repo, "ls-tree", "-r", "--name-only", "HEAD").decode().splitlines():
        found = re.fullmatch(r"(scoring|scoring-v2)/(\d+)\.(\d+)/validators\.(csv|json\.gz)", path)
        if found:
            runs.setdefault((found.group(1), int(found.group(2))), path)
    for (kind, epoch), path in sorted(runs.items()):
        if kind == "scoring":
            rows = csv.DictReader(io.StringIO(git(repo, "show", f"HEAD:{path}").decode()))
            averages[epoch] = {r["vote_account"]: (float(r["avg_stake"]) if r["avg_stake"] not in ("", "NA") else 0.0, r["dc_aso"]) for r in rows}
    for epoch in (606, LAST):                                               # every file has 15 epochs
        for v in json.loads(gzip.decompress(git(repo, "show", f"HEAD:{runs['scoring-v2', epoch]}")))["validators"]:
            for s in v["epoch_stats"]:
                if FIRST_EXACT <= s["epoch"] <= LAST:
                    exact.setdefault(s["epoch"], {})[v["vote_account"]] = int(s["activated_stake"] or 0) / 1e9, s["credits"], v["dc_asn"], v["dc_country_iso"], v["dc_city"]
                    pairs[s["epoch"]][v["identity"]] = v["vote_account"]
    times = {}
    for line in git(repo, "log", "--format=%ct %s", "--reverse").decode().splitlines():
        found = re.match(r"(\d+) scoring run (\d+)\.(\d+)", line)
        if found:
            when, epoch, slot = map(int, found.groups())
            times.setdefault(epoch * SLOTS + slot, when)
    return averages, exact, dict(pairs), times


def read(work):
    """All of it, kept in DIR/records.pkl"""
    path = work / "records.pkl"
    if not path.exists():
        path.write_bytes(pickle.dumps({"foundation": foundation(work / "stake-o-matic.wiki"), "scores": scores(work / "staking-status"), "pipeline": pipeline(work / "delegation-strategy-pipeline")}))
    return pickle.loads(path.read_bytes())


# ----- 2. when an epoch began -----

def begins(first, times, starts):
    """{epoch: time}. first: {epoch: first record of the Foundation}, times: {slot: time}, starts: what the chain knows"""
    points = {**times, **{e * SLOTS: t for e, t in starts.items() if e <= LAST + 20}}
    slots, out = sorted(points), {}
    for epoch in range(slots[0] // SLOTS + 1, LAST + 1):
        at = epoch * SLOTS
        b = next(i for i, x in enumerate(slots) if x >= at)
        (x, y), (p, q) = (slots[b - 1], slots[b]), (points[slots[b - 1]], points[slots[b]])
        out[epoch] = p + (at - x) * (q - p) / (y - x)
    early = {e: t - LATE for e, t in first.items() if e < min(out)}
    for e in sorted(early):                                                # a record that came late is between its neighbours
        a, b, c = early.get(e - 1), early[e], early.get(e + 1)
        if a and c and b - a > 1.6 * (c - b):
            early[e] = (a + c) / 2
    known = {**early, **out}
    for epoch in range(FIRST, LAST + 1):
        if epoch not in known:
            a, b = max(e for e in known if e < epoch), min(e for e in known if e > epoch)
            out[epoch] = known[a] + (epoch - a) * (known[b] - known[a]) / (b - a)
    return {**known, **out}


# ----- 3. who voted, with how much stake -----

def voters(counted, averages, exact):
    """{epoch: {vote: SOL}} from epoch 220 on"""
    out = {e: {v: x.sol for v, x in rows.items() if x.sol > 0 and x.credits > 0} for e, rows in counted.items()}
    out.update({e: {v: x[0] for v, x in rows.items() if x[0] > 0 and x[1]} for e, rows in exact.items()})
    files, listed = sorted(averages), defaultdict(list)
    for e in files:
        for vote in averages[e]:
            listed[vote].append(e)
    after, before = set(out[FIRST_EXACT]), set(out[FIRST_AVERAGE - 1])
    for vote, seen in listed.items():
        new, gone = (next(x[k] for x in reversed(LOOKS_BACK) if e >= x[0]) for e, k in ((seen[0], 1), (seen[-1], 2)))
        first = FIRST_AVERAGE if vote in before else max(FIRST_AVERAGE, seen[0] - new)
        last = FIRST_EXACT - 1 if vote in after else min(FIRST_EXACT - 1, seen[-1] - gone)
        if vote not in before and seen[0] - new < FIRST_AVERAGE:          # in the first files, but had stopped before they begin
            continue
        for e in range(first, last + 1):
            near = min((f for f in seen), key=lambda f: abs(f - e - MIDDLE))
            if averages[near][vote][0] > 0:
                out.setdefault(e, {})[vote] = averages[near][vote][0]
    return out


def shared_out(places, accounts, voted):
    """{epoch: {vote: SOL}} for the epochs before that: the stake of every place among its validators, in proportion to what
    each of them had when the scores begin. Good for sums by place, not for single validators."""
    out, later = {}, {}
    for epoch in range(FIRST_SCORES + 20, FIRST_SCORES - 1, -1):
        later.update(voted[epoch])
    for epoch, here in places.items():
        if epoch >= FIRST_SCORES:
            continue
        out[epoch] = defaultdict(float)
        for network, name, sol, identities in here:
            votes = [accounts.at(i, epoch) or i for i in identities] or [f"{network} {name}"]
            weights = [later.get(v, 0) for v in votes]
            weights = weights if sum(weights) else [1] * len(votes)
            for vote, w in zip(votes, weights):
                out[epoch][vote] += sol * w / sum(weights)
    return out


# ----- 4. what a name of a place means -----

class Labels:
    """The place of a validator in an epoch, from what the records call it."""

    def __init__(self, names):
        self.names, self.of, self.true, self.changed, self.seen = names, defaultdict(dict), {}, defaultdict(Counter), {}

    def said(self, label):
        """(provider, country or None, city or None) in our words"""
        network, name = label
        country, _, city = name.partition("-")
        country = {"EN": "GB", "": None, "Unknown": None, "None": None}.get(country, country)
        city = city.replace("'", "\u2019") if country == "RU" else city
        city = None if "/" in city or city in ("Unknown", "None", "") else self.names.metros.of(self.names.city(city), country)
        for key in (f"AS{network}_{city}", f"AS{network}"):
            provider = (self.names.dc.get(key) or {}).get("display_name")
            if provider:
                break
        return provider or chain_past.NAMES.get(network) or (f"AS{network}" if network else None), country, city or WHOLE.get(country)

    def add(self, epoch, vote, network, name):
        if vote and (epoch not in self.of[vote] or not self.of[vote][epoch][0]):
            self.of[vote][epoch] = network or 0, name

    def fill(self, voted, averages):
        """Epochs without a record of the place: everybody has the name of the nearest record. Who changed the network in between
        did it when the files of the pipeline (averages) have the new name of the network for the first time."""
        for vote, line in self.of.items():
            at = sorted(line)
            for a, b in zip(at, at[1:]):
                turn = a + (b - a + 1) // 2 if line[a][0] == line[b][0] else b
                if turn == b:
                    new = [e for e in range(a + 1, b + 1) if vote in averages.get(e, ())]
                    turn = next((e for e in new if averages[e][vote][1] == averages[new[-1]][vote][1]), b) if new and averages[new[-1]][vote][1] != averages[new[0]][vote][1] else a + (b - a + 1) // 2
                for e in range(a + 1, b):
                    line[e] = line[a] if e < turn else line[b]
        for epoch, here in voted.items():                                  # before the first and after the last record of somebody
            for vote in here:
                line = self.of.get(vote)
                if line and epoch not in line:
                    line[epoch] = line[min(line, key=lambda e: abs(e - epoch))]
        for vote, line in self.of.items():
            if LAST in line:
                line[LAST + 1] = line[LAST]                                # from there on the chain knows the addresses

    def learn(self, true):
        """true: {vote: {epoch: (address, network, (provider, country, city))}}"""
        self.true = true
        for line in self.of.values():
            at = sorted(line)
            for a, b in zip(at, at[1:]):
                if line[a] != line[b]:
                    self.changed[b][line[a], line[b]] += 1
        self.stretches = {vote: self.stretch(line) for vote, line in self.of.items()}
        self.seen = defaultdict(dict)                                      # label -> {vote: {place: epochs}}
        for vote, line in self.of.items():
            for epoch, label in line.items():
                place = self.known(vote, epoch)
                if place:
                    self.seen[label].setdefault(vote, Counter())[place] += 1
        self.stretches = {vote: self.steady(vote) for vote in self.of}

    def stretch(self, line):
        """[[first epoch, last epoch], ...] in which the network and the name were the same, or the name was changed for many at once
        or by the change from the records of the Foundation to those of the pipeline"""
        out, at = [], sorted(line)
        for e in at:
            if out:
                a, b = line[out[-1][1]], line[e]
                if a == b or a[0] == b[0] and (self.changed[e][a, b] >= TOGETHER or out[-1][1] <= LAST_PLACES < e):
                    out[-1][1] = e
                    continue
            out.append([e, e])
        return out

    def steady(self, vote):
        """The stretches without those that lead back to the place before: a server that is for a while in another town of the same
        network and then where it was has got another name in the table, it was not carried there and back."""
        out, changed = [[*s, self.usual(vote, s)] for s in self.stretches[vote]], True
        network = lambda s: self.of[vote][s[0]][0]
        while changed:
            changed = False
            for k in range(1, len(out) - 1):
                a, b, c = out[k - 1:k + 2]
                if a[2] == c[2] and network(a) == network(b) == network(c) and b[1] - b[0] < a[1] - a[0] + c[1] - c[0] + 2:
                    out[k - 1:k + 2], changed = [[a[0], c[1], a[2]]], True
                    break
        return [s[:2] for s in out]

    def around(self, vote, epoch):
        return next((s for s in self.stretches.get(vote, ()) if s[0] <= epoch <= s[1]), None)

    def known(self, vote, epoch, but=()):
        """The place from an address: of this epoch, or the nearest one in the same stretch. but: epochs that must not be used"""
        here, stretch = self.true.get(vote) or {}, self.around(vote, epoch)
        if not here or not stretch:
            return None
        network, (a, b) = self.of[vote].get(epoch, (None,))[0], stretch
        near = min((e for e in here if a <= e <= b and e not in but and here[e][1] == network), key=lambda e: abs(e - epoch), default=None)
        return here[near][2] if near is not None else None

    def usual(self, vote, stretch, but=None):
        """The place that the names of a stretch mean in most of its epochs"""
        line = self.of[vote]
        return Counter(self.meant(line[e], but) for e in range(stretch[0], stretch[1] + 1) if e in line).most_common(1)[0][0]

    @functools.lru_cache(None)
    def meant(self, label, but=None):
        """(provider, country, city) for somebody of whom nothing else is known. but: a validator that must not be asked"""
        said, count = self.said(label), Counter()
        for vote, places in self.seen.get(label, {}).items():
            if vote != but:
                count[places.most_common(1)[0][0]] += 1
        if said[2]:                                                        # the name itself has one voice
            count[next((p for p in count if p[1:] == said[1:]), said)] += 1
        total = sum(count.values())
        if total:
            (best, n), = count.most_common(1)
            if n >= SURE * total:
                return best
            lands = Counter()
            for place, k in count.items():
                lands[place[1]] += k
            (land, n), = lands.most_common(1)
            return said[0], land if n >= SURE * total else said[1], None
        return said

    def place(self, vote, epoch):
        label = self.of.get(vote, {}).get(epoch)
        return label and label[0] and (self.known(vote, epoch) or self.usual(vote, self.around(vote, epoch))) or None


# ----- 5. what is known from addresses -----

class Accounts:
    """identity -> vote account in an epoch"""

    def __init__(self, *tables):
        self.of = defaultdict(dict)
        for table in tables:
            for epoch, pairs in table.items():
                for identity, vote in pairs.items():
                    self.of[identity][epoch] = vote

    def at(self, identity, epoch):
        known = self.of.get(identity)
        return known and (known.get(epoch) or known[min(known, key=lambda e: abs(e - epoch))]) or None


def true_places(places, table, old, accounts, dates):
    """{vote: {epoch: (address, network, (provider, country, city))}} up to a few epochs after the last one of the records.
    table: {vote: {epoch: Entry}} of past_from_chain.py, old: {identity: file of history/mainnet-beta/}"""
    known = defaultdict(dict)
    for identity, doc in old.items():
        for x in doc["location_changes"]:
            if x.get("ip") and x["ip"] != "255.255.255.255":
                for epoch in range(x["from_epoch"], min(x["to_epoch"], LAST) + 1):
                    known[accounts.at(identity, epoch)][epoch] = socket.inet_aton(x["ip"])
    for vote, rows in table.items():
        for epoch, x in rows.items():
            if epoch <= LAST + 1 and x.stake and x.address:
                known[vote][epoch] = x.address
    known.pop(None, None)
    wanted = defaultdict(set)
    for line in known.values():
        for epoch, address in line.items():
            wanted[chain_past.month(dates[epoch])].add(address)
    places.tables.update(chain_past.locations(places.networks.folder.parent, wanted))
    out = {}
    for vote, line in known.items():
        for epoch, address in line.items():
            when = chain_past.month(dates[epoch])
            place = places.of(address, when)
            if place:
                out.setdefault(vote, {})[epoch] = address, places.networks.of(address, when), place
    return out


# ----- 6. the epochs as epochs.py knows them -----

class Past(epochs.Cluster):
    def __init__(self, voted, labels, dates):
        """voted: {epoch: {vote: SOL}}, dates: {epoch: time}"""
        self.cluster, self.genesis, self.epochs, self.dates, self.snaps, self.rows, self.homes, self.sure = "mainnet-beta", None, [], [], [], [], [], []
        for epoch in range(FIRST, LAST + 1):
            here = {vote: sol for vote, sol in voted.get(epoch, {}).items() if sol}
            if not here:
                continue
            homes = {vote: place for vote in here if (place := labels.place(vote, epoch)) and place[1]}
            sure = sum(sol for vote, sol in here.items() if labels.known(vote, epoch))
            total = sum(here.values())
            self.epochs.append(epoch); self.homes.append(homes); self.sure.append(round(100 * sure / total, 1))
            self.dates.append(datetime.fromtimestamp(dates[epoch], timezone.utc).isoformat())
            self.rows.append({v: epochs.Row(None, None, homes.get(v), 100 * sol / total, "Unknown", False, None, None) for v, sol in here.items()})
            self.snaps.append({"validators": {"active": len(here)}, "stake": {"total_active_lamports": round(total * 1e9)}})

    def trends(self, calc, spots=None):
        doc, early = super().trends(calc, spots), sum(e < FIRST_SCORES for e in self.epochs)
        for key, line in doc["lines"].items():                             # nobody has written down the single validators before epoch 220
            if "validator" in key or key.startswith("shared_fate_"):
                line[:early + key.startswith("shared_fate_")] = [None] * (early + key.startswith("shared_fate_"))
        doc["lines"] = {k: line for k, line in {**doc["lines"], "known_stake_pct": self.sure}.items() if any(x is not None for x in line)}
        del doc["by"]["client"]
        for group in doc["by"].values():
            for row in group.values():
                row["validators"][:early] = [None] * early
        return doc


# ----- 7. how often it is right -----

def check(labels, voted):
    """{"by_name": {"provider", "country", "city"}, "known_later": the same}, percent of the stake of those whose address is known.
    by_name: with nothing but the names of the place, learned from the other validators; known_later: with the first address that
    is known of the same validator CHECK epochs later. A city that is not named does not count as right"""
    out = {}
    for kind in ("by_name", "known_later"):
        right, total = Counter(), 0
        for vote, line in labels.true.items():
            for epoch, (_, _, place) in line.items():
                label, sol = labels.of.get(vote, {}).get(epoch), voted.get(epoch, {}).get(vote)
                if not label or not label[0] or not sol or epoch > LAST_PLACES or kind == "known_later" and (epoch % 5 or epoch > LAST_PLACES - CHECK):
                    continue
                found = kind == "known_later" and labels.known(vote, epoch, range(FIRST, epoch + CHECK)) or labels.usual(vote, labels.around(vote, epoch), vote)
                total += sol
                for what, a, b in (("provider", found[0], place[0]), ("country", found[1], place[1]), ("city", found[1:], place[1:])):
                    right[what] += sol * (a == b)
        out[kind] = {what: round(100 * right[what] / total, 1) for what in ("provider", "country", "city")}
    return out


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path); ap.add_argument("--histories", required=True, help="the accounts, from past_from_chain.py")
    ap.add_argument("--db", required=True); ap.add_argument("--old", type=Path); ap.add_argument("--watched", type=Path)
    ap.add_argument("--out", type=Path, default=HERE / "past"); ap.add_argument("--check", action="store_true", help="only say how often it is right")
    args = ap.parse_args()
    records, kept = read(args.work), pickle.loads(Path(args.histories).read_bytes())
    (stood, pairs, first), (counted, more_pairs), (averages, exact, last_pairs, times) = (records[k] for k in ("foundation", "scores", "pipeline"))
    starts, table = validator_series.epoch_starts(kept["cluster"]), {vote: chain_past.entries(raw) for vote, raw in kept["accounts"].items()}
    accounts, dates = Accounts(pairs, more_pairs, last_pairs), {**begins(first, times, starts), LAST + 1: starts[LAST + 1]}

    scripts = HERE.parent / "analyzer"
    names, early = epochs.Names(analyzer, scripts), chain_past.addresses(table, *chain_past.NO_ADDRESSES)
    proven = epochs.proven(names, analyzer, scripts, args.watched or "")
    own = epochs.Cluster(sqlite3.connect(f"file:{args.db}?mode=ro", uri=True), "mainnet-beta", names, proven, early)
    places = chain_past.Places(names, chain_past.Networks(args.work), {}, own, table, proven)
    old = {path.stem: json.loads(path.read_text()) for path in args.old.glob("*.json")} if args.old else {}

    labels, voted = Labels(names), voters(counted, averages, exact)
    for epoch, here in stood.items():
        for network, name, _, identities in here:
            for identity in identities:
                labels.add(epoch, accounts.at(identity, epoch), network, name)
    for epoch, rows in exact.items():
        for vote, (_, _, network, country, city) in rows.items():
            labels.add(epoch, vote, network, f"{country}-{city}")
    voted.update(shared_out(stood, accounts, voted))
    labels.fill(voted, averages)
    labels.learn(true_places(places, table, old, accounts, dates))
    right = check(labels, voted)
    logger.info(f"right for so much of the stake: {right}")
    if args.check:
        return
    past = Past(voted, labels, dates)
    doc = past.trends(analyzer, epochs.atlas())
    doc["meta"].update(source="records", chain_from_epoch=LAST + 1, right_pct=right)
    body = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode()
    (args.out / "since_2021.json.gz").write_bytes(gzip.compress(body, 9, mtime=0))
    logger.info(f"epochs {past.epochs[0]}..{past.epochs[-1]}, {len(body) // 1024} KB, packed {(args.out / 'since_2021.json.gz').stat().st_size // 1024} KB")


if __name__ == "__main__":
    main()
