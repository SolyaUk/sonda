#!/usr/bin/env python3
"""
program_watch.py - what the Solana Foundation has written down about every validator of its delegation program (v1.1, 2026-12-28)

The Foundation judges everybody in its program after every epoch, and there is a page for each of them,
https://solana.org/sfdp-validators/<identity>. A part of what stands there nobody can see from outside: for how many hours
a node has reported no metrics, in how many of the last ten epochs its node on testnet has passed, why it got no stake.
The pages take their figures from an interface that is open to everybody, and so do we:

  community/v1/sfdp_participants              who is in the program
  validators/epoch-stats?cluster=..&epoch=..  the limits of an epoch; 404 until the Foundation has judged it, about a day after its end
  validators/details?pk=..&epoch=..           one validator in one epoch, a node on testnet by its identity there

One question every ASK_S seconds, so an epoch takes 25 minutes: the last one of mainnet first, then that of testnet, then those
before them, as many as the rules look back: ten of each. What has been answered once is not asked again.

  <data_dir>/program/<cluster>/<epoch>.jsonl    the answers as they come: the first line is about the epoch, then [identity, figures or null]
  <data_dir>/program/<cluster>/<epoch>.json.gz  the same when it is complete
  <data_dir>/program/official.json              for the analyzer: {cluster: together() of delegation_program.py}, and for testnet
                                                "ran": which release every node had at the beginning of the epochs that have not been
                                                judged yet, {epoch: {identity: [client, release]}}, from the snapshots of epochs.py

Started by run_sonda.py. By hand: program_watch.py --config config.yaml, reads the last epoch of both clusters and says how it came out.
"""

import argparse
import gzip
import json
import logging
import os
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "analyzer"))
import delegation_program as rules                                        # noqa: E402

logger = logging.getLogger("program_watch")

API = "https://api.solana.org/api/"
AGENT = {"User-Agent": "SONDA (https://sonda.network)"}
IDENTITY = {"mainnet-beta": "mainnetBetaPubkey", "testnet": "testnetPubkey"}
ASK_S = 4
LOOK_S = 1200               # so often we look whether the next epoch has been judged
BEHIND = 4                  # by so many epochs the Foundation may be late
TRIES = 3                   # for one validator, then it stays empty
EMPTY = 20                  # when nobody of the first ones has a page, the epoch is not ready


class ProgramWatch(threading.Thread):

    def __init__(self, data_dir, stop, ask_s=ASK_S, look_s=LOOK_S):
        super().__init__(name="delegation-program", daemon=True)
        self.data, self.folder = Path(data_dir), Path(data_dir) / "program"
        self.stop, self.ask_s, self.look_s = stop, ask_s, look_s
        self.work, self.looked, self.failed, self.told = None, {}, Counter(), 0

    def get(self, path, **params):
        """The answer, None when the Foundation has none."""
        r = requests.get(API + path, params=params, timeout=30, headers=AGENT)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def running(self, cluster):
        return json.loads((self.data / "current" / cluster / "network_summary.json").read_text())["epoch"]

    def have(self, cluster):
        """The epochs that are complete"""
        return sorted(int(p.name.split(".")[0]) for p in (self.folder / cluster).glob("*.json.gz"))

    def wanted(self):
        """What to read next, [(cluster, epoch), ...], without what we have looked for a short time ago"""
        out, now = [], time.time()
        for cluster in rules.CLUSTERS:
            last = self.running(cluster) - 1
            out += [(cluster, e) for e in range(last, max([last - BEHIND, *self.have(cluster)]), -1)]
        for cluster, back in zip(rules.CLUSTERS, (rules.IDLE_EPOCHS, rules.TESTNET_OF)):
            have = self.have(cluster)
            out += [(cluster, e) for e in range(have[-1] - 1, have[-1] - back, -1) if e not in have] if have else []
        return [x for x in out if now - self.looked.get(x, 0) >= self.look_s]

    def path(self, cluster, epoch):
        return self.folder / cluster / f"{epoch}.jsonl"

    def begin(self, cluster, epoch):
        """Go on with an epoch or begin with it. False when the Foundation has not judged it yet."""
        path = self.path(cluster, epoch)
        if path.exists():
            lines = [x for x in map(parsed, path.read_text().splitlines()) if x]             # the last one can be half a line
        else:
            answer = self.get("validators/epoch-stats", cluster=cluster, epoch=epoch) or {}
            about = answer.get("stats")
            if not about or answer.get("have_stakebot_data") is False:
                self.looked[cluster, epoch] = time.time()
                return False
            people = [p[IDENTITY[cluster]] for p in self.get("community/v1/sfdp_participants") if p["state"] == "Approved" and p.get(IDENTITY[cluster])]
            lines = [{"cluster": cluster, "epoch": epoch, "read": datetime.now(timezone.utc).isoformat(timespec="seconds"), "stats": about, "people": people}]
        path.parent.mkdir(parents=True, exist_ok=True)
        write(path, "".join(line(x) for x in lines).encode())
        self.work = {**lines[0], "validators": dict(lines[1:])}
        return True

    def step(self):
        """One question. Returns the pause before the next one."""
        if not self.work:
            want = self.wanted()
            if not want:
                return 60
            self.begin(*want[0])
            return self.ask_s
        w = self.work
        key = next((k for k in w["people"] if k not in w["validators"]), None)
        nobody = not any(w["validators"].values())
        if key is None or len(w["validators"]) == EMPTY and nobody:
            self.finish(w, complete=not nobody)
            return self.ask_s
        try:
            answer = (self.get("validators/details", pk=key, epoch=w["epoch"]) or {}).get("stats")
        except Exception:
            self.failed[key, w["epoch"]] += 1
            if self.failed[key, w["epoch"]] < TRIES:
                raise
            answer = None
        w["validators"][key] = answer
        with open(self.path(w["cluster"], w["epoch"]), "a") as f:
            f.write(line([key, answer]))
        return self.ask_s

    def finish(self, w, complete):
        path = self.path(w["cluster"], w["epoch"])
        if complete:
            write(path.with_name(f"{w['epoch']}.json.gz"), gzip.compress(json.dumps(w, separators=(",", ":")).encode(), 6))
        else:
            self.looked[w["cluster"], w["epoch"]] = time.time()
        path.unlink()                                                # its answers are in the other file, or it had none
        self.work = None
        if complete:
            logger.info(f"delegation program: {w['cluster']}, epoch {w['epoch']}, {sum(map(bool, w['validators'].values()))} of {len(w['people'])} validators have a page")
            self.tell()

    def tell(self):
        """official.json"""
        out = {"updated": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        for cluster in rules.CLUSTERS:
            epochs = {}
            for e in self.have(cluster)[-rules.IDLE_EPOCHS:]:
                doc = json.loads(gzip.decompress((self.folder / cluster / f"{e}.json.gz").read_bytes()))
                epochs[e] = doc["stats"], doc["validators"]
            if epochs:
                out[cluster] = rules.together(epochs)
        if "testnet" in out:
            out["testnet"]["ran"] = self.ran(out["testnet"]["epoch"], set(out["testnet"]["validators"]))
        if len(out) > 1:
            write(self.folder / "official.json", json.dumps(out, separators=(",", ":")).encode())
        self.told = time.time()

    def ran(self, judged, nodes):
        """What the nodes ran when the epochs after the last judged one began, the running one too: the last snapshot of an epoch shows how the next one begins"""
        out = {}
        for epoch in range(judged + 1, self.running("testnet") + 1):
            found = sorted((self.data / "epochs" / "testnet").glob(f"*/epoch-{epoch - 1}.json.gz"), key=lambda p: p.stat().st_mtime)
            if found:
                with gzip.open(found[-1], "rt") as f:
                    out[epoch] = {r["identity_pubkey"]: [r.get("client_type"), r.get("version")] for r in json.load(f)["records"] if r["identity_pubkey"] in nodes}
        return out

    def run(self):
        logger.info(f"delegation program watch started, a question every {self.ask_s} s")
        failures = 0
        try:
            self.tell()                                              # an update may have changed what goes into it
        except Exception as e:
            logger.warning(f"official.json was not written: {type(e).__name__}: {e}")
        while not self.stop.is_set():
            try:
                if time.time() - self.told > self.look_s:            # another epoch may have begun
                    self.tell()
                pause, failures = self.step(), 0
            except Exception as e:
                failures += 1
                if failures in (1, 5) or failures % 100 == 0:
                    logger.warning(f"delegation program: {failures} failures in a row: {type(e).__name__}")
                pause = min(900, self.ask_s * 2 ** min(failures, 8))
            self.stop.wait(pause)


def line(x):
    return json.dumps(x, separators=(",", ":")) + "\n"


def parsed(text):
    try:
        return json.loads(text)
    except ValueError:
        return None


def write(path, data):
    part = path.with_name(path.name + ".part")
    part.write_bytes(data)
    os.replace(part, path)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    args = ap.parse_args()
    watch = ProgramWatch(yaml.safe_load(Path(args.config).read_text())["paths"]["data_dir"], threading.Event())
    while watch.work or not all(watch.have(c) for c in rules.CLUSTERS) or any(e > watch.have(c)[-1] for c, e in watch.wanted()):
        time.sleep(watch.step())
    for cluster, doc in json.loads((watch.folder / "official.json").read_text()).items():
        if cluster != "updated":
            print(cluster, doc["epoch"], doc["limits"], Counter(x["state"] for x in doc["validators"].values()), Counter(i for x in doc["validators"].values() for i in x["issues"]),
                  f"metrics too few: {sum(map(rules.silent, doc['validators'].values()))}")


if __name__ == "__main__":
    main()
