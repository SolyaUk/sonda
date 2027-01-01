#!/usr/bin/env python3
"""
source_watch.py - how much of the stake of mainnet the Foundation and the pools gave, epoch by epoch (v1.4, 2026-12-29)

Trillium keeps for every finished epoch since May 2024 how much of the stake of each validator came from the Solana
Foundation and from the stake pools (see analyzer/stake_sources.py for how this is read). One file per epoch is kept in
<data_dir>/stake_sources/<epoch>.json.gz with the labels as they came, so that better names can also be given to the past.
In the same files are the blocks of every validator and what they brought: fees, tips, compute units.

The analyzer writes the file of the epoch that has just ended, from the list that it reads anyway. This watch asks for
what is missing: every epoch since DENSE_FROM, every EVERY-th one before, one request every four minutes, the latest
first; then it has nothing more to ask. Whenever a file has come it writes and publishes, at most once an hour,

  epochs/mainnet-beta/stake_sources.json      stake of the Foundation, of all pools together and of all others, epoch by epoch
  epochs/mainnet-beta/after_foundation.json   what became of the validators to which the Foundation stopped delegating
  epochs/mainnet-beta/block_income.json       what a leader slot brings, by place and by software, see block_income.py
  epochs/mainnet-beta/earnings.json           does a validator pay for itself, see earnings.py
  epochs/mainnet-beta/income/<vote>.json      what every epoch has brought to a validator, source by source, and income.json for all
                                              of them together; the subsidy of Jito is asked for here as well, see income.py
  epochs/mainnet-beta/doublezero.json         what DoubleZero pays for the blocks that it gets, and whom it cannot pay, see doublezero_pay.py
  epochs/mainnet-beta/stake_flow.json         how much stake comes and goes in the whole network, see stake_flow.py
  epochs/mainnet-beta/closed_accounts.json    vote accounts that had stake once and that nobody lists any more, with the first and
                                              the last epoch in which they were seen: past_from_chain.py can ask for their history

A thread of run_sonda.py; `source_watch: false` at the top level of the config turns it off. By hand:
  python3 source_watch.py --config config.yaml [--epochs 613,617] [--no-upload]
"""

import argparse
import gzip
import json
import logging
import os
import sys
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests
import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "analyzer"))
import block_income                                                       # noqa: E402
import doublezero_pay                                                     # noqa: E402
import earnings                                                           # noqa: E402
import income                                                             # noqa: E402
import pool_fees                                                          # noqa: E402
import stake_flow                                                         # noqa: E402
import stake_sources                                                      # noqa: E402
from solana_analyzer import continent_from_code                           # noqa: E402

logger = logging.getLogger("source_watch")

URL = "https://api.trillium.so/validator_rewards"
AGENT = "SONDA (https://sonda.network)"
POLL_S = 240
PUBLISH_S = 3600
FIRST, EVERY = 613, 4            # 9 May 2024, the first epoch of our own history of the past as well (past_from_chain.py)
DENSE_FROM = 1080                # November 2026: the Foundation has new rules and takes stake back every week
TRIES = 3
CLUSTER = "mainnet-beta"


class SourceWatch(threading.Thread):

    def __init__(self, data_dir, stop, publish=None, poll_s=POLL_S, send=None):
        super().__init__(name="stake-sources", daemon=True)
        self.data, self.folder = Path(data_dir), Path(data_dir) / "stake_sources"
        self.stop, self.publish, self.poll_s = stop, publish, poll_s
        self.subsidy, self.send = income.Subsidy(data_dir), send            # send: series_upload.send() without the config
        self.doublezero, self.shares = doublezero_pay.Payments(data_dir), {}  # shares: {vote account: what DoubleZero pays it}
        self.bills, self.flow, self.prices = pool_fees.Bills(data_dir), stake_flow.Flow(data_dir), income.Prices(data_dir)
        self.refused, self.published, self.sent = {}, 0, None

    def have(self):
        return stake_sources.kept(self.folder)

    def missing(self, have):
        """The epochs to ask for, the latest first; None: we do not even know which epoch is the last one."""
        if not have:
            return None
        known = set(have)
        return [e for e in range(have[-1] - 1, FIRST - 1, -1)
                if (e >= DENSE_FROM or (e - FIRST) % EVERY == 0) and e not in known and self.refused.get(e, 0) < TRIES]

    def ask(self, epoch=None):
        """Get one epoch and keep it. True when there is a new file."""
        r = requests.get(URL + (f"/{epoch}" if epoch else ""), timeout=60, headers={"User-Agent": AGENT})
        if r.status_code == 404 and epoch:
            self.refused[epoch] = TRIES                      # it will not come later either
            return False
        r.raise_for_status()
        rows = r.json()
        rows = list(rows.values()) if isinstance(rows, dict) else rows
        found = {str(x.get("epoch")) for x in rows}
        if len(found) != 1 or not next(iter(found)).isdigit() or epoch and found != {str(epoch)}:
            raise ValueError("the answer is not one epoch")
        return stake_sources.save(self.folder, found.pop(), rows)

    def files(self, past, own):
        """The same file twice: of the years before our own snapshots, and of our own time (epochs.py)."""
        for path in (HERE / "past" / past, self.data / "epochs" / CLUSTER / own):
            try:
                yield json.loads(gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_text())
            except (OSError, ValueError) as e:
                logger.warning(f"{path.name}: {type(e).__name__}")

    def days(self):
        """{epoch: date}"""
        return {e: d for doc in self.files("trends.json.gz", "trends.json") for e, d in zip(doc["epochs"], doc["dates"])}

    def homes(self):
        """{vote: [(first epoch, last epoch, (provider, country code, city)), ...]}"""
        out = {}
        for doc in self.files("stays.json.gz", "moves.json"):
            places = [(p["provider"], p["country_code"], p.get("city")) for p in doc["places"]]
            for vote, stays in doc["stays"].items():                       # the last one has no end: it lasts as long as the file
                out.setdefault(vote, []).extend((a, b or doc["epochs"][-1], places[k]) for a, b, k in stays)
        return out

    def build(self, have):
        """Both documents, or None when the epochs have no dates yet."""
        days, homes, past, closed = self.days(), self.homes(), stake_sources.Past(), {}
        for e, rows in stake_sources.read(self.folder, [e for e in have if e in days]):
            past.add(e, days[e], rows, {vote: place[:2] for vote, stays in homes.items() for a, b, place in stays if a <= e <= b})
            for vote in rows:
                if vote not in homes:
                    closed.setdefault(vote, [e, e])[1] = e
        if len(past.epochs) <= stake_sources.SETTLED:
            return None
        meta = {"cluster": CLUSTER, "source": "Trillium", "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "from_epoch": past.epochs[0], "to_epoch": past.epochs[-1], "still_missing": len(self.missing(have) or [])}
        day = {e: date.fromisoformat(d[:10]).toordinal() for e, d in days.items()}
        out = {"stake_sources": {"meta": meta, **past.history()}, "after_foundation": {"meta": meta, **past.left_alone(day.get)},
               "closed_accounts": {"meta": meta, "votes": closed}}
        for name, make in (("block_income", lambda: self.income([e for e in have if e in days], days, homes)), ("earnings", lambda: self.earned(have, homes))):
            try:
                doc = make()
                out.update({name: doc} if doc else {})
            except FileNotFoundError as e:                                 # epochs.py or validator_series.py has not been there yet
                logger.info(f"{name}: waits for {Path(e.filename).name}")
            except Exception as e:                                         # the others do not depend on it
                logger.warning(f"{name}: {type(e).__name__}: {e}")
        return out

    def income(self, epochs, days, homes):
        """What the blocks have brought, see block_income.py. software.json is written by epochs.py."""
        ran = json.loads((self.data / "epochs" / CLUSTER / "software.json").read_text())
        within = lambda spans, epoch: next((x for a, b, x in spans or () if a <= epoch <= b), None)
        stays = {vote: [(a, b, ran["names"][k]) for a, b, k in spans if ran["names"][k] != "Unknown"] for vote, spans in ran["stays"].items()}
        named = lambda vote, epoch: within(stays.get(vote), epoch)
        return block_income.build(block_income.figures(self.folder, set(epochs)), lambda vote, epoch: within(homes.get(vote), epoch), named, days, continent_from_code)

    def earned(self, have, homes):
        """What came in and what the ticket has cost, see earnings.py. paid.json is written by validator_series.py."""
        paid, price = json.loads((self.data / "series" / "paid.json").read_text()), self.price()
        part, land = earnings.given(dict(stake_sources.read(self.folder, have[-1:]))[have[-1]]), lambda vote: continent_from_code(homes[vote][-1][2][1]) if homes.get(vote) else None
        return earnings.build(paid, list(block_income.figures(self.folder, set(have[-earnings.KEEP:]))), price, part, land, self.gifts())

    def price(self):
        """What a ticket costs now, in SOL."""
        try:
            return json.loads((self.data / "watch" / f"{CLUSTER}_tickets.json").read_text())["price"] / 1e9 or earnings.PRICE
        except (OSError, ValueError, KeyError, TypeError):
            return earnings.PRICE

    def gifts(self):
        """The subsidy of Jito by epoch and vote account. software.json is written by epochs.py."""
        try:
            ran = json.loads((self.data / "epochs" / CLUSTER / "software.json").read_text())
        except FileNotFoundError:
            return {}
        return income.by_vote(self.subsidy.read(self.days()), ran["identities"]) if ran.get("identities") else {}

    def claims(self, have):
        """income/waiting.json, who still has to claim something of the subsidy"""
        try:
            ran = json.loads((self.data / "epochs" / CLUSTER / "software.json").read_text())
        except FileNotFoundError:
            return
        if ran.get("identities"):
            gifts = income.by_vote(self.subsidy.amounts(range(have[-1] - income.CLAIM_EPOCHS, have[-1] + 1)), ran["identities"])
            part = self.subsidy.folder / "waiting.part"
            part.write_text(json.dumps({"at": time.time(), "epoch": have[-1] + 1, "votes": income.waiting(gifts, self.subsidy.claims(), have[-1] + 1, ran["identities"])}, separators=(",", ":")))
            part.replace(self.subsidy.folder / "waiting.json")

    def incomes(self, have):
        """A file for every validator and one for all, see income.py. earned.json is written by validator_series.py."""
        folder, days = self.subsidy.folder, self.days()
        prices = json.loads((folder / "prices.json").read_text()) if (folder / "prices.json").exists() else {}
        if str(have[-1]) not in prices:                                    # a ticket that costs something else one day does not change the past
            prices[str(have[-1])] = self.price()
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "prices.json").write_text(json.dumps(prices))
        earned = json.loads((self.data / "series" / "earned.json").read_text())
        docs, every = income.build(income.blocks(self.folder, [e for e in have if e in days]), earned, self.gifts(), days, prices={int(e): x for e, x in prices.items()}, bills=self.bills.read(),
                                   starts=self.starts(), past=income.past_blocks(), usd=self.prices.read())
        if not every:
            return True
        own = self.data / "epochs" / CLUSTER / "income.json"               # for datasets.py
        own.parent.mkdir(parents=True, exist_ok=True)
        own.write_text(json.dumps(every, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
        for vote in docs:
            docs[vote]["doublezero"] = doublezero_pay.of_one(self.shares.get(vote))
        sent, failed = self.send(docs, f"epochs/{CLUSTER}/income/", folder / "uploaded.json")
        _, more = self.send({"income": every}, f"epochs/{CLUSTER}/", folder / "uploaded_all.json")
        logger.info(f"income: {sent} of {len(docs)} files, epochs {every['meta']['from_epoch']}..{every['meta']['to_epoch']}" + (f", {len(failed + more)} not uploaded ({(failed + more)[0]})" if failed or more else ""))
        return not failed and not more

    def starts(self):
        """{epoch: unix time at which it began}, written by validator_series.py once an epoch; until then they are in what it keeps for itself"""
        folder = self.data / "series"
        for read in (lambda: json.loads((folder / "starts.json").read_text()), lambda: json.loads(gzip.decompress((folder / "kept.json.gz").read_bytes()))["starts"]):
            try:
                return {int(e): t for e, t in read().items()}
            except (OSError, ValueError, KeyError):
                continue
        return {}

    def identities(self):
        """{vote: [[first epoch, last epoch, identity], ...]}, written by epochs.py"""
        try:
            return json.loads((self.data / "epochs" / CLUSTER / "software.json").read_text()).get("identities") or {}
        except (OSError, ValueError):
            return {}

    def paid_by_doublezero(self, have):
        """What DoubleZero pays, see doublezero_pay.py: doublezero.json, or None while something is missing"""
        led = {e: {vote: row[1] for vote, row in rows.items() if row[1]} for e, rows in income.blocks(self.folder, [e for e in have if e >= doublezero_pay.FROM])}
        known = self.identities()
        every, self.shares = self.doublezero.count(self.days(), doublezero_pay.by_epoch(led, known), known)
        return {"meta": {"cluster": CLUSTER, "sources": ["DoubleZero Foundation", "Solana", "Trillium"], "updated": datetime.now(timezone.utc).isoformat(timespec="seconds")}, **every} if every else None

    def tell(self, have):
        docs = self.build(have)
        if not docs:
            return False
        try:
            paid = self.paid_by_doublezero(have)
            docs.update({"doublezero": paid} if paid else {})
        except Exception as e:                                             # the others do not depend on it
            logger.warning(f"DoubleZero: {type(e).__name__}: {e}")
        begun = {e: datetime.fromtimestamp(t, timezone.utc).date().isoformat() for e, t in self.starts().items()}
        docs["stake_flow"] = self.flow.read({**begun, **self.days()})      # we have no record of our own of epoch 963
        done = True
        for name, doc in docs.items():
            path = self.data / "epochs" / CLUSTER / f"{name}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(doc, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, path)
            done = (not self.publish or bool(self.publish(path, f"epochs/{CLUSTER}/{name}.json"))) and done
        if self.send:
            try:
                done = self.incomes(have) and done
            except FileNotFoundError as e:
                logger.info(f"income: waits for {Path(e.filename).name}")
            except Exception as e:
                logger.warning(f"income: {type(e).__name__}: {e}")
        return done

    def step(self):
        have = self.have()
        todo = self.missing(have)
        if todo is None or todo:
            epoch = todo[0] if todo else None
            try:
                if not self.ask(epoch) and epoch:
                    self.refused[epoch] = self.refused.get(epoch, 0) + 1
            except Exception:
                if epoch:
                    self.refused[epoch] = self.refused.get(epoch, 0) + 1
                raise
            finally:
                have = self.have()
                todo = self.missing(have)
        waits = False
        if have:
            try:
                if self.subsidy.step(have[-1]) or self.sent is None or not (self.subsidy.folder / "waiting.json").exists():
                    self.claims(have)
                waits = bool(self.subsidy.due(have[-1], time.time()))
            except Exception as e:                                         # Jito is not there: everything else goes on without it
                logger.warning(f"subsidy of Jito: {type(e).__name__}")
            try:
                if self.doublezero.step(have[-1]):
                    self.paid_by_doublezero(have)                          # now.json for the analyzer, at once
            except Exception as e:                                         # nor for DoubleZero
                logger.warning(f"DoubleZero: {type(e).__name__}")
            try:
                self.bills.step(have[-1])
            except Exception as e:
                logger.warning(f"bills of the pools: {type(e).__name__}")
            try:
                self.flow.step(have[-1])
            except Exception as e:
                logger.warning(f"flow of stake: {type(e).__name__}")
            try:
                self.prices.step(have[-1])
            except Exception as e:
                logger.warning(f"price of a SOL: {type(e).__name__}")
        others = [p.stat().st_mtime_ns for p in (self.flow.path, self.prices.path, self.data / "epochs" / CLUSTER / "software.json", self.data / "series" / "paid.json", *sorted(self.subsidy.folder.glob("bam_*.gz")),
                                              self.doublezero.folder / "pay.json", *sorted(self.doublezero.folder.glob("slots_*.gz")), self.bills.folder / "known.json") if p.exists()]
        files = [(e, (self.folder / f"{e}.json.gz").stat().st_mtime_ns) for e in have] + others
        if have and files != self.sent and (not todo and not waits or time.time() - self.published >= PUBLISH_S):
            if self.tell(have):
                self.sent = files
            self.published = time.time()
            logger.info(f"stake sources: {len(have)} epochs from {have[0]} to {have[-1]}, {len(todo or [])} to ask for")

    def run(self):
        logger.info(f"stake sources watch started, a request every {self.poll_s} s while epochs are missing")
        failures = 0
        while not self.stop.is_set():
            try:
                self.step()
                failures = 0
            except Exception as e:
                failures += 1
                if failures in (1, 5) or failures % 100 == 0:
                    logger.warning(f"stake sources: {failures} failures in a row: {type(e).__name__}")
            self.stop.wait(self.poll_s * min(1 + failures, 15))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("--epochs", help="ask for these now, with a pause of ten seconds")
    ap.add_argument("--no-upload", action="store_true")
    args = ap.parse_args()
    config = yaml.safe_load(Path(args.config).read_text())
    publish = None
    if not args.no_upload:
        import r2_upload
        s3, bucket = r2_upload.make_s3_client(config), config["r2"]["bucket"]
        publish = lambda path, key: r2_upload.upload_file(s3, bucket, Path(path), key)
    w = SourceWatch(config["paths"]["data_dir"], threading.Event(), publish)
    for e in [int(x) for x in (args.epochs or "").split(",") if x]:
        print(e, "ok" if w.ask(e) else "nothing")
        time.sleep(10)
    print("written" if w.tell(w.have()) else "nothing to write yet")


if __name__ == "__main__":
    main()
