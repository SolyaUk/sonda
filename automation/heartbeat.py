#!/usr/bin/env python3
"""
heartbeat.py - tells an outside service that SONDA is alive (v1.0, 2026-12-25)

When the server or its network dies, nothing on it can send a message any more, so somebody else has to
notice the silence. After every publication of mainnet SONDA calls an address at healthchecks.io; when the
calls stop, that service writes to Telegram, WhatsApp or by mail. The address stays on the server, in
<data_dir>/heartbeat.json. Without it nothing is called.

  ~/sonda-update --watch https://hc-ping.com/<uuid>     set the address and send the first signal
  ~/sonda-update --watch                                is it set, and how was the last signal
  ~/sonda-update --watch off                            stop
"""

import argparse
import json
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml

logger = logging.getLogger("sonda.heartbeat")

EVERY_S = 50               # not more often than this
TIMEOUT_S = 10
ADDRESS = re.compile(r"https://hc-ping\.com/([0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|[\w-]{20,}/[\w-]+)")
_last = {"asked": 0, "failures": 0}


def _path(data_dir):
    return Path(data_dir) / "heartbeat.json"


def load(data_dir):
    try:
        return json.loads(_path(data_dir).read_text())
    except (FileNotFoundError, ValueError):
        return {}


def save(data_dir, doc):
    part = _path(data_dir).with_suffix(".tmp")
    part.touch(mode=0o600)
    part.write_text(json.dumps(doc))
    os.replace(part, _path(data_dir))


def call(url):
    """None when the signal has arrived, otherwise why not, without the address."""
    try:
        r = requests.get(url, timeout=TIMEOUT_S)
        return None if r.status_code == 200 and "not found" not in r.text.lower() else f"HTTP {r.status_code}, {r.text.strip()[:40]}"
    except requests.RequestException as e:
        return type(e).__name__


def beat(data_dir, wait=False):
    """One signal, in a thread of its own: a slow answer must not hold up the worker. Never raises."""
    if not data_dir or time.time() - _last["asked"] < EVERY_S:
        return None
    try:
        url = load(data_dir).get("url")
    except Exception as e:
        logger.warning(f"heartbeat: the address is unreadable ({type(e).__name__})")
        url = None
    _last["asked"] = time.time()
    if not url:
        return None

    def send():
        why = call(url)
        _last["failures"] = _last["failures"] + 1 if why else 0
        if _last["failures"] in (1, 60):
            logger.warning(f"heartbeat: no answer from the watching service ({why}), {_last['failures']} times in a row")
        try:
            doc = load(data_dir)
            if doc.get("url") == url:
                save(data_dir, {**doc, "last": datetime.now(timezone.utc).isoformat(timespec="seconds"), "error": why})
        except OSError:
            pass

    t = threading.Thread(target=send, name="heartbeat", daemon=True)
    t.start()
    if wait:
        t.join(TIMEOUT_S + 5)
    return t


def main():
    ap = argparse.ArgumentParser(description="The signal that SONDA is alive")
    ap.add_argument("--config", required=True)
    ap.add_argument("address", nargs="?", help="https://hc-ping.com/..., or: off")
    args = ap.parse_args()
    with open(args.config) as f:
        data_dir = yaml.safe_load(f)["paths"]["data_dir"]
    doc, address = load(data_dir), (args.address or "").strip().strip("<>\"'")
    if not address:
        if not doc.get("url"):
            print("No watch. Set it with: ~/sonda-update --watch https://hc-ping.com/...")
        else:
            print(f"The watch is on, address ...{doc['url'][-4:]}. Last signal {doc.get('last') or 'not sent yet'}, "
                  + (f"it failed: {doc['error']}" if doc.get("error") else "it has arrived"))
        return 0
    if address.lower() == "off":
        save(data_dir, {})
        print("DONE: the watch is off")
        return 0
    if not ADDRESS.fullmatch(address):
        print("STOP: this is not a ping address. In healthchecks.io open the check and copy the line that begins with https://hc-ping.com/")
        return 1
    why = call(address)
    if why:
        print(f"STOP: the signal has not arrived ({why}). Nothing was changed.")
        return 1
    save(data_dir, {"url": address, "last": datetime.now(timezone.utc).isoformat(timespec="seconds"), "error": None})
    print("DONE: the signal has arrived, the watch is on")
    return 0


if __name__ == "__main__":
    sys.exit(main())
