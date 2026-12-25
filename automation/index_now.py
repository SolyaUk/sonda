#!/usr/bin/env python3
"""
index_now.py - tells search engines which pages of sonda.network have changed (v1.0, 2026-12-25)

IndexNow (indexnow.org): one request reaches Bing, Yandex, Naver, Seznam and others, and they look at the
pages within hours, not weeks. The key is not a secret: the same word lies on the site at
https://sonda.network/<key>.txt, which shows that the request comes from the owner of the site.

One request per epoch of mainnet. The addresses are those in the sitemaps of the site, so a new page there
needs nothing here. The page of a validator is named only when it says something new: another name, place
or commission, a check passed or failed, voting or not, another stake in two digits. The page of a provider
when a validator came or left. All other pages have new figures every epoch.

Run by run_sonda.py once an hour, does nothing when this epoch has been told already. By hand:
  python3 index_now.py --config config.yaml [--dry-run] [--force]
"""

import argparse
import html
import json
import logging
import re
import sys
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import yaml

from provider_series import slug

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("index_now")

SITE, API = "https://sonda.network", "https://api.indexnow.org/indexnow"
KEY = "5b7fee3129a8cec1f860ee139d18ace5"
AGENT = {"User-Agent": "SONDA-backend/1.0 (+https://sonda.network)"}
MOST = 10000                                  # addresses in one request
SAID = ("name", "logo_v", "provider", "city", "country_code", "commission_pct", "mev_commission_pct", "delinquent", "checks_passed", "checks_failed")


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=AGENT), timeout=30) as r:
        return r.read().decode()


def pages():
    """Every page of the site, from the sitemaps that robots.txt names."""
    maps, out = re.findall(r"(?im)^sitemap:\s*(\S+)", get(f"{SITE}/robots.txt")), []
    for url in maps:                          # a map of maps adds to the list while we go through it
        text = get(url)
        found = [html.unescape(x.strip()) for x in re.findall(r"<loc>(.*?)</loc>", text, re.S)]
        (maps if "<sitemapindex" in text else out).extend(x for x in found if x.startswith(f"{SITE}/") and x not in maps)
    return list(dict.fromkeys(out))


def news(cards):
    """{"id=<vote>" or "provider=<slug>": what its page says that does not change all the time}"""
    out, hosts = {}, defaultdict(list)
    for r in (dict(zip(cards["fields"], row)) for row in cards["rows"]):
        out[f"id={r['vote']}"] = json.dumps([*(r.get(k) for k in SAID), f"{r.get('stake_sol') or 0:.1e}"], ensure_ascii=False)
        hosts[slug(r.get("provider") or "")].append(r["vote"])
    return {**out, **{f"provider={name}": json.dumps(sorted(votes)) for name, votes in hosts.items()}}


def tell(urls):
    """The answer to the request: 200 or 202 = taken."""
    body = json.dumps({"host": urlsplit(SITE).netloc, "key": KEY, "keyLocation": f"{SITE}/{KEY}.txt", "urlList": urls}).encode()
    try:
        with urllib.request.urlopen(urllib.request.Request(API, body, {**AGENT, "Content-Type": "application/json; charset=utf-8"}), timeout=60) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def run(data, dry=False, force=False):
    cards, memory = json.loads((data / "current" / "mainnet-beta" / "cards.json").read_text(encoding="utf-8")), data / "index_now.json"
    epoch, now = cards["meta"]["epoch"], news(cards)
    try:
        state = json.loads(memory.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    if state.get("epoch") == epoch and not (dry or force):
        logger.info(f"epoch {epoch} has been told already")
        return True
    try:
        known = get(f"{SITE}/{KEY}.txt").strip() == KEY
    except urllib.error.HTTPError:
        known = False
    if not known and not dry:
        logger.info("the site does not have the key yet, nothing was sent")
        return True
    before, urls = state.get("said") or {}, []
    for url in pages():
        q = parse_qs(urlsplit(url).query)
        key = next((f"{k}={q[k][0]}" for k in ("id", "provider") if k in q), None)
        if key is None or now.get(key) != before.get(key):
            urls.append(url)
    if dry:
        logger.info(f"epoch {epoch}: {len(urls)} pages would be named, for example {urls[:3]}")
        return True
    answer = tell(urls[:MOST]) if urls else 200
    good = answer in (200, 202)
    # refused: not again before the next epoch, and then with everything that was not taken now
    memory.write_text(json.dumps({"epoch": epoch, "said": now if good else before}, ensure_ascii=False), encoding="utf-8")
    logger.info(f"epoch {epoch}: {len(urls)} pages named, answer {answer}")
    return good


def main():
    ap = argparse.ArgumentParser(description="Tell search engines which pages have changed")
    ap.add_argument("--config", required=True)
    ap.add_argument("--dry-run", action="store_true", help="only count the pages")
    ap.add_argument("--force", action="store_true", help="also when this epoch has been told already")
    args = ap.parse_args()
    with open(args.config, encoding="utf-8") as f:
        data = Path(yaml.safe_load(f)["paths"]["data_dir"])
    try:
        sys.exit(0 if run(data, args.dry_run, args.force) else 1)
    except (OSError, ValueError) as e:        # no connection or no cards.json: again in an hour
        logger.warning(f"nothing was sent: {type(e).__name__}")
        sys.exit(1)


if __name__ == "__main__":
    main()
