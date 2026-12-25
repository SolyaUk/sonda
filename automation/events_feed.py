"""
events_feed.py - the messages of the public channel for those who do not read Telegram (v1.0, 2026-12-25)

What network_events.py tells the channel is also published as two files with the last KEEP messages, the newest first:
  events.xml    Atom, for feed readers, Slack (/feed subscribe) and the bots of Discord
  events.json   the same as a JSON Feed 1.1, https://www.jsonfeed.org

The first line of a message is the title, the link at its end is the address of the entry, the rest is the text.
Used by telegram.py. A mistake here must not cost the message itself, so nothing is raised.
"""

import json
import logging
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

logger = logging.getLogger("telegram")

KEEP = 100
SITE, DATA = "https://sonda.network", "https://data.sonda.network"
TITLE = "SONDA: Solana network events"
ABOUT = "Outages of hosting providers, halts, stake that does not vote, endpoints that do not answer, new rules of the protocol, and every epoch of mainnet. One entry when something begins and one when it is over."
LINK = re.compile(r"\n*\[[^\]]+\]\((https://[^)\s]+)\)\s*$")
MARKS = re.compile(r"^[^\w(]+")                                    # the sign in front of a title


def entry(text, ts, n=0):
    """One message, written in the Markdown of Telegram, as an item of the JSON Feed."""
    found = LINK.search(text)
    title, _, body = (text[:found.start()] if found else text).partition("\n")
    plain = lambda s: re.sub(r"\\([_*`\[])", r"\1", re.sub(r"(?<!\\)[*`]", "", s)).strip()
    url = found.group(1) if found else SITE + "/"
    cluster = re.search(r"[?&]cluster=([\w-]+)", url)
    return {"id": f"tag:sonda.network,2026:event-{int(ts)}-{n}", "url": url, "title": MARKS.sub("", plain(title)), "content_text": plain(body),
            "date_published": datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds"), "tags": [cluster.group(1)] if cluster else []}


def as_json(items):
    return json.dumps({"version": "https://jsonfeed.org/version/1.1", "title": TITLE, "description": ABOUT, "home_page_url": SITE + "/", "feed_url": DATA + "/events.json",
                       "language": "en", "items": items}, ensure_ascii=False, separators=(",", ":"))


def as_atom(items, now, title=TITLE, about=ABOUT, key="events.xml", page=SITE + "/"):
    """now: the time that an empty feed gets; key: its address on data.sonda.network, page: the page that it belongs to"""
    rows = ['<?xml version="1.0" encoding="utf-8"?>', '<feed xmlns="http://www.w3.org/2005/Atom" xml:lang="en">', f"<title>{escape(title)}</title>",
            f"<subtitle>{escape(about)}</subtitle>", f"<link href={quoteattr(page)}/>", f'<link rel="self" type="application/atom+xml" href="{DATA}/{key}"/>',
            f"<id>{DATA}/{key}</id>", f"<updated>{items[0]['date_published'] if items else now}</updated>", "<author><name>SONDA</name></author>"]
    for i in items:
        rows += ["<entry>", f"<id>{escape(i['id'])}</id>", f"<title>{escape(i['title'])}</title>", f"<updated>{i['date_published']}</updated>",
                 f"<link href={quoteattr(i['url'])}/>", *(f"<category term={quoteattr(t)}/>" for t in i["tags"]), f'<content type="text">{escape(i["content_text"])}</content>', "</entry>"]
    return "\n".join([*rows, "</feed>", ""])


class Feed:

    def __init__(self, folder, publish=None):
        """publish(path, key) -> did it go through"""
        self.folder, self.publish, self.lock = Path(folder), publish, threading.Lock()

    def items(self):
        try:
            return json.loads((self.folder / "events.json").read_text(encoding="utf-8"))["items"]
        except (OSError, ValueError, KeyError):
            return []

    def write(self, items, now):
        self.folder.mkdir(parents=True, exist_ok=True)
        for name, text in (("events.xml", as_atom(items, now)), ("events.json", as_json(items))):
            part = self.folder / f"{name}.{os.getpid()}.part"
            part.write_text(text, encoding="utf-8")
            os.replace(part, self.folder / name)
            if self.publish and not self.publish(self.folder / name, name):
                logger.warning(f"{name} was not published")

    def add(self, text, ts):
        """One more message."""
        try:
            with self.lock:
                old = self.items()
                same = sum(i["id"].startswith(f"tag:sonda.network,2026:event-{int(ts)}-") for i in old)
                self.write([entry(text, ts, same), *old][:KEEP], datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds"))
        except Exception as e:
            logger.warning(f"the feed was not written: {type(e).__name__}")

    def begin(self, ts):
        """An empty feed is better than none: whoever subscribes on the first day gets no error."""
        if not (self.folder / "events.json").exists():
            try:
                with self.lock:
                    self.write([], datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds"))
            except Exception as e:
                logger.warning(f"the feed was not begun: {type(e).__name__}")
