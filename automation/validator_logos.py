#!/usr/bin/env python3
"""
validator_logos.py - our own copies of the logos that validators publish (v1.1, 2026-12-25)

Operators put the address of a logo into their on-chain validator-info. Almost 500 different
addresses on 275 hosts: a page that loads them directly shows every one of these hosts who is
visiting, waits for the slowest, and lets any of them answer with whatever it likes. So the
server loads each logo once a week, turns it into a 96x96 PNG and puts it next to the data:

  assets/validators/<vote account>.png     on R2
  assets/validators/index.json             what came from where, and why a logo could not be loaded
  <data_dir>/validator_logos/index.json    the same with our marks; the analyzer reads it (record.logo)
  <data_dir>/validator_logos/large/        copies of up to 304x304 for the pictures that link_cards.py draws

The addresses are written by strangers, so nothing in them is trusted:
  * http and https on their usual ports only, five redirects at most;
  * every host, also after a redirect, must resolve to a public address, and exactly that
    address is connected to: nothing on this machine or in its network can be reached;
  * 20 seconds and 8 MB for one logo; the bytes must be a picture that Pillow can read, and only
    the pixels go on: no scripts, no metadata, no animation. SVG is left out, it is a program.

Run by run_sonda.py once a day; new and changed addresses are loaded then, the others once in
RECHECK_DAYS. By hand:
  python3 validator_logos.py --config config.yaml [--dry-run] [--force]
"""

import argparse
import hashlib
import http.client
import io
import ipaddress
import json
import logging
import os
import socket
import ssl
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urljoin, urlsplit

import yaml

try:
    from PIL import Image, ImageOps
except ImportError:
    sys.exit("Pillow is required: pip3 install --user pillow")

from logo_tile import on_tile

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("validator_logos")

SIZE = 96                    # shown at 48 and 56 points, twice that on a sharp screen
LARGE = 304                  # stays on this server
SECONDS, BYTES, REDIRECTS = 20, 8 * 1024 * 1024, 5
PIXELS = 50_000_000          # a small file can unpack into gigabytes
FORMATS = {"PNG", "JPEG", "MPO", "WEBP", "GIF", "ICO", "BMP", "AVIF"}
RECHECK_DAYS = 7
RETRY_DAYS = (1, 1, 2, 4)    # after a failure; then once in RECHECK_DAYS
KEEP_FAILURES = 3            # a logo that was good stays until its address has failed that often
WORKERS = 8
AGENT = "Mozilla/5.0 (compatible; SONDA-logos/1.0; +https://sonda.network)"
Image.MAX_IMAGE_PIXELS = PIXELS


class Refused(Exception):
    """This address will not be loaded, the text says why."""


def public_address(host, port):
    """The first public address of a host. One private address among them is enough to refuse: a name like that is a trap."""
    try:
        found = [a[4][0] for a in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)]
    except (socket.gaierror, UnicodeError):
        raise Refused("host not found")
    for a in found:
        ip = ipaddress.ip_address(a.split("%")[0])
        ip = getattr(ip, "ipv4_mapped", None) or ip
        if not ip.is_global or ip.is_multicast or ip.is_reserved:
            raise Refused("not a public address")
    return sorted(found, key=lambda a: ":" in a)[0]


def connect(scheme, host, port, seconds):
    """A connection to the address that was checked, with the certificate of the name."""
    sock = socket.create_connection((public_address(host, port), port), seconds)
    if scheme == "https":
        sock = ssl.create_default_context().wrap_socket(sock, server_hostname=host)
    c = http.client.HTTPConnection(host, port, timeout=seconds)
    c.default_port = {"http": 80, "https": 443}[scheme]        # no port in the Host header
    c.sock = sock
    return c


def hang_up(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def fetch(url):
    """Bytes behind an address."""
    until = time.monotonic() + SECONDS
    left = lambda: max(until - time.monotonic(), 0.1)
    for _ in range(REDIRECTS + 1):
        p = urlsplit(url.strip())
        if p.scheme not in ("http", "https") or not p.hostname:
            raise Refused("not a web address")
        try:
            port = p.port or {"http": 80, "https": 443}[p.scheme]
            host = p.hostname.encode("idna").decode()
        except (ValueError, UnicodeError):
            raise Refused("not a web address")
        if port not in (80, 443):
            raise Refused("unusual port")
        c = connect(p.scheme, host, port, left())
        # a server can send one byte at a time and never run into the timeout of a single read
        end = threading.Timer(left(), hang_up, (c.sock,))
        end.daemon = True
        end.start()
        try:
            path = quote(p.path or "/", safe="/%:@!$&'()*+,;=~") + (f"?{quote(p.query, safe='/%:@!$&()*+,;=~?')}" if p.query else "")
            c.request("GET", path, headers={"User-Agent": AGENT, "Accept": "image/png,image/jpeg,image/webp,image/*;q=0.8", "Accept-Encoding": "identity"})
            r = c.getresponse()
            if r.status in (301, 302, 303, 307, 308) and r.getheader("Location"):
                url = urljoin(url, r.getheader("Location"))
                continue
            if r.status != 200:
                raise Refused(f"HTTP {r.status}")
            data = bytearray()
            while True:
                if time.monotonic() > until:
                    raise Refused("too slow")
                part = r.read1(65536)
                if not part:
                    break
                data += part
                if len(data) > BYTES:
                    raise Refused("larger than 8 MB")
            if r.length:                                   # bytes that were promised and did not come
                raise Refused("too slow" if time.monotonic() > until - 1 else "cut off")
            return bytes(data)
        finally:
            end.cancel()
            c.close()
    raise Refused("too many redirects")


def face(data):
    """The middle square of a picture, the way the site shows it: (96x96 PNG, a large one)."""
    head = data[:512].lstrip().lower()
    if head.startswith((b"<svg", b"<?xml")) or b"<svg" in head:
        raise Refused("SVG")
    if head.startswith((b"<!doctype", b"<html", b"{")):
        raise Refused("a web page, not a picture")
    try:
        im = Image.open(io.BytesIO(data))
        if im.format not in FORMATS:
            raise Refused(f"{im.format} is not supported")
        if im.size[0] * im.size[1] > PIXELS:
            raise Refused("too many pixels")
        if im.format == "JPEG":
            im.draft("RGB", (SIZE * 4, SIZE * 4))          # decode a large photo at a fraction of its size
        im = ImageOps.exif_transpose(im)
        if im.mode.startswith("I"):                        # 16 bits of grey (older Pillow: I, newer: I;16) would be cut off, not scaled
            im = im.convert("I").point(lambda v: v * (1 / 256)).convert("L")
        im = im.convert("RGBA")
    except Refused:
        raise
    except Exception as e:                                 # Pillow raises almost anything on a broken file
        raise Refused(f"unreadable picture ({type(e).__name__})")
    side = min(im.size)
    if side < 8:
        raise Refused("smaller than 8 pixels")
    x, y = (im.size[0] - side) // 2, (im.size[1] - side) // 2
    square = im.crop((x, y, x + side, y + side))

    def png(size):
        im = square.resize((size, size), Image.LANCZOS)
        if im.getchannel("A").getextrema()[1] < 16:
            raise Refused("empty picture")
        if im.getchannel("A").getextrema()[0] == 255:
            im = im.convert("RGB")
        out = io.BytesIO()
        im.save(out, format="PNG", optimize=True)
        return on_tile(out.getvalue())
    return png(SIZE), png(min(LARGE, max(SIZE, side)))


def load(url):
    """((PNG, large PNG), None) or (None, why not)."""
    try:
        return face(fetch(url)), None
    except Refused as e:
        return None, str(e)
    except ssl.SSLError:
        return None, "bad certificate"
    except (socket.timeout, TimeoutError):
        return None, "too slow"
    except (OSError, http.client.HTTPException) as e:
        return None, f"no answer ({type(e).__name__})"
    except Exception as e:
        logger.warning(f"{url[:120]}: {type(e).__name__}: {e}")
        return None, "unreadable"


def due(row, now):
    """Is it time to load this address (again)?"""
    if not row:
        return True
    days = RETRY_DAYS[row["failed"] - 1] if 0 < row["failed"] <= len(RETRY_DAYS) else RECHECK_DAYS
    return now - row["checked"] > days * 86400 - 3600


def save(path, doc):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def wanted(current):
    """{vote account: address of the logo} from the published files of all clusters."""
    out = {}
    for path in sorted(Path(current).glob("*/validators.json")):
        with open(path, encoding="utf-8") as f:
            for r in json.load(f).get("records") or []:
                if r.get("vote_account") and (r.get("icon_url") or "").strip():
                    out[r["vote_account"]] = r["icon_url"].strip()
    return out


def run(want, home, upload, now, force=False):
    """Load what is due, write the pictures and both indexes. upload(name, bytes, content type) -> bool."""
    try:
        with open(home / "index.json", encoding="utf-8") as f:
            index = json.load(f)
    except (FileNotFoundError, ValueError):
        index = {}
    urls, votes = index.get("urls") or {}, index.get("votes") or {}
    # since version 1.1 there are large copies too: an address without one is loaded again
    small = lambda u: (urls.get(u) or {}).get("sha256")
    todo = [u for u in dict.fromkeys(want.values()) if force or due(urls.get(u), now) or small(u) and not (home / "large" / f"{small(u)}.png").exists()]
    good = 0
    with ThreadPoolExecutor(WORKERS) as pool:
        for url, (pictures, why) in zip(todo, pool.map(load, todo)):
            row = urls.setdefault(url, {"sha256": None, "failed": 0})
            row["checked"] = round(now)
            if pictures:
                row.update(sha256=hashlib.sha256(pictures[0]).hexdigest(), failed=0, why=None); good += 1
                for folder, png in zip(("png", "large"), pictures):
                    (home / folder).mkdir(parents=True, exist_ok=True)
                    (home / folder / f"{row['sha256']}.png").write_bytes(png)
            else:
                row.update(failed=row["failed"] + 1, why=why)
                if row["failed"] >= KEEP_FAILURES:
                    row["sha256"] = None
    sent = 0
    for vote, url in want.items():
        sha = (urls.get(url) or {}).get("sha256")
        path = home / "png" / f"{sha}.png"
        if sha and (votes.get(vote) or {}).get("sha256") != sha and path.exists():
            if upload(f"{vote}.png", path.read_bytes(), "image/png"):
                votes[vote] = {"url": url, "sha256": sha}; sent += 1
        elif sha and vote in votes:
            votes[vote]["url"] = url                       # another address, the same picture
        elif not sha:
            votes.pop(vote, None)
    index = {"updated": datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds"), "urls": {u: r for u, r in urls.items() if u in set(want.values())}, "votes": votes}
    save(home / "index.json", index)
    failed = {v: {"url": u, "why": index["urls"][u]["why"]} for v, u in want.items() if index["urls"].get(u, {}).get("why")}
    public = {"updated": index["updated"], "size": SIZE, "logos": {v: {"sha256": votes[v]["sha256"], "url": u} for v, u in want.items() if v in votes and votes[v]["url"] == u}, "failed": failed}
    upload("index.json", json.dumps(public, ensure_ascii=False, separators=(",", ":")).encode(), "application/json")
    logger.info(f"{len(want)} validators with a logo, {len(todo)} addresses loaded, {good} good; {sent} uploaded, {len(public['logos'])} published, {len(failed)} cannot be loaded")
    return public


def main():
    ap = argparse.ArgumentParser(description="Copies of the logos that validators publish")
    ap.add_argument("--config", required=True)
    ap.add_argument("--dry-run", action="store_true", help="load and count, upload nothing and remember nothing")
    ap.add_argument("--force", action="store_true", help="load every address again")
    args = ap.parse_args()
    with open(args.config) as f:
        config = yaml.safe_load(f)
    data = Path(config["paths"]["data_dir"])
    want = wanted(data / "current")
    if not want:
        sys.exit("no published validators.json found, nothing to do")
    if args.dry_run:
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            run(want, Path(tmp), lambda *_: True, time.time(), True)
        return

    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import r2_upload
    s3, bucket = r2_upload.make_s3_client(config), config["r2"]["bucket"]

    def upload(name, body, kind):
        try:
            s3.put_object(Bucket=bucket, Key=f"assets/validators/{name}", Body=body, ContentType=kind,
                          CacheControl="public, max-age=604800" if kind == "image/png" else "public, max-age=300")
            return True
        except Exception as e:
            logger.warning(f"{name} was not uploaded: {type(e).__name__}")
            return False

    run(want, data / "validator_logos", upload, time.time(), args.force)


if __name__ == "__main__":
    main()
