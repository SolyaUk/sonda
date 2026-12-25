#!/usr/bin/env python3
"""
link_cards.py - the picture that a link to a validator or a provider shows in a messenger (v1.0, 2026-12-25)

People send each other links to the page of a node. Telegram, X and Discord show a picture with such a
link, and it should be about that node: its name and logo, where it stands on the map of the world and
four figures. So every validator and every provider gets a picture of its own, 1200x630:

  og/<cluster>/<vote account>.jpg            on R2
  og/<cluster>/providers/<slug>.jpg
  <data_dir>/link_cards/<cluster>.json       what every picture was drawn from

Everything comes from files that the cycle has written already: cards.json (figures), validators.json
(coordinates), network_summary.json (the average of the network, logos of providers) and our own copies
of the logos (validator_logos.py, dc_logos.py). Nothing is loaded from the internet. A picture is drawn
again only when what stands on it has changed; figures that move all the time (stake, time online) are
rounded first, and how many validators there are does not count as a change, so an ordinary epoch redraws
about a third of them. The site asks whether a picture exists and shows the common one if not.

Fonts, flags and the map lie in link_cards_files/: Space Grotesk and Inter under the Open Font License,
circle-flags under MIT, the dots of the land are those of the site (Natural Earth, public domain).

Run by run_sonda.py once an hour, so that "Not voting now" does not stay for long. By hand:
  python3 link_cards.py --config config.yaml [--cluster mainnet-beta] [--dry-run] [--force]
  python3 link_cards.py --config config.yaml --only <vote or slug> --out /tmp/cards      look at one
"""

import argparse
import hashlib
import io
import json
import logging
import math
import os
import re
import sys
import time
import unicodedata
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

try:
    from PIL import Image, ImageDraw, ImageFont
    ImageDraw.ImageDraw.rounded_rectangle, ImageFont.FreeTypeFont.getlength
except (ImportError, AttributeError):
    sys.exit("Pillow 8.2 or newer is required: pip3 install --user --upgrade pillow")

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("link_cards")

FILES = Path(__file__).resolve().parent / "link_cards_files"
FORMAT = 1                                    # raise it when the drawing changes: every picture is drawn anew
W, H, K = 1200, 630, 2                        # drawn twice as large and brought down, so that edges are smooth
CLUSTERS = {"mainnet-beta": ("Solana mainnet", "#3b82f6"), "testnet": ("Solana testnet", "#e879f9"),
            "devnet": ("Solana devnet", "#fbbf24"), "alpenglow-community": ("Solana community cluster", "#fb7185")}
BACK, TEXT, SOFT, MUTED, LINE = "#09090f", "#f0ede8", "#c4c1d4", "#8c89a3", "#26262f"
GOOD, WARN, BAD = "#22c55e", "#f97316", "#ef4444"
# names that the site does not show, the list of src/lib/names.js in sonda-network; the key stands instead
NOT_SHOWN = {"B1WYgvQDukMuV9kpNnXg3BwA34Fjti7V6Bo7eiWSiNhQ"}
AT_ONCE = 100                                 # pictures that wait for their upload, about 100 KB each


# ---------- words ----------

def slug(name):
    """The same as slugOf() of the site."""
    return re.sub(r"^-+|-+$", "", re.sub(r"[^a-z0-9]+", "-", unicodedata.normalize("NFKD", str(name or "")).lower()))


def sol(v):
    text = f"{v / 1e6:.1f}M" if v >= 1e6 else f"{v / 1e3:.0f}K" if v >= 1e4 else f"{v / 1e3:.1f}K" if v >= 1e3 else f"{v:.0f}"
    return text.replace(".0", "")


def pct(v, digits=2):
    """1.5%, 99.98%, 100%: never 100% for a little less, never 0% for a little more."""
    if 0 < v < 0.05 and digits == 1:
        return "<0.1%"
    text = f"{v:.{digits}f}"
    if v < 100 and float(text) == 100:
        text = f"{100 - 10 ** -digits:.{digits}f}"
    return f"{text.rstrip('0').rstrip('.') if '.' in text else text}%"


def floor(v):
    """Time online is cut, not rounded: 99.898% must not read as the 99.9% that the check asks for."""
    return math.floor(v * 100) / 100


def short(key):
    return f"{key[:4]}...{key[-4:]}"


def town(card):
    name = card.get("metro") or re.sub(r" \([^()]*\)$", "", card.get("city") or "")
    return "Frankfurt" if name == "Frankfurt am Main" else name


# ---------- drawing ----------

@lru_cache(maxsize=256)
def font(name, size):
    return ImageFont.truetype(str(FILES / f"{name}.ttf"), round(size * K))


@lru_cache(maxsize=8)
def letters(name):
    """Characters that a font has. Read from the font itself: a missing one would be drawn as a box."""
    from struct import unpack_from
    data = (FILES / f"{name}.ttf").read_bytes()
    tables = {data[12 + 16 * i:16 + 16 * i]: unpack_from(">LL", data, 20 + 16 * i) for i in range(unpack_from(">H", data, 4)[0])}
    at, _ = tables[b"cmap"]
    out = set()
    for i in range(unpack_from(">H", data, at + 2)[0]):
        sub = at + unpack_from(">L", data, at + 8 + 8 * i)[0]
        if unpack_from(">H", data, sub)[0] == 4:
            n = unpack_from(">H", data, sub + 6)[0]
            ends, starts = sub + 14, sub + 16 + n
            for k in range(0, n, 2):
                a, b = unpack_from(">H", data, starts + k)[0], unpack_from(">H", data, ends + k)[0]
                out.update(range(a, min(b, 0xFFFE) + 1))
    return frozenset(out)


def runs(text, fonts):
    """The text in pieces that one font can draw: [(piece, font name)]. What no font has is left out."""
    out = []
    for ch in unicodedata.normalize("NFC", text):
        name = next((f for f in fonts if ord(ch) in letters(f)), None)
        if name is None or unicodedata.category(ch) in ("Cc", "Cf", "Mn", "Me"):
            continue
        if out and out[-1][1] == name:
            out[-1][0] += ch
        else:
            out.append([ch, name])
    return [(piece, name) for piece, name in out]


def plain(name, instead):
    """A name without what cannot be drawn (emoji), or the key when nothing is left of it."""
    text = "".join(piece for piece, _ in runs(name or "", NAME))
    text = re.sub(r"\s+", " ", text).strip(" |-+:,")
    return text if re.search(r"\w", text) else instead


NAME, WORDS, STRONG = ("SpaceGrotesk-Bold", "Inter-Bold"), ("Inter-Medium",), ("Inter-Bold",)


class Card:
    def __init__(self, accent):
        self.im = Image.new("RGB", (W * K, H * K), BACK)
        self.d = ImageDraw.Draw(self.im, "RGBA")
        self.accent = accent

    def width(self, text, fonts, size):
        return sum(font(name, size).getlength(piece) for piece, name in runs(text, fonts)) / K

    def text(self, x, y, text, fonts, size, fill, right=False):
        """y is the baseline. Returns where the text ends."""
        if right:
            x -= self.width(text, fonts, size)
        for piece, name in runs(text, fonts):
            f = font(name, size)
            self.d.text((x * K, y * K), piece, font=f, fill=fill, anchor="ls")
            x += f.getlength(piece) / K
        return x

    def cut(self, text, fonts, size, room):
        if self.width(text, fonts, size) <= room:
            return text
        while text and self.width(text.rstrip() + "...", fonts, size) > room:
            text = text[:-1]
        return text.rstrip(" |-,") + "..."

    def box(self, x, y, w, h, r, fill=None, outline=None):
        self.d.rounded_rectangle((x * K, y * K, (x + w) * K, (y + h) * K), radius=r * K, fill=fill, outline=outline, width=K)

    def spot(self, x, y, r, fill):
        self.d.ellipse(((x - r) * K, (y - r) * K, (x + r) * K, (y + r) * K), fill=fill)

    def paste(self, picture, x, y, size, circle=True):
        n = round(size * K)
        picture = picture.convert("RGBA").resize((n, n), Image.LANCZOS)
        if circle:
            mask = Image.new("L", (n * 2, n * 2))
            ImageDraw.Draw(mask).ellipse((0, 0, n * 2 - 1, n * 2 - 1), fill=255)
            round_ = Image.new("RGBA", (n, n))
            round_.paste(picture, (0, 0), mask.resize((n, n), Image.LANCZOS))
            picture = round_
        self.im.paste(picture, (round(x * K), round(y * K)), picture)

    def jpeg(self):
        out = io.BytesIO()
        self.im.reduce(K).save(out, format="JPEG", quality=88, optimize=True, progressive=True)
        return out.getvalue()


def alpha(colour, a):
    return tuple(int(colour[i:i + 2], 16) for i in (1, 3, 5)) + (round(255 * a),)


# ---------- the map: the same projection and the same dots as on the site ----------

LEFT, TOP, SCALE = 300, 0, 0.93               # where the plane of the map lies on the picture


def place(lat, lon):
    """Natural Earth projection, as project() in world-map.js, to the pixels of the picture."""
    lam = math.radians((lon - 11 + 540) % 360 - 180)
    y = math.radians(lat)
    y2 = y * y
    y4 = y2 * y2
    px = 500 + 182.7896 * lam * (0.8707 + y2 * (-0.131979 + y4 * (-0.013791 + y4 * (0.003971 * y2 - 0.001529 * y4))))
    py = 242.0944 - 182.7896 * y * (1.007226 + y2 * (0.015085 + y4 * (-0.044475 + 0.028874 * y2 - 0.005916 * y4)))
    return LEFT + px * SCALE, TOP + py * SCALE


@lru_cache(maxsize=1)
def world():
    step = 8 / 3
    return [(LEFT + (i + 0.5) * step * SCALE, TOP + (j + 0.5) * step * SCALE) for j, row in json.loads((FILES / "world.json").read_text()) for i in row]


@lru_cache(maxsize=4)
def ground(aside):
    """The land, fading out under the name, moved to the right by `aside`. Many pictures share one, so it is kept."""
    im = Image.new("RGB", (W, H), BACK)
    # the light of the other pictures of the site: blue from the upper corner, violet from the lower one
    glow = Image.radial_gradient("L").point(lambda v: round(255 * max(0, 1 - v / 180) ** 2))
    for colour, x, y, r, a in (("#1d4ed8", 1180, -60, 760, 0.42), ("#7c3aed", 1080, 690, 620, 0.2)):
        spot = glow.resize((2 * r, 2 * r), Image.BICUBIC).point(lambda v, a=a: round(v * a))
        im.paste(Image.new("RGB", spot.size, colour), (x - r, y - r), spot)
    im = im.resize((W * K, H * K), Image.BICUBIC)
    d = ImageDraw.Draw(im, "RGBA")
    for x, y in world():
        x += aside
        seen = min(1, max(0, (x - 330) / 420)) * min(1, max(0, (404 - y) / 24))
        if seen > 0:
            d.ellipse(((x - 1.9) * K, (y - 1.9) * K, (x + 1.9) * K, (y + 1.9) * K), fill=alpha(MUTED, 0.42 * seen))
    return im


@lru_cache(maxsize=1)
def flags():
    sheet = Image.open(FILES / "flags.png").convert("RGBA")
    codes = (FILES / "flags.txt").read_text().split()
    return sheet, {c: ((i % 16) * 72, (i // 16) * 72) for i, c in enumerate(codes)}


def flag(code):
    sheet, at = flags()
    where = at.get((code or "").lower())
    return sheet.crop((where[0], where[1], where[0] + 72, where[1] + 72)) if where else None


# ---------- one picture ----------

def draw(what, logo):
    """what: a dict as from of_validator() or of_provider(); logo: bytes of a picture or None. JPEG bytes."""
    kind, accent = CLUSTERS[what["cluster"]]
    c = Card(accent)
    left, name = 248 if logo else 64, what["name"]
    room = W - left - 64
    size = next((s for s in (84, 76, 68, 60, 54) if c.width(name, NAME, s) <= room), 0)
    end = left + (c.width(name, NAME, size) if size else room)
    # a pin in America would lie under the name, so the map of such a node goes to the right
    one, aside = len(what["places"]) == 1, 0
    if one:
        x, y = place(*what["places"][0][:2])
        aside = max(0, 20 * math.ceil((min(1110, max(800, end + 70 if y > 84 else 0)) - x) / 20))
    c.im.paste(ground(aside))
    # the places: a pin for a validator, circles by stake for a provider
    if one:
        x, y = place(*what["places"][0][:2])
        x += aside
        for r, a in ((44, 0.13), (25, 0.28)):
            c.spot(x, y, r, alpha(accent, a))
        c.spot(x, y, 12.5, BACK)
        c.spot(x, y, 10, accent)
    else:
        top = max([p[2] for p in what["places"]] or [1]) or 1
        for lat, lon, share in sorted(what["places"], key=lambda p: -p[2]):
            x, y = place(lat, lon)
            r = 5 + 25 * math.sqrt(share / top)
            clear = min(1, max(0.25, (x - 560) / 160))
            c.spot(x, y, r + 1.5, alpha(accent, 0.9 * clear))
            c.spot(x, y, r, alpha(BACK, 0.7))
            c.spot(x, y, r, alpha(accent, 0.45 * clear))

    # the face and the name
    if logo:
        c.paste(Image.open(io.BytesIO(logo)), 64, 84, 152)
    if size:
        line = 104 + size * 0.62
        c.text(left, line, name, NAME, size, TEXT)
        line += 58
    else:                                     # two lines, broken at a space
        words, first = name.split(" "), ""
        while words and c.width(f"{first} {words[0]}".strip(), NAME, 50) <= room:
            first = f"{first} {words.pop(0)}".strip()
        if first:
            c.text(left, 122, first, NAME, 50, TEXT)
            c.text(left, 178, c.cut(" ".join(words), NAME, 50, room), NAME, 50, TEXT)
        else:
            c.text(left, 150, c.cut(name, NAME, 50, room), NAME, 50, TEXT)
        line = 234
    x = left
    if what["flag"] and (f := flag(what["flag"])):
        c.paste(f, x, line - 29, 36)
        x += 50
    x = c.text(x, line, what["where"][0], STRONG, 32, TEXT)
    if what["where"][1]:
        c.text(x + 22, line, c.cut(what["where"][1], WORDS, 32, W - x - 86), WORDS, 32, SOFT)
    if what["note"]:
        w = c.width(what["note"], STRONG, 24)
        c.box(left, line + 22, w + 36, 44, 22, fill=alpha(BAD, 0.2), outline=alpha(BAD, 0.7))
        c.text(left + 18, line + 53, what["note"], STRONG, 24, "#ff8f8f")
    elif what["size"]:
        c.text(left, line + 48, what["size"].replace("{all}", what["all"]), WORDS, 28, SOFT)

    # four figures
    facts = what["facts"][:4]
    wide = (W - 128) / max(1, len(facts))
    c.d.line((64 * K, 404 * K, (W - 64) * K, 404 * K), fill=LINE, width=2 * K)
    for i, (label, value, tone, under) in enumerate(facts):
        x = 64 + i * wide
        c.text(x, 450, label, WORDS, 27, SOFT)
        c.text(x, 517, value, NAME, 64, {"good": GOOD, "warn": WARN, "bad": BAD}.get(tone, TEXT))
        if isinstance(under, list):           # the checks, one square each
            for k, good in enumerate(under):
                c.box(x + k * 34, 535, 26, 15, 4, fill={True: GOOD, False: BAD}.get(good, "#3a3a48"))
        else:
            c.text(x, 552, under.replace("{all}", what["all"]), WORDS, 25, MUTED)

    # whose picture it is
    c.paste(Image.open(FILES / "sonda.png"), 64, 578, 34, circle=False)
    c.text(110, 604, "sonda.network", STRONG, 26, TEXT)
    c.text(W - 64, 604, f"{kind} {what['kind']}", WORDS, 25, MUTED, right=True)
    return c.jpeg()


# ---------- what stands on a picture ----------

def of_validator(card, at, network, count, cluster):
    """card: a row of cards.json, at: (lat, lon) or None, network: shared risk of the whole network. "{all}" stands for `count`: when
    one validator comes or goes, not all pictures are drawn anew for that."""
    main, facts = cluster == "mainnet-beta", []
    risk, on = card.get("shared_fate_pct"), card.get("online_90d_pct")
    if risk is not None:
        facts.append(("Shared risk", pct(risk, 1), "good" if network and risk < network else "warn", f"the network {round(network)}%" if network else "of all stake"))
    if on is not None:
        facts.append(("Online", pct(floor(on)), "good" if on >= 99.9 else "warn" if on >= 99 else "bad", "of the last 90 days"))
    passed, failed = card.get("checks_passed"), card.get("checks_failed")
    if passed is not None and passed + (failed or 0) >= 3:
        facts.append(("Checks", f"{passed} of {passed + (failed or 0)}", "good" if not failed else None, [True] * passed + [False] * (failed or 0)))
    if main and card.get("commission_pct") is not None:
        mev = card.get("mev_commission_pct")
        facts.append(("Commission", pct(card["commission_pct"]), None, f"and {pct(mev)} of MEV" if mev is not None else "takes no MEV"))
    if not main and card.get("missed_votes_pct") is not None:
        lost = card["missed_votes_pct"]
        facts.append(("Missed votes", pct(lost, 1), "good" if lost < 1 else "warn" if lost < 10 else "bad", "last full epoch"))
    held = f"{sol(card.get('stake_sol') or 0)} SOL"
    if len(facts) < 4:
        facts.append(("Stake", held[:-4], None, f"SOL, number {card['stake_rank']:,} of {{all}}" if card.get("stake_rank") else "SOL"))
        held = ""
    return {"cluster": cluster, "kind": "validator", "name": plain(card.get("name"), short(card.get("identity") or card["vote"])),
            "where": (town(card) or "Not in gossip", card.get("provider") or ""), "flag": card.get("country_code"), "size": f"{held}, number {card['stake_rank']:,} of {{all}} by stake" if held and card.get("stake_rank") else held, "all": f"{count:,}",
            "note": "Not voting now" if card.get("delinquent") else "", "places": [[round(at[0], 1), round(at[1], 1), 1]] if at else [], "facts": facts}


def of_provider(cards, spots, network, cluster):
    """cards: rows of its validators, spots: {vote: (lat, lon)}."""
    share, stake = sum(c.get("stake_pct") or 0 for c in cards), sum(c.get("stake_sol") or 0 for c in cards)
    cities, places = defaultdict(float), defaultdict(lambda: [0, 0, 0, 0.0])
    for c in cards:
        cities[town(c)] += c.get("stake_pct") or 0
        if c["vote"] in spots:
            p, (lat, lon) = places[town(c)], spots[c["vote"]]
            p[0] += lat; p[1] += lon; p[2] += 1; p[3] += c.get("stake_pct") or 0
    lands = {c["country_code"] for c in cards if c.get("country_code")}
    top = sorted((c for c in cities if c), key=lambda c: -cities[c])
    n, on = len(cards), [c["online_90d_pct"] for c in cards if c.get("online_90d_pct") is not None]
    facts = [("Validators", f"{n:,}", None, "all voting" if not any(c.get("delinquent") for c in cards) else f"{sum(not c.get('delinquent') for c in cards):,} voting"),
             ("Share of stake", pct(share, 1), "bad" if share > 25 else "warn" if share > 15 else None, "SFDP limit 25%"),
             ("Stake", sol(stake), None, "SOL"),
             ("Cities", f"{len(top)}", None, f"in {len(lands)} countries" if len(lands) > 1 else top[0] if top else "")]
    if len(on) >= 3:
        middle = sorted(on)[len(on) // 2]
        facts[2] = ("Online", pct(floor(middle)), "good" if middle >= 99.9 else "warn", "median, 90 days")
    return {"cluster": cluster, "kind": "provider", "name": plain(cards[0]["provider"], cards[0]["provider"]),
            "where": (", ".join(top[:2]) or "Place not known", f"and {len(top) - 2} more" if len(top) > 2 else ""), "flag": next(iter(lands)) if len(lands) == 1 else None, "note": "", "size": "", "all": "",
            "places": sorted(([round(p[0] / p[2], 1), round(p[1] / p[2], 1), round(p[3], 1)] for p in places.values()), key=lambda p: -p[2]), "facts": facts}


# ---------- a whole cluster ----------

def wanted(cluster, home, data):
    """{name on R2: (what stands on it, bytes of the logo or None)}"""
    read = lambda name: json.loads((home / cluster / f"{name}.json").read_text(encoding="utf-8"))
    cards, summary = read("cards"), read("network_summary")
    rows = [dict(zip(cards["fields"], r)) for r in cards["rows"]]
    spots = {r["vote_account"]: (g["latitude"], g["longitude"]) for r in read("validators")["records"]
             if r.get("vote_account") and (g := r.get("geolocation") or {}).get("latitude") is not None and g.get("longitude") is not None}
    network = ((summary["metrics"]["validators"].get("decentralization") or {}).get("shared_fate") or {}).get("pct")
    out, hosts, faces = {}, defaultdict(list), data / "validator_logos"
    try:
        marks = json.loads((faces / "index.json").read_text(encoding="utf-8")).get("votes") or {}
    except (OSError, ValueError):
        marks = {}

    def logo(path):
        return path.read_bytes() if path.is_file() else None

    def face(vote):
        """The large copy of the logo when there is one, the picture of the site if not."""
        mark = (marks.get(vote) or {}).get("sha256")
        return mark and (logo(faces / "large" / f"{mark}.png") or logo(faces / "png" / f"{mark}.png"))

    for r in rows:
        if r["vote"] in NOT_SHOWN:
            r["name"] = r["logo_v"] = None
        out[f"{r['vote']}.jpg"] = of_validator(r, spots.get(r["vote"]), network, len(rows), cluster), face(r["vote"]) if r.get("logo_v") else None
        if r.get("provider"):
            hosts[r["provider"]].append(r)
    known = summary["metrics"].get("providers") or {}
    for name, mine in hosts.items():
        if slug(name):
            path = ((known.get(name) or {}).get("logo") or "").split("?")[0]              # assets/dc/AS396356.png, dc_logos/ here
            out.setdefault(f"providers/{slug(name)}.jpg", (of_provider(mine, spots, network, cluster), logo(data / "dc_logos" / Path(path).name) if path else None))
    return out


def run(cluster, home, data, upload, force=False, only=None):
    memory = data / "link_cards" / f"{cluster}.json"
    try:
        before = {} if force else json.loads(memory.read_text())
    except (OSError, ValueError):
        before = {}
    want, now, began = wanted(cluster, home, data), {}, time.time()
    todo = []
    for name, (what, logo) in want.items():
        seen = {k: x for k, x in what.items() if k != "all"}
        mark = hashlib.sha256(json.dumps([FORMAT, seen, hashlib.sha256(logo or b"").hexdigest()], sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]
        if only and only not in name:
            continue
        if before.get(name) == mark:
            now[name] = mark
        else:
            todo.append((name, what, logo, mark))

    def send(name, body, mark):
        try:
            return (name, mark) if upload(name, body) else None
        except Exception as e:
            logger.warning(f"{name} was not uploaded: {type(e).__name__}")
            return None

    sent = []
    with ThreadPoolExecutor(4) as pool:
        for name, what, logo, mark in todo:
            try:
                sent.append(pool.submit(send, name, draw(what, logo), mark))
            except Exception as e:            # one odd logo must not cost all the others
                logger.warning(f"{name}: {type(e).__name__}: {e}")
            if len(sent) >= AT_ONCE:
                sent[-AT_ONCE].result()
    done = [x for x in (f.result() for f in sent) if x]
    now.update(done)
    logger.info(f"{cluster}: {len(want)} pictures, {len(todo)} to draw, {len(done)} drawn and sent in {time.time() - began:.0f} s")
    if not only:
        memory.parent.mkdir(parents=True, exist_ok=True)
        fresh = memory.with_suffix(".new")
        fresh.write_text(json.dumps(now, separators=(",", ":")))
        fresh.replace(memory)
    return len(todo) == len(done)


def main():
    ap = argparse.ArgumentParser(description="Pictures for links to validators and providers")
    ap.add_argument("--config", required=True)
    ap.add_argument("--cluster", default="all", help="one cluster or all")
    ap.add_argument("--dry-run", action="store_true", help="draw, send nothing and remember nothing")
    ap.add_argument("--force", action="store_true", help="draw every picture anew")
    ap.add_argument("--only", help="a vote account or a slug: only this one")
    ap.add_argument("--out", type=Path, help="write the pictures into this folder instead of R2")
    args = ap.parse_args()

    os.nice(10)                               # the cycle goes first
    import yaml
    config = yaml.safe_load(Path(args.config).read_text())
    data = Path(config["paths"]["data_dir"]).expanduser()
    s3 = bucket = None
    if not (args.dry_run or args.out):
        import r2_upload
        s3, bucket = r2_upload.make_s3_client(config), config["r2"]["bucket"]

    good = True
    for cluster in (CLUSTERS if args.cluster == "all" else [args.cluster]):
        def upload(name, body):
            if args.out:
                (args.out / cluster / name).parent.mkdir(parents=True, exist_ok=True)
                (args.out / cluster / name).write_bytes(body)
            elif s3:
                s3.put_object(Bucket=bucket, Key=f"og/{cluster}/{name}", Body=body, ContentType="image/jpeg", CacheControl="public, max-age=3600")
            return bool(s3)                   # what was not sent is not remembered

        if not (data / "current" / cluster / "cards.json").is_file():
            logger.info(f"{cluster}: no cards.json, no pictures")
            continue
        good &= run(cluster, data / "current", data, upload, args.force, args.only) or bool(args.dry_run or args.out)
    sys.exit(0 if good else 1)


if __name__ == "__main__":
    main()
