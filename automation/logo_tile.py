#!/usr/bin/env python3
"""
logo_tile.py - a light tile for logos that were drawn for white paper (v1.0, 2026-12-24)

Used by dc_logos.py and validator_logos.py. A black glyph on a transparent background cannot be seen
on the dark theme of the site. Dark discs with something bright in them stay as they are.
"""

import io

from PIL import Image

DARK_THEME = (22, 22, 28)
TILE = (232, 232, 238, 255)      # agreed with the site
ALIKE = 1.35                     # contrast ratio below which a colour cannot be told from the dark theme


def luminance(colour):
    r, g, b = (c / 255 / 12.92 if c <= 10 else ((c / 255 + 0.055) / 1.055) ** 2.4 for c in colour[:3])
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def on_tile(png):
    """PNG bytes in, PNG bytes out: the same ones unless nine tenths of the picture disappear on the dark theme."""
    im = Image.open(io.BytesIO(png)).convert("RGBA")
    area = im.width * im.height
    seen = [(n, colour) for n, colour in im.getcolors(area) if colour[3] > 16]
    total, base = sum(n for n, _ in seen), luminance(DARK_THEME) + 0.05
    if not total or total > 0.85 * area or sum(n for n, c in seen if (luminance(c) + 0.05) / base < ALIKE) < 0.9 * total:
        return png
    glyph = im.crop(im.getbbox())
    k = 0.8 * im.width / max(glyph.size)
    glyph = glyph.resize((max(1, round(glyph.width * k)), max(1, round(glyph.height * k))), Image.LANCZOS)
    tile = Image.new("RGBA", im.size, TILE)
    tile.alpha_composite(glyph, ((im.width - glyph.width) // 2, (im.height - glyph.height) // 2))
    out = io.BytesIO()
    tile.save(out, format="PNG", optimize=True)
    return out.getvalue()
