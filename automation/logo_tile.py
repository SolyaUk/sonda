#!/usr/bin/env python3
"""
logo_tile.py - a tile for logos that one of the two themes of the site would swallow (v1.1, 2026-12-25)

Used by dc_logos.py and validator_logos.py. A black glyph on a transparent background cannot be seen
on the dark theme, a white one not on the light theme: the first gets a light tile, the second a dark
one. Logos with a background of their own stay as they are.
"""

import io

from PIL import Image

DARK_THEME, LIGHT_THEME = (22, 22, 28), (244, 243, 239)
LIGHT_TILE, DARK_TILE = (232, 232, 238, 255), (22, 22, 31, 255)      # agreed with the site
ALIKE = 1.35                     # contrast ratio below which a colour cannot be told from the theme


def luminance(colour):
    r, g, b = (c / 255 / 12.92 if c <= 10 else ((c / 255 + 0.055) / 1.055) ** 2.4 for c in colour[:3])
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def swallowed(seen, theme):
    """Do nine tenths of the picture disappear on this theme? seen: [(pixels, colour)]."""
    base = luminance(theme) + 0.05
    ratio = lambda colour: (luminance(colour) + 0.05) / base
    return sum(n for n, c in seen if 1 / ALIKE < ratio(c) < ALIKE) >= 0.9 * sum(n for n, _ in seen)


def on_tile(png):
    """PNG bytes in, PNG bytes out: the same ones when the logo can be seen on both themes."""
    im = Image.open(io.BytesIO(png)).convert("RGBA")
    area = im.width * im.height
    seen = [(n, colour) for n, colour in im.getcolors(area) if colour[3] > 16]
    if not seen or sum(n for n, _ in seen) > 0.85 * area:
        return png
    colour = LIGHT_TILE if swallowed(seen, DARK_THEME) else DARK_TILE if swallowed(seen, LIGHT_THEME) else None
    if not colour:
        return png
    glyph = im.crop(im.getbbox())
    k = 0.8 * im.width / max(glyph.size)
    glyph = glyph.resize((max(1, round(glyph.width * k)), max(1, round(glyph.height * k))), Image.LANCZOS)
    tile = Image.new("RGBA", im.size, colour)
    tile.alpha_composite(glyph, ((im.width - glyph.width) // 2, (im.height - glyph.height) // 2))
    out = io.BytesIO()
    tile.save(out, format="PNG", optimize=True)
    return out.getvalue()
