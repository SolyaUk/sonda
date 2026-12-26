"""
geo_route.py - what do the routers right before a node say about its place? (v1.0, 2026-12-25)

Some nodes never come close enough to a probe: they do not answer to ping, or every probe of their city takes a
detour. But operators name their routers after the site where they stand: be101.sbg-g2-nc5.fr.eu is a router of
OVHcloud in Strasbourg, be6051.nr61.b073788-0.bdn01.atlas.cogentco.com one of Cogent in Bend, Oregon. When the last
router on the way to a node has such a name and the node answers as fast as the router does, it stands there too.

Used by geo_watch.py for the addresses that ping could not prove. A place is accepted when
  - the last routers in the traces of at least two probes in different networks name it, and none names another one;
  - the node answers within NEXT_MS of that router: 1 ms are 100 km at most, in practice the same city;
  - light allows it: no probe has got an answer too fast for this place, or three name it for one that has;
  - no router after the one that names it stands in another city, however late it answers.
A node that never answers can only be confirmed, not moved: the last router that is seen belongs to its own provider,
and it names the city that the databases name, or answers from there within NEAR_MS.

No network, no files besides cities.json: the traces come from outside.
"""

import json
import math
import re
import unicodedata
from collections import defaultdict
from pathlib import Path

NEXT_MS = 1.0
NEAR_MS = 2.0
SAME_KM = 60           # one place: a city with its suburbs and the data centers around it
MARGIN_KM = 20
KM_PER_MS = 102.0      # light in fiber, there and back
WITNESSES = 2          # networks whose traces must name the place

# What operators write for a city, besides its full name: IATA codes and those of NTT (asbnva), Arelion (ffm), OVHcloud (sbg)
CODES = {
    "NL": {"Amsterdam": "ams adm amstnl"},
    "DE": {"Frankfurt am Main": "fra ffm frf frnkge frankfurt lim", "Berlin": "ber", "Düsseldorf": "dus", "Munich": "muc", "Nuremberg": "nue", "Falkenstein": "fsn"},
    "GB": {"London": "lon ldn lhr londen slo", "Manchester": "man mcr", "Edinburgh": "edi"},
    "FR": {"Paris": "par prs cdg parsfr", "Strasbourg": "sbg sxb", "Roubaix": "rbx", "Gravelines": "gra"},
    "PL": {"Warsaw": "waw war"}, "AT": {"Vienna": "vie vienat"}, "CZ": {"Prague": "prg"}, "SK": {"Bratislava": "bts"}, "HU": {"Budapest": "bud"},
    "RO": {"Bucharest": "buc buh otp"}, "BG": {"Sofia": "sof"}, "CH": {"Zurich": "zrh zur"}, "ES": {"Madrid": "mad"}, "IE": {"Dublin": "dub"},
    "SE": {"Stockholm": "sto sth arn"}, "NO": {"Oslo": "osl"}, "FI": {"Helsinki": "hel hki"}, "LV": {"Riga": "rix"}, "LT": {"Šiauliai": "sqq"}, "LU": {"Luxembourg": "lux"},
    "US": {"New York": "nyc nyk ewr jfk lga", "Ashburn": "iad ash asbnva", "Pittsburgh": "pit", "Chicago": "ord chi chcgil", "Dallas": "dfw dal dls dllstx",
           "Atlanta": "atl atlnga", "Miami": "mia miamfl bct", "Los Angeles": "lax lsanca", "San Jose": "sjc sjo snjsca", "Seattle": "sea sttlwa", "Portland": "pdx",
           "Salt Lake City": "slc salt slkcut", "Las Vegas": "las", "Denver": "den", "Bend": "bdn", "Phoenix": "phx", "Boston": "bos"},
    "CA": {"Toronto": "yyz tor", "Montreal": "yul mtl bhs", "Vancouver": "yvr"}, "MX": {"Querétaro City": "qro"},
    "BR": {"São Paulo": "gru sao"}, "AR": {"Buenos Aires": "eze bue"},
    "SG": {"Singapore": "sin sgp sng sngpsi"}, "HK": {"Hong Kong": "hkg tkokhk newthk"}, "JP": {"Tokyo": "tyo nrt hnd tok tokyjp", "Osaka": "osa kix osakjp"}, "KR": {"Seoul": "sel icn"},
}
# Letters that mean a place only in the names of one operator
OWN_CODES = {"as3170.net": {"rdc": ("GB", "Redditch"), "wlv": ("GB", "Wolverhampton")}}
# How the routers of a provider are called when its name is not in them
OWN_WORDS = {"OVHcloud": (".eu", ".asia"), "Arelion": ("twelve99",), "Alibaba": ("cloud-intelligence",)}
CUSTOMER = re.compile(r"-ic-\d+\.ip\.twelve99-cust\.net$")      # a port that the carrier gives to a customer: it stands where the router before it stands
# acme-inc.edge6.dusseldorf1.level3.net: the far end of a line that begins in this city, and it can end in another country. A router of
# the carrier itself begins with a port instead: ae-2-3204.edge7.frankfurt1.level3.net
LEASED = re.compile(r"^(?!(?:ae|be|et|ge|hu|lag|lo|po|te|vlan|xe)-?\d)[\w.-]+\.(?:edge|ear|car|bar|bear)\d+\.[a-z]+\d+\.level3\.net$")


def plain(text):
    return "".join(c for c in unicodedata.normalize("NFKD", text.lower()) if c.isalnum() and c.isascii())


def km(a, b):
    p = math.pi / 180
    x = math.sin((b[0] - a[0]) * p / 2) ** 2 + math.cos(a[0] * p) * math.cos(b[0] * p) * math.sin((b[1] - a[1]) * p / 2) ** 2
    return 12742 * math.asin(min(1, math.sqrt(x)))


def operator(name):
    """Whose router is it: the last two parts of its name."""
    return "twelve99.net" if CUSTOMER.search(name) else ".".join(name.split(".")[-2:])


def own_words(provider, asn):
    """What the names of the provider's own routers have in them. asn: "AS20326" or 20326."""
    return {w for w in (plain(provider or ""), str(asn or "").upper().replace("AS", "") + "-", *OWN_WORDS.get(provider, ())) if len(w) > 2}


class Names:
    """Router names to places: (country, city, latitude, longitude)."""

    def __init__(self, cities=None):
        """cities: {country: {city: [latitude, longitude]}}"""
        cities = cities or json.loads(Path(__file__).with_name("cities.json").read_text(encoding="utf-8"))
        self.at, self.words = {}, defaultdict(set)
        for country, there in cities.items():
            for city, at in there.items():
                self.at[country, city] = place = (country, city, *at)
                for word in ([plain(city)] if len(plain(city)) >= 5 else []) + CODES.get(country, {}).get(city, "").split():
                    self.words[word].add(place)

    def places(self, name):
        """All places that a router name may mean."""
        if LEASED.match(name):
            return set()
        own, out = next((codes for domain, codes in OWN_CODES.items() if name.endswith("." + domain)), {}), set()
        for word in re.split(r"[^a-z0-9]+", name):
            word = re.sub(r"\d+[a-z]?$", "", word)              # fra30, vie09c, saltlakecity1
            out |= {self.at[own[word]]} if word in own else self.words.get(word, set())
        return out


def possible(place, trace, ms):
    """Can an answer from this place be back at the probe in so many ms?"""
    return km(trace["at"], place[2:]) <= ms * KM_PER_MS + MARGIN_KM


def one_of(places, trace, ms):
    """The only place among these that light allows, None when there is none or they are far apart: both ends of a line."""
    found = sorted(p for p in places if possible(p, trace, ms))
    return found[0] if found and all(km(found[0][2:], p[2:]) <= SAME_KM for p in found) else None


def says(names, trace, shown=None, own=()):
    """What one trace says: (place, router, its answer time) or None.

    trace: {"at": (lat, lon) of the probe, "network", "ms": answer of the node or None, "hops": [(router name, ms), ...] in their order}
    shown: the place that SONDA shows, (country, city, lat, lon); own: own_words() of the provider of the node
    """
    hops = [(n.lower(), ms) for n, ms in trace["hops"] if n and ms is not None]
    if not hops:
        return None
    last, ms = hops[-1]
    if trace["ms"] is None:
        if not any(w in last or w in plain(last) for w in own):
            return None
        place = one_of(names.places(last) or (names.places(hops[-2][0]) if CUSTOMER.search(last) and len(hops) > 1 and operator(hops[-2][0]) == operator(last) else ()), trace, ms)
        if not place and shown and ms <= NEAR_MS and km(trace["at"], shown[2:]) <= SAME_KM:
            place = shown
        return (place, last, ms) if place else None
    others, passed = 0, []
    for i in range(len(hops) - 1, -1, -1):                      # a router without a place in its name, or a slow one: ask the one before it
        name, ms = hops[i]
        others += i < len(hops) - 1 and operator(name) != operator(hops[i + 1][0])
        if others > 1:
            return None                                         # too far back: at most the first router of the operator before
        if abs(trace["ms"] - ms) <= NEXT_MS:
            port = CUSTOMER.search(name) and i and operator(hops[i - 1][0]) == operator(name) and not names.places(name)
            found = names.places(hops[i - 1][0] if port else name)
            if found:
                place = one_of(found, trace, min(ms, trace["ms"]))
                gone_on = place and any(all(km(place[2:], p[2:]) > SAME_KM for p in later) for later in passed)
                return (place, name, ms) if place and not gone_on else None      # a slow router after it stands in another city
        elif later := names.places(name):
            passed.append(later)
    return None


def judge(names, traces, shown=None, own=()):
    """{"place": (country, city, lat, lon), "router", "rtt_ms", "networks", "same": SONDA shows it already, "heard": the node answers} or None."""
    said = [(t, s) for t in traces for s in [says(names, t, shown, own)] if s]
    networks = len({t["network"] for t, _ in said})
    if networks < WITNESSES or any(km(a[0][2:], b[0][2:]) > SAME_KM for _, a in said for _, b in said):
        return None
    trace, (place, router, ms) = min(said, key=lambda x: x[1][2])
    same = bool(shown) and km(shown[2:], place[2:]) <= SAME_KM
    against = {t["network"] for t in traces if t["ms"] is not None and not possible(place, t, t["ms"])}
    if against and networks <= 2 * len(against):                # three witnesses against one: that probe is not where it is recorded
        return None
    heard = all(t["ms"] is not None for t, _ in said)
    if not same and not heard:                                  # enough to confirm a place, not to move the node to another one
        return None
    return {"place": place, "router": router, "rtt_ms": round(ms, 2), "networks": networks, "same": same, "heard": heard}
