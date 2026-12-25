"""
proven_places.py - where does an address stand when it does not answer to ping? (v1.0, 2026-12-25)

Used by solana_analyzer.py for the nodes of today and by epochs.py and past_from_chain.py for those of the past,
which nobody can ping any more. The first step that knows the answer wins, after the last one come the databases:
  ping         the address itself is proven: geo_watch.py, geo_measured.yaml
  neighbours   the proven addresses among the 256 in a row (a /24) agree on the city. The internet has no smaller
               routes, so one block is announced from one site. Checked on 25 December 2026: 446 proven addresses
               had proven neighbours, which named the right city 442 times and a town 55 km away 4 times
  route        the last routers before the node name the city and answer as fast as the node does: automation/geo_route.py
  only site    by its own list the provider has data centers in one city of that country only: only_city in
               dc_overrides.yaml. Databases like to name the town where somebody has registered the addresses. The same
               goes for a cloud that says in which region it keeps the address: automation/cloud_regions.py

An address or a whole block can move to another data center in the course of time: 64.130.50.125 stood in London in
April 2026 and in Frankfurt in December. So for a server of the past what ping has proven since counts only within the
country that the databases named at that time, or when that is a country of mailboxes.
"""

from collections import Counter, defaultdict

AGREE = 0.8                       # so large a part of the proven neighbours must name the same city
MAILBOXES = {"AI", "BM", "BZ", "GG", "GI", "IM", "JE", "KY", "MH", "SC", "VC", "VG"}


def block(address):
    """The first three numbers of an IPv4 address, None for anything else."""
    return address.rpartition(".")[0] if address and address.count(".") == 3 else None


class Places:
    """Places are pairs of country code and metro."""

    def __init__(self, metros, providers=None):
        """metros: Metros of solana_analyzer.py, providers: dc_overrides.yaml"""
        self.metros, self.proven, self.blocks, self.spots = metros, {}, defaultdict(Counter), {}
        self.only = {(p["display_name"], country): city for p in (providers or {}).values() if p.get("only_city") for country, city in p["only_city"].items()}

    def add(self, address, country, city, latitude=None, longitude=None, witness=True):
        """A proven place. witness: proven by ping, so it may speak for its neighbours too."""
        if not country or not city or address in self.proven or not block(address):
            return
        place = country, self.metros.of(city, country, latitude, longitude)
        self.proven[address] = place
        if witness:
            self.blocks[block(address)][place] += 1
        if latitude is not None:
            self.spots.setdefault(place, (latitude, longitude))

    def neighbours(self, address):
        """(country, metro, how many proven neighbours say so) or None."""
        seen = self.blocks.get(block(address))
        if not seen:
            return None
        place, n = seen.most_common(1)[0]
        return (*place, n) if n >= AGREE * sum(seen.values()) else None

    def spot(self, country, metro):
        """(latitude, longitude): the center of the metro, or where the first proven address there stands."""
        return next((at for name, at, _ in self.metros.centers.get(country, ()) if name == metro), None) or self.spots.get((country, metro))

    def then(self, address, provider, country, metro, same_server=False, blind=False):
        """(country, metro) of a server of the past that the databases of that time put into this country and metro.
        same_server: it is the one that has answered to ping since. blind: without what is proven about the address itself,
        to see how good the rest is."""
        own, near = None if blind else self.proven.get(address), self.neighbours(address)
        if own and same_server:
            return own
        for place in (own, near and near[:2]):
            if place and (place[0] == country or country in MAILBOXES):
                return place
        return country, self.only.get((provider, country), metro)
