"""
bam_registry.py - where the BAM nodes are, and which software finds them after 1 February 2027 (v1.0, 2026-12-27)

Until now a BAM node had a name in DNS (ams.mainnet.bam.jito.wtf) and listened on port 50055. Both go away on 1 February 2027
(https://bam.dev/validators/). From then on only the registry of Jito says where the nodes are, and a validator needs software
that reads it: jito-solana 4.5.1 or later, which takes the registry by itself even when an old name is configured, or FireBAM
26.12 or later, whose configuration has to name the registry. A validator with older software goes on without BAM: it makes
its blocks as a plain Jito node, and gets no subsidy for BAM.

What cannot be seen from outside: whether --bam-direct holds a node on an old name, and what the configuration of FireBAM says.
"""

import logging

import requests

import upgrades

URLS = {"mainnet-beta": "https://mainnet.registry.bam.jito.wtf/v1/nodes", "testnet": "https://testnet.registry.bam.jito.wtf/v1/nodes"}
RULES_URL = "https://bam.dev/validators/"
UNTIL, LAST_WEEK = "2027-02-01", "2027-01-25"              # the last names go on the first of these days
SINCE = {"agave": (4, 5, 1), "firedancer": (26, 12, 0)}    # the first release that reads the registry
NAMES = {"agave": ("jito-solana", "4.5.1"), "firedancer": ("FireBAM", "26.12")}
TESTNET_ONLY = {"FireBAM": "27 December 2026"}             # by RULES_URL on that day, to be taken out by hand when the release for mainnet is there
TTL_S, TIMEOUT_S = 120, 10

logger = logging.getLogger("solana_analyzer")


def nodes(cluster, cache):
    """{name of a node: (address, port)}. {} when the registry has never answered: then DNS is asked, as long as there are names in it."""
    if cluster not in URLS:
        return {}
    rows = cache.get("bam_registry", cluster, TTL_S)
    if rows is None:
        try:
            r = requests.get(URLS[cluster], timeout=TIMEOUT_S)
            r.raise_for_status()
            rows = [n for n in r.json()["nodes"] if n.get("region") and n.get("ip")]
            cache.set("bam_registry", cluster, rows)
        except Exception as e:
            logger.warning(f"  ⚠️  BAM registry: {type(e).__name__}")
            rows = cache.get("bam_registry", cluster, 10**9) or []
    return {n["region"]: (n["ip"], n.get("grpc_port")) for n in rows}


def at(known, begins):
    """(address, port) of the first node whose name begins with this region ("fra"), or None. known: nodes()"""
    return next((where for name, where in sorted(known.items()) if name.startswith(f"{begins}-")), None)


def reads(client, version):
    """Does this software read the registry? None: the build does not say its release."""
    side, r = upgrades.software(client, version)
    return None if r is None else r[:3] >= SINCE[side]


def readiness(people, today):
    """
    How many of those on BAM will find it after the names have gone, or None once they have. people: [(client, version, stake in % of the cluster)],
    today: ISO day
    """
    if today >= UNTIL or not people:
        return None
    known = [(reads(c, v), upgrades.software(c, v)[0], pct or 0) for c, v, pct in people]
    late = [x for x in known if x[0] is False]
    return {"until": UNTIL, "needs": {name: v for name, v in NAMES.values()}, "url": RULES_URL, "validators": len(known), "ready": sum(x[0] is True for x in known), "not_ready": len(late),
            "not_ready_stake_pct": round(sum(x[2] for x in late), 2), "not_ready_by_software": {NAMES[s][0]: n for s in NAMES if (n := sum(x[1] == s for x in late))}}


def warning(client, version, today):
    """What the operator of a validator on BAM has to do before that day, or None."""
    if today >= UNTIL or reads(client, version) is not False:
        return None
    name, needs = NAMES[upgrades.software(client, version)[0]]
    then = " and the address of the registry in its configuration" if name == "FireBAM" else ""
    then += f". On {TESTNET_ONLY[name]} that release was still for testnet only" if name in TESTNET_ONLY else ""
    return f"The old addresses of BAM go away on 1 February 2027, and {name} {version} finds it only by them. That takes {name} {needs} or later{then}. Without BAM there is no subsidy and no place in the Jito stake pool"
