"""
identities.py - a validator that changes its identity is still the same validator (v1.0, 2026-12-28)

The identity is the key of the server: under it the server is known in gossip, leads its blocks and is paid by Jito and by DoubleZero. The
vote account stays when it changes. An operator writes the new identity into the vote account first. Who leads in an epoch is fixed one epoch
before, so for one or two epochs the network still wants the blocks from the old identity, and the server goes on under that one. All this
time the vote account names an identity that nobody in gossip has. In 14 of the 32 changes between 7 November and 26 December 2026 an epoch
began like this, and the validator had no place and no client in our figures.

last_seen.json, written by epochs.py at the start of every epoch and not published: {"meta", "validators": {vote account: [identity, address,
client, version, epoch]}}, when its server was in gossip for the last time.
"""

import json
from collections import defaultdict
from pathlib import Path


def last_seen(data_dir, cluster):
    """{vote account: [identity, address, client, version, epoch]}, empty as long as epochs.py has not been there"""
    try:
        return json.loads((Path(data_dir) / "epochs" / cluster / "last_seen.json").read_text(encoding="utf-8"))["validators"]
    except (OSError, ValueError, KeyError):
        return {}


def leaders(data_dir, cluster, now):
    """{identity: vote account} for everybody who can lead now: the identities that the vote accounts name, and those under which their
    servers were in gossip before, where nobody else has these by now. now: {identity: vote account} of the vote accounts"""
    return {**{row[0]: vote for vote, row in last_seen(data_dir, cluster).items() if vote in set(now.values())}, **now}


def owners(known):
    """{identity: [(gone, first epoch, last epoch, vote account), ...]} from {vote account: [[first epoch, last epoch, identity], ...]}.
    gone: this vote account is no longer there"""
    out, now = defaultdict(list), max((spans[-1][1] for spans in known.values() if spans), default=0)
    for vote, spans in known.items():
        for first, last, identity in spans:
            out[identity].append((spans[-1][1] < now, first, last, vote))
    return dict(out)


def owner(spans, epoch):
    """Whose identity it was in this epoch, or in the nearest one that we know of. spans: a row of owners(). When an operator has closed the
    vote account and gone on with another one under the same identity, what is left for the identity belongs to the new one."""
    return min(spans, key=lambda x: (x[0], max(x[1] - epoch, epoch - x[2], 0), -x[2]))[3]
