"""
second_server.py - which server of a validator is the first one, and which is the second (v1.2, 2026-12-28)

Many operators have two servers. The node without the stake waits on one of them, and when the other has to be updated, or fails, the identity
goes over to it. Nobody writes down who has a second one or where it stands. But everybody sees where the identity is, and SONDA has looked once
a minute since 25 May 2026.

  long       three days and longer at an address
  a visit    shorter than two days. Less than five minutes do not count: two servers that show the same identity by mistake look like that
  main       where it was long for the last time
  spare      it goes there for a visit and comes back, twice or more
  by_turns   it stays long at one, then long at the other and then at the first again, at least twice: there is no first one
  maybe      it was there once, or was not there for a month and no node waits there now. Of 402 changes after such a month only 78 went to that
             server, 82 to another known one and 242 to a new one; of 5,263 changes by validators that had used theirs within a month 87% did

Mainnet on 24 December 2026, 690 validators: 388 have a spare server, 75 take turns between two, 100 are "maybe", and 127 were never seen anywhere
else. That does not say that these have none: it may stand there and nobody has needed it.

How right it is: with what was known on the first of September, October, November and December, the next change of the address was to a server
that this rule had named in 81 to 90 of 100 cases, in 3 to 10 to another known one, and in the rest to a new one, nine times in ten for a visit
too. By network and country it was right in 86 to 95.

epochs.py writes second_server.json at the start of every epoch. It has addresses and is not published. In between the analyzer goes on counting,
follow(), and says in which place the second server stands, since when the validator runs where it runs, and whether a node waits at the other one.
"""

from collections import Counter, defaultdict
from datetime import datetime

DAY_S = 86400
LEAST_S = 300
LONG_S = 3 * DAY_S
VISIT_S = 2 * DAY_S
TURNS_S = 120 * DAY_S              # who takes turns has done it in this time
SEEN_S = 210 * DAY_S               # a visit longer ago says nothing about today
LATELY_S = 30 * DAY_S              # not used for so long, and no node there: the next time it is another one in four of five cases


def stays(events, start, end):
    """[[from, to, address], ...] of one validator without what was too short. events: [(time, address before or None, address since), ...] by time"""
    rows, at, address = [], start, None
    for ts, before, since in events:
        if before:
            address = before                                          # also when a change between was not seen
        if address and ts > at:
            rows.append([at, ts, address])
        at, address = max(at, ts), since
    if address and end > at:
        rows.append([at, end, address])
    out = []
    for a, b, ip in rows:
        if out and (out[-1][2] == ip or (b - a < LEAST_S and b < end)):
            out[-1][1] = b
        else:
            out.append([a, b, ip])
    return out


def judge(rows):
    """{kind, main, second, times, last, at, since} of stays(), None for a validator that has no second server as far as we know. times: how often
    it was at the second one, last: until when it was there for the last time, at: where it is at the end of the rows, since: from when on"""
    if len(rows) < 2:
        return None
    end, now = rows[-1][1], {"at": rows[-1][2], "since": round(rows[-1][0])}
    long, order = [r for r in rows if r[1] - r[0] >= LONG_S], []
    for r in long:
        if r[1] > end - TURNS_S and (not order or order[-1][2] != r[2]):
            order.append(r)
    if long:
        main = long[-1][2]
    else:
        spent = defaultdict(float)
        for a, b, ip in rows:
            spent[ip] += b - a
        main = max(spent, key=spent.get)
    again = [i for i in range(2, len(order)) if order[i][2] == order[i - 2][2]]
    if len(again) >= 2 and again[-1] >= len(order) - 2:
        kind, second = "by_turns", next(r[2] for r in reversed(order) if r[2] != main)
        there = [r for r in rows if r[2] == second and r[1] > end - SEEN_S]
        return {"kind": kind, "main": main, "second": second, "times": len(there), "last": round(there[-1][1]), **now}
    visits = defaultdict(list)
    for i, r in enumerate(rows):
        if i and r[2] != main and r[1] - r[0] < VISIT_S and r[1] > end - SEEN_S:
            visits[r[2]].append(r[1])
    if not visits:
        return None
    second = max(visits, key=lambda ip: visits[ip][-1])
    known = [ip for ip in visits if len(visits[ip]) > 1 and visits[ip][-1] > end - LATELY_S]
    if len(visits[second]) == 1 and known:
        second = max(known, key=lambda ip: visits[ip][-1])
    return {"kind": "spare" if len(visits[second]) > 1 else "maybe", "main": main, "second": second, "times": len(visits[second]), "last": round(visits[second][-1]), **now}


def follow(x, row, here, now):
    """What has happened since second_server.json was written. x: judge() of one validator, row: what this said a minute ago or None, here: its
    address now, None when it is not in gossip. [address, since when, visits to the second server that have ended since, last time there]"""
    at, since, more, last = row or [x["at"], x["since"], 0, x["last"]]
    if here and here != at:
        if at == x["second"] and since > x["since"] and last - since >= LEAST_S:
            more += 1
        at, since = here, round(now)
    return [at, since, more, max(last, round(now)) if here == x["second"] else last]


def told(x, row, up, now):
    """(kind, how often it was at the second server, when for the last time) with follow(). up: a node without stake waits there"""
    at, since, more, last = row
    there = at == x["second"]
    times = x["times"] + more + (there and since > x["since"] and now - since >= LEAST_S)
    idle = not there and not up and now - last > LATELY_S
    return "spare" if x["kind"] == "maybe" and times > 1 else "maybe" if idle else x["kind"], times, last


def of_database(conn, cluster, known, end):
    """{vote account: judge()} of everybody who has been at two addresses. known: {vote account: [[first epoch, last epoch, identity], ...]} of
    those who are there today, end: until when the record goes"""
    first = conn.execute("SELECT MIN(ts) FROM ip_changes WHERE cluster=?", (cluster,)).fetchone()[0]
    if not first:                             # nobody has ever changed the address on this cluster
        return {}
    whose = {identity: vote for vote, spans in known.items() for _, _, identity in spans}
    at, events = lambda text: datetime.fromisoformat(text).timestamp(), defaultdict(list)
    for ts, who, before, since in conn.execute("SELECT ts, identity, old_ip, new_ip FROM ip_changes WHERE cluster=? AND role LIKE 'validator%'", (cluster,)):
        if who in whose:
            events[whose[who]].append((at(ts), before, since))
    for ts, who, ip in conn.execute("SELECT ts, identity, ip FROM new_entities WHERE cluster=? AND role LIKE 'validator%'", (cluster,)):
        if who in whose and ip:
            events[whose[who]].append((at(ts), None, ip))
    found = {vote: judge(stays(sorted(rows, key=lambda r: r[0]), at(first), end)) for vote, rows in events.items()}
    return {vote: x for vote, x in sorted(found.items()) if x}


APART = ("same_place", "same_provider", "same_city", "same_country", "elsewhere")


def apart(main, second):
    """What the two servers share, one of APART: the provider and the city, the provider only, the city only, the country only, nothing.
    main, second: {"provider", "country_code", "city"}, None when the place is not known"""
    if not main or not second:
        return None
    provider, country, city = (main[k] == second[k] for k in ("provider", "country_code", "city"))
    city = city and country
    return "same_place" if provider and city else "same_provider" if provider else "same_city" if city else "same_country" if country else "elsewhere"


def other(x):
    """The place of the server on which a validator does not run now and where a node waits. None when no node is seen there: a server that was left
    behind is no help, and three validators that had been at Latitude.sh until the break-in of 7 December 2026 looked as if they could go back.
    Also None when the place is not known, or we are not sure that there is a second server. x: record.second_server"""
    if not x or x["kind"] == "maybe" or not x["waits"]["in_gossip"]:
        return None
    return x["main"] if x["runs_on"] == "second" else x["second"]


def if_dark(everybody):
    """What could go somewhere else when a provider, or a country, goes dark: {"providers": [...], "countries": [...]}, those with a hundredth of the
    stake or more. everybody: [(place now, % of the stake, other()), ...] of all validators that vote. elsewhere_pct: how much of all stake runs
    there while a node of its own waits at a server that is not there. Somebody has to move the identity, so this is the most that would come back
    at once, as far as we see"""
    out = {}
    for name, key in (("providers", "provider"), ("countries", "country_code")):
        found = defaultdict(lambda: [0, 0.0, 0, 0.0])
        for here, stake, away in everybody:
            if here and here[key]:
                x = found[here[key]]
                x[0], x[1] = x[0] + 1, x[1] + stake
                if away and away[key] and away[key] != here[key]:
                    x[2], x[3] = x[2] + 1, x[3] + stake
        out[name] = [{key: k, "validators": n, "stake_pct": round(stake, 2), "elsewhere": m, "elsewhere_pct": round(gone, 2)}
                     for k, (n, stake, m, gone) in sorted(found.items(), key=lambda x: (-x[1][1], x[0])) if stake >= 1]
    return out


def summary(rows, everybody):
    """metrics.second_servers. everybody: see if_dark(). rows: [(record.second_server, % of the stake), ...] of the validators that have one and vote right now"""
    def of(some):
        some = list(some)
        return {"validators": len(some), "stake_pct": round(sum(stake for _, stake in some), 2)}
    sure = [(x, stake) for x, stake in rows if x["kind"] != "maybe"]
    where = Counter(x["second"]["provider"] for x, _ in sure if x["second"])
    return {"kinds": {kind: of(r for r in rows if r[0]["kind"] == kind) for kind in ("spare", "by_turns", "maybe")},
            "apart": {k: of(r for r in sure if r[0]["apart"] == k) for k in APART},
            "on_the_second_now": of(r for r in rows if r[0]["kind"] == "spare" and r[0]["runs_on"] == "second"),
            "waits_in_gossip": of(r for r in sure if r[0]["waits"]["in_gossip"]),
            "providers": [{"provider": name, "validators": n} for name, n in where.most_common(15)], "if_it_goes_dark": if_dark(everybody)}
