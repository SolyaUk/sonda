"""What has changed in a week, on a made-up network of thirty days."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import weeks
from epochs import Row

HERE, THERE = ("Host 1", "DE", "Frankfurt am Main"), ("Host 2", "JP", "Tokyo")
FIRST_DAY = datetime(2026, 11, 2, tzinfo=timezone.utc)                                   # a Monday, week 45
DAYS = 30


def network(people, moves=(), record=None, events=()):
    """people: {vote: (days on which it votes, days on which it is there and does not vote)}; one epoch is a day"""
    rows = [{v: Row(f"identity of {v}", "192.0.2.1", HERE, 50.0, "Agave", day in off, 5, 0) for v, (on, off) in people.items() if day in on or day in off} for day in range(DAYS)]
    cluster = SimpleNamespace(cluster="mainnet-beta", epochs=[1000 + d for d in range(DAYS)], dates=[(FIRST_DAY + timedelta(days=d)).isoformat() for d in range(DAYS)], rows=rows,
                              homes=[{v: HERE for v in r} for r in rows], snaps=[{"stake": {"total_active_lamports": 1000 * 10**9}}] * DAYS)
    line = lambda f: [f(d) for d in range(DAYS)]
    trends = {"dates": [d[:10] for d in cluster.dates], "lines": {"validators": line(lambda d: len(rows[d])), "shared_fate": line(lambda d: 20 + d / 10)},
              "by": {"provider": {"Host 1": {"stake_pct": line(lambda d: 60 - d), "validators": line(lambda d: 5)}, "Host 2": {"stake_pct": line(lambda d: 40 + d), "validators": line(lambda d: 3)},
                                  "Host 3": {"stake_pct": line(lambda d: 1), "validators": line(lambda d: 1)}}, "country": {}, "city": {}, "client": {}}}
    moves = {"places": [dict(zip(("provider", "country_code", "city"), p)) for p in (HERE, THERE)], "moves": [{"vote": v, "epoch": 1000 + d, "from": 0, "to": 1, "returns": False} for v, d in moves]}
    return weeks.Weeks(cluster, trends, moves, {"validators": record or {}}, {"events": list(events)}, names={"a": ("Alice", "1a2b")})


ALWAYS, NEVER = range(DAYS), ()


def test_the_weeks_go_from_monday_to_monday():
    every = network({"a": (ALWAYS, NEVER)}).finished()
    assert list(every) == ["2026-W45", "2026-W46", "2026-W47", "2026-W48"]
    assert (every["2026-W45"]["meta"]["from"], every["2026-W45"]["meta"]["to"], every["2026-W45"]["meta"]["days"]) == ("2026-11-02", "2026-11-09", 7.0)


def test_the_last_seven_days():
    week = network({"a": (ALWAYS, NEVER)}).rolling()
    assert (week["meta"]["from_epoch"], week["meta"]["to_epoch"]) == (1022, 1029)
    assert week["numbers"]["shared_fate"] == [22.2, 22.9]


def test_who_came_and_who_left():
    people = {"a": (ALWAYS, NEVER), "new": (range(10, DAYS), NEVER), "gone": (range(0, 9), range(9, DAYS)), "nap": ([d for d in ALWAYS if d != 14], [14]), "back": ([*range(0, 3), *range(17, DAYS)], range(3, 17))}
    every = network(people).finished()
    who = lambda week, kind: [x["vote"] for x in every[week][kind]]
    assert who("2026-W46", "came") == ["new"] and every["2026-W46"]["came"][0]["date"] == "2026-11-12" and not every["2026-W46"]["came"][0]["returns"]
    assert who("2026-W45", "left") == ["back"] and who("2026-W46", "left") == ["gone"]
    assert who("2026-W47", "came") == ["back"] and every["2026-W47"]["came"][0]["returns"]
    assert sum(who(w, kind).count("nap") for w in every for kind in ("came", "left")) == 0                      # off at the start of one epoch, even on a Monday
    for w in every.values():                                                                                   # the week adds up, whoever naps on a Monday
        assert w["numbers"]["there"][0] + len(w["came"]) - len(w["left"]) == w["numbers"]["there"][1]
    assert every["2026-W46"]["numbers"]["there"] == [3, 3] and every["2026-W47"]["numbers"]["there"] == [3, 4]


def test_every_departure_is_in_one_week_and_only_in_one():
    for last in range(3, 27):
        every = network({"a": (ALWAYS, NEVER), "gone": (range(0, last), range(last, DAYS))}).finished()
        assert sum(x["vote"] == "gone" for w in every.values() for x in w["left"]) == 1, last


def test_moves_commissions_and_outages_belong_to_their_week():
    record = {"a": {"commission": [[1003, 5, 0], [1010, 0, 7]], "mev_commission": []}}
    outage = {"start": (FIRST_DAY + timedelta(days=8)).timestamp(), "provider": "Host 1", "validators": 5, "of": 9, "votes": ["a"]}
    every = network({"a": (ALWAYS, NEVER)}, moves=[("a", 7), ("a", 8)], record=record, events=[outage]).finished()
    first, second = every["2026-W45"], every["2026-W46"]
    assert [m["epoch"] for m in first["moved"]] == [1007] and [m["epoch"] for m in second["moved"]] == [1008]
    assert first["moved"][0]["name"] == "Alice" and first["moved"][0]["stake_sol"] == 500 and first["moved"][0]["to"]["city"] == "Tokyo"
    assert [(c["from"], c["to"]) for c in first["commission"]] == [(5, 0)] and [(c["from"], c["to"]) for c in second["commission"]] == [(0, 7)]
    assert first["outages"] == [] and second["outages"][0]["provider"] == "Host 1" and "votes" not in second["outages"][0]


def test_who_has_won_and_who_has_lost_stake():
    shares = network({"a": (ALWAYS, NEVER)}).rolling()["shares"]["provider"]
    assert [(r["name"], r["change"]) for r in shares["up"]] == [("Host 2", 7)] and [(r["name"], r["change"]) for r in shares["down"]] == [("Host 1", -7)]


def test_the_list_of_weeks():
    listed = weeks.index(network({"a": (ALWAYS, NEVER)}, moves=[("a", 8)]).finished())["weeks"]
    assert [w["week"] for w in listed][:2] == ["2026-W48", "2026-W47"] and listed[2]["moved"] == 1 and listed[2]["came"] == 0
