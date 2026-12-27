"""What happens at a hosting provider, as a feed: on a made-up network where one epoch is a day."""

import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import host_feeds
from epochs import Cluster, Row

HERE, THERE, FAR = ("Host One", "DE", "Frankfurt am Main"), ("Host Two", "NL", "Amsterdam"), ("Host One", "JP", "Tokyo")
FIRST = datetime(2026, 11, 2, tzinfo=timezone.utc)
ATOM = {"a": "http://www.w3.org/2005/Atom"}


def network(days, people):
    """people: {vote: ({day: place}, stake)}"""
    c = SimpleNamespace(epochs=[1000 + d for d in range(days)], dates=[(FIRST + timedelta(days=d)).isoformat() for d in range(days)],
                        rows=[{v: Row(f"identity of {v}", f"{v} at {at[d]}", at[d], stake, "Agave", False, 5, 0) for v, (at, stake) in people.items() if d in at} for d in range(days)])
    c.stays = lambda vote: Cluster.stays(c, vote)
    Cluster.settle(c)
    return c


def spans(*parts):
    """(place, first day, last day), ... -> {day: place}"""
    return {d: place for place, a, b in parts for d in range(a, b + 1)}


PEOPLE = {"stays": (spans((HERE, 0, 19)), 2.0), "goes": (spans((HERE, 0, 9), (THERE, 10, 19)), 0.5), "new": (spans((HERE, 10, 19)), 0.004), "back": (spans((THERE, 0, 19)), 1.0),
          "closes": (spans((HERE, 0, 11)), 0.001), "visits": (spans((HERE, 0, 7), (THERE, 8, 8), (HERE, 9, 19)), 0.3), "last": (spans((HERE, 0, 18), (THERE, 19, 19)), 0.2),
          "old": (spans((HERE, 12, 19)), 0.1)}


def entries(xml):
    return [(e.find("a:id", ATOM).text.split("/", 1)[1], e.find("a:title", ATOM).text, e.find("a:content", ATOM).text) for e in ET.fromstring(xml).findall("a:entry", ATOM)]


def test_who_came_and_who_left():
    feeds = host_feeds.feeds(network(20, PEOPLE), {"goes": ("Alice", "1a2b")}, known={"old": []})
    assert set(feeds) == {"host-one", "host-two"}
    one, two = entries(feeds["host-one"]), entries(feeds["host-two"])
    assert one == [("host-one/left/1012", "1 validator left Host One, less than 0.01% of the stake of Solana", "clos...oses is not there any more\nEpoch 1012, 2026-11-14."),
                   ("host-one/came/1012", "1 validator came to Host One, 0.10% of the stake of Solana", "old...old, back after a pause, in Frankfurt am Main\nEpoch 1012, 2026-11-14."),
                   ("host-one/left/1010", "1 validator left Host One, 0.50% of the stake of Solana", "Alice to Host Two\nEpoch 1010, 2026-11-12."),
                   ("host-one/came/1010", "1 validator came to Host One, less than 0.01% of the stake of Solana", "new...new, new, in Frankfurt am Main\nEpoch 1010, 2026-11-12.")]
    assert two == [("host-two/came/1010", "1 validator came to Host Two, 0.50% of the stake of Solana", "Alice from Host One, in Amsterdam\nEpoch 1010, 2026-11-12.")]


def test_whoever_moved_with_the_last_epoch_is_told_when_the_next_one_begins():
    people = {**PEOPLE, "last": (spans((HERE, 0, 18), (THERE, 19, 20)), 0.2), "stays": (spans((HERE, 0, 20)), 2.0)}
    before, after = entries(host_feeds.feeds(network(20, people), {})["host-two"]), entries(host_feeds.feeds(network(21, people), {})["host-two"])
    assert [a for a in after if a not in before] == [("host-two/came/1019", "1 validator came to Host Two, 0.20% of the stake of Solana", "last...last from Host One, in Amsterdam\nEpoch 1019, 2026-11-21.")]
    assert all(b in after for b in before)                                                         # and what has been told stays as it was


def test_the_largest_are_named_first_and_not_all_of_many():
    people = {"stays": (spans((HERE, 0, 9)), 1.0), **{f"v{n:02}": (spans((THERE, 0, 4), (HERE, 5, 9)), n / 10) for n in range(15)}}
    (_, title, text), = [e for e in entries(host_feeds.feeds(network(10, people), {})["host-one"])]
    assert title == "15 validators came to Host One, 10.50% of the stake of Solana"
    assert text.split("\n")[0].startswith("v14...") and len(text.split("\n")) == host_feeds.NAMES + 2 and "\nand 3 more\n" in text


def test_a_common_outage():
    e = {"start": FIRST.timestamp(), "minutes": 31, "provider": "Host One", "validators": 5, "together": 5, "of": 9, "stake_pct": 1.5, "cities": [{"city": "Tokyo", "country_code": "JP", "validators": 5, "of": 6}]}
    two = {**e, "start": e["start"] + 86400, "minutes": 1, "validators": 7, "cities": e["cities"] + [{"city": "Osaka", "country_code": "JP", "validators": 2, "of": 3}], "announced": {"title": "Fire", "url": "https://status.example/1"}}
    rows = entries(host_feeds.feeds(network(5, {"stays": (spans((HERE, 0, 4)), 1.0)}), {}, outages=[e, two])["host-one"])
    assert rows[1][1:] == ("5 of 6 validators in Tokyo went dark together for 31 minutes", "2 November 2026, 00:00 UTC, 1.50% of the stake of Solana.")
    assert rows[0][1:] == ("7 validators went dark together for 1 minute", "3 November 2026, 00:00 UTC, 1.50% of the stake of Solana. 5 of 6 in Tokyo, 2 of 3 in Osaka.\nHost One wrote about it: Fire, https://status.example/1")


def test_when_many_leave_at_once():
    e = {"provider": "Host One", "start": FIRST.timestamp(), "end": FIRST.timestamp() + 9 * 3600, "left": {"validators": 21, "stake_pct": 10.21, "operators": 13}, "to": [{"provider": "Host Two", "validators": 20}],
         "away_a_day_later": {"validators": 18}}
    (_, title, text), = entries(host_feeds.feeds(network(5, {"stays": (spans((HERE, 0, 4)), 1.0)}), {}, departures=[e])["host-one"])
    assert title == "21 validators of 13 operators left within 9 hours, 10.21% of the stake of Solana" and text == "It began on 2 November 2026, 00:00 UTC. 20 to Host Two. A day later 18 were away still."


def test_work_on_a_place_with_validators():
    n = {"id": "x1", "provider": "Host One", "by": None, "kind": "maintenance", "part": "site", "title": "Power feed", "from": "2026-12-28T14:00+00:00", "to": "2026-12-28T20:00+00:00", "first_seen": "2026-12-20T09:41+00:00",
         "cities": [{"city": "Tokyo", "country_code": "JP"}], "validators": {"mainnet-beta": 1, "testnet": 3}, "url": "https://status.example/x1"}
    others = [{**n, "id": "x2", "part": "rack"}, {**n, "id": "x3", "kind": "incident"}, {**n, "id": "x4", "validators": {"testnet": 3}}, {**n, "id": "x5", "provider": "Host Nine"}]
    xml = host_feeds.feeds(network(5, {"stays": (spans((HERE, 0, 4)), 1.0)}), {}, notices=[n, *others])["host-one"]
    assert entries(xml) == [("host-one/work/x1", "Work announced in Tokyo, 28 December, 14:00 to 20:00 UTC", "Power feed. 1 validator of mainnet stands there.\nhttps://status.example/x1")]
    assert "<updated>2026-12-20T09:41:00+00:00</updated>" in xml


def test_every_date_is_one_that_a_reader_understands():
    for xml in host_feeds.feeds(network(20, PEOPLE), {}).values():
        dates = re.findall(r"<updated>([^<]+)</updated>", xml)
        assert dates and all(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00", d) for d in dates) and dates[0] == max(dates)
        assert 'href="https://sonda.network/datacenter/?provider=host-' in xml
