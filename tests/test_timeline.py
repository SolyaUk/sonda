"""What has happened to a validator, one line for each event, and the feed that anybody can follow."""

import xml.etree.ElementTree as ET
from datetime import date, timedelta
from types import SimpleNamespace

import stake_sources
import timeline
from epochs import Row

ATOM = "{http://www.w3.org/2005/Atom}"
FRANKFURT, WARSAW, TOKYO = ("Host 1", "DE", "Frankfurt am Main"), ("Host 1", "PL", "Warsaw"), ("Host 2", "JP", "Tokyo")
DATES = {e: (date(2026, 11, 2) + timedelta(days=e - 1000)).isoformat() for e in range(1000, 1010)}          # one epoch is a day


def noon(epoch):
    d = date.fromisoformat(DATES[epoch])
    return (d - date(1970, 1, 1)).days * 86400 + 43200


def network(software=None, votes=("a",)):
    """software: {vote: [(client, version), ...]}, one for each epoch"""
    software = software or {}
    rows = [{v: Row(f"identity of {v}", "192.0.2.1", FRANKFURT, 50.0, software[v][i][0] if v in software else "Agave", False, 5, 0) for v in votes} for i in range(len(DATES))]
    snaps = [{"validator_locations": [{"vote": v, "id": f"identity of {v}", "version": software[v][i][1] if v in software else "4.5.0"} for v in votes]} for i in range(len(DATES))]
    return SimpleNamespace(epochs=list(DATES), rows=rows, snaps=snaps, dates=[f"{d}T00:00:00+00:00" for d in DATES.values()], homes=[{v: r.place for v, r in x.items()} for x in rows])


def story(vote="a", cluster=None, stays=None, record=None, outages=(), **more):
    every = timeline.build(cluster or network(), DATES, stays or {}, {"validators": record or {}}, {"events": list(outages)}, **more)
    return [(e, kind, text) for _, e, kind, text in every[vote]]


def test_moves_say_what_has_changed():
    stays = {"a": [(1000, 1002, FRANKFURT), (1003, 1005, WARSAW), (1006, 1007, TOKYO), (1008, 1009, ("Host 3", "JP", "Tokyo"))]}
    assert story(stays=stays) == [
        (1008, "moved", "Changed the host in Tokyo, from Host 2 to Host 3"),
        (1006, "moved", "Moved from Host 1 in Warsaw to Host 2 in Tokyo"),
        (1003, "moved", "Moved from Frankfurt am Main to Warsaw, at Host 1")]                # it was there when the record began, so nothing about a first time


def test_who_goes_back_has_not_moved():
    other = ("Host 3", "JP", "Tokyo")
    stays = {"a": [(1000, 1001, FRANKFURT), (1002, 1003, WARSAW), (1004, 1005, FRANKFURT), (1006, 1006, TOKYO), (1007, 1007, other), (1008, 1008, TOKYO), (1009, 1009, WARSAW)]}
    assert [text for _, _, text in reversed(story(stays=stays))] == [
        "Moved from Frankfurt am Main to Warsaw, at Host 1", "Went back from Warsaw to Frankfurt am Main, at Host 1", "Moved from Host 1 in Frankfurt am Main to Host 2 in Tokyo",
        "Changed the host in Tokyo, from Host 2 to Host 3", "Went back to Host 2 in Tokyo, from Host 3", "Went back from Host 2 in Tokyo to Host 1 in Warsaw"]


def test_the_first_epoch_on_the_other_server_is_not_a_move_yet():
    here = {"a": [(1000, 1008, WARSAW), (1009, 1009, TOKYO)]}
    assert story(stays=here)[0] == (1009, "moved", "Moved from Host 1 in Warsaw to Host 2 in Tokyo")
    assert story(stays=here, on_its_own={"a"})[0] == (1009, "moved", "Went over to its other server, at Host 2 in Tokyo")
    settled = {"a": [(1000, 1007, WARSAW), (1008, 1009, TOKYO)]}
    assert story(stays=settled, on_its_own={"a"})[0] == (1008, "moved", "Moved from Host 1 in Warsaw to Host 2 in Tokyo")
    back = {"a": [(1000, 1003, TOKYO), (1004, 1008, WARSAW), (1009, 1009, TOKYO)]}
    assert story(stays=back, on_its_own={"a"})[0] == (1009, "moved", "Went back from Host 1 in Warsaw to Host 2 in Tokyo")


def test_a_newcomer():
    assert story(stays={"a": [(1004, 1009, TOKYO)]}) == [(1004, "first", "Seen for the first time, at Host 2 in Tokyo")]


def test_commissions():
    record = {"a": {"commission": [[1002, 5, 0], [1005, 0, 7]], "mev_commission": [[1005, 10, 0]]}}
    assert story(record=record) == [
        (1005, "commission", "Raised the commission from 0% to 7%, for the rewards of epoch 1007 and later"),
        (1005, "mev_commission", "Lowered the commission on MEV from 10% to 0%"),
        (1002, "commission", "Lowered the commission from 5% to 0%, for the rewards of epoch 1004 and later")]


def test_before_june_2026_a_new_commission_counted_at_once():
    assert timeline.commission([[989, 5, 0]], "commission") == [(989, "commission", "Lowered the commission from 5% to 0%")]


def test_a_common_outage_is_told_once_and_a_blink_not_at_all():
    record = {"a": {"outages": [[noon(1003) + 60, 42], [noon(1005), 25], [noon(1006), 4]]}}
    outage = {"start": noon(1003), "provider": "Host 1", "validators": 5, "votes": ["a", "b"]}
    assert story(record=record, outages=[outage]) == [
        (1005, "dark", "Did not vote for 25 minutes"), (1003, "outage", "Did not vote for 42 minutes, together with 4 others at Host 1")]


def test_software():
    versions = [("Agave", "4.4.0")] * 3 + [("Agave", "4.5.0")] * 2 + [("Agave", "4.4.0")] * 2 + [("JitoBAM", "4.5.1")] * 3
    assert story(cluster=network({"a": versions})) == [
        (1007, "software", "Switched from Agave 4.4.0 to Jito with BAM 4.5.1"), (1005, "software", "Went back from 4.5.0 to 4.4.0"), (1003, "software", "Updated from 4.4.0 to 4.5.0")]


def test_a_client_without_a_name_is_updated_too():
    """A node can announce a number that is in no list yet: its release is known all the same."""
    assert story(cluster=network({"a": [("Unknown", "4.5.0")] * 3 + [("Unknown", "4.5.2")] * 7})) == [(1003, "software", "Updated from 4.5.0 to 4.5.2")]
    versions = [("Agave", "4.5.0")] * 2 + [("Unknown", "4.5.0")] * 2 + [("Agave", "4.5.0")] * 2 + [("Unknown", "4.5.0")] * 2 + [("JitoBAM", "4.5.0")] * 2
    assert story(cluster=network({"a": versions})) == [(1008, "software", "Switched from Agave 4.5.0 to Jito with BAM 4.5.0")]


def test_one_epoch_on_a_spare_server_is_not_an_update():
    versions = [("Agave", "4.5.0")] * 4 + [("Frankendancer", "0.911.40500")] + [("Agave", "4.5.0")] * 5
    assert story(cluster=network({"a": versions})) == []


def test_the_program_of_the_foundation():
    day = lambda e: f"{DATES[e]}T08:00:00+00:00"
    states = {"identity of a": [(day(1000), "TestnetOnboarded"), (day(1002), None), (day(1003), "Approved"), (day(1004), None), (day(1005), "Approved"), (day(1007), "Rejected")]}
    assert story(states=states) == [
        (1007, "program", "Left the delegation program of the Solana Foundation"), (1003, "program", "Accepted into the delegation program of the Solana Foundation")]


def test_when_the_foundation_began_and_stopped():
    told = lambda *sol: story(given={"a": list(zip(DATES, sol))})
    assert told(0, 0, 5000, 5100, 5200, 5200, 40, 0, 0, 0) == [
        (1006, "stake", "The Solana Foundation stopped delegating, it had given 5,200 SOL"), (1002, "stake", "The Solana Foundation began to delegate, 5,000 SOL")]
    assert told(*[900] * 10) == []                                                               # too little to speak of
    assert told(0, 9000, 0, 0, 0, 0, 0, 0, 0, 0) == []                                           # one epoch alone may be a slip
    assert told(*[7000] * 10) == [] and told(7000) == []                                         # there all the time


def test_what_the_foundation_gave():
    files = [(1000 + i, {"a": [9000, 1, {"FOUNDATION": 100, "FOUNDATION_2": 50, "JITO": 5000}], "b": [9000, 1, {"JITO": 5000}], "gone": [1, 1, {"FOUNDATION": 1}]}) for i in range(3)]
    assert stake_sources.of_foundation(files, {"a", "b"}) == {"a": [(1000, 150), (1001, 150), (1002, 150)]}


def test_what_an_operator_wants_to_know_in_time():
    gate = {"id": "gate 1", "simds": ["0999"], "title": "A rule", "waits": True, "min": {"agave": "4.6.0", "firedancer": "26.12.0"}}
    sure = {"vote_account": "sure", "version": "4.6.0", "client_type": "Agave", "ticket": {"paid": True, "epochs": 9, "of": 7, "topped_up": 0}, "upgrades": {"misses": []},
            "pool_ranks": {"jito": {"in_set": True, "next": {"at_scoring": {"place": True, "rank": 3}}}}}
    late = {"vote_account": "late", "version": "4.5.0", "client_type": "Agave", "ticket": {"paid": True, "epochs": 1, "of": 7, "topped_up": 0}, "upgrades": {"misses": ["gate 1"]},
            "pool_ranks": {"jito": {"in_set": True, "next": {"at_scoring": {"place": False, "rank": 260}}}}}
    told = timeline.warnings([sure, late, {**late, "vote_account": "gone", "delinquent": True}], {"queue": [gate]}, (1010, 250))
    assert list(told) == ["late"] and sorted(told["late"]) == ["gate gate 1", "jito 1010", "ticket"]
    assert "1 more epoch," in told["late"]["ticket"] and "it needs Agave 4.6.0" in told["late"]["gate gate 1"] and "number 260, and there are 250 places" in told["late"]["jito 1010"]
    assert timeline.warnings([late], {"queue": [{**gate, "waits": False}]}, None)["late"].keys() == {"ticket"}
    assert not timeline.warnings([{**late, "ticket": {**late["ticket"], "topped_up": 1}}], None, None)                        # somebody looks after it


def test_when_the_stake_of_a_lost_place_goes():
    def told(**more):
        r = {"vote_account": "late", "pool_ranks": {"jito": {"in_set": True, "next": {"at_scoring": {"place": False, "rank": 260, **more}}}}}
        return timeline.warnings([r], None, (1010, 250))["late"]["jito 1010"].partition("250 places")[2]
    assert told() == "" and told(leaves=[1010, 1020]) == ". Its stake would go right after it"
    assert told(leaves=[1030, 1030]) == ". Its stake would follow after the scoring of epoch 1030, because every time only the lowest scores give theirs back"
    assert told(back=1140) == ". It would win one back at the scoring of epoch 1140, before its stake is taken"


def test_what_the_provider_has_announced():
    at = lambda vote, city, country="NL", provider="TeraSwitch", **more: {"vote_account": vote, "geolocation": {"provider": provider, "country_code": country, "city": city, "metro": None}, **more}
    here = [at("a", "Amsterdam"), at("b", "Amsterdam", provider="OVHcloud"), at("c", "Tokyo", "JP"), at("dark", "Amsterdam", delinquent=True)]
    work = {"id": "x1", "provider": "TeraSwitch", "kind": "maintenance", "state": "ahead", "part": "site", "title": "AMS3 - Network Maintenance", "from": "2026-12-28T14:00+00:00", "to": "2026-12-28T20:00+00:00",
            "cities": [{"city": "Amsterdam", "country_code": "NL"}]}
    told = lambda *notices: timeline.warnings(here, None, None, notices, "2026-12-26")
    assert told(work) == {"a": {"work x1 2026-12-28T14:00+00:00": "TeraSwitch has announced work in Amsterdam for 28 December, 14:00 to 20:00 UTC: AMS3 - Network Maintenance"}}
    assert not told({**work, "part": "rack"}) and not told({**work, "part": "service"}) and not told({**work, "cities": []}) and not told({**work, "state": "over"})
    assert not told({**work, "from": "2027-01-20T14:00+00:00"})                                                              # too early to say
    assert set(told({**work, "kind": "incident", "state": "now", "cities": [], "part": "service", "warning": "Change your passwords"})) == {"a", "c"}
    assert timeline.span_of_time("2027-01-05T21:30+00:00", "2027-01-06T05:30+00:00") == "5 January, 21:30, to 6 January, 05:30 UTC"


def test_a_warning_is_given_once():
    notes = {}
    for epoch in range(1000, 1007):
        timeline.noted(notes, DATES[epoch], epoch, {"a": {"ticket": f"in {epoch}", "jito 1010": f"in {epoch}"}} if epoch != 1003 else {})
    assert [(e, key) for _, e, key, _ in notes["a"]] == [(1000, "ticket"), (1000, "jito 1010"), (1005, "ticket")]
    assert (1000, "warning", "in 1000") in story(notes=notes)


def test_the_feed():
    stays = {"a": [(1000, 1007, FRANKFURT), (1008, 1009, TOKYO)]}
    events = timeline.build(network(), DATES, stays, {"validators": {"a": {"commission": [[1008, 5, 0]]}}}, {"events": []})
    doc = timeline.documents(events, {"a": ("Alice & Bob <3", None)})["a"]
    assert doc["fields"] == ["date", "epoch", "kind", "text"] and doc["name"] == "Alice & Bob <3" and [e[2] for e in doc["events"]] == ["moved", "commission"]
    feed = ET.fromstring(timeline.feed(doc, DATES))
    entries = [(e.find(ATOM + "title").text, e.find(ATOM + "updated").text[:10]) for e in feed.findall(ATOM + "entry")]
    assert entries == [("Moved from Host 1 in Frankfurt am Main to Host 2 in Tokyo", DATES[1009]),                                  # both are known one epoch later
                       ("Lowered the commission from 5% to 0%, for the rewards of epoch 1010 and later", DATES[1009])]
    assert feed.find(ATOM + "updated").text[:10] == DATES[1009] and feed.find(ATOM + "title").text.startswith("Alice & Bob <3")


def test_an_empty_feed_is_still_a_feed():
    doc = timeline.documents({"a" * 44: []}, {})["a" * 44]
    feed = ET.fromstring(timeline.feed(doc, DATES))
    assert feed.find(ATOM + "title").text.startswith("aaaaaa...aaaa") and not feed.findall(ATOM + "entry")


def test_the_numbers_of_entries_do_not_change_when_new_ones_arrive():
    ids = lambda rows: {e.find(ATOM + "title").text: e.find(ATOM + "id").text for e in ET.fromstring(timeline.feed({"vote": "a" * 44, "name": None, "events": rows}, DATES)).findall(ATOM + "entry")}
    old = [["2026-11-03", 1001, "dark", "second"], ["2026-11-03", 1001, "dark", "first"]]
    before, after = ids(old), ids([["2026-11-04", 1002, "dark", "third"], *old])
    assert len(set(after.values())) == 3 and all(after[k] == v for k, v in before.items())


def test_servers_that_do_not_hear_each_other():
    lost = {"lost_pct": 2.516, "leaders": 3, "cost_sol": 6.701, "by": [{"vote": "LEADER", "lost": 100, "of": 100}]}
    left = {"turns": 60, "pct": 0.87, "validators": 1, "cost_sol": 0.02, "whose": [{"vote": "UnknownVote", "lost": 240, "of": 240}]}
    record = lambda vote, name, **votes: {"vote_account": vote, "name": name, "votes": {"previous": {"epoch": 1125, "unheard": None, "leaves_out": None, **votes}}}
    small = {**lost, "lost_pct": 0.05}
    found = timeline.warnings([record("A", "One", unheard=lost), record("LEADER", "The Leader", leaves_out=left), record("C", "Three", unheard=small), {"vote_account": "D"}], None, None)
    assert found == {"A": {"unheard LEADER": "In epoch 1125 its votes were missing in the blocks of The Leader and 2 others: 2.5% of all its votes, about 6.7 SOL. "
                                             "These servers do not hear each other. The reason can be a firewall, the route between them or an old identity"},
                     "LEADER": {"leaves out UnknownVote": "In epoch 1125 the votes of UnknownV were missing in its own blocks: 0.9% of all votes by stake. A leader is paid for every vote in its blocks"}}
    several = {**lost, "leaders": 2, "by": [{"vote": "X", "lost": 8, "of": 8}, {"vote": "Y", "lost": 8, "of": 8}]}
    there = [{"vote_account": v, "name": v, "geolocation": {"provider": "Example Host"}} for v in "XY"]
    assert "in the blocks of X and 1 other, all at Example Host: 2.5%" in timeline.warnings([record("A", "One", unheard=several), *there], None, None)["A"]["unheard X"]
    since = lambda *epochs: timeline.warnings([record("A", "One", unheard={**lost, "leaders": len(epochs), "by": [
        {"vote": f"L{k}", "lost": 100, "of": 100, "since_epoch": e, "since_exact": exact} for k, (e, exact) in enumerate(epochs)]})], None, None)["A"]["unheard L0"]
    assert "do not hear each other since epoch 1121. The" in since((1121, True)) and "do not hear each other since epoch 1121. The" in since((1121, True), (1121, True))
    for unknown in ([(1121, False)], [(1125, True)], [(1121, True), (1123, True)]):                 # it was so before we looked; it is new; each has its own day
        assert "do not hear each other. The" in since(*unknown)


def test_on_which_side_to_look_when_servers_do_not_hear_each_other():
    """Who has the trouble with many servers is the common point of all these pairs."""
    def said(pairs, homes):
        """pairs: [(who is not heard, by whom)], what is said to the first one of them"""
        others, records = {}, []
        for v, u in pairs:
            others.setdefault(v, set()).add(u); others.setdefault(u, set()).add(v)
        for v in others:
            by = [{"vote": u, "lost": 100, "of": 100, "partners": len(others[u])} for w, u in pairs if w == v]
            whose = [{"vote": w, "lost": 100, "of": 100, "partners": len(others[w])} for w, u in pairs if u == v]
            lost = {"lost_pct": 1.5, "leaders": len(by), "cost_sol": 1.0, "partners": len(others[v]), "by": by} if by else None
            records.append({"vote_account": v, "geolocation": {"provider": homes.get(v)},
                            "votes": {"previous": {"epoch": 1125, "unheard": lost, "leaves_out": {"turns": 9, "pct": 0.0, "validators": len(whose), "partners": len(others[v]), "whose": whose}}}})
        return next(t for k, t in timeline.warnings(records, None, None)[pairs[0][0]].items() if k.startswith("unheard")).split("do not hear each other. ")[1]
    hub = [("a", "HUB"), ("b", "HUB"), ("c", "HUB"), ("HUB", "d")]
    each = {v: f"Host {v}" for v in "abcdxy"}
    assert said(hub, each) == "The other one has this with 3 more servers, so the reason is most likely over there"
    assert said([("HUB", v) for v in "abcd"], {**each, "HUB": "Host"}).startswith("It has this with 4 servers, so look on its own side first: a firewall")
    group = [(v, u) for v in "abc" for u in "xy"]
    assert said(group, {**dict.fromkeys("abc", "One Host"), **dict.fromkeys("xy", "Another")}) == "6 pairs of servers at One Host and Another have this, so the reason is most likely on the way between the two networks"
    assert said(group, dict.fromkeys("abcxy", "One Host")) == "6 pairs of servers at One Host have this, so ask the provider first"
    assert said([("a", "x"), ("a", "y"), ("b", "c")], each) == said([("a", "x")], {}) == "The reason can be a firewall, the route between them or an old identity"


def test_what_the_operator_should_know_today():
    ticket = {"paid": True, "epochs": 1, "of": 5, "topped_up": 0, "topped_up_now": False}
    metrics = {"upgrades": {"queue": [{"id": "G", "simds": ["0550"], "title": "a rule", "waits": True, "min": {"agave": "4.5.0"}}]}, "pools": {"pools": {"jito": {"next": {"scoring_epoch": 1130, "places": 250}}}}}
    a = {"vote_account": "A", "ticket": ticket, "upgrades": {"misses": ["G"]}, "client_type": "Agave", "version": "4.4.1", "pool_ranks": {"jito": {"in_set": True, "next": {"at_scoring": {"place": False, "rank": 301}}}}}
    b = {"vote_account": "B", "version": "4.5.2", "client_type": "Agave", "geolocation": {"provider": "Example Host", "country_code": "DE", "city": "Frankfurt am Main"}}
    work = {"id": "1", "provider": "Example Host", "kind": "maintenance", "state": "ahead", "part": "site", "title": "Core Switch", "cities": [{"country_code": "DE", "city": "Frankfurt am Main"}],
            "from": "2026-12-28T22:00+00:00", "to": "2026-12-29T02:00+00:00"}
    found = timeline.to_do(timeline.of_today([a, b, {"vote_account": "C"}], metrics, [work], "2026-12-26"))
    assert set(found) == {"A", "B"} and [x["kind"] for x in found["A"]] == ["ticket", "upgrade", "pool"]          # what cannot wait comes first
    assert found["B"] == [{"kind": "maintenance", "text": "Example Host has announced work in Frankfurt am Main for 28 December, 22:00, to 29 December, 02:00 UTC: Core Switch"}]
    began, out = 1798245554, {"vote_account": "D", "delinquent": True}                                # 26 December, 00:39 UTC: the beginning of the epoch
    since = lambda now, before, last: timeline.to_do(timeline.silent([{**out, "votes": {"outages": now, "previous": {"outages": before}}, "uptime": {"last_outage": last}}]))["D"][0]
    long = [began - 93000, began - 20, 400000]                                                       # all of the epoch before
    assert since([[began + 600, began + 1200, 2000]], [], [began - 90000, 5]) == {"kind": "offline", "text": "It has not voted since 26 December, 00:49 UTC"}
    assert since([[began, began + 1200, 5000]], [[began - 66480, began - 20, 300000]], [began - 66480, 1108])["text"] == "It has not voted since 25 December, 06:11 UTC"
    assert since([[began, began + 1200, 5000]], [long], [began - 19 * 86400, 26640])["text"] == "It has not voted since 7 December, 00:39 UTC"        # half a day of it nobody watched
    assert since([[began, began + 1200, 5000]], [long], [began - 9 * 86400, 5])["text"] == "It has not voted since 24 December, 22:49 UTC"             # that was another one
    assert timeline.silent([out, {"vote_account": "E"}]) == {"D": {"offline": "It does not vote"}}
    keys = {key.split()[0] for texts in timeline.of_today([a, b], metrics, [work], "2026-12-26").values() for key in texts}
    assert keys <= set(timeline.ABOUT)                                                               # a new kind of warning needs its place in the list
