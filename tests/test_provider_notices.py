"""What providers announce: when, where, and whether a validator there would notice."""

import json
from collections import Counter
from datetime import datetime, timezone

import pytest

import calendar_feed
import provider_notices as notices
import timeline

NOW = datetime(2026, 12, 26, 1, 0, tzinfo=timezone.utc)
HOMES = {"TeraSwitch": {("NL", "Amsterdam"): Counter({"mainnet-beta": 21, "testnet": 9}), ("JP", "Tokyo"): Counter({"mainnet-beta": 14}), ("SG", "Singapore"): Counter({"mainnet-beta": 6})},
         "OVHcloud": {("DE", "Frankfurt am Main"): Counter({"mainnet-beta": 12}), ("PL", "Warsaw"): Counter({"mainnet-beta": 1})},
         "Cherry Servers": {("LT", "Šiauliai"): Counter({"mainnet-beta": 30}), ("NL", "Amsterdam"): Counter({"mainnet-beta": 7})},
         "Latitude.sh": {("BR", "São Paulo"): Counter({"mainnet-beta": 4})},
         "Edgevana": {("US", "Atlanta"): Counter({"mainnet-beta": 2}), ("SG", "Singapore"): Counter({"mainnet-beta": 2, "testnet": 1})}}


def entry(title, content, link="https://www.teraswitchstatus.com/incidents/abc123", published="2026-12-16T20:56:36Z", updated="2026-12-16T20:56:36Z"):
    content = content.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return (f'<entry><id>tag:x,2005:Incident/1</id><published>{published}</published><updated>{updated}</updated><link rel="alternate" type="text/html" href="{link}"/>'
            f'<title>{title}</title><content type="html">{content}</content></entry>')


def feed(*entries):
    return f'<?xml version="1.0" encoding="UTF-8"?><feed xml:lang="en-US" xmlns="http://www.w3.org/2005/Atom"><title>Status</title>{"".join(entries)}</feed>'


def update(month, day, time, word, text="..."):
    return f"<p><small>{month} <var data-var='date'>{day}</var>, <var data-var='time'>{time}</var> UTC</small><br /><strong>{word}</strong> - {text}</p>"


@pytest.fixture
def places():
    return notices.Places(HOMES)


def test_work_that_is_done(places):
    text = feed(entry("AMS3 - Network Maintenance", update("Dec", 16, "20:56", "Completed") + update("Dec", 16, "14:00", "In progress") + update("Dec", 14, "18:03", "Scheduled")))
    n = notices.read("TeraSwitch", places, lambda url: text, NOW)["abc123"]
    assert (n["kind"], n["part"], n["from"], n["to"], n["over"]) == ("maintenance", "site", "2026-12-16T14:00+00:00", "2026-12-16T20:56+00:00", True)
    assert n["cities"] == [{"city": "Amsterdam", "country_code": "NL"}] and notices.state(n, "2026-12-16T15:00+00:00") == "over"


@pytest.mark.parametrize("words, begin, end", [
    ("Jan <var data-var='date'>13</var>, 2027, <var data-var='time'>09:30</var> - <var data-var='time'>11:00</var> UTC", "2027-01-13T09:30+00:00", "2027-01-13T11:00+00:00"),
    ("Jan <var data-var='date'> 5</var>, 2027, <var data-var='time'>21:30</var>&nbsp;UTC - Jan <var data-var='date'> 6</var>, 2027, <var data-var='time'>05:30</var>&nbsp;UTC", "2027-01-05T21:30+00:00", "2027-01-06T05:30+00:00"),
    ("Dec <var data-var='date'>28</var>, <var data-var='time'>14:00</var> - <var data-var='time'>20:00</var> UTC", "2026-12-28T14:00+00:00", "2026-12-28T20:00+00:00"),
    ("Dec <var data-var='date'>31</var>, <var data-var='time'>23:00</var> - Jan <var data-var='date'> 1</var>, <var data-var='time'>02:00</var> CET", "2026-12-31T22:00+00:00", "2027-01-01T01:00+00:00")])
def test_work_that_is_planned(places, words, begin, end):
    text = feed(entry("[WAW1][Dedicated Servers] - Rack W01B14 maintenance notification", f"<p><strong>THIS IS A SCHEDULED EVENT {words}</strong></p>" + update("Dec", 8, "21:00", "Scheduled"), updated="2026-12-08T21:00:57Z"))
    n = notices.read("OVHcloud", places, lambda url: text, NOW)["abc123"]
    assert (n["from"], n["to"], n["part"], n["over"]) == (begin, end, "rack", False) and notices.state(n, NOW.isoformat(timespec="minutes")) == "ahead"
    assert n["cities"] == [{"city": "Warsaw", "country_code": "PL"}]


def test_trouble_without_an_end(places):
    text = feed(entry("TYO2 / SGP2 - Internet Connectivity Loss", update("Dec", 25, "23:20", "Identified") + update("Dec", 25, "22:58", "Investigating"), updated="2026-12-25T23:20:00Z"))
    n = notices.read("TeraSwitch", places, lambda url: text, NOW)["abc123"]
    assert (n["kind"], n["from"], n["to"], notices.state(n, "2026-12-26T01:00+00:00")) == ("incident", "2026-12-25T22:58+00:00", None, "now")
    assert [c["city"] for c in n["cities"]] == ["Tokyo", "Singapore"]


def test_a_feed_of_another_kind_and_a_note_of_ours(places):
    """Latitude.sh, December 2026: a summary in place of a content, a link without a kind, and only the last update, so the beginning is known only from its page"""
    link = "https://status.latitude.sh/#a723910e-3e09-4c11-b727-e16b53f2265f"
    text = feed(f'<entry><title type="html"><![CDATA[Service degradation identified]]></title><id>{link}</id><link href="{link}"/><updated>2026-12-24T23:37:26.416Z</updated>'
                '<summary type="html"><![CDATA[<p><small>Dec 24, 2026, 23:37 UTC</small><br><strong>Monitoring</strong> - The platform is being rebuilt.</p>]]></summary></entry>')
    seen = notices.remember({}, "Latitude.sh", notices.read("Latitude.sh", places, lambda url: text, NOW), "2026-12-26T01:00+00:00")
    by_hand = json.loads((notices.HERE / "notices_by_hand.json").read_text())
    n = notices.document(seen, {}, places, by_hand, "2026-12-26T01:00+00:00")["notices"][0]
    assert (n["state"], n["from"], n["part"], n["validators"]) == ("now", "2026-12-07T15:16+00:00", "service", {"mainnet-beta": 4}) and "cannot be ordered" in n["note"]
    over = notices.remember(seen, "Latitude.sh", notices.read("Latitude.sh", places, lambda url: text.replace("Monitoring", "Resolved"), NOW), "2026-12-27T01:00+00:00")
    assert notices.document(over, {}, places, by_hand, "2026-12-27T01:00+00:00")["notices"][0]["note"] is None                  # and the note goes with it


def test_status_io(places):
    item = {"_id": "6b22", "name": "Access Switch Uplink Capacity Upgrade - LT Module 6, Rack 46", "datetime_open": "2026-12-16T07:49:01.402Z", "datetime_planned_start": "2027-01-12T08:00:00.000Z",
            "datetime_planned_end": "2027-01-12T09:00:00.000Z", "messages": [], "containers_affected": [{"name": "Lithuania", "_id": "1"}], "components_affected": [{"name": "Network", "_id": "2"}]}
    doc = lambda **more: json.dumps({"result": {"incidents": [], "maintenance": {"active": [], "upcoming": [item]}, **more}})
    n = notices.read("Cherry Servers", places, lambda url: doc(), NOW)["6b22"]
    assert (n["from"], n["to"], n["part"], n["cities"]) == ("2027-01-12T08:00+00:00", "2027-01-12T09:00+00:00", "rack", [{"city": "Šiauliai", "country_code": "LT"}])
    assert n["url"] == "https://status.cherryservers.com/pages/maintenance/5a7d5ffb7f1f9904e159a3de/6b22"
    named = {**item, "name": "Power feed maintenance"}
    n = notices.read("Cherry Servers", places, lambda url: doc(maintenance={"active": [named], "upcoming": []}), NOW)["6b22"]
    assert n["part"] == "site" and n["cities"] == [{"city": "Šiauliai", "country_code": "LT"}]                                   # from the name of the place


def test_what_is_called_off_and_what_ends_without_a_word(places):
    ahead = {"id": "a", "provider": "Cherry Servers", "kind": "maintenance", "part": "site", "title": "A", "from": "2027-01-12T08:00+00:00", "to": "2027-01-12T09:00+00:00", "over": False, "cities": [], "url": ""}
    trouble = {**ahead, "id": "b", "kind": "incident", "from": "2026-12-25T10:00+00:00", "to": None}
    seen = notices.remember({}, "Cherry Servers", {"a": dict(ahead), "b": dict(trouble)}, "2026-12-26T01:00+00:00")
    assert seen["Cherry Servers"]["a"]["first_seen"] == "2026-12-26T01:00+00:00"
    notices.remember(seen, "Cherry Servers", {}, "2026-12-26T02:00+00:00")
    assert set(seen["Cherry Servers"]) == {"b"} and seen["Cherry Servers"]["b"]["over"] and seen["Cherry Servers"]["b"]["to"] == "2026-12-26T02:00+00:00"


def test_a_long_feed_does_not_reach_back_to_everything(places):
    row = lambda k, begin: {"id": k, "provider": "TeraSwitch", "kind": "incident", "part": "site", "title": k, "from": begin, "to": None, "over": False, "cities": [], "url": ""}
    seen = notices.remember({}, "TeraSwitch", {"old": row("old", "2026-10-01T00:00+00:00"), "new": row("new", "2026-12-20T00:00+00:00")}, "2026-12-26T01:00+00:00")
    notices.remember(seen, "TeraSwitch", {str(k): row(str(k), f"2026-12-{k:02d}T00:00+00:00") for k in range(1, 26)}, "2026-12-26T02:00+00:00")
    assert not seen["TeraSwitch"]["old"]["over"] and seen["TeraSwitch"]["new"]["over"]


@pytest.mark.parametrize("title, what", [("AMS3 - Network Maintenance", "site"), ("[BHS/GRA][Network] - Game network protection maintenance notification", "site"), ("Power feed maintenance", "site"),
                                          ("TYO2 - Network Connectivity Issues with R102 Compute Rack", "rack"), ("Backbone - New York to London Detour", "backbone"), ("DUB1/DUB2 - Network connectivity issue - backbone loss", "site"),
                                          ("Teraswitch Portal / API - Scheduled Maintenance", "service"), ("[EU/CA/US][Virtual Private Servers] - FreeBSD 14.3 image end of life", "service"),
                                          ("Object Storage maintenance", "service"), ("[RBX8][Network] - Rack R804R15 maintenance notification", "rack"), ("[RBX4][Dedicated Servers] - Servers relocation maintenance notification", "site"), ("Internet Outage Event at Multiple Sites", "site")])
def test_whether_a_server_would_notice(title, what):
    assert notices.part(title) == what


@pytest.mark.parametrize("title, cities", [("DUB1/DUB2 - Network connectivity issue - backbone loss", ["Dublin"]), ("Traffic detour - LON/DUB/EWR/NY undersea fiber cable offline", ["London", "Dublin", "New York"]),
                                            ("SGP2 - Internet Connectivity Loss", ["Singapore"]), ("Global - Internet Instability", []), ("Backbone - Seattle to Tokyo Detour", ["Seattle", "Tokyo"]),
                                            ("Scheduled repair in S\u00e3o Paulo", ["S\u00e3o Paulo"]), ("Frankfurt - Core Layer Maintenance", ["Frankfurt am Main"]), ("The API is slow, all is well in IT", [])])
def test_which_places_a_title_names(places, title, cities):
    assert [city for _, city in places.named("TeraSwitch", title)] == cities


def test_the_order_of_the_document(places):
    row = lambda key, kind, begin, end, over=False: {"id": key, "provider": "TeraSwitch", "kind": kind, "part": "site", "title": key, "from": begin, "to": end, "over": over, "cities": [], "url": "", "changed": ""}
    seen = {"TeraSwitch": {r["id"]: r for r in (row("later", "maintenance", "2027-01-20T00:00+00:00", "2027-01-20T01:00+00:00"), row("soon", "maintenance", "2026-12-28T00:00+00:00", "2026-12-28T01:00+00:00"),
                                                row("open", "incident", "2026-12-25T00:00+00:00", None), row("was", "incident", "2026-12-20T00:00+00:00", "2026-12-20T01:00+00:00", True),
                                                row("long ago", "incident", "2026-08-12T00:00+00:00", "2026-08-12T01:00+00:00", True), row("passed", "maintenance", "2026-12-24T00:00+00:00", "2026-12-24T01:00+00:00"))}}
    doc = notices.document(seen, {}, places, {}, "2026-12-26T01:00+00:00")
    assert [(n["id"], n["state"]) for n in doc["notices"]] == [("open", "now"), ("soon", "ahead"), ("later", "ahead"), ("passed", "over"), ("was", "over")]
    assert doc["notices"][0]["validators"] == {"mainnet-beta": 41, "testnet": 9}                                                    # no place named: all of the provider


def alert(subject, message, key="c239ab44-37f1", region="atl", status="ongoing", said="2026-12-16T19:09:46+00:00", more=()):
    """As https://status.vultr.com/alerts.json gives it"""
    return {"id": key, "region": region, "subject": subject, "start_date": said, "updated_at": "", "status": status, "entries": [{"updated_at": said, "message": message}, *more]}


def test_the_alerts_of_vultr(places):
    window = "Event Type: Network Upgrade\r\n\r\nWe are performing system changes in the Atlanta location.\r\n\r\nStart Time: 2027-01-{0} 05:00:00 UTC\r\nEnd Time: 2027-01-{0} 09:00:00 UTC\r\n"
    doc = {"service_alerts": [alert("Atlanta Scheduled Maintenance - 2027-01-19", window.format(19)),
                              alert("Singapore Object Storage Outage - 2026-12-23", "Event Type: Service Degraded Performance", "d812", "sgp", said="2026-12-23T09:41:37+00:00"),
                              alert("Network Outage - 2026-12-25", "We are investigating", "77", "sgp", said="2026-12-25T04:00:00+00:00"),
                              alert("Network Outage", "It is over", "78", "sgp", "resolved", "2026-12-24T04:00:00+00:00")]}
    found = notices.read("Edgevana", places, lambda url: json.dumps(doc), NOW)
    work, storage, now, done = found.values()
    assert (work["kind"], work["part"], work["title"], work["from"], work["to"], work["by"]) == ("maintenance", "site", "Atlanta Scheduled Maintenance", "2027-01-19T05:00+00:00", "2027-01-19T09:00+00:00", "Vultr")
    assert work["cities"] == [{"city": "Atlanta", "country_code": "US"}] and notices.state(work, NOW.isoformat(timespec="minutes")) == "ahead" and work["url"] == "https://status.vultr.com"
    assert (storage["part"], storage["kind"]) == ("service", "incident") and now["cities"] == [{"city": "Singapore", "country_code": "SG"}] and now["part"] == "site"      # out of the region, the title has no town
    assert (done["over"], done["to"]) == (True, "2026-12-24T04:00+00:00")
    later = {"service_alerts": [alert("Atlanta Scheduled Maintenance - 2027-01-19", window.format(19), more=[{"updated_at": "2027-01-02T10:00:00+00:00", "message": window.format(21)}])]}
    assert notices.read("Edgevana", places, lambda url: json.dumps(later), NOW)["c239ab44-37f1"]["from"] == "2027-01-21T05:00+00:00"                     # put off
    doc = notices.document({"Edgevana": found}, {}, places, {}, NOW.isoformat(timespec="minutes"))
    first = next(n for n in doc["notices"] if n["state"] == "ahead")
    assert first["by"] == "Vultr" and first["validators"] == {"mainnet-beta": 2}
    records = [{"vote_account": "a", "geolocation": {"provider": "Edgevana", "country_code": "US", "metro": "Atlanta"}}, {"vote_account": "b", "geolocation": {"provider": "Edgevana", "country_code": "SG", "metro": "Singapore"}}]
    said = timeline.of_providers(records, doc["notices"], "2027-01-06")
    assert list(said) == ["a"] and next(iter(said["a"].values())).startswith("Vultr, whose network Edgevana uses, has announced work in Atlanta for ")
    assert calendar_feed.from_providers(doc["notices"])["edgevana"][1][0]["text"] == "Announced by Vultr for Atlanta."


def test_work_where_the_other_server_stands():
    """A server that waits has to be there when it is needed, so its operator hears of the work as well."""
    at = lambda provider, country, city: {"provider": provider, "country_code": country, "city": city}
    home, spare = at("Amarutu", "HK", "Hong Kong"), at("OVHcloud", "FR", "Gravelines")
    second = lambda kind="spare", runs_on="main", main=home, second=spare: {"kind": kind, "runs_on": runs_on, "main": main, "second": second}
    record = lambda vote, place, x: {"vote_account": vote, "geolocation": {"provider": place["provider"], "country_code": place["country_code"], "metro": place["city"]}, "second_server": x}
    work = {"id": "7", "provider": "OVHcloud", "kind": "maintenance", "state": "ahead", "part": "site", "cities": [{"country_code": "FR", "city": "Gravelines"}], "title": "Rack GRA1", "from": "2027-01-12T09:00+00:00",
            "to": "2027-01-12T17:00+00:00"}
    trouble = {"id": "8", "provider": "OVHcloud", "kind": "incident", "state": "now", "part": "site", "cities": [], "title": "x", "from": "2026-12-07T09:00+00:00", "to": None, "warning": "Change your keys"}
    said = timeline.of_providers([record("waits", home, second()), record("is there now", spare, second(runs_on="second")), record("both there", spare, second(main=spare)), record("not sure", home, second("maybe")),
                                  record("place unknown", home, second(second=None)), record("lives there", spare, None), {**record("off", home, second()), "delinquent": True}], [work, trouble], "2027-01-06")
    text = "OVHcloud has announced work in Gravelines for 12 January, 09:00 to 17:00 UTC: Rack GRA1"
    assert {vote: x["work 7 2027-01-12T09:00+00:00"] for vote, x in said.items()} == {
        "waits": f"{text}. Its other server stands there", "is there now": text, "both there": f"{text}. Both of its servers stand there", "lives there": text}
    assert said["waits"]["notice 8"] == "Change your keys. Its other server stands there" and said["both there"]["notice 8"] == said["is there now"]["notice 8"] == "Change your keys"
