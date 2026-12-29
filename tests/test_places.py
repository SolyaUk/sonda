"""Where does a node stand, and what is that based on."""

from types import SimpleNamespace

import cloud_regions
import geo_route
import geo_watch
import pytest
import solana_analyzer
from proven_places import Places
from solana_analyzer import Metros

FRANKFURT, TOKYO, NEW_YORK = (50.11, 8.68), (35.68, 139.69), (40.71, -74.01)
CITY = {"Frankfurt": ("DE", "", "Frankfurt"), "Tokyo": ("JP", "", "Tokyo"), "New York": ("US", "NY", "New York")}


def world():
    """Four networks with probes in each of three cities."""
    at = {"Frankfurt": FRANKFURT, "Tokyo": TOKYO, "New York": NEW_YORK}
    return geo_watch.Map([{"location": {"country": CITY[c][0], "state": CITY[c][1], "city": c, "latitude": at[c][0], "longitude": at[c][1], "asn": 100 * k + n}, "tags": ["datacenter-network"]}
                          for k, c in enumerate(at, 1) for n in range(4)])


def ping_of_a_node_in(place, detour=1.5):
    """The answers that a node in this place gives: never faster than light in fiber, and a bit slower because no line is straight."""
    w = world()
    return lambda ip, probes, port=None: {p: 0.4 + detour * geo_watch.km(w.cities[p[0]]["at"], place) / geo_watch.KM_PER_MS for p in probes}


# ----- ping -----

def test_two_networks_next_to_the_node_confirm_its_city():
    answers = {(CITY["Frankfurt"], 100): 0.4, (CITY["Frankfurt"], 101): 0.7}
    verdict, city, facts = geo_watch.judge(world(), FRANKFURT, answers)
    assert (verdict, city, facts) == ("confirmed", CITY["Frankfurt"], {"rtt_ms": 0.4, "networks": 2})


def test_one_network_is_not_enough():
    assert geo_watch.judge(world(), FRANKFURT, {(CITY["Frankfurt"], 100): 0.4})[0] is None


def test_a_slow_answer_proves_nothing():
    """It may have come a long way round, so it does not say where the node is."""
    assert geo_watch.judge(world(), FRANKFURT, {(CITY["Frankfurt"], 100): 9, (CITY["Frankfurt"], 101): 12})[0] is None


def test_an_answer_faster_than_light_disproves_a_place():
    answer = {(CITY["Frankfurt"], 100): 20}                                              # 20 ms: at most 2,040 km away
    assert world().impossible(answer, TOKYO) == {(CITY["Frankfurt"], 100)}
    assert world().impossible(answer, (48.86, 2.35)) == set()                            # Paris is possible


@pytest.mark.parametrize("shown", [TOKYO, FRANKFURT, NEW_YORK, None])
def test_the_place_is_found_whatever_the_databases_say(shown):
    found = geo_watch.GeoCheck(world(), ping_of_a_node_in(TOKYO)).run("192.0.2.1", at=shown)
    assert found["city"] == CITY["Tokyo"] and found["networks"] >= 2
    assert found["verdict"] == ("confirmed" if shown == TOKYO else "moved")


def test_a_node_that_does_not_answer_stays_where_the_databases_put_it():
    found = geo_watch.GeoCheck(world(), lambda ip, probes, port=None: {}).run("192.0.2.1", at=TOKYO)
    assert found["verdict"] == "silent" and found["city"] is None


# ----- neighbours in the same block of 256 addresses -----

def places():
    p = Places(Metros(), {24940: {"display_name": "Example Host", "only_city": {"DE": "Falkenstein"}}})
    p.add("192.0.2.10", "DE", "Frankfurt am Main", *FRANKFURT)
    p.add("192.0.2.11", "DE", "Frankfurt am Main", *FRANKFURT)
    p.add("198.51.100.1", "JP", "Tokyo", *TOKYO)
    p.add("198.51.100.2", "SG", "Singapore", 1.35, 103.82)
    return p


def test_proven_neighbours_speak_for_an_address_that_is_silent():
    assert places().neighbours("192.0.2.99") == ("DE", "Frankfurt am Main", 2)


def test_neighbours_that_contradict_each_other_say_nothing():
    assert places().neighbours("198.51.100.77") is None
    assert places().neighbours("203.0.113.1") is None                                    # nobody is proven there


def test_the_provider_knows_its_only_city_better_than_a_database():
    assert places().then("203.0.113.1", "Example Host", "DE", "Gunzenhausen") == ("DE", "Falkenstein")
    assert places().then("203.0.113.1", "Another Host", "DE", "Gunzenhausen") == ("DE", "Gunzenhausen")


def test_an_address_may_have_been_in_another_country_before():
    p = places()
    assert p.then("192.0.2.10", "Example", "DE", "Berlin") == ("DE", "Frankfurt am Main")
    assert p.then("192.0.2.10", "Example", "GB", "London") == ("GB", "London")
    assert p.then("192.0.2.10", "Example", "SC", "Victoria") == ("DE", "Frankfurt am Main")          # Seychelles: that is where the company has its mailbox
    assert p.then("192.0.2.10", "Example", "GB", "London", same_server=True) == ("DE", "Frankfurt am Main")


# ----- names of routers -----

PITTSBURGH = ("US", "Pittsburgh", 40.44, -80.0)


def trace(network, at, ms, *hops):
    return {"network": network, "at": at, "ms": ms, "hops": list(hops)}


def test_routers_are_named_after_their_city():
    names = geo_route.Names()
    cities = lambda router: {place[1] for place in names.places(router)}
    assert cities("et-0-0-5.er201a-qfx-pit1-bb.teraswitch.com") == {"Pittsburgh"}
    assert cities("be101.sbg-g2-nc5.fr.eu") == {"Strasbourg"}
    assert cities("core1.example.net") == set()


def test_two_traces_that_end_in_the_same_city_name_the_place():
    names, router = geo_route.Names(), "er201a-qfx-pit1-bb.teraswitch.com"
    traces = [trace("A", NEW_YORK, 12.3, ("a.example.net", 3.0), (router, 12.0)), trace("B", (41.88, -87.63), 11.2, (router, 11.0))]
    found = geo_route.judge(names, traces, shown=PITTSBURGH)
    assert found["place"][:2] == ("US", "Pittsburgh") and found["networks"] == 2 and found["same"]
    assert geo_route.judge(names, traces[:1], shown=PITTSBURGH) is None                  # one witness is not enough


def test_a_router_too_far_from_the_node_says_nothing():
    names, router = geo_route.Names(), "er201a-qfx-pit1-bb.teraswitch.com"
    traces = [trace(n, NEW_YORK, 80.0, (router, 12.0)) for n in "AB"]                    # the node answers 68 ms after the last router
    assert geo_route.judge(names, traces, shown=PITTSBURGH) is None


def test_three_witnesses_outvote_a_probe_that_is_recorded_in_a_wrong_place():
    names, router = geo_route.Names(), "be6051.nr61.b073788-0.bdn01.atlas.cogentco.com"
    bend, wrong = ("US", "Bend", 44.06, -121.32), trace("X", NEW_YORK, 11.9, ("ae1.37.bar3.portland1.net.lumen.tech", 8.4))              # New York is 38 ms away at least
    right = [trace("A", (45.5, -122.7), 11.6, (router, 11.9)), trace("B", (50.12, 8.68), 138.9, (router, 139.3)), trace("C", (34.0, -118.2), 35.6, (router, 35.9))]
    assert geo_route.judge(names, right + [wrong], shown=bend)["networks"] == 3
    assert geo_route.judge(names, right[:2] + [wrong], shown=bend) is None


def test_the_name_of_a_leased_line_says_where_it_begins_not_where_it_ends():
    names = geo_route.Names()
    cities = lambda router: {place[1] for place in names.places(router)}
    assert cities("acme.com.edge6.dusseldorf1.level3.net") == cities("acme-inc.ear2.lasvegas1.level3.net") == set()
    assert cities("ae-2-3204.edge7.frankfurt1.level3.net") == {"Frankfurt am Main"} and cities("lag-1.ear3.amsterdam1.level3.net") == {"Amsterdam"}
    luxembourg, router = ("LU", "Schieren", 49.88, 6.15), "be3456.nr51.b038844-0.lux01.atlas.cogentco.com"
    traces = [trace("A", (49.61, 6.13), 17.4, (router, 17.8)), trace("B", NEW_YORK, 79.1, (router, 79.6)), trace("C", (50.12, 8.68), 8.5, ("acme.com.edge6.dusseldorf1.level3.net", 8.9))]
    assert geo_route.judge(names, traces, shown=luxembourg)["place"][1] == "Luxembourg"


def test_a_route_that_goes_on_to_another_city_does_not_end_in_the_first():
    names, lille = geo_route.Names(), (50.63, 3.06)
    paris, roubaix = "be3001.rcr21.b015964-1.par01.atlas.cogentco.com", "be103.lil1-rbx1-sbb2-nc5.fr.eu"
    assert geo_route.says(names, trace("A", lille, 4.4, (paris, 5.3), (roubaix, 8.2))) is None                # the router in Roubaix is busy and answers late
    assert geo_route.says(names, trace("A", lille, 4.4, (paris, 5.3), ("a.example.net", 8.2)))[0][1] == "Paris"
    assert geo_route.says(names, trace("A", lille, 4.4, (paris, 3.0), (roubaix, 4.6)))[0][1] == "Roubaix"


# ----- clouds -----

def test_a_cloud_says_itself_where_an_address_is():
    lists = {cloud_regions.LISTS["Amazon"]: {"prefixes": [{"ip_prefix": "192.0.2.0/24", "region": "ap-northeast-1", "network_border_group": "ap-northeast-1"},
                                                          {"ip_prefix": "192.0.2.128/25", "region": "us-east-1", "network_border_group": "us-east-1"},
                                                          {"ip_prefix": "198.51.100.0/24", "region": "us-east-1", "network_border_group": "us-east-1-chi-2a"}]},
             cloud_regions.LISTS["Google"]: {"prefixes": [{"ipv4Prefix": "203.0.113.0/24", "scope": "europe-west3"}, {"ipv6Prefix": "2001:db8::/32", "scope": "europe-west3"}]}}
    regions = cloud_regions.Regions(get=lists.get)
    regions.refresh()
    city = lambda address: (regions.of(address) or {"place": {"city": None}})["place"]["city"]
    assert city("192.0.2.5") == "Tokyo"
    assert city("192.0.2.200") == "Ashburn"                                              # the smaller network counts
    assert city("198.51.100.5") is None                                                  # a site in another city than its region
    assert city("203.0.113.5") == "Frankfurt am Main"
    assert city("8.8.8.8") is None and regions.of("not an address") is None


# ----- the databases -----

def test_db_ip_answers_about_one_address_in_another_form(monkeypatch):
    """https://db-ip.com/api/doc.php: several addresses come as {address: answer}, one address as the answer itself."""
    here = {"continentCode": "EU", "countryCode": "DE", "city": "Frankfurt am Main"}
    said = {"192.0.2.1": here, "192.0.2.2": {**here, "countryCode": "NL"}, "192.0.2.3": {"errorCode": "INVALID_ADDRESS", "error": "invalid address"}}
    web = {"k/192.0.2.1": {"ipAddress": "192.0.2.1", **here}, "k/192.0.2.1,192.0.2.2,192.0.2.3": said, "k/192.0.2.3": said["192.0.2.3"]}
    monkeypatch.setattr(solana_analyzer.requests, "get", lambda url, timeout: SimpleNamespace(status_code=200, json=lambda: web[url.split("/v2/")[1]]))
    assert solana_analyzer._q_dbip(["192.0.2.1"], "k")["192.0.2.1"]["city"] == "Frankfurt am Main"
    assert set(solana_analyzer._q_dbip(["192.0.2.1", "192.0.2.2", "192.0.2.3"], "k")) == {"192.0.2.1", "192.0.2.2"}
    with pytest.raises(solana_analyzer.PrimarySourceError):
        solana_analyzer._q_dbip(["192.0.2.3"], "k")


def test_places_that_db_ip_was_never_heard_about_are_asked_again_little_by_little(tmp_path):
    cache = solana_analyzer.GeoCache(str(tmp_path))
    place = lambda k, source, days: solana_analyzer.GeolocationData(ip=f"198.51.100.{k}", country_code="DE", primary_source=source, ttl_days=days)
    cache.save_batch([place(k, "ipinfo", 30) for k in range(100)] + [place(200 + k, "dbip", 30) for k in range(20)] + [place(230 + k, "ipinfo", solana_analyzer.DBIP_FAILED_DAYS) for k in range(20)])
    asked = [f"198.51.100.{k}" for k in (*range(100), *range(200, 220), *range(230, 250))]
    known = cache.get_batch(asked)
    assert len(asked) - len(known) == solana_analyzer.ASK_AGAIN and all(f"198.51.100.{k}" in known for k in (*range(200, 220), *range(230, 250)))         # who did not answer has its three days
    cache.save_batch([place(int(ip.rsplit(".", 1)[1]), "dbip", 30) for ip in asked if ip not in known])
    assert len(cache.get_batch(asked)) == len(asked) - solana_analyzer.ASK_AGAIN                                          # the next ones


# ----- the places of the devices of DoubleZero -----

def test_a_silent_source_does_not_empty_the_file_of_corrections(tmp_path, monkeypatch):
    import yaml
    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "geo_overrides.yaml"
    a = solana_analyzer.SolanaNetworkAnalyzer(cluster="mainnet-beta", geo_overrides_path=str(path))
    by_hand = {"ip": "203.0.113.9", "city": "Oslo", "country_code": "NO", "source": "by hand"}
    path.write_text(yaml.dump({"overrides": [by_hand, {"ip": "203.0.113.1", "city": "Tokyo", "source": "doublezero-verified", "dz_device_name": "ty1"}]}))
    before, devices = path.read_bytes(), []
    monkeypatch.setattr(a, "_dz_ask", lambda *_, **__: None)
    monkeypatch.setattr(a, "_dz_cached_or_fetch", lambda slot, *_: devices if slot == "dz_devices" else [])

    def places():
        a.records = []
        a._fetch_doublezero()
        return {ip: e["city"] for ip, e in a.geo_overrides.items()}
    assert places() == {"203.0.113.9": "Oslo", "203.0.113.1": "Tokyo"} and path.read_bytes() == before      # nobody answered
    devices.append({"public_ip": "203.0.113.2", "code": "sg1", "metro_name": "Singapore", "pk": "device"})
    assert places() == {"203.0.113.9": "Oslo", "203.0.113.2": "Singapore"}                                  # the list is there: it counts, and what we wrote by hand stays
    assert {e["ip"] for e in yaml.safe_load(path.read_text())["overrides"]} == {"203.0.113.9", "203.0.113.2"}
