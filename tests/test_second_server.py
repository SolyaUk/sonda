"""The server of a validator that waits: which one it is, and where the validator runs right now."""

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone

import epochs
import geo_watch
import second_server as two
import solana_analyzer
from solana_analyzer import GeolocationData, NodeInfo

DAY, HOUR = 86400, 3600
HOME, SPARE, NEW = "192.0.2.1", "198.51.100.1", "203.0.113.1"


def rows(*parts):
    """stays() of [(address, seconds), ...] one after the other"""
    at, out = 0, []
    for ip, long in parts:
        out.append([at, at + long, ip])
        at += long
    return out


# --- from the changes of the address

def test_stays_from_the_changes():
    events = [(100 * HOUR, HOME, SPARE), (102 * HOUR, SPARE, HOME), (200 * HOUR, HOME, SPARE), (200 * HOUR + 60, SPARE, HOME)]
    assert two.stays(events, 0, 300 * HOUR) == [[0, 100 * HOUR, HOME], [100 * HOUR, 102 * HOUR, SPARE], [102 * HOUR, 300 * HOUR, HOME]]      # a minute does not count
    assert two.stays(events[:3], 0, 200 * HOUR + 30)[-1] == [200 * HOUR, 200 * HOUR + 30, SPARE]                                             # but it is there right now
    assert two.stays([(100 * HOUR, SPARE, NEW)], 0, 300 * HOUR)[0] == [0, 100 * HOUR, SPARE]


def test_a_change_that_nobody_saw():
    assert two.stays([(10 * HOUR, HOME, SPARE), (20 * HOUR, HOME, NEW)], 0, 30 * HOUR) == [[0, 20 * HOUR, HOME], [20 * HOUR, 30 * HOUR, NEW]]      # it was back at home before


def test_who_arrived_later_has_no_address_before():
    assert two.stays([(5 * DAY, None, HOME)], 0, 9 * DAY) == [[5 * DAY, 9 * DAY, HOME]]
    assert two.judge(two.stays([(5 * DAY, None, HOME)], 0, 9 * DAY)) is None


# --- which one is the second

def test_a_spare_server():
    x = two.judge(rows((HOME, 30 * DAY), (SPARE, HOUR), (HOME, 14 * DAY), (SPARE, 2 * HOUR), (HOME, 3 * DAY)))
    assert (x["kind"], x["main"], x["second"], x["times"]) == ("spare", HOME, SPARE, 2)
    assert x["last"] == 44 * DAY + 3 * HOUR and (x["at"], x["since"]) == (HOME, x["last"])


def test_once_is_only_maybe_and_a_move_is_none():
    assert two.judge(rows((HOME, 30 * DAY), (SPARE, HOUR), (HOME, 14 * DAY)))["kind"] == "maybe"
    assert two.judge(rows((HOME, 30 * DAY), (NEW, 14 * DAY))) is None
    assert two.judge(rows((HOME, 30 * DAY), (NEW, HOUR)))["kind"] == "maybe"                      # it left an hour ago: nobody knows yet


def test_the_first_server_is_the_one_where_it_stayed_last():
    x = two.judge(rows((HOME, 60 * DAY), (SPARE, HOUR), (HOME, 9 * DAY), (SPARE, HOUR), (HOME, 9 * DAY), (NEW, 20 * DAY), (SPARE, HOUR), (NEW, 9 * DAY)))
    assert (x["kind"], x["main"], x["second"], x["times"]) == ("spare", NEW, SPARE, 3)
    swapped = two.judge(rows((HOME, 60 * DAY), (SPARE, HOUR), (HOME, 9 * DAY), (SPARE, 20 * DAY), (HOME, HOUR), (SPARE, 9 * DAY), (HOME, HOUR), (SPARE, DAY)))
    assert (swapped["kind"], swapped["main"], swapped["second"], swapped["times"]) == ("spare", SPARE, HOME, 2)


def test_one_visit_somewhere_else_does_not_change_the_spare_server():
    before = [(HOME, 60 * DAY), (SPARE, HOUR), (HOME, 9 * DAY), (SPARE, HOUR), (HOME, 9 * DAY)]
    assert two.judge(rows(*before, (NEW, HOUR), (HOME, 4 * DAY)))["second"] == SPARE
    assert two.judge(rows(*before, (NEW, HOUR), (HOME, 4 * DAY), (NEW, HOUR), (HOME, 4 * DAY)))["second"] == NEW
    assert two.judge(rows(*before, (HOME, 20 * DAY), (NEW, HOUR), (HOME, 4 * DAY)))["second"] == NEW      # and the old one was a month ago


def test_two_servers_that_take_turns():
    x = two.judge(rows((HOME, 20 * DAY), (SPARE, 15 * DAY), (HOME, 20 * DAY), (SPARE, 15 * DAY), (HOME, 5 * DAY)))
    assert (x["kind"], x["main"], x["second"], x["times"]) == ("by_turns", HOME, SPARE, 2)
    assert two.judge(rows((HOME, 20 * DAY), (SPARE, 15 * DAY), (HOME, 20 * DAY))) is None                 # there and back once: two moves


def test_from_the_database_also_over_a_change_of_the_identity():
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE ip_changes (ts, cluster, identity, role, old_ip, new_ip)")
    db.execute("CREATE TABLE new_entities (ts, cluster, role, identity, ip)")
    day = lambda n, hours=0: datetime.fromtimestamp(n * DAY + hours * HOUR, timezone.utc).isoformat()
    for ts, who, a, b in ((day(1), "other", NEW, HOME), (day(30), "old", HOME, SPARE), (day(30, 1), "old", SPARE, HOME), (day(60), "young", HOME, SPARE), (day(60, 1), "young", SPARE, HOME)):
        db.execute("INSERT INTO ip_changes VALUES (?, 'mainnet-beta', ?, 'validator', ?, ?)", (ts, who, a, b))
    db.execute("INSERT INTO new_entities VALUES (?, 'mainnet-beta', 'validator', 'young', ?)", (day(45), HOME))
    db.execute("INSERT INTO ip_changes VALUES (?, 'testnet', 'old', 'validator', ?, ?)", (day(31), HOME, NEW))
    known = {"a": [[1, 5, "old"], [6, 9, "young"]], "b": [[1, 9, "third"]]}
    found = two.of_database(db, "mainnet-beta", known, 70 * DAY)
    assert two.of_database(db, "devnet", known, 70 * DAY) == {}                                   # nothing has ever changed there
    assert list(found) == ["a"] and (found["a"]["kind"], found["a"]["times"], found["a"]["second"]) == ("spare", 2, SPARE)


# --- between two epochs

X = {"kind": "spare", "main": HOME, "second": SPARE, "times": 4, "last": 1000, "at": HOME, "since": 1000}


def test_following_a_validator_to_its_spare_server_and_back():
    row = two.follow(X, None, HOME, 50 * DAY)
    assert row == [HOME, 1000, 0, 1000] and two.told(X, row, True, 50 * DAY) == ("spare", 4, 1000)
    row = two.follow(X, row, SPARE, 50 * DAY + 60)
    assert row[:2] == [SPARE, 50 * DAY + 60] and two.told(X, row, True, 50 * DAY + 60)[1] == 4            # it has only just come
    for minute in range(2, 12):
        row = two.follow(X, row, SPARE if minute != 5 else None, 50 * DAY + 60 * minute)                 # out of gossip for a minute: still there
    assert row == [SPARE, 50 * DAY + 60, 0, 50 * DAY + 660] and two.told(X, row, True, row[3]) == ("spare", 5, 50 * DAY + 660)
    row = two.follow(X, row, HOME, 50 * DAY + 720)
    assert row == [HOME, 50 * DAY + 720, 1, 50 * DAY + 660] and two.told(X, row, True, 51 * DAY)[1] == 5


def test_a_minute_on_the_spare_server_is_not_a_visit():
    row = two.follow(X, two.follow(X, two.follow(X, None, HOME, 5000), SPARE, 5060), HOME, 5120)
    assert row[2] == 0 and two.told(X, row, True, 6000)[1] == 4


def test_a_visit_that_the_file_has_counted_is_not_counted_twice():
    there = {**X, "at": SPARE, "since": 5000, "last": 9000}
    row = two.follow(there, two.follow(there, None, SPARE, 9060), HOME, 9120)
    assert row == [HOME, 9120, 0, 9060] and two.told(there, row, True, 9120)[1] == 4


def test_maybe_and_sure():
    once = {**X, "kind": "maybe", "times": 1}
    row = two.follow(once, two.follow(once, two.follow(once, None, HOME, 50 * DAY), SPARE, 50 * DAY + 60), SPARE, 50 * DAY + 600)
    assert two.told(once, row, True, 50 * DAY + 600)[0] == "spare"                                       # the second time
    for x in (X, {**X, "kind": "by_turns"}):
        assert two.told(x, two.follow(x, None, HOME, 30 * DAY), False, 30 * DAY)[0] == x["kind"]
        row = two.follow(x, None, HOME, 31 * DAY)
        assert two.told(x, row, False, 31 * DAY)[0] == "maybe" and two.told(x, row, True, 31 * DAY)[0] == x["kind"]      # not used for a month: is it still there?
        assert two.told(x, two.follow(x, row, SPARE, 99 * DAY), False, 99 * DAY)[0] == x["kind"]                         # it runs there right now


# --- what is published

def place(provider, country, city):
    return {"provider": provider, "country_code": country, "city": city, "basis": "ping"}


def test_what_the_two_servers_share():
    home = place("A", "DE", "Frankfurt am Main")
    assert [two.apart(home, x) for x in (place("A", "DE", "Frankfurt am Main"), place("A", "NL", "Amsterdam"), place("B", "DE", "Frankfurt am Main"),
                                         place("B", "DE", "Berlin"), place("B", "US", "Frankfurt am Main"), None)] == ["same_place", "same_provider", "same_city", "same_country", "elsewhere", None]


def test_what_could_go_somewhere_else():
    a, b, c = place("A", "DE", "Frankfurt am Main"), place("B", "DE", "Berlin"), place("B", "NL", "Amsterdam")
    x = {"kind": "spare", "main": a, "second": c, "runs_on": "main", "waits": {"in_gossip": True, "version": "4.5.2"}}
    assert two.other(x) == c and two.other({**x, "runs_on": "second"}) == a and two.other({**x, "kind": "maybe"}) is None and two.other(None) is None
    assert two.other({**x, "waits": {"in_gossip": False, "version": None}}) is None                    # left behind, or off: nothing can go there now
    # a stays with one server, two have the other one in another network of the same country, the last one in another country
    found = two.if_dark([(a, 20.0, None), (a, 5.0, b), (a, 0.5, b), (a, 4.5, c), (b, 0.4, a), (c, 0.3, None), (None, 7.0, None)])
    assert found["providers"] == [{"provider": "A", "validators": 4, "stake_pct": 30.0, "elsewhere": 3, "elsewhere_pct": 10.0}]                       # B has less than 1%
    assert found["countries"] == [{"country_code": "DE", "validators": 5, "stake_pct": 30.4, "elsewhere": 1, "elsewhere_pct": 4.5}]


def analyzer(tmp_path, records, doc):
    folder = tmp_path / "epochs" / "mainnet-beta"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "second_server.json").write_text(json.dumps(doc))
    a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir, a.genesis_hash, a.records, a.all_ips, a.ip_to_records, a.since = "mainnet-beta", str(tmp_path), "G", records, set(), defaultdict(list), {}
    for r in records:
        a.ip_to_records[r.ip_address].append(r)
    a._read_second_servers()
    where = {HOME: ("A", "DE", "Frankfurt am Main"), SPARE: ("B", "NL", "Amsterdam")}
    a.geo_data = {ip: GeolocationData(ip=ip, provider=p, country_code=c, city=t, metro=t, asn="AS1", latitude=50.1, longitude=8.7) for ip, (p, c, t) in where.items()}
    a._attach_second_servers()
    return a


def test_the_snapshot_tells_the_place_and_not_the_address(tmp_path):
    def records(ip):
        return [NodeInfo(identity_pubkey="V" * 44, ip_address=ip, role="validator", is_validator=True, vote_account="a", stake_percentage=0.5, activated_stake_lamports=7, name="Solya"),
                NodeInfo(identity_pubkey="W" * 44, ip_address=SPARE if ip == HOME else HOME, role="unknown-node", version="4.5.2", gossip_port=8001),
                NodeInfo(identity_pubkey="Z" * 44, ip_address=NEW, role="validator", is_validator=True, vote_account="b", stake_percentage=1)]
    doc = {"meta": {"genesis": "G"}, "written": 5, "validators": {"a": X}}
    a = analyzer(tmp_path, records(HOME), doc)
    assert a.all_ips >= {HOME, SPARE}
    d = a._build_record(a.records[0])["second_server"]
    assert (d["kind"], d["times"], d["second"]["city"], d["main"]["city"], d["apart"], d["runs_on"], d["since"]) == ("spare", 4, "Amsterdam", "Frankfurt am Main", "elsewhere", "main", 1000)
    assert d["waits"] == {"in_gossip": True, "version": "4.5.2"} and HOME not in json.dumps(d) and SPARE not in json.dumps(d)
    assert a._build_record(a.records[2])["second_server"] is None                                # nothing seen, nothing said
    assert a.second_servers["kinds"]["spare"] == {"validators": 1, "stake_pct": 0.5} and a.second_servers["on_the_second_now"]["validators"] == 0
    assert a.second_servers["if_it_goes_dark"] == {"providers": [], "countries": []}               # half a per cent of the stake: too little to speak of
    nodes = json.loads((tmp_path / "epochs" / "mainnet-beta" / "second_nodes.json").read_text())["records"]
    assert [(n["ip_address"], n["name"], n["gossip_port"], n["geolocation"]["city"]) for n in nodes] == [(SPARE, "Solya", 8001, "Amsterdam")]

    a = analyzer(tmp_path, records(SPARE), doc)                                                   # a minute later the identity is on the other one
    d = a._build_record(a.records[0])["second_server"]
    assert (d["runs_on"], d["times"], d["waits"]["in_gossip"]) == ("second", 4, True) and d["since"] > 5 and a.second_servers["on_the_second_now"] == {"validators": 1, "stake_pct": 0.5}
    again = analyzer(tmp_path, records(SPARE), doc)
    assert again.records[0].second_server["since"] == d["since"]                                  # it has not come again
    late = analyzer(tmp_path, records(SPARE), {**doc, "written": 6, "validators": {"a": {**X, "at": SPARE, "since": 77, "times": 5}}})
    assert (late.records[0].second_server["since"], late.records[0].second_server["times"]) == (77, 5)      # the next epoch: the record knows it better


def test_a_snapshot_without_the_file(tmp_path):
    a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir, a.genesis_hash, a.records, a.all_ips = "mainnet-beta", str(tmp_path), "G", [], set()
    a._read_second_servers()
    a._attach_second_servers()
    assert a.second == {} and a.second_servers is None and not a.all_ips


def test_the_pings_go_there_too(tmp_path):
    at = {"latitude": 1.0, "longitude": 2.0, "city": "Amsterdam", "country_code": "NL"}
    for path, ip, stake in ((("current", "mainnet-beta", "validators.json"), HOME, 5), (("epochs", "mainnet-beta", "second_nodes.json"), SPARE, 9), (("current", "mainnet-beta", "rpc.json"), NEW, None)):
        (tmp_path.joinpath(*path[:2])).mkdir(parents=True, exist_ok=True)
        tmp_path.joinpath(*path).write_text(json.dumps({"records": [{"ip_address": ip, "identity_pubkey": "I", "activated_stake_lamports": stake, "geolocation": at}]}))
    w = object.__new__(geo_watch.GeoWatch)
    w.data_dir, w.clusters = str(tmp_path), ["mainnet-beta", "testnet"]
    nodes, _ = w.read_nodes()
    assert sorted(nodes, key=lambda ip: nodes[ip]["order"]) == [HOME, SPARE, NEW]                 # validators first, then the servers that wait


# --- a move that is none

def test_a_move_back_is_marked():
    a, b, c = ("A", "DE", "Berlin"), ("B", "NL", "Amsterdam"), ("C", "PL", "Warsaw")
    x = object.__new__(epochs.Cluster)
    x.cluster, x.genesis, x.epochs, x.dates = "mainnet-beta", "G", list(range(100, 112)), ["2026-12-01T00:00:00"] * 12
    x.rows = [{"v": epochs.Row("I", "192.0.2.1", a, 1.0, "Agave", False, 0, 0)} for _ in x.epochs]
    x.runs = {"v": [[0, 3, a, 4], [4, 7, b, 4], [8, 9, a, 2], [10, 11, c, 2]]}
    x.meta = lambda: {}
    assert [m["returns"] for m in reversed(x.moves()["moves"])] == [False, True, False]
    before = {"places": [dict(zip(("provider", "country_code", "city"), p)) for p in (c, a)], "stays": {"v": [[50, 60, 0], [61, 99, 1]], "w": [[50, 99, 0]]}}
    assert [m["returns"] for m in reversed(x.moves(before)["moves"])] == [False, True, True]              # it had been in Warsaw before SONDA began
