"""The full snapshot becomes the files that the site reads."""

import json
import time

import pytest

import split_snapshot


def record(vote, stake, role="validator", **more):
    return {"role": role, "vote_account": vote, "identity_pubkey": f"identity of {vote}", "activated_stake_lamports": stake * 10**9, "commission": 5, "mev_commission": 800, **more}


def test_every_kind_of_node_goes_to_its_file(tmp_path):
    snapshot = {"cluster": "testnet", "epoch": 900, "timestamp": "2026-12-25T18:00:00+00:00", "metrics": {"network": {"nodes": 5}},
                "records": [record("small", 10), record("large", 500), {"role": "rpc"}, {"role": "jito-bam"}, {"role": "unknown-node"}]}
    path = tmp_path / "snapshot.json"
    path.write_text(json.dumps(snapshot))
    result = split_snapshot.split_snapshot(str(path), str(tmp_path))
    assert result["counts"] == {"validators": 2, "rpc": 1, "infrastructure": 1, "skipped": 1}

    read = lambda name: json.loads((tmp_path / "current" / "testnet" / name).read_text())
    assert read("network_summary.json")["metrics"] == snapshot["metrics"] and "records" not in read("network_summary.json")
    assert len(read("validators.json")["records"]) == 2 and read("rpc.json")["meta"]["count"] == 1

    cards = read("cards.json")
    rows = [dict(zip(cards["fields"], row)) for row in cards["rows"]]
    assert [r["vote"] for r in rows] == ["large", "small"]                               # by stake
    assert (rows[0]["stake_sol"], rows[0]["commission_pct"], rows[0]["mev_commission_pct"]) == (500, 5, 8)


def test_the_fields_of_a_card_never_change_their_place():
    """Others read this file by position: a new field goes to the end."""
    assert " ".join(split_snapshot.CARD_FIELDS).startswith(
        "vote identity name logo_v city country_code provider stake_sol stake_rank stake_pct delinquent commission_pct mev_commission_pct shared_fate_pct online_90d_pct "
        "missed_votes_pct checks_passed checks_failed ticket_epochs metro upgrades_missed kept_pct apy_pct commission_next_pct commission_from_epoch net_sol lat lon basis client version other_server "
        "mainnet_pubkey in_gossip dz bam sfdp outages_90d raised commission_from_pct admitted admitted_last skip_pct")


def test_what_is_announced_and_what_is_earned():
    table = split_snapshot.cards([record("a", 5, commission_ahead={"from_pct": 0, "to_pct": 95, "from_epoch": 1125, "pays": [0, 95, 95]}, earnings={"net_sol": 1.117}), record("b", 4)], {})
    a, b = (dict(zip(table["fields"], row)) for row in table["rows"])
    assert (a["commission_next_pct"], a["commission_from_epoch"], a["net_sol"]) == (95, 1125, 1.117) and (b["commission_next_pct"], b["net_sol"]) == (None, None)


def test_where_it_stands():
    place = {"city": "Hong Kong", "country_code": "HK", "provider": "Latitude.sh", "latitude": 22.2783, "longitude": 114.175, "basis": "ping"}
    table = split_snapshot.cards([record("a", 5, geolocation=place, client_type="Agave", version="4.5.2"), record("b", 4)], {})
    a, b = (dict(zip(table["fields"], row)) for row in table["rows"])
    assert (a["client"], a["version"]) == ("Agave", "4.5.2") and (a["lat"], a["lon"], a["basis"]) == (22.2783, 114.175, "ping") and (b["lat"], b["lon"], b["basis"]) == (None, None, None)


def test_the_other_server():
    main, second = ({"provider": p, "country_code": c, "city": t, "basis": "ping"} for p, c, t in (("One", "DE", "Berlin"), ("Two", "NL", "Amsterdam")))
    def servers(kind, on, second=second, node=True):
        return {"kind": kind, "main": main, "second": second, "runs_on": on, "waits": {"in_gossip": node, "version": None}}
    table = split_snapshot.cards([record("a", 5, second_server=servers("spare", "main")), record("b", 4, second_server=None), record("c", 3, second_server=servers("by_turns", "second")),
                                  record("d", 2, second_server=servers("spare", "main", None)), record("e", 1, second_server=servers("spare", "main", node=False))], {})
    assert [dict(zip(table["fields"], row))["other_server"] for row in table["rows"]] == [["Two", "NL", "Amsterdam"], None, ["One", "DE", "Berlin"], None, None]


def test_what_else_a_staker_asks():
    """One row for every validator, in the order of cards.json, and nothing in it that would say zero for unknown."""
    place = lambda provider, city: {"provider": provider, "country_code": "DE", "city": city, "basis": "ping"}
    ticket = {"paid": True, "balance_sol": 12.1, "epochs": 15}
    full = record("a", 5, rewards={"kept_pct": 90, "earned_pct": 95.5, "apy_pct": 4.6, "epochs": 30, "silent_epochs": 1}, uptime={"offline_30d_min": 0, "offline_90d_min": 1500}, ticket=ticket,
                  commission_record={"from_epoch": 613, "last_raise": [1100, 0, 5]}, stake_sources={"foundation_pct": 53.9}, sfdp={"fails": [], "will_fail": ["votes"]}, first_seen_epoch=392,
                  second_server={"kind": "spare", "runs_on": "main", "main": place("One", "Berlin"), "second": place("Two", "Munich"), "apart": "same_country", "times": 17,
                                 "waits": {"in_gossip": False, "version": None}})
    validators = [record("b", 5), full, record("c", 900), {"role": "co-hosted", "vote_account": None, "identity_pubkey": "somebody else at the same address"}]
    table = split_snapshot.check(validators, {"cluster": "mainnet-beta"})
    assert table["meta"] == {"cluster": "mainnet-beta", "count": 3} and [row[0] for row in table["rows"]] == [row[0] for row in split_snapshot.cards(validators, {})["rows"]] == ["c", "a", "b"]
    assert dict(zip(table["fields"], table["rows"][1])) == {
        "vote": "a", "earned_pct": 95.5, "epochs": 30, "silent_epochs": 1, "offline_30d_min": 0, "offline_90d_min": 1500, "last_raise": [1100, 0, 5], "commissions_from": 613, "ticket": ticket,
        "foundation_pct": 53.9, "sfdp_fails": [], "sfdp_will_fail": ["votes"], "first_seen_epoch": 392, "second": ["spare", "main", "One", "Two", "Munich", "same_country", 17]}
    assert table["rows"][0][1:] == [None] * 13


def test_a_reader_never_finds_half_a_file(tmp_path, monkeypatch):
    """The program of the Foundation is judged on mainnet with the snapshot of testnet, which another process writes."""
    snapshot, path = {"cluster": "testnet", "epoch": 900, "timestamp": "2026-12-25T18:00:00+00:00", "metrics": {}, "records": [record("a", 10)]}, tmp_path / "snapshot.json"
    path.write_text(json.dumps(snapshot))
    split_snapshot.split_snapshot(str(path), str(tmp_path))
    file, seen, dump = tmp_path / "current" / "testnet" / "validators.json", [], json.dump

    def slowly(data, f, **how):
        f.write("{")                                                                     # somebody reads it at this moment
        f.flush()
        seen.append(json.loads(file.read_text())["meta"]["epoch"])
        f.seek(0)
        dump(data, f, **how)

    monkeypatch.setattr(split_snapshot.json, "dump", slowly)
    path.write_text(json.dumps({**snapshot, "epoch": 901}))
    split_snapshot.split_snapshot(str(path), str(tmp_path))
    assert seen[0] == 900 and json.loads(file.read_text())["meta"]["epoch"] == 901 and not list(file.parent.glob("*.part"))


def test_the_way_back_from_testnet_to_mainnet():
    table = split_snapshot.cards([record("a", 5, mainnet_pubkey="the same on mainnet"), record("b", 4)], {})
    assert [dict(zip(table["fields"], row))["mainnet_pubkey"] for row in table["rows"]] == ["the same on mainnet", None]


def test_between_which_networks_servers_do_not_hear_each_other():
    at = lambda vote, provider: record(vote, 5, geolocation={"provider": provider} if provider else {})
    group = [("a", "x"), ("a", "y"), ("b", "x"), ("x", "a")]                             # x and a both ways: one couple
    doc = {"now": {"epoch": 9, "pairs": [[u, v, 8, 8, 9, True, 0.1] for u, v in group + [("c", "d"), ("c", "nowhere")]]}, "previous": None}
    split_snapshot.by_networks(doc, [at("a", "One"), at("b", "One"), at("x", "Another"), at("y", "Another"), at("c", "One"), at("d", "One"), at("nowhere", None)])
    assert doc["now"]["networks"] == [["Another", "One", 3]] and doc["previous"] is None


def test_what_changes_slowly_goes_up_every_five_minutes(tmp_path, monkeypatch):
    pytest.importorskip("boto3")
    import r2_upload
    folder = tmp_path / "current" / "testnet"
    folder.mkdir(parents=True)
    for name in r2_upload.CURRENT_FILES + ["todo.json", "unheard.json"]:
        (folder / name).write_text("{}")
    sent, broken, start = [], set(), time.time()

    class Storage:
        def upload_file(self, path, bucket, key, ExtraArgs):
            if key.rsplit("/", 1)[-1] in broken:
                raise OSError("no answer")
            sent.append(key.rsplit("/", 1)[-1])

    def cycle(minute):
        sent.clear()
        monkeypatch.setattr(r2_upload.time, "time", lambda: start + 60 * minute + 1)
        r2_upload.upload_cluster(Storage(), {"paths": {"data_dir": str(tmp_path)}, "r2": {"bucket": "b"}}, "testnet")
        return len(sent)

    broken.add("todo.json")
    assert cycle(0) == 6                                                                 # it did not go through, so
    broken.clear()
    assert cycle(0) == 7 and [cycle(m) for m in (1, 2, 3, 4)] == [5, 5, 5, 5]            # it is sent again in the next cycle, and then there is time
    assert cycle(5) == 7
    assert cycle(-600) == 7                                                              # the clock has been set back
