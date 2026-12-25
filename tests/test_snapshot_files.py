"""The full snapshot becomes the files that the site reads."""

import json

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
        "missed_votes_pct checks_passed checks_failed ticket_epochs metro upgrades_missed kept_pct apy_pct commission_next_pct commission_from_epoch net_sol lat lon basis")


def test_what_is_announced_and_what_is_earned():
    table = split_snapshot.cards([record("a", 5, commission_ahead={"from_pct": 0, "to_pct": 95, "from_epoch": 1125, "pays": [0, 95, 95]}, earnings={"net_sol": 1.117}), record("b", 4)], {})
    a, b = (dict(zip(table["fields"], row)) for row in table["rows"])
    assert (a["commission_next_pct"], a["commission_from_epoch"], a["net_sol"]) == (95, 1125, 1.117) and (b["commission_next_pct"], b["net_sol"]) == (None, None)


def test_where_it_stands():
    place = {"city": "Hong Kong", "country_code": "HK", "provider": "Latitude.sh", "latitude": 22.2783, "longitude": 114.175, "basis": "ping"}
    table = split_snapshot.cards([record("a", 5, geolocation=place), record("b", 4)], {})
    a, b = (dict(zip(table["fields"], row)) for row in table["rows"])
    assert (a["lat"], a["lon"], a["basis"]) == (22.2783, 114.175, "ping") and (b["lat"], b["lon"], b["basis"]) == (None, None, None)
