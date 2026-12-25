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


def test_the_first_fields_of_a_card_never_change_their_place():
    """Others read this file by position."""
    assert list(split_snapshot.CARD_FIELDS[:4]) == ["vote", "identity", "name", "logo_v"]
