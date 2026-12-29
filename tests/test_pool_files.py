"""The small files of the stake pools with a public ranking."""

import json

import pool_files
import pools_fetch
import split_snapshot


def validator(n, stake, fate, **ranks):
    return {"role": "validator", "vote_account": f"v{n}", "identity_pubkey": f"i{n}", "name": f"Node {n}", "activated_stake_lamports": stake * 10**9, "commission": 0.0, "mev_commission": 500,
            "shared_fate": {"pct": fate}, "geolocation": {"city": "Slough", "metro": "London", "country_code": "GB", "provider": "Host", "latitude": 51.5, "longitude": -0.1}, "pool_ranks": ranks}


PEOPLE = [
    validator(1, 300, 10.0, shinobi={"rank": 2, "score": 0.81234, "in_pool": True, "status": "staked", "has_stake": True, "stake_sol": 30000, "noneligibility": []},
              solstrategies={"rank": 1, "score": 97.94, "rank_30d": 3, "score_30d": 91.27, "days_30d": 30, "has_stake": True, "stake_sol": 7000, "location_penalty": -0.541,
                             "components": {"asn_concentration_score": -0.28, "city_concentration_score": -0.2, "asncity_concentration_score": -0.061, "tpu_ip_concentration_score": 0}},
              jpool_perf={"rank": 3, "score": None, "has_stake": True, "stake_sol": 9000, "has_perf_stake": True, "perf_stake_sol": 3500}),
    validator(2, 100, 30.0, shinobi={"rank": 1, "score": 0.9, "in_pool": False, "status": "not_eligible", "has_stake": False, "stake_sol": 0, "noneligibility": ["Blacklisted: some story", "In superminority"]},
              jpool_perf={"rank": 1, "score": None, "has_stake": True, "stake_sol": 3773, "has_perf_stake": False, "perf_stake_sol": 0}),
    validator(3, 0, None, jpool_perf={"rank": 2, "score": None, "has_stake": False, "stake_sol": 0, "has_perf_stake": True, "perf_stake_sol": 1.5}),
]
ABOUT = {"shinobi": {"updated": "now", "source_epoch": 7, "pool_stake_sol": 1.5e6, "validators_with_stake": 40, "total_eligible": 354, "cutoff_score": 0.808014},
         "solstrategies": {"updated": "now", "source_epoch": 7, "pool_stake_sol": 5e5, "validators_with_stake": 75, "cutoff_score": 87.74}, "jpool_perf": {"updated": "now", "source_epoch": 7, "validators_with_stake": 108}}


def made():
    cards = {r["vote"]: r for r in (dict(zip(split_snapshot.CARD_FIELDS, row)) for row in split_snapshot.cards(PEOPLE, {})["rows"])}
    docs = pool_files.tables(PEOPLE, ABOUT, cards, {"cluster": "mainnet-beta", "epoch": 7})
    return docs, {name: [dict(zip(doc["fields"], row)) for row in doc["rows"]] for name, doc in docs.items()}


def test_xshin():
    docs, rows = made()
    assert docs["pools/xshin.json"]["pool"] == {"stake_sol": 1.5e6, "share_sol": 30000, "members": 40, "places": 1, "eligible": 354, "cut": 80.8, "network_risk_pct": 15.0}
    assert [(r["vote"], r["rank"], r["score"], r["place"], r["status"]) for r in rows["pools/xshin.json"]] == [("v2", 1, 90.0, False, "not_eligible"), ("v1", 2, 81.2, True, "staked")]
    assert rows["pools/xshin.json"][0]["why"] == ["blacklisted by the pool", "In superminority"]              # what the story is, is between the two of them
    assert (rows["pools/xshin.json"][1]["city"], rows["pools/xshin.json"][1]["mev_commission_pct"], rows["pools/xshin.json"][1]["cost"]) == ("London", 5, None)


def test_who_is_on_the_way_out_of_xshin_has_no_place_and_who_comes_has_one():
    assert [pool_files.place_of("xshin", {"in_pool": inside, "status": x}) for inside, x in ((True, "staked"), (True, "leaving"), (False, "joining"), (False, "eligible"), (False, "not_eligible"))] == [True, False, True, False, False]


def test_sol_strategies():
    docs, rows = made()
    assert rows["pools/sol-strategies.json"][0]["cost"] == {"all": 0.54, "network": 0.28, "city": 0.2, "both": 0.06} and rows["pools/sol-strategies.json"][0]["score"] == 97.9
    assert [rows["pools/sol-strategies.json"][0][k] for k in ("rank_30d", "score_30d", "days_30d")] == [3, 91.27, 30] and docs["pools/sol-strategies.json"]["pool"]["cut"] == 87.7
    assert rows["pools/xshin.json"][0]["rank_30d"] is None and docs["pools/jpool.json"]["pool"]["cut"] is None


def test_a_place_in_jpool_is_stake_for_the_rank():
    docs, rows = made()
    assert [(r["vote"], r["place"], r["member"], r["waits"]) for r in rows["pools/jpool.json"]] == [("v2", False, True, False), ("v3", True, False, True), ("v1", True, True, False)]
    assert docs["pools/jpool.json"]["pool"]["share_sol"] == 3500 and docs["pools/jpool.json"]["pool"]["places"] == 2


def test_how_much_a_pool_gave_to_whom_is_not_said():
    docs, _ = made()
    assert "9000" not in json.dumps(docs) and "7000" not in json.dumps([d["rows"] for d in docs.values()])


def test_a_pool_that_has_not_answered_has_no_file():
    assert pool_files.tables(PEOPLE, {}, {}, {}) == {}


class Answer:
    status_code = 200

    def json(self):
        return {"data": [{"voteId": "a", "perfRank": 1, "actualStakeDetails": {"performance": 5_000_000_000}}, {"voteId": "b", "perfRank": 2, "actualStakeDetails": {"performance": 0, "cg": 7}},
                         {"voteId": "c", "perfRank": 3, "actualStakeDetails": {}}]}


def test_no_stake_for_the_rank_is_no_place(monkeypatch):
    monkeypatch.setattr(pools_fetch.requests, "get", lambda *a, **k: Answer())
    found = pools_fetch.fetch_jpool(None, False, 7)
    assert found["places"] == 1 and [v["has_perf_stake"] for v in found["ranked"].values()] == [True, False, False]
    old = {**found, "places": 2, "ranked": {k: {**v, "has_perf_stake": k != "c"} for k, v in found["ranked"].items()}}           # kept by the version before
    assert pools_fetch.fetch_jpool(old, False, 7)["places"] == 1
