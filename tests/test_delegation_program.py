"""Who meets the rules of the delegation program of the Solana Foundation, and from which epoch on somebody will not."""

import json
from datetime import date

import calendar_feed
import delegation_program as program
import network_events
import split_snapshot
import timeline
import validator_series

NOW = {"agave": "4.5.1", "agave_max": None, "firedancer": "26.11.5", "firedancer_max": None, "frankendancer": None}
THEN = {**NOW, "agave": "4.5.2"}
VERSIONS = {"1125": NOW, "1126": NOW, "1127": NOW, "1128": NOW, "1129": THEN, "1130": THEN}
BEGINS = {1129: "2026-12-30T08:30+00:00"}


def answer(agave="4.5.2", franken="client not allowed", full="26.11.5", **more):
    """As https://api.solana.org/api/epoch/required_versions gives it."""
    return json.dumps({"data": [{"cluster": "mainnet-beta", "epoch": 1129, "agave_min_version": agave, "agave_max_version": None, "firedancer_min_version": franken,
                                 "firedancer_max_version": None, "firedancer_full_min_version": full, "firedancer_full_max_version": None, "inherited_from_prev_epoch": False, **more}]})


def person(vote, version="4.5.2", client="JitoBAM", commission=5, mev=10.0, stake=100_000):
    return {"vote": vote, "client": client, "version": version, "commission": commission, "mev": mev, "stake_sol": stake, "stake_pct": 0.02}


def report(people, epoch=1125, today="2026-12-26", votes=None, versions=VERSIONS):
    return program.report(versions, epoch, people, today, BEGINS.get, {"to_epoch": 1123, "validators": votes} if votes else None)


def test_what_the_foundation_answers():
    assert program.of_epoch(answer()) == THEN
    assert program.of_epoch(answer(franken="0.808.30014"))["frankendancer"] == "0.808.30014"


def test_what_cannot_be_read_stays_as_it_was():
    seen, errors = [], []

    def get(url):
        seen.append(url)
        if url.endswith("=1128"):
            raise OSError("no answer")
        return answer("4.5.1")
    out = program.read({"mainnet-beta": {"1124": NOW, "1128": THEN, "1129": THEN}, "testnet": {"900": NOW}}, {"mainnet-beta": 1125}, get, lambda cluster, e: errors.append(cluster))
    assert out["mainnet-beta"] == {"1125": NOW, "1126": NOW, "1127": NOW, "1128": THEN, "1129": THEN} and out["testnet"] == {"900": NOW}
    assert errors == ["mainnet-beta"] and len(seen) == 4                                     # after an error nobody else is asked


def test_which_release_the_program_takes():
    takes = lambda text, client="Agave": program.takes(THEN, client, text)
    assert takes("4.5.2") and takes("4.6.0") and takes("26.11.5", "Firedancer") and takes("26.12.1", "FireBAM")
    assert takes("4.5.1") is False and takes("4.5.2-rc.0") is False and takes("26.11.4", "Firedancer") is False
    assert takes("0.808.40502", "Frankendancer") is False                                       # a client that is not allowed at all
    assert takes("unknown") is None and takes("0.1.1", "Firedancer") is None                    # nobody can tell
    assert program.takes({**THEN, "agave_max": "4.5.3"}, "Agave", "4.6.0") is False


def test_who_is_too_old_today_and_who_will_be():
    metrics, rows = report([person("ready"), person("later", "4.5.1"), person("today", "4.5.0"), person("fire", "26.11.5", "Firedancer"), person("dumb", "unknown")])
    assert [(v["epoch"], v["agave"], v["begins"], v["not_ready"]) for v in metrics["versions"]] == [(1125, "4.5.1", None, 1), (1129, "4.5.2", BEGINS[1129], 2)]
    assert rows["later"]["fails"] == [] and (rows["later"]["version_from_epoch"], rows["later"]["version_needed"]) == (1129, "4.5.2")
    assert rows["today"]["fails"] == ["version"] and (rows["today"]["version_from_epoch"], rows["today"]["version_needed"]) == (1125, "4.5.2")   # enough for all epochs known
    assert all(rows[v]["version_from_epoch"] is None for v in ("ready", "fire", "dumb"))
    assert metrics["validators"] == 5 and metrics["fail"]["version"] == metrics["fail_any"] == 1


def test_commissions():
    _, rows = report([person("fine"), person("dear", commission=6), person("tips", mev=10.01), person("none", commission=None, mev=None)])
    assert {v: r["fails"] for v, r in rows.items()} == {"fine": [], "dear": ["commission"], "tips": ["mev_commission"], "none": []}


def test_the_rule_about_votes_begins_in_january_and_spares_the_small():
    votes = {"low": [99.9, 94.9], "small": [99.9, 20.0], "back": [90.0, 99.9], "off": [99.9, 0.0]}
    people = [person("low"), person("small", stake=24_999), person("back"), person("off"), person("new")]
    before, rows = report(people, votes=votes)
    assert not any(r["fails"] for r in rows.values()) and before["votes_below"] == 2 and before["votes_epoch"] == 1123
    after, rows = report(people, today="2027-01-04", votes=votes)
    assert {v for v, r in rows.items() if r["fails"] == ["votes"]} == {"low", "off"} and after["fail"]["votes"] == 2
    assert (rows["back"]["votes_pct"], rows["back"]["votes_below"], rows["back"]["votes_of"]) == (99.9, 1, 2) and rows["new"]["votes_pct"] is None


def test_votes_against_the_validator_in_the_middle():
    day = 86400
    starts = {e: e * day for e in range(100, 106)}                                              # the epoch 105 runs, 104 has just ended
    doc = lambda *p, stake=1000, first=100: {"from_epoch": first, "to_epoch": first + len(p) - 1, "performance_pct": list(p), "stake_sol": [stake] * len(p)}
    docs = {"a": doc(99, 99, 99, 99, None), "b": doc(98, 98, 98, 98, 50), "c": doc(99, 99, 99, 49.5, 99), "left": doc(99, 0, 0, 0, 0, stake=0), "new": doc(100, first=103)}
    out = validator_series.votes_of_the_middle(docs, starts, now=105 * day + 3600)
    assert out["to_epoch"] == 103 and out["validators"]["a"] == [100, 100, 100, 100.51]            # 104 has ended an hour ago
    assert out["validators"]["c"][2:] == [100, 50.25] and out["validators"]["new"] == [None, None, None, 101.52]
    assert "left" not in out["validators"]
    assert validator_series.votes_of_the_middle(docs, starts, now=100 * day) is None               # nothing is settled yet


def test_the_operator_hears_of_it_in_time():
    metrics, rows = report([person("later", "4.5.1"), person("today", "26.11.4", "FireBAM")])
    records = [{"vote_account": v, "client_type": c, "version": x, "sfdp": rows[v]} for v, c, x in (("later", "JitoBAM", "4.5.1"), ("today", "FireBAM", "26.11.4"))]
    found = timeline.warnings(records, None, None, program=metrics)
    assert found["later"] == {"program Agave 4.5.2": "From epoch 1129, about 30 December, the delegation program of the Solana Foundation takes no Agave older than 4.5.2, and this validator runs 4.5.1"}
    assert found["today"] == {"program Firedancer 26.11.5": "The delegation program of the Solana Foundation does not take Firedancer 26.11.4, which this validator runs. It needs 26.11.5"}
    low, rows = report([person("low")], today="2027-01-10", votes={"low": [91.2]})
    assert timeline.warnings([{"vote_account": "low", "version": "4.5.2", "sfdp": rows["low"]}], None, None, program=low)["low"] == {
        "program votes 1123": "In epoch 1123 it had 91% of the votes of the validator in the middle. The delegation program of the Solana Foundation asks for 95%"}


def test_the_node_on_testnet():
    needs = {"900": {**NOW, "firedancer": "26.12.0"}, "901": {**NOW, "firedancer": "26.12.0"}, "902": {**THEN, "firedancer": "26.12.0"}}
    nodes = {"T1": ("Agave", "4.5.2", False), "T2": ("Agave", "4.5.0-rc.1", False), "T3": ("Firedancer", "26.11.4", True), "T4": ("Jito", "4.5.1", False)}
    people = [{**person(f"m{i}"), "testnet": f"T{i}"} for i in range(1, 6)] + [person("m6")]
    metrics, rows = program.report(VERSIONS, 1125, people, "2026-12-26", BEGINS.get, None, {"epoch": 900, "versions": needs, "nodes": nodes})
    there = metrics["testnet"]
    assert [(v["epoch"], v["not_ready"]) for v in there["versions"]] == [(900, 2), (902, 3)] and (there["not_seen"], there["delinquent"]) == (1, 1)
    assert rows["m1"]["testnet"] == {"seen": True, "client": "Agave", "version": "4.5.2", "delinquent": False, "version_from_epoch": None, "version_needed": None}
    assert (rows["m3"]["testnet"]["version_from_epoch"], rows["m3"]["testnet"]["version_needed"]) == (900, "26.12.0")
    assert rows["m5"]["testnet"]["seen"] is False and rows["m6"]["testnet"] is None and not any(r["fails"] for r in rows.values())
    said = timeline.warnings([{"vote_account": v, "client_type": "JitoBAM", "version": "4.5.2", "sfdp": r} for v, r in rows.items()], None, None, program=metrics)
    assert set(said) == {"m2", "m3", "m4"} and said["m2"] == {"program testnet Agave 4.5.2": (
        "Its node on testnet runs Agave 4.5.0-rc.1, and the delegation program of the Solana Foundation needs 4.5.2 there. A node has to pass in 5 of the last 10 epochs of testnet")}
    assert "needs 4.5.2 there from epoch 902 of testnet on" in said["m4"]["program testnet Agave 4.5.2"]
    record = {"vote_account": "m3", "identity_pubkey": "M3", "client_type": "JitoBAM", "version": "4.5.2", "activated_stake_lamports": 1, "sfdp": rows["m3"]}
    doc = split_snapshot.sfdp([record], metrics, {})
    row = dict(zip(doc["fields"], doc["rows"][0]))
    assert (row["version"], row["testnet_version"], row["testnet_version_from_epoch"], row["testnet_delinquent"]) == ("4.5.2", "26.11.4", 900, True)
    without, rows = program.report(VERSIONS, 1125, people, "2026-12-26", BEGINS.get, None, {"epoch": 900, "versions": None, "nodes": nodes})
    assert without["testnet"] is None and rows["m2"]["testnet"] is None                             # the releases of testnet are not known


def test_where_too_much_stake_stands():
    big, dense, rare = ("Big Host", "DE", "Frankfurt am Main"), ("Dense Host", "NL", "Amsterdam"), ("Rare Host", "KE", "Nairobi")
    places = [(big, 15.0), (("Big Host", "US", "Ashburn"), 10.0), (dense, 15.5), (rare, 1.0), (None, 40.0)]
    people = [{**person("a"), "place": big}, {**person("b"), "place": dense}, {**person("c"), "place": rare}, person("d")]
    metrics, rows = program.report(VERSIONS, 1125, people, "2026-12-26", BEGINS.get, None, None, places)
    assert rows["a"]["place"] == {"provider_pct": 25.0, "site_pct": 15.0, "over": "provider"}              # less than 25%, so 25% is too much
    assert rows["b"]["place"] == {"provider_pct": 15.5, "site_pct": 15.5, "over": "site"} and rows["c"]["place"]["over"] is None and rows["d"]["place"] is None
    assert metrics["places"]["providers"][0] == {"provider": "Big Host", "stake_pct": 25.0, "participants": 1, "over": True}
    assert metrics["places"]["sites"][0] == {"provider": "Dense Host", "country_code": "NL", "city": "Amsterdam", "stake_pct": 15.5, "participants": 1, "over": True}
    assert not any(r["fails"] for r in rows.values())                                                   # the counting is ours, so it is a hint and no verdict
    record = lambda v, host: {"vote_account": v, "client_type": "Agave", "version": "4.5.2", "geolocation": {"provider": host}, "sfdp": rows[v]}
    said = timeline.warnings([record("a", "Big Host"), record("b", "Dense Host"), record("c", "Rare Host")], None, None, program=metrics)
    assert said["a"] == {"program provider Big Host": "Big Host has 25% of all stake by the count of SONDA, and the delegation program of the Solana Foundation asks for a provider with less than 25%"}
    assert "15.5% of all stake" in said["b"]["program site Dense Host"] and "c" not in said


def test_the_calendar_and_the_channel():
    metrics, _ = report([person("later", "4.5.1"), person("ready")])
    entries = calendar_feed.from_program(metrics, date(2026, 12, 26))
    assert [(e["id"], e["start"]) for e in entries] == [("program-1129", BEGINS[1129]), ("program-votes-2027-01-04", "2027-01-04")]
    assert "4.5.2" in entries[0]["title"] and "25,000 SOL" in entries[1]["text"]
    assert len(calendar_feed.from_program(metrics, date(2027, 1, 4))) == 1 and calendar_feed.from_program(None, date(2026, 12, 26)) == []
    memory, at = {}, lambda text: calendar_feed.datetime.fromisoformat(text).timestamp()
    assert network_events.program(memory, at("2026-12-28T08:00+00:00"), metrics) == []            # more than two days before
    (text,) = network_events.program(memory, at("2026-12-28T09:00+00:00"), metrics)
    assert "epoch 1129, in about 48 hours" in text and "1 of its 2 validators" in text
    assert network_events.program(memory, at("2026-12-29T09:00+00:00"), metrics) == []            # once is enough
    ready, _ = report([person("ready")])
    assert network_events.program({}, at("2026-12-29T09:00+00:00"), ready) == []                  # it concerns nobody


def test_the_file_of_the_program():
    metrics, rows = report([person("a", "4.5.1"), person("b")])
    record = lambda vote, stake: {"vote_account": vote, "identity_pubkey": vote.upper(), "client_type": "JitoBAM", "version": "4.5.1", "activated_stake_lamports": stake * 10**9, "sfdp": rows.get(vote)}
    doc = split_snapshot.sfdp([record("a", 5), record("b", 7), record("outside", 9)], metrics, {"epoch": 1125})
    table = [dict(zip(doc["fields"], row)) for row in doc["rows"]]
    assert [r["vote"] for r in table] == ["b", "a"] and table[1]["version_from_epoch"] == 1129 and table[1]["stake_sol"] == 5
    assert doc["meta"] == {"epoch": 1125, "count": 2} and doc["program"]["validators"] == 2
    assert split_snapshot.sfdp([record("outside", 9)], metrics, {}) is None
