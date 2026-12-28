"""Who meets the rules of the delegation program of the Solana Foundation, and from which epoch on somebody will not."""

import json
from datetime import date

import calendar_feed
import delegation_program as program
import network_events
import split_snapshot
import timeline

NOW = {"agave": "4.5.1", "agave_max": None, "firedancer": "26.11.5", "firedancer_max": None, "frankendancer": None}
THEN = {**NOW, "agave": "4.5.2"}
VERSIONS = {"1125": NOW, "1126": NOW, "1127": NOW, "1128": NOW, "1129": THEN, "1130": THEN}
BEGINS = {1129: "2026-12-30T08:30+00:00"}


def answer(agave="4.5.2", franken="client not allowed", full="26.11.5", **more):
    """As https://api.solana.org/api/epoch/required_versions gives it."""
    return json.dumps({"data": [{"cluster": "mainnet-beta", "epoch": 1129, "agave_min_version": agave, "agave_max_version": None, "firedancer_min_version": franken,
                                 "firedancer_max_version": None, "firedancer_full_min_version": full, "firedancer_full_max_version": None, "inherited_from_prev_epoch": False, **more}]})


def person(vote, version="4.5.2", client="JitoBAM", commission=5, mev=10.0, stake=100_000, votes=None, **more):
    return {"vote": vote, "identity": vote.upper(), "client": client, "version": version, "commission": commission, "mev": mev, "stake_sol": stake, "stake_pct": 0.02, "votes": votes, **more}


def report(people, epoch=1125, today="2026-12-26", versions=VERSIONS, **more):
    return program.report(versions, epoch, people, today, BEGINS.get, **more)


CONFIG = {"max_dcc": "15", "max_commission": "5", "max_company_concentration": "25", "max_third_party_stake": "1000000", "max_jito_commission_percent": "10", "min_epochs_with_testnet_stake": "5",
          "ignore_metric_reporting_requirement": True, "ignore_firedancer_metric_reporting_requirement": True}


def about(day="2026-12-24", votes=None, **config):
    """As https://api.solana.org/api/validators/epoch-stats gives it, the part that we use"""
    begun = int(calendar_feed.datetime.fromisoformat(f"{day}T21:49+00:00").timestamp())
    return {"config": {**CONFIG, **config}, "votes_landed": {"median_votes_landed": 431428.5, "min_votes_landed_percent": votes}, "epoch_start_timestamp": begun, "five_epoch_skip_rate": 0.0004}


def page(state="Bonus", issues=(), missed=0, votes=431428.5, stake=100_000, given=70_000, passed=10, skipped=0):
    """As https://api.solana.org/api/validators/details gives it, the part that we use"""
    return {"state": state, "issues": list(issues), "votes_landed": {"status": "measured", "votes_landed": votes} if votes else {"status": "not_admitted"},
            "activated_stake": str(stake * 10**9), "foundation_stake": str(given * 10**9), "bonus_or_baseline_in_last_10_testnet_epochs": passed, "five_epoch_skip_rate": skipped,
            "metric_reporting": {"missed_hour_count": missed, "source_results": {"agave_influx": {"reported_hours": 25 - missed}}}}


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
    assert out["mainnet-beta"] == {"1124": NOW, "1125": NOW, "1126": NOW, "1127": NOW, "1128": THEN, "1129": THEN} and out["testnet"] == {"900": NOW}
    assert "1124" not in program.read(out, {"mainnet-beta": 1128}, lambda url: answer("4.5.1"))["mainnet-beta"]          # the Foundation has judged it by then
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
    people = [person("low", votes=(94.9, 99.0)), person("small", stake=24_999, votes=(20.0, None)), person("fine", votes=(95.0, 90.0)), person("new")]
    before, rows = report(people)
    assert not any(r["fails"] for r in rows.values()) and rows["low"]["will_fail"] == ["votes"] and rows["small"]["will_fail"] == rows["fine"]["will_fail"] == []
    assert (before["will_fail"]["votes"], before["will_fail_any"], before["votes_below"], before["votes_epoch"], before["rules"]["votes_in_force"]) == (1, 1, 1, 1124, False)
    after, rows = report(people, today="2027-01-04")
    assert rows["low"]["fails"] == ["votes"] and after["fail"]["votes"] == 1 and not after["will_fail_any"] and rows["fine"]["votes_now_pct"] == 90.0


def test_votes_against_the_validator_in_the_middle():
    got = program.arrived({"a": (400_000, 40), "b": (400_000, 0), "c": (400_000, 80), "d": (400_000, 20), "low": (200_000, 20_016), "new": (0, 0)})
    assert got == {"a": 100, "b": 100.01, "c": 99.99, "d": 100.01, "low": 90.0} and program.arrived({}) == {}


def test_what_the_foundation_has_written_down():
    epochs = {1121: (about("2026-12-21"), {"A": page("None"), "B": page()}), 1123: (about(), {"A": page("None", ["INELIGIBLE_VERSION"], votes=None), "B": page(missed=6, votes=388285.65), "C": None}),
              1122: (about("2026-12-23"), {"A": page("None"), "B": page(missed=25, votes=431428.5)}), 1119: (about("2026-12-19"), {"A": page("None")})}
    doc = program.together(epochs)
    assert (doc["epoch"], doc["epochs"], doc["hours"], doc["begun"][:10]) == (1123, [1121, 1122, 1123], 25, "2026-12-24")       # 1120 is missing, so nobody knows what was before it
    assert doc["limits"] == {**program.LIMITS, "votes_pct": None, "skipped_pct": None, "metrics": {"agave": False, "firedancer": False}}
    a, b = doc["validators"]["A"], doc["validators"]["B"]
    assert (a["without"], a["silent"], a["votes_pct"], a["issues"]) == (3, 0, None, ["INELIGIBLE_VERSION"]) and "C" not in doc["validators"]
    assert (b["votes"], b["votes_pct"], b["silent"], b["without"], b["given_sol"], b["others_sol"]) == ([100, 100, 90], 90, 2, 0, 70_000, 30_000)
    assert (b["misses"], b["states"], a["states"]) == ([0, 25, 6], ["Bonus"] * 3, ["None"] * 3)
    metrics, _ = report([person("a"), person("b"), person("c")], official={"mainnet-beta": doc})
    assert metrics["official"]["epochs"] == [{"epoch": e, "validators": 2, "states": {"None": 1, "Bonus": 1}, "too_few_metrics": m, "too_few_votes": v} for e, m, v in ((1121, 0, 0), (1122, 1, 0), (1123, 1, 1))]
    assert program.of_limits({**about(), "votes_landed": {"min_votes_landed_percent": "0.95"}})["votes_pct"] == 95


def official(day="2026-12-24", mainnet=None, testnet=None, **config):
    return {"mainnet-beta": program.together({1123: (about(day, **config), mainnet or {})}), "testnet": program.together({900: (about(day, **config), testnet or {})})}


def test_metrics_and_testnet_by_the_count_of_the_foundation():
    people = [person("good", testnet="T1"), person("mute", testnet="T2"), person("late", testnet="T3"), person("lost", testnet="T4"), person("nobody")]
    mainnet = {"GOOD": page(missed=5), "MUTE": page(missed=25, given=60_000), "LATE": page(), "LOST": page("None", ["INELIGIBILE_TESTNET_HISTORY"], passed=4, given=0)}
    testnet = {"T1": page(), "T2": page(missed=25), "T3": page("None", ["INELIGIBLE_VERSION"], missed=6, passed=None), "T4": page("None", ["INELIGIBLE_VERSION", "HIGH_SKIP_RATE"])}
    metrics, rows = report(people, official=official(mainnet=mainnet, testnet=testnet))
    assert {v: (r["fails"], r["will_fail"]) for v, r in rows.items()} == {
        "good": ([], []), "mute": ([], ["metrics", "testnet_metrics"]), "late": ([], ["testnet_metrics"]), "lost": (["testnet"], []), "nobody": ([], [])}
    assert metrics["will_fail"] == {"votes": 0, "metrics": 1, "testnet_metrics": 2} and metrics["will_fail_any"] == 2 and metrics["fail"]["testnet"] == 1 and metrics["not_checked"] == []
    own = metrics["official"]
    assert (own["epoch"], own["testnet_epoch"], own["validators"], own["states"], own["testnet_states"]) == (1123, 900, 4, {"Bonus": 3, "None": 1}, {"Bonus": 2, "None": 2})
    assert own["issues"] == [{"code": "INELIGIBILE_TESTNET_HISTORY", "text": "its node on testnet had not passed often enough", "validators": 1}]
    assert own["metrics"] == {"hours": 25, "too_few": 1, "none": 1, "testnet_too_few": 2, "with_stake": 1, "stake_sol": 60_000, "stake_pct": 30.0}
    assert rows["mute"]["official"] == {"state": "Bonus", "issues": [], "metrics_missed": 25, "metrics_epochs": 1, "without": 0, "votes_pct": 100, "skipped_pct": 0,
                                       "testnet": {"state": "Bonus", "issues": [], "metrics_missed": 25, "metrics_epochs": 1, "passed": 10, "of_ten": None}}
    assert rows["nobody"]["official"] is None and rows["lost"]["votes_of"] == 1
    later, rows = report(people, today="2027-01-04", official=official(mainnet=mainnet, testnet=testnet))
    assert rows["mute"]["fails"] == ["metrics"] and rows["late"]["fails"] == [] and not later["will_fail_any"] and later["rules"]["metrics_in_force"]
    assert report(people)[0]["not_checked"] == ["metrics", "testnet"] and report(people)[0]["official"] is None
    # who got nothing for another reason still had the stake of the last epoch, but it is on its way out: silence costs it nothing more
    mainnet["LOST"] = page("None", ["INELIGIBLE_VERSION"], missed=25, given=50_000)
    own = report(people, official=official(mainnet=mainnet, testnet=testnet))[0]["official"]["metrics"]
    assert (own["too_few"], own["none"], own["with_stake"], own["stake_sol"], own["stake_pct"]) == (2, 2, 1, 60_000, 30.0)


def test_the_foundation_itself_says_whether_a_rule_is_in_force():
    force = program.in_force
    assert not force("2027-01-04", "2027-01-03", "2026-12-24T21:49", None) and force("2027-01-04", "2027-01-04", "2027-01-02T10:00", None)
    assert not force("2027-01-04", "2027-01-09", "2027-01-05T10:00", None)                            # it has judged an epoch of these days and did not ask for it
    assert force("2027-01-04", "2027-01-09", "2027-01-05T10:00", 95) and force("2027-01-04", "2026-12-30", "2026-12-28T10:00", True)
    early = official(mainnet={"MUTE": page(missed=25), "FIRE": page(missed=25)}, ignore_metric_reporting_requirement=False)
    _, rows = report([person("mute"), person("fire", "26.11.5", "FireBAM")], official=early)
    assert rows["mute"]["fails"] == ["metrics"] and rows["fire"]["will_fail"] == ["metrics"]              # every program has a switch of its own
    dear = official(mainnet={"A": page()}, max_commission="3", max_third_party_stake="20000")
    metrics, rows = report([person("a", commission=4, others_sol=25_000)], official=dear)
    assert rows["a"]["fails"] == ["commission", "stake"] and metrics["rules"]["commission_pct"] == 3 and metrics["rules"]["others_sol"] == 20000


def test_the_operator_hears_of_it_in_time():
    metrics, rows = report([person("later", "4.5.1"), person("today", "26.11.4", "FireBAM")])
    records = [{"vote_account": v, "client_type": c, "version": x, "sfdp": rows[v]} for v, c, x in (("later", "JitoBAM", "4.5.1"), ("today", "FireBAM", "26.11.4"))]
    found = timeline.warnings(records, None, None, program=metrics)
    assert found["later"] == {"program Agave 4.5.2": "From epoch 1129, about 30 December, the delegation program of the Solana Foundation takes no Agave older than 4.5.2, and this validator runs 4.5.1"}
    assert found["today"] == {"program Firedancer 26.11.5": "The delegation program of the Solana Foundation does not take Firedancer 26.11.4, which this validator runs. It needs 26.11.5"}
    said = lambda metrics, rows: timeline.warnings([{"vote_account": v, "client_type": "JitoBAM", "version": "4.5.2", "sfdp": r} for v, r in rows.items()], None, None, program=metrics)
    begins = "In epoch 1124 it had 91.2% of the votes of the validator in the middle, and "
    assert said(*report([person("low", votes=(91.2, None))], today="2027-01-10"))["low"] == {"program votes 1124": begins + "the delegation program of the Solana Foundation asks for 95%"}
    assert said(*report([person("low", votes=(91.2, None))]))["low"] == {"program votes 1124": begins + "from 4 January 2027 on the delegation program of the Solana Foundation asks for 95%"}


def test_the_operator_hears_what_only_the_foundation_knows():
    people = [person(v, client=c, version=x, testnet=f"T-{v}") for v, c, x in (("mute", "JitoBAM", "4.5.2"), ("fire", "FireBAM", "26.11.5"), ("edge", "JitoBAM", "4.5.2"), ("gone", "JitoBAM", "4.5.2"), ("large", "JitoBAM", "4.5.2"))]
    none = lambda *issues: page("None", issues, given=0, passed=4)
    mainnet = {"MUTE": page(missed=25), "FIRE": page(missed=7), "EDGE": page(passed=6), "GONE": none("INELIGIBILE_TESTNET_HISTORY"), "LARGE": page("None", ["HIGH_THIRD_PARTY_STAKE"], given=0)}
    testnet = {"T-mute": page(missed=9), "T-fire": page(), "T-edge": page("None", ["INELIGIBLE_VERSION", "HIGH_SKIP_RATE"]), "T-gone": page(), "T-large": page()}
    both = {"mainnet-beta": program.together({e: (about(), mainnet) for e in range(1117, 1124)}), "testnet": program.together({900: (about(), testnet)})}

    def said(today):
        metrics, rows = report(people, today=today, official=both)
        records = [{"vote_account": p["vote"], "client_type": p["client"], "version": p["version"], "sfdp": rows[p["vote"]]} for p in people]
        return timeline.warnings(records, None, None, program=metrics)
    now = said("2026-12-26")
    assert now["mute"] == {
        "program metrics 2026-12": "In epoch 1123 the Solana Foundation got no metrics from this validator at all. Its delegation program accepts 5 hours without them, and from 4 January 2027 on "
                                   "it takes its stake away from whoever misses more. On Agave SOLANA_METRICS_CONFIG switches them on",
        "program testnet metrics 2026-12": "In epoch 900 of testnet the Solana Foundation got no metrics from its node there for 9 of 25 hours. From 4 January 2027 on its delegation program does not count such an epoch, "
                                           "and a node has to pass in 5 of the last 10"}
    assert "for 7 of 25 hours" in now["fire"]["program metrics 2026-12"] and now["fire"]["program metrics 2026-12"].endswith("On Firedancer telemetry = true switches them on")
    assert now["edge"] == {"program testnet epochs": "Its node on testnet did not pass in epoch 900 of testnet, because its release was too old and it had skipped too many of its blocks. It has passed in 6 of the last 10 epochs there. "
                                                     "The delegation program of the Solana Foundation asks for 5, so its stake on mainnet can be gone in two more epochs"}
    assert now["gone"] == {"program testnet lost": "Its node on testnet has passed in 4 of the last 10 epochs there. With fewer than 5 the delegation program of the Solana Foundation gives no stake on mainnet",
                           "program idle 1": "It has got no stake from the delegation program of the Solana Foundation for 7 epochs in a row, the last time because its node on testnet had not passed often enough. By its rules a validator is out of the program after 10"}
    assert "large" not in now                                                                             # it has grown out of the program
    assert "hours without them, and it takes its stake away" in said("2027-01-04")["mute"]["program metrics 2026-12"]
    assert [x["kind"] for x in timeline.to_do(now)["mute"]] == ["program", "program"]


def test_who_skips_too_many_blocks_gets_nothing_for_the_stake_of_others():
    mainnet = {"SLOW": page("Baseline", ["HIGH_SKIP_RATE"], skipped=0.0712), "FAST": page(skipped=0.0004)}
    metrics, rows = report([person("slow"), person("fast")], official=official(mainnet=mainnet, max_skip_rate="0.05"))
    assert metrics["rules"]["skipped_pct"] == 5.04 and (rows["slow"]["official"]["skipped_pct"], rows["fast"]["official"]["skipped_pct"]) == (7.12, 0.04)
    said = timeline.warnings([{"vote_account": v, "client_type": "JitoBAM", "version": "4.5.2", "sfdp": r} for v, r in rows.items()], None, None, program=metrics)
    assert said == {"slow": {"program skipped 2026-12": "In epoch 1123 the delegation program of the Solana Foundation gave it nothing for the stake of others, because it had skipped 7.1% of its blocks in five epochs. "
                                                        "It accepts up to 5.0%, five points more than all validators together"}}
    without, _ = report([person("slow")], official=official(mainnet=mainnet))
    assert without["rules"]["skipped_pct"] is None                                                                       # the Foundation has not said how much more it accepts


def test_the_node_on_testnet():
    needs = {"900": {**NOW, "firedancer": "26.12.0"}, "901": {**NOW, "firedancer": "26.12.0"}, "902": {**THEN, "firedancer": "26.12.0"}}
    nodes = {"T1": ("Agave", "4.5.2", False), "T2": ("Agave", "4.5.0-rc.1", False), "T3": ("Firedancer", "26.11.4", True), "T4": ("Jito", "4.5.1", False)}
    people = [{**person(f"m{i}"), "testnet": f"T{i}"} for i in range(1, 6)] + [person("m6")]
    at = {"provider": "Hetzner", "country_code": "DE", "city": "Falkenstein"}
    metrics, rows = program.report(VERSIONS, 1125, people, "2026-12-26", BEGINS.get, {"epoch": 900, "versions": needs, "nodes": nodes, "places": {"T1": at}})
    there = metrics["testnet"]
    assert [(v["epoch"], v["not_ready"]) for v in there["versions"]] == [(900, 2), (902, 3)] and (there["not_seen"], there["delinquent"]) == (1, 1)
    assert rows["m1"]["testnet"] == {"seen": True, "client": "Agave", "version": "4.5.2", "delinquent": False, "version_from_epoch": None, "version_needed": None, "place": at}
    assert rows["m3"]["testnet"]["place"] is None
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
    without, rows = program.report(VERSIONS, 1125, people, "2026-12-26", BEGINS.get, {"epoch": 900, "versions": None, "nodes": nodes})
    assert without["testnet"] is None and rows["m2"]["testnet"] is None                             # the releases of testnet are not known


GOOD, BAD = "Bonus", "None"


def test_how_often_it_has_passed_and_what_comes_of_it():
    """As it was in December 2026: Agave 4.5.0-rc.1 was too old from epoch 1120 of testnet on, and on 27 December the stake on mainnet went."""
    old = lambda e: e < 1120
    ten = lambda last, running, holds=old: program.of_ten([GOOD if e < 1120 else BAD for e in range(last - 9, last + 1)], list(range(last - 9, last + 1)), running, holds, 5)
    assert ten(1119, 1121) == {"passed": 10, "too_few_after": 1125, "enough_after": None, "from_epoch": None}        # five days before
    assert ten(1124, 1125) == {"passed": 5, "too_few_after": 1125, "enough_after": 1130, "from_epoch": 1126}         # epoch 1125 has begun with the old release: too late
    assert ten(1125, 1127) == {"passed": 4, "too_few_after": 1125, "enough_after": 1132, "from_epoch": 1128}
    assert ten(1125, 1128, lambda e: old(e) or e > 1127) == {"passed": 4, "too_few_after": 1125, "enough_after": 1132, "from_epoch": 1128}        # it has been updated
    assert ten(1119, 1121, lambda e: True) == {"passed": 10, "too_few_after": None, "enough_after": None, "from_epoch": None}
    assert program.of_ten([GOOD] * 9, list(range(1111, 1120)), 1121, old, 5) is None is program.of_ten([None] + [GOOD] * 9, list(range(1110, 1120)), 1121, old, 5)


def ten_epochs(rows, ran=None):
    """official for people whose nodes on testnet came out like this. rows: {identity: (states of 891..900, what stands on its page)}"""
    pages = {e: {f"T-{k}": page(states[i], ["INELIGIBLE_VERSION"] if states[i] == BAD else ()) for k, (states, _) in rows.items()} for i, e in enumerate(range(891, 901))}
    there = program.together({e: (about(), x) for e, x in pages.items()})
    return {"mainnet-beta": program.together({1124: (about(), {k: page(passed=n) for k, (_, n) in rows.items()})}), "testnet": {**there, "ran": ran or {}}}


def test_the_stake_that_goes_because_of_testnet():
    needs = {"900": NOW, "901": NOW, "902": NOW, "904": THEN}
    nodes = {"T-LOST": ("Agave", "4.5.0-rc.1", False), "T-SOON": ("Agave", "4.5.0", False), "T-FINE": ("Agave", "4.5.2", False), "T-LATE": ("Agave", "4.5.1", False), "T-BACK": ("Agave", "4.5.1", False)}
    people = [person(v, testnet=f"T-{v.upper()}") for v in ("lost", "soon", "fine", "late", "back")]
    rows = {"LOST": ([GOOD] * 4 + [BAD] * 6, 5), "SOON": ([GOOD] * 8 + [BAD] * 2, 9), "FINE": ([GOOD] * 10, 10), "LATE": ([GOOD] * 10, 10), "BACK": ([BAD] * 5 + [GOOD] * 5, 4)}
    stake = {"at": "2026-12-26T16:00:00+00:00", "epoch": 1125, "acted": "2026-12-26T15:16:52+00:00", "runs": [], "votes": {"lost": [0, 67_000, 0], "soon": [70_000, 0, 0], "fine": [80_000, 0, 0]}}
    metrics, found = report(people, official=ten_epochs(rows, {"902": {"T-LATE": ["Agave", "4.5.0"]}}), testnet={"epoch": 902, "versions": needs, "nodes": nodes}, stake=stake)
    of = {v: r["official"]["testnet"]["of_ten"] for v, r in found.items()}
    assert of["lost"] == {"passed": 4, "too_few_after": 900, "enough_after": 907, "from_epoch": 903}
    assert of["soon"] == {"passed": 8, "too_few_after": 904, "enough_after": None, "from_epoch": None}
    assert of["fine"]["too_few_after"] is None and of["late"]["too_few_after"] == 908            # 902 began with an old release, and from 904 on this one is too old as well
    assert {v: r["fails"] for v, r in found.items()} == {"lost": ["testnet"], "soon": [], "fine": [], "late": [], "back": []}        # back has passed in five again, the page is older
    assert metrics["testnet"]["too_few_after"] == [{"epoch": 900, "validators": 1, "with_stake": 1, "sol": 67_000}, {"epoch": 904, "validators": 1, "with_stake": 1, "sol": 70_000},
                                                   {"epoch": 908, "validators": 1, "with_stake": 0, "sol": 0}, {"epoch": 909, "validators": 1, "with_stake": 0, "sol": 0}]
    why = [{"code": "INELIGIBILE_TESTNET_HISTORY", "text": "its node on testnet had not passed often enough", "validators": 1}]
    assert metrics["stake"]["leaves"] == {"validators": 1, "sol": 67_000, "issues": None, "ours": why}
    said = timeline.warnings([{"vote_account": v, "client_type": "JitoBAM", "version": "4.5.2", "sfdp": r} for v, r in found.items()], None, None, program=metrics)
    runs = "Its node on testnet runs Agave 4.5.0{}, and the delegation program of the Solana Foundation needs 4.5.2 there. "
    assert said["lost"] == {
        "program stake 1125": "The Solana Foundation has taken the stake of its delegation program back. It counts until epoch 1126 begins. The reason: its node on testnet had not passed often enough",
        "program testnet lost": runs.format("-rc.1") + "It has passed in 4 of the last 10 epochs there. With fewer than 5 the delegation program of the Solana Foundation gives no stake on mainnet. "
                                                       "It has 5 again after epoch 907 of testnet at the earliest, if it passes in every one from 903 on"}
    assert said["soon"] == {"program testnet Agave 4.5.2": runs.format("") + "A node has to pass in 5 of the last 10 epochs of testnet, and this one has passed in 8. "
                                                                            "With this release that is too few after epoch 904 there, and then the program gives no stake on mainnet"}
    assert set(said) == {"lost", "soon", "late", "back"}
    doc = split_snapshot.sfdp([{"vote_account": "lost", "identity_pubkey": "LOST", "client_type": "JitoBAM", "version": "4.5.2", "activated_stake_lamports": 1, "sfdp": found["lost"]}], metrics, {})
    row = dict(zip(doc["fields"], doc["rows"][0]))
    assert (row["testnet_passed"], row["testnet_too_few_after"], row["testnet_enough_after"], row["stake"]) == (4, 900, 907, "leaves")
    # ten epochs are not known yet: the page is all that there is
    without = {**ten_epochs(rows), "testnet": program.together({900: (about(), {"T-LOST": page(BAD)})})}
    metrics, found = report(people, official=without, testnet={"epoch": 902, "versions": needs, "nodes": nodes})
    assert metrics["testnet"]["too_few_after"] is None and found["lost"]["fails"] == [] and found["back"]["fails"] == ["testnet"]


def test_a_node_that_nobody_sees_is_not_judged_by_its_release():
    rows = {"AWAY": ([GOOD] * 6 + [BAD] * 4, 6)}
    _, found = report([person("away", testnet="T-AWAY")], official=ten_epochs(rows), testnet={"epoch": 902, "versions": {"902": NOW}, "nodes": {}})
    assert found["away"]["official"]["testnet"]["of_ten"] == {"passed": 6, "too_few_after": None, "enough_after": None, "from_epoch": None}


def test_where_too_much_stake_stands():
    big, dense, rare = ("Big Host", "DE", "Frankfurt am Main"), ("Dense Host", "NL", "Amsterdam"), ("Rare Host", "KE", "Nairobi")
    places = [(big, 15.0), (("Big Host", "US", "Ashburn"), 10.0), (dense, 15.5), (rare, 1.0), (None, 40.0)]
    people = [{**person("a"), "place": big}, {**person("b"), "place": dense}, {**person("c"), "place": rare}, person("d")]
    metrics, rows = report(people, places=places)
    assert rows["a"]["place"] == {"provider_pct": 25.0, "site_pct": 15.0, "over": "provider"}              # less than 25%, so 25% is too much
    assert rows["b"]["place"] == {"provider_pct": 15.5, "site_pct": 15.5, "over": "site"} and rows["c"]["place"]["over"] is None and rows["d"]["place"] is None
    assert metrics["places"]["providers"][0] == {"provider": "Big Host", "stake_pct": 25.0, "participants": 1, "over": True}
    assert metrics["places"]["sites"][0] == {"provider": "Dense Host", "country_code": "NL", "city": "Amsterdam", "stake_pct": 15.5, "participants": 1, "over": True}
    assert not any(r["fails"] for r in rows.values())                                                   # the counting is ours, so it is a hint and no verdict
    record = lambda v, host: {"vote_account": v, "client_type": "Agave", "version": "4.5.2", "geolocation": {"provider": host}, "sfdp": rows[v]}
    said = timeline.warnings([record("a", "Big Host"), record("b", "Dense Host"), record("c", "Rare Host")], None, None, program=metrics)
    assert said["a"] == {"program provider Big Host": "Big Host has 25% of all stake by the count of SONDA, and the delegation program of the Solana Foundation asks for a provider with less than 25%"}
    assert "15.5% of all stake" in said["b"]["program site Dense Host"] and "c" not in said
    judged = official(mainnet={"A": page("None", ["HIGH_COMPANY_CONCENTRATION"], given=0), "D": page("None", ["HIGH_COMPANY_CONCENTRATION"], given=0)})
    metrics, rows = report(people, places=places, official=judged)
    assert rows["a"]["fails"] == ["provider"] and rows["d"]["fails"] == []                              # now the Foundation says so too; the other one has left that provider
    assert timeline.warnings([record("a", "Big Host")], None, None, program=metrics)["a"]["program provider Big Host"].endswith("than 25%. In epoch 1123 it gave this validator nothing for that reason")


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
    metrics, _ = report([person("mute", testnet="T"), person("low", votes=(90, 90)), person("ready")], official=official(mainnet={"MUTE": page(missed=25)}, testnet={"T": page(missed=25)}))
    memory = {}
    assert network_events.program(memory, at("2027-01-01T23:00+00:00"), metrics) == []            # two days before 4 January
    (text,) = network_events.program(memory, at("2027-01-02T00:05+00:00"), metrics)
    assert "From 4 January on" in text and "Of its 3 validators 1 reported too little in epoch 1123, 1 with their node on testnet, and 1 had too few votes" in text
    assert network_events.program(memory, at("2027-01-02T09:00+00:00"), metrics) == [] and network_events.program({}, at("2027-01-04T00:05+00:00"), metrics) == []


def test_the_channel_says_when_the_foundation_has_changed_a_limit():
    people, memory = [person("a", others_sol=400_000), person("b", others_sol=50_000)], {}
    now = lambda **config: report(people, official=official(mainnet={"A": page(), "B": page()}, **config))[0]
    assert network_events.limits(memory, report(people)[0]) == [] and "limits" not in memory          # our own constants are no news
    assert network_events.limits(memory, now()) == [] == network_events.limits(memory, now())
    (text,) = network_events.limits(memory, now(max_third_party_stake="300000"))
    assert "In epoch 1123 the program of the Solana Foundation asked for not more than 300,000 SOL of stake from others. Until now it was 1,000,000.\n1 of its 2 validators does not meet that today." in text
    assert network_events.limits(memory, now(max_third_party_stake="300000")) == [] and network_events.limits(memory, report(people)[0]) == []
    assert "All of its 2 validators meet that today." in "".join(network_events.limits(memory, now(max_third_party_stake="300000", max_commission="10")))


def test_the_file_of_the_program():
    metrics, rows = report([person("a", "4.5.1"), person("b")])
    record = lambda vote, stake: {"vote_account": vote, "identity_pubkey": vote.upper(), "client_type": "JitoBAM", "version": "4.5.1", "activated_stake_lamports": stake * 10**9, "sfdp": rows.get(vote)}
    doc = split_snapshot.sfdp([record("a", 5), record("b", 7), record("outside", 9)], metrics, {"epoch": 1125})
    table = [dict(zip(doc["fields"], row)) for row in doc["rows"]]
    assert [r["vote"] for r in table] == ["b", "a"] and table[1]["version_from_epoch"] == 1129 and table[1]["stake_sol"] == 5
    assert doc["meta"] == {"epoch": 1125, "count": 2} and doc["program"]["validators"] == 2
    assert split_snapshot.sfdp([record("outside", 9)], metrics, {}) is None
    metrics, rows = report([person("a", testnet="T")], official=official(mainnet={"A": page(missed=7, passed=6)}, testnet={"T": page("None", ["INELIGIBLE_VERSION"])}))
    doc = split_snapshot.sfdp([{**record("a", 5), "sfdp": rows["a"]}], metrics, {})
    row = dict(zip(doc["fields"], doc["rows"][0]))
    assert [row[k] for k in ("state", "issues", "metrics_missed", "without", "will_fail", "testnet_state", "testnet_issues", "testnet_metrics_missed", "testnet_passed")] == [
        "Bonus", [], 7, 0, ["metrics"], "None", ["INELIGIBLE_VERSION"], 0, 6]
