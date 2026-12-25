"""What comes next, as a calendar."""

import json
from datetime import date, datetime, timedelta, timezone

import calendar_feed
import upgrades

PAGE = """This is a tentative schedule for the stabilisation and roll-out of Agave v5.0.

|Milestone|Target Date|Delivery Date|
|:--------|:----------|:------------|
|Create v5.0 branch and update master branch version to v5.1|2026-12-07|2026-12-22|
|Testnet: Recommend nodes running Agave adopt v5.0|2026-12-28||
|Testnet: Begin cluster restart and downgrade/upgrade procedure|~2027-01-15~2027-01-18||
|Mainnet-beta: Ask for volunteers to take 20% of stake to v5.0|2026-11-30|2026-12-01|
|Mainnet: Recommend v5.0 for general adoption|2027-01-25||
|Mainnet: Begin v5.0 feature activations|2026-12-14|-|
"""
NOW = datetime(2026, 12, 25, 20, 0, tzinfo=timezone.utc)
SUMMARY = {"epoch": 1124, "epoch_completed_percent": 75.0, "timestamp": "2026-12-25T20:00:00+00:00", "metrics": {
    "chain": {"slot_time_ms_typical": 200.0, "status": "live"},
    "upgrades": {"queue": [{"id": "A" * 43, "simds": ["0290"], "title": "Relax block constraint", "min": {"agave": "4.5.0", "firedancer": None}, "waits": True, "ready_stake_pct": 98.84},
                           {"id": "B" * 43, "simds": ["0550"], "title": "Double disinflation rate", "min": {}, "waits": False, "ready_stake_pct": 81.6}], "later": []}}}


def unfolded(text):
    assert all(len(line.encode()) <= 75 for line in text.split("\r\n")) and text.endswith("END:VCALENDAR\r\n") and "\n" not in text.replace("\r\n", "")
    return text.replace("\r\n ", "").split("\r\n")


def test_the_schedule_of_a_release():
    d = upgrades.read_calendar(PAGE, "5.0")
    assert d["recommended"] == ["2027-01-25", None] and [r[0] for r in d["rows"]] == ["testnet", "testnet", "mainnet-beta", "mainnet-beta", "mainnet-beta"]
    events = {e["title"]: e for e in calendar_feed.from_schedule({"5.0": d}, NOW.date())}
    assert set(events) == {"Testnet: time to move to Agave 5.0", "Testnet is restarted, and downgraded and upgraded for practice",
                           "Mainnet: volunteers take the first 20% of the stake to Agave 5.0", "Mainnet: Agave 5.0 is recommended to everybody"}       # a date that has passed in silence is left out
    done = events["Mainnet: volunteers take the first 20% of the stake to Agave 5.0"]
    assert done["done"] and done["start"] == "2026-12-01" and events["Testnet is restarted, and downgraded and upgraded for practice"]["start"] == "2027-01-18"
    assert calendar_feed.from_schedule({"5.0": d}, date(2027, 3, 20)) == [] and calendar_feed.from_schedule({"4.4": {"recommended": ["2026-11-02", None]}}, NOW.date()) == []
    assert calendar_feed.plain("Testnet", "Something new", "5.0") == "Testnet: Something new"


def test_when_the_next_epoch_begins():
    """A quarter of 432,000 slots of 200 ms is left: six hours."""
    assert calendar_feed.next_epoch(SUMMARY) == NOW + timedelta(hours=6)
    epochs = calendar_feed.from_epochs(SUMMARY)
    assert [e["start"] for e in epochs[:2]] == ["2026-12-26T02:00+00:00", "2026-12-27T02:00+00:00"] and epochs[0]["title"] == "Epoch 1125 begins (about)"
    halted = {**SUMMARY, "metrics": {**SUMMARY["metrics"], "chain": {"slot_time_ms_typical": 200.0, "status": "halted"}}}
    assert calendar_feed.next_epoch(halted) is None and calendar_feed.from_epochs(halted) == [] and calendar_feed.from_rules("testnet", halted) == []


def test_a_rule_that_opens_with_the_next_epoch():
    rule, = calendar_feed.from_rules("mainnet-beta", SUMMARY)
    assert rule["title"] == "Mainnet: SIMD-0290 opens with epoch 1125" and rule["start"] == "2026-12-26T02:00+00:00"
    assert rule["text"].startswith("Relax block constraint. Needs Agave 4.5.0 or later. 98.84% of the stake is ready.")


def test_the_file(tmp_path):
    folder = tmp_path / "current" / "mainnet-beta"
    folder.mkdir(parents=True)
    (tmp_path / "upgrades.json").write_text(json.dumps({"calendar": {"5.0": upgrades.read_calendar(PAGE, "5.0")}}))
    (folder / "network_summary.json").write_text(json.dumps(SUMMARY))
    (folder / "jito.json").write_text(json.dumps({"scoring_at": 1798759800, "scoring_epoch": 1130, "places": 250, "rows": [[1]], "forecast": {"last_place": {"commission_max": 5, "mev_commission_avg": 4.2}}}))
    files, doc, state = calendar_feed.build(tmp_path, NOW, {})
    assert set(files) == {"calendar", "calendar/epochs", "calendar/testnet", "calendar/devnet", "calendar/mainnet-beta"}
    lines = unfolded(files["calendar"])
    assert lines.count("BEGIN:VEVENT") == lines.count("END:VEVENT") == len(doc["events"]) == 6 and "SUMMARY:Testnet is restarted\\, and downgraded and upgraded for practice" in lines
    assert "DTSTART;VALUE=DATE:20270125" in lines and "DTEND;VALUE=DATE:20270126" in lines and "DTSTART:20261231T233000Z" in lines and "DTEND:20261231T234500Z" in lines
    assert len({x for x in lines if x.startswith("UID:")}) == 6 and unfolded(files["calendar/devnet"]).count("BEGIN:VEVENT") == 0 and unfolded(files["calendar/testnet"]).count("BEGIN:VEVENT") == 2
    # an hour later nothing has changed, so nothing is new; a date that moves makes its entry new
    later = NOW + timedelta(hours=1)
    assert calendar_feed.build(tmp_path, later, state)[0]["calendar/testnet"] == files["calendar/testnet"]
    (tmp_path / "upgrades.json").write_text(json.dumps({"calendar": {"5.0": upgrades.read_calendar(PAGE.replace("2027-01-25", "2027-01-27"), "5.0")}}))
    moved = {e["title"]: e for e in calendar_feed.build(tmp_path, later, state)[1]["events"]}
    assert moved["Mainnet: Agave 5.0 is recommended to everybody"]["changed"] == "2026-12-25T21:00:00+00:00" and moved["Testnet: time to move to Agave 5.0"]["changed"] == "2026-12-25T20:00:00+00:00"
    assert calendar_feed.build(tmp_path / "empty", NOW, {})[1]["events"] == []


def test_long_lines_are_not_cut_within_a_letter():
    text = "DESCRIPTION:" + "São Paulo, Šiauliai; " * 20
    folded = calendar_feed.fold(text)
    assert all(len(x.encode()) <= 75 for x in folded.split("\r\n")) and folded.replace("\r\n ", "") == text


def test_the_work_of_a_provider_has_its_own_calendar(tmp_path):
    work = {"id": "x1", "provider": "Latitude.sh", "kind": "maintenance", "state": "ahead", "part": "site", "title": "Tokyo - Border Layer", "from": "2026-12-28T14:00+00:00", "to": "2026-12-28T20:00+00:00",
            "cities": [{"city": "Tokyo", "country_code": "JP"}], "url": "https://status.latitude.sh/incidents/x1"}
    (tmp_path / "notices").mkdir()
    (tmp_path / "notices" / "notices.json").write_text(json.dumps({"notices": [work, {**work, "id": "x2", "part": "service"}, {**work, "id": "x3", "kind": "incident", "to": None}]}))
    files, doc, _ = calendar_feed.build(tmp_path, datetime(2026, 12, 26, tzinfo=timezone.utc), {})
    text = "\n".join(unfolded(files["calendar/providers/latitude-sh"]))
    assert text.count("BEGIN:VEVENT") == 1 and "DTSTART:20261228T140000Z" in text and "DTEND:20261228T200000Z" in text and "SUMMARY:Tokyo - Border Layer" in text
    assert "Announced by Latitude.sh for Tokyo." in text and not doc["events"] and "x1" not in files["calendar"]                # not in the calendar of the network
