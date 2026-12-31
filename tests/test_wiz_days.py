"""The average of 30 days, by which the pool of SOL Strategies chooses."""

import gzip
import json

import pools_fetch
import wiz_days


def history(monkeypatch, past):
    asked = []
    monkeypatch.setattr(wiz_days, "PAUSE_S", 0)
    monkeypatch.setattr(wiz_days, "ask", lambda vote: asked.append(vote) or past.get(vote, []))
    return asked


def test_the_day_of_a_reading_is_the_one_in_utc():
    assert [wiz_days.when(x) for x in ("2026-12-29 18:40:24.682441+01", "2026-12-29 00:40:24.68+01", "2026-12-28 23:10:00-02", "2026-12-29 00:00:00+00")] == ["2026-12-29", "2026-12-28", "2026-12-29", "2026-12-29"]


def test_the_past_once_and_then_our_own_readings(tmp_path, monkeypatch):
    asked = history(monkeypatch, {"a": [("2026-11-30", 0.5), ("2026-11-30", 0.7), ("2026-12-28", 0.9), ("2026-12-29", 0.1)], "b": [("2026-12-28", 0.2)]})
    assert wiz_days.Days(tmp_path).read({"a": 90, "b": 40}, "2026-12-29") == {}                                     # nothing about a month of which we know one reading
    assert wiz_days.Days(tmp_path).fill(["a", "b"], "2026-12-29") == 0 and wiz_days.Days(tmp_path).fill(["a", "b"], "2026-12-29") == 0 and asked == ["a", "b"]
    assert wiz_days.Days(tmp_path).read({"a": 80, "b": None}, "2026-12-29") == {"a": (78.33, 3), "b": (30.0, 2)}   # 60, 90 and 85: a day counts once; of today only our own
    assert wiz_days.Days(tmp_path).read({"a": 80}, "2026-12-30") == {"a": (85.0, 3)}                               # the oldest of 31 days goes: 90, 85 and 80
    assert "2026-11-30" not in json.loads((tmp_path / "wiz_days.json").read_text())["days"]


def test_a_day_that_leaves_the_window_is_kept_for_good(tmp_path):
    month = lambda name: json.loads(gzip.decompress((tmp_path / "wiz" / name).read_bytes()))
    for day, a, b in (("2026-12-30", 80, 40), ("2026-12-30", 90, 41), ("2026-12-31", 70, 50), ("2027-01-01", 60, None)):
        wiz_days.Days(tmp_path).read({"a": a, "b": b}, day)
    assert not (tmp_path / "wiz").exists()                                                                          # all of them are in the window
    wiz_days.Days(tmp_path).read({"a": 10}, "2027-01-29")
    assert month("2026-12.json.gz") == {"2026-12-30": {"a": 85.0, "b": 40.5}}
    wiz_days.Days(tmp_path).read({"a": 10}, "2027-02-15")                                                           # after a pause several at once
    assert month("2026-12.json.gz") == {"2026-12-30": {"a": 85.0, "b": 40.5}, "2026-12-31": {"a": 70.0, "b": 50.0}} and month("2027-01.json.gz") == {"2027-01-01": {"a": 60.0}}
    assert sorted(json.loads((tmp_path / "wiz_days.json").read_text())["days"]) == ["2027-01-29", "2027-02-15"]


def test_the_average_does_not_wait_for_the_archive(tmp_path):
    (tmp_path / "wiz").write_text("a file where the folder should be")
    doc = {"days": {"2026-12-01": {"a": [10, 1]}, "2026-12-31": {"a": [90, 1]}}, "asked": ["a"]}
    (tmp_path / "wiz_days.json").write_text(json.dumps(doc))
    assert wiz_days.Days(tmp_path).read({"a": 70}, "2027-01-01") == {"a": (80.0, 2)}


def test_the_best_are_asked_first_and_not_all_at_once(tmp_path, monkeypatch):
    asked = history(monkeypatch, {})
    monkeypatch.setattr(wiz_days, "AT_ONCE", 2)
    assert wiz_days.Days(tmp_path).fill("abcde", "2026-12-29") == 3 and asked == ["a", "b"]
    assert wiz_days.Days(tmp_path).fill("abcde", "2026-12-29") == 1 and asked == ["a", "b", "c", "d"]


def test_when_stakewiz_refuses_the_rest_waits(tmp_path, monkeypatch):
    def ask(vote):
        if vote == "b":
            raise wiz_days.requests.HTTPError("429")
        return [("2026-12-28", 0.5)]
    monkeypatch.setattr(wiz_days, "ask", ask)
    monkeypatch.setattr(wiz_days, "PAUSE_S", 0)
    assert wiz_days.Days(tmp_path).fill("abc", "2026-12-29") == 2
    assert json.loads((tmp_path / "wiz_days.json").read_text()) == {"days": {"2026-12-28": {"a": [50.0, 1]}}, "asked": ["a"]}


def test_a_rank_only_when_all_are_known(tmp_path, monkeypatch):
    history(monkeypatch, {"v5": [("2026-12-01", 0.99)] * 3})
    votes, rows = [f"v{i}" for i in range(1, 121)], [{"vote_identity": f"v{i}", "rank": i, "wiz_score": 100 - i / 10, "epoch": 1128} for i in range(1, 121)]
    monkeypatch.setattr(pools_fetch.requests, "get", lambda *_, **__: type("Answer", (), {"raise_for_status": lambda _: None, "json": lambda _: rows})())
    monkeypatch.setattr(wiz_days, "AT_ONCE", 60)
    ranked = lambda: pools_fetch.fetch_solstrategies(None, False, tmp_path)["ranked"]
    assert ranked()["v1"]["score_30d"] is None and wiz_days.Days(tmp_path).fill(votes) == 60
    first = ranked()
    assert first["v1"]["score_30d"] == 99.9 and first["v1"]["rank_30d"] is None and first["v100"]["score_30d"] is None
    assert wiz_days.Days(tmp_path).fill(votes) == 0 and ranked()["v120"]["rank_30d"] == 120
    assert pools_fetch.fetch_solstrategies(None, False)["ranked"]["v1"]["score_30d"] is None                      # without a place to keep the days


def test_places_go_by_the_average():
    assert wiz_days.places({"b": (90.0, 30), "a": (90.0, 2), "c": (95.5, 30)}) == {"c": 1, "a": 2, "b": 3}
