"""Data that people have written by hand, and the past that cannot be collected again."""

import ast
import gzip
import json
import re
import subprocess
from collections import Counter

import pytest
import yaml


def test_cities_are_on_the_globe(root):
    cities = json.loads((root / "automation" / "cities.json").read_text(encoding="utf-8"))
    for country, there in cities.items():
        assert re.fullmatch("[A-Z]{2}", country) and there
        for city, (latitude, longitude) in there.items():
            assert -90 <= latitude <= 90 and -180 <= longitude <= 180, city


def test_a_city_belongs_to_one_metro_only(root):
    metros = yaml.safe_load((root / "analyzer" / "metros.yaml").read_text(encoding="utf-8"))["metros"]
    names = [(m["country"], name) for m in metros for name in (m["name"], *m.get("also", ()))]
    assert len(names) == len(set(names)), sorted(n for n in set(names) if names.count(n) > 1)


def test_hosting_providers(root):
    text = (root / "analyzer" / "dc_overrides.yaml").read_text(encoding="utf-8")
    keys = re.findall(r'^"?(AS\d+(?:_[^":]+)?)"?:', text, re.M)
    assert len(keys) == len(set(keys)), "a network is in the list twice, and the second entry would silently win"
    for key, provider in yaml.safe_load(text).items():
        if re.match(r"AS\d+", key):
            assert provider.get("display_name"), key
            for field in ("website", "incidents", "icon_url", "icon_url_dark"):
                assert not provider.get(field) or str(provider[field]).startswith("https://") or str(provider[field]).startswith("http://"), f"{key}: {field}"


def test_places_proven_by_hand_are_near_enough(root):
    rows = yaml.safe_load((root / "analyzer" / "geo_measured.yaml").read_text(encoding="utf-8"))["locations"]
    assert all(row["rtt_ms"] <= 2 for row in rows)
    # one network is enough for a device of DoubleZero, which says itself that it is in Tokyo
    assert [row["ip"] for row in rows if row["networks"] < 2] == ["207.211.231.244"]


def test_notices_of_providers_have_a_source(root):
    announced = json.loads((root / "automation" / "announced.json").read_text(encoding="utf-8"))
    for notice in announced["notices"]:
        assert notice["url"].startswith("https://"), notice["title"]
        assert notice["to"] is None or notice["from"] <= notice["to"], notice["title"]
        assert "start" in notice or notice["epoch"] and notice["cities"], notice["title"]    # which outage it belongs to


@pytest.mark.parametrize("name", ["trends", "stays", "voted", "providers", "versions", "addresses", "outages", "after_move", "survival", "what_followed", "since_2021"])
def test_the_past_can_be_read(root, name):
    assert json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes()))


@pytest.mark.parametrize("name, first", [("trends", 613), ("since_2021", 180)])
def test_the_trends_of_the_past_have_a_value_for_every_epoch(root, name, first):
    past = json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes()))
    n, epochs = len(past["epochs"]), past["epochs"]
    assert sorted(epochs + past["meta"]["missing"]) == list(range(first, epochs[-1] + 1)) and len(past["dates"]) == n and past["dates"] == sorted(past["dates"])
    for name, line in past["lines"].items():
        assert len(line) == n, name
    for kind, groups in past["by"].items():
        for name, rows in groups.items():
            assert all(len(row) == n for row in rows.values()), (kind, name)


def test_the_years_since_2021_end_where_the_chain_begins(root):
    records, chain = (json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes())) for name in ("since_2021", "trends"))
    assert records["epochs"][-1] + 1 == chain["epochs"][0] == records["meta"]["chain_from_epoch"] and records["dates"][-1] < chain["dates"][0]
    for line, apart in (("validators", 40), ("nakamoto_validator", 2), ("shared_fate", 1), ("stake_sol", 5_000_000)):
        assert abs(records["lines"][line][-1] - chain["lines"][line][0]) <= apart, line
    for kind in ("provider", "country", "continent"):
        for name in chain["by"][kind]:
            before, after = (doc["by"][kind].get(name, {}).get("stake_pct") for doc in (records, chain))
            assert abs((before[-1] if before else 0) - after[0]) < 2.5, (kind, name)


def test_the_validators_of_the_past_are_those_who_voted(root):
    """The line of the chart is everybody in voted.json.gz and the few whose vote account is closed and could not be found."""
    trends, voted = (json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes())) for name in ("trends", "voted"))
    there = Counter(epoch for spans in voted["voted"].values() for first, last in spans for epoch in range(first, last + 1))
    line, unnamed = trends["lines"]["validators"], trends["lines"]["unnamed"]
    assert [n - k for n, k in zip(line, unnamed)] == [there[epoch] for epoch in trends["epochs"]]
    assert all(last < first - 1 for spans in voted["voted"].values() for (_, last), (first, _) in zip(spans, spans[1:]))
    steps = [abs(b - a) for a, b in zip(line[-60:], line[-59:])]
    assert sum(steps) / len(steps) < 3, "the number of validators changes slowly; up and down every other epoch is an error of the record"


def test_everything_is_written_for_the_python_of_the_server(root):
    for path in sorted([*root.glob("analyzer/*.py"), *root.glob("automation/*.py")]):
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path), feature_version=(3, 8))


def test_no_keys_in_the_repository(root):
    """The same patterns as in .githooks/pre-commit, over all files."""
    names = subprocess.run(["git", "ls-files"], cwd=root, capture_output=True, text=True).stdout.split("\n")
    assert "automation/config.yaml" not in names
    secret = re.compile(r"api-key=[a-f0-9-]{20,}|\b[0-9]{8,}:AA[A-Za-z0-9_-]{30,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE" r" KEY")
    for name in filter(None, names):
        path = root / name
        if path.suffix in (".py", ".sh", ".md", ".yaml", ".yml", ".json", ".service", "") and path.is_file():
            assert not secret.search(path.read_text(encoding="utf-8", errors="ignore")), name
    config = yaml.safe_load((root / "automation" / "config.example.yaml").read_text(encoding="utf-8"))
    assert all(str(value).startswith("YOUR_") for value in config["api_keys"].values())
