"""Data that people have written by hand, and the past that cannot be collected again."""

import ast
import gzip
import json
import re
import subprocess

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


@pytest.mark.parametrize("name", ["trends", "stays", "providers", "versions", "addresses", "outages", "after_move"])
def test_the_past_can_be_read(root, name):
    assert json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes()))


def test_the_trends_of_the_past_have_a_value_for_every_epoch(root):
    past = json.loads(gzip.decompress((root / "automation" / "past" / "trends.json.gz").read_bytes()))
    n = len(past["epochs"])
    assert past["epochs"] == list(range(613, 613 + n)) and len(past["dates"]) == n and past["dates"] == sorted(past["dates"])
    for name, line in past["lines"].items():
        assert len(line) == n, name
    for kind, groups in past["by"].items():
        for name, rows in groups.items():
            assert all(len(row) == n for row in rows.values()), (kind, name)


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
