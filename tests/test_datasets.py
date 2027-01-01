"""The same numbers as tables: every row adds up, every column is explained, and a name is never a formula."""

import csv
import io

import datasets



def trends(first, n, providers, located=100.0, **more):
    """A small document in the form of trends.json. providers: {name: share}, the same in all epochs"""
    line = lambda x: [x] * n
    group = lambda names: {name: {"stake_pct": line(x), "validators": line(3)} for name, x in names.items()}
    return {"meta": more.get("meta", {}), "epochs": list(range(first, first + n)), "dates": [f"2026-01-{k + 1:02d}" for k in range(n)],
            "lines": {"validators": line(700), "located_stake_pct": line(located), "centre": line([50.1, 8.6]), "shared_fate": line(18.5)},
            "by": {"provider": group(providers), "country": group({"DE": 60.0, "SG": 39.0}), "city": group({"Frankfurt am Main, DE": 60.0}), "client": group({"Agave": 70.0, "Jito": 30.0})}}


def rows(text):
    return list(csv.DictReader(io.StringIO(text)))


def world(**more):
    a, b, c = trends(180, 2, {"Amazon": 60.0, "Hetzner": 30.0}, 99.0), trends(613, 2, {"Hetzner": 100.0}), trends(961, 2, {"TeraSwitch": 90.0})
    place = lambda *towns: [{"provider": p, "country_code": cc, "city": city, "lat": 1.0, "lon": 2.0} for p, cc, city in towns]
    here, there = ("Hetzner", "DE", "Falkenstein"), ("TeraSwitch", "NL", "Amsterdam")
    docs = {"records": a, "chain": b, "trends": c,
            "stays": {"epochs": b["epochs"], "dates": b["dates"], "places": place(here, there), "stays": {"stayed": [[613, None, 1]], "moved": [[613, None, 0]], "gone": [[613, 613, 0]]}},
            "moves": {"epochs": c["epochs"], "dates": c["dates"], "places": place(there), "stays": {"stayed": [[961, None, 0]], "moved": [[961, None, 0]], "new": [[962, None, 0]]}},
            "record": {"validators": {"moved": {"commission": [[962, 5, 0]], "mev_commission": []}}}, "past_outages": {"events": []},
            "outages": {"events": [{"start": 1767225600, "minutes": 3, "provider": "TeraSwitch", "validators": 7, "of": 90, "stake_pct": 2.9, "announced": None,
                                    "cities": [{"city": "Amsterdam", "country_code": "NL"}, {"city": "Tokyo", "country_code": "JP"}]}]},
            "halts": {"testnet": {"halts": [{"start": 1767225600, "end": 1767229200, "minutes": 60, "epoch": 900}]}}, "opened": None,
            "cards": {"fields": ["vote", "name", "stake_sol", "delinquent"], "rows": [["a", "=HYPERLINK(1)", 5, False], ["b", None, 4, True]]},
            "validators": [{"vote_account": "a", "client_type": "Agave", "version": "4.5.1"}]}
    return {**docs, **more}


def test_what_moves_and_what_the_blocks_bring_stand_beside_the_epoch():
    flow = {"from_epoch": 614, "to_epoch": 961, "coming_sol": list(range(348)), "leaving_sol": list(range(1000, 1348))}
    files, _ = datasets.build(world(flow=flow, blocks={"from_epoch": 613, "to_epoch": 962, "fees_sol": [1.5] * 350, "fees_sol_a_day": [0.7] * 349 + [None], "sol_usd": [None] + [60.5] * 349}))
    got = {int(r["epoch"]): [r[k] for k in ("block_fees_sol", "block_fees_sol_a_day", "stake_coming_sol", "stake_leaving_sol", "sol_usd")] for r in rows(files["network"])}
    assert got == {180: [""] * 5, 181: [""] * 5, 613: ["1.5", "0.7", "", "", ""], 614: ["1.5", "0.7", "0", "1000", "60.5"], 961: ["1.5", "0.7", "347", "1347", "60.5"], 962: ["1.5", "", "", "", "60.5"]}
    older = {"from_epoch": 613, "to_epoch": 962, "fees_sol": [1.5] * 350, "fees_sol_a_day": [0.7] * 350}            # written by the version before, which knew no price
    assert {(r["block_fees_sol"], r["sol_usd"]) for r in rows(datasets.build(world(blocks=older))[0]["network"])} == {("", ""), ("1.5", "")}
    assert list(rows(datasets.build(world())[0]["network"])[0])[16] == "source"                  # new columns stand behind the old ones


def test_they_are_there_from_the_first_run_on(tmp_path):
    """epochs.py makes the tables before source_watch.py has written its files for the first time."""
    past = lambda name: {"places": []} if name == "stays" else {}
    docs = datasets.documents(tmp_path, past, {}, trends={}, moves={}, record={}, outages={})
    assert docs["flow"]["from_epoch"] == 616 and docs["blocks"]["from_epoch"] == 553 and docs["blocks"]["fees_sol"][613 - 553] == 10247.7
    home = tmp_path / "epochs" / "mainnet-beta"
    home.mkdir(parents=True)
    (home / "income.json").write_text('{"blocks": {"from_epoch": 700}}')
    assert datasets.documents(tmp_path, past, {}, trends={}, moves={}, record={}, outages={})["blocks"] == {"from_epoch": 700}


def test_every_column_is_explained_and_every_row_is_complete():
    files, index = datasets.build(world())
    assert set(index["meta"]) == {"cluster", "updated", "epoch", "credit", "contains", "more"}
    assert {d["name"] for d in index["datasets"]} == set(files) == set(datasets.TABLES) - {"feature_gates"}      # what is missing gives no table
    for entry in index["datasets"]:
        table = rows(files[entry["name"]])
        assert len(table) == entry["rows"] and entry["bytes"] == len(files[entry["name"]].encode())
        assert files[entry["name"]].split("\n")[0].split(",") == [c["name"] for c in entry["columns"]] and all(c["description"] for c in entry["columns"])


def test_the_shares_of_an_epoch_add_up():
    files, _ = datasets.build(world())
    for name, whole in (("providers", {"180": 99.0, "613": 100.0, "961": 100.0}), ("countries", {"180": 99.0, "961": 100.0}), ("clients", {"613": 100.0})):
        table = rows(files[name])
        for epoch, total in whole.items():
            assert abs(sum(float(r["stake_pct"]) for r in table if r["epoch"] == epoch) - total) < 0.01, (name, epoch)
    first = [r for r in rows(files["providers"]) if r["epoch"] == "180"]
    assert [r["provider"] for r in first] == ["Amazon", "Hetzner", "(others)"] and first[0]["source"] == "records"
    assert {r["country"] for r in rows(files["countries"])} == {"Germany", "Singapore", "(others)"}


def test_two_clients_that_cannot_be_told_apart_are_one_row():
    chain = trends(613, 2, {"Hetzner": 100.0}, meta={"unsure": {"from_epoch": 614, "to_epoch": 614, "clients": ["Jito", "JitoBAM"], "together_pct": [30.0]}})
    chain["by"]["client"]["Jito"]["stake_pct"][1] = None
    table = [r for r in rows(datasets.build(world(chain=chain))[0]["clients"]) if r["epoch"] == "614"]
    assert [(r["client"], float(r["stake_pct"])) for r in table] == [("Agave", 70.0), ("Jito or JitoBAM", 30.0)]


def test_a_stay_goes_on_when_our_own_snapshots_begin():
    table = {(r["vote_account"], r["from_epoch"]): r for r in rows(datasets.build(world())[0]["validator_places"])}
    assert table["stayed", "613"]["to_epoch"] == "" and table["stayed", "613"]["known_before"] == "true"          # one row, still there
    assert table["moved", "613"]["to_epoch"] == "614" and table["moved", "961"]["provider"] == "TeraSwitch"
    assert table["gone", "613"]["to_epoch"] == "613" and table["new", "962"]["known_before"] == "false" and len(table) == 5


def test_a_name_is_never_a_formula():
    table = rows(datasets.build(world())[0]["validators"])
    assert table[0]["name"] == "'=HYPERLINK(1)" and table[1]["name"] == "" and [r["delinquent"] for r in table] == ["false", "true"]
    assert (table[0]["client"], table[0]["version"], table[1]["client"]) == ("Agave", "4.5.1", "")
    assert datasets.cell("two\nlines") == "two lines" and datasets.cell(-1.5) == -1.5


def test_events():
    files, _ = datasets.build(world())
    assert rows(files["outages"]) == [{"begin": "2026-01-01T00:00+00:00", "end": "2026-01-01T00:03+00:00", "provider": "TeraSwitch", "cities": "Amsterdam, NL; Tokyo, JP", "validators": "7", "of": "90",
                                       "stake_pct": "2.9", "minutes": "3", "seen_by": "minute", "announced": "", "announced_url": ""}]
    halts = rows(files["halts"])
    assert [h["cluster"] for h in halts] == ["mainnet-beta"] * len(datasets.STOPS) + ["testnet"] and all(h["report"] for h in halts[:-1]) and halts[-1]["report"] == ""
    assert rows(files["commissions"]) == [{"vote_account": "moved", "epoch": "962", "date": "2026-01-02", "commission": "inflation", "from_pct": "5", "to_pct": "0"}]


def test_what_we_saw_only_in_part_is_taken_from_the_chain():
    whole = {"start": 1767225000, "minutes": 31, "minutes_of_votes": 22, "validators": 88, "stake_pct": 28.86, "networks": [{"provider": "TeraSwitch", "of": 95}, {"provider": "Helius", "of": 2}],
             "cities": [{"city": "Amsterdam", "country_code": "NL"}, {"city": "Dublin", "country_code": "IE"}]}
    docs = world()
    docs["outages"]["events"][0]["chain"] = whole
    row = rows(datasets.build(docs)[0]["outages"])[0]
    assert (row["begin"], row["end"], row["validators"], row["of"], row["stake_pct"], row["minutes"], row["seen_by"]) == ("2025-12-31T23:50+00:00", "2026-01-01T00:21+00:00", "88", "97", "28.86", "22", "both")
    assert row["cities"] == "Amsterdam, NL; Dublin, IE"


def test_no_cell_that_other_programs_read_as_nothing():
    """"NA" is an empty cell for pandas and R, so continents have names"""
    assert datasets.country("US") == ("US", "United States", "North America") and datasets.country("(others)") == (None, "(others)", None)


def test_an_epoch_without_a_snapshot_has_a_date():
    docs = world()
    docs["trends"]["epochs"], docs["trends"]["dates"] = [961, 963], ["2026-01-01", "2026-01-05"]
    docs["moves"]["epochs"], docs["moves"]["stays"] = [961, 963], {}
    assert rows(datasets.build(docs)[0]["commissions"])[0]["date"] == "2026-01-03"
