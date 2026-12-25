"""Who is still there some months later, on made-up networks in which we know who stops and where."""

import gzip
import json
import random
from datetime import date, timedelta

import survival

LAND = {"DE": "EU", "NL": "EU", "US": "NA", "BR": "SA"}
DATES = {e: (date(2026, 1, 1) + timedelta(days=2 * e)).isoformat() for e in range(400)}
STAKES = (4_000, 20_000, 50_000, 90_000, 200_000, 900_000)


def world(seed, stops=lambda sol, cc: 0.001, people=600, epochs=250):
    """{epoch: {vote: SOL}}, place_of. stops(SOL, country) = how many of a hundred percent give up every epoch"""
    rnd = random.Random(seed)
    who = {f"v{i}": (rnd.choice(STAKES) * rnd.uniform(0.9, 1.1), rnd.choices(list(LAND), (40, 25, 25, 10))[0]) for i in range(people)}
    left, voted = {v: next((e for e in range(epochs) if rnd.random() < stops(*x)), epochs) for v, x in who.items()}, {}
    for e in range(epochs):
        voted[e] = {v: who[v][0] for v in who if e < left[v]}
    return voted, lambda v, e: ("Host", who[v][1], f"City in {who[v][1]}")


def build(*args, **more):
    voted, place = world(*args, **more)
    return survival.build(voted, {e: d for e, d in DATES.items() if e in voted}, place, LAND.get)


def of(rows, name):
    return next(r for r in rows if name in r.values())


def test_months_and_days():
    assert survival.months(DATES)[:4] == [0, 16, 30, 45] and [DATES[e] for e in (0, 16, 30, 45)] == ["2026-01-01", "2026-02-02", "2026-03-02", "2026-04-01"]
    assert survival.end_of(DATES, 0, 90) == 45 and survival.end_of({e: DATES[e] for e in range(45)}, 0, 90) is None
    assert [survival.size(x) for x in (999, 1000, 9_999, 10_000, 299_999, 10 ** 7)] == [None, 0, 0, 1, 4, 5]


def test_a_bad_day_is_no_end_and_stake_is_no_vote():
    voted = {e: {"always": 50_000, "off at the end": 50_000, "gone": 50_000, "small": 900} for e in range(60)}
    for e in range(60):
        if e >= 30:
            del voted[e]["gone"]
        if e in (45, 46):                                                                     # the day itself and the next one
            del voted[e]["off at the end"]
    doc = survival.build(voted, {e: DATES[e] for e in voted}, lambda v, e: None, LAND.get)
    assert doc["months"]["validators"][0] == [0, 0, 3, 0, 0, 0] and doc["months"]["still_there"]["90"][0] == [0, 0, 2, 0, 0, 0]
    assert doc["months"]["still_there"]["90"][1] is None and doc["months"]["still_there"]["365"] == [None] * 4 and doc["places"] == {}
    assert doc["latest"]["90"]["by_size"][2] == {"from_sol": 30_000, "to_sol": 60_000, "validators": 3, "still_there": 2, "pct": 66.7, "low": 20.8, "high": 93.9} and doc["latest"]["90"]["by_size"][0]["validators"] == 0


def test_small_ones_stop_more_often():
    doc = build(1, lambda sol, cc: 0.006 if sol < 60_000 else 0.0005)
    small, large = (sum(x["still_there"] for x in part) / sum(x["validators"] for x in part) for part in (doc["latest"]["180"]["by_size"][:3], doc["latest"]["180"]["by_size"][3:]))
    assert abs(small - 0.994 ** 90) < 0.08 and abs(large - 0.9995 ** 90) < 0.05


def test_the_stake_is_not_the_merit_of_the_place():
    """Everybody in Brazil is large, and large ones stay: the plain share is higher there, the place is not better."""
    rnd = random.Random(4)
    who = {f"v{i}": (900_000, "BR") if i < 80 else (rnd.choice(STAKES), rnd.choice(("DE", "NL", "US"))) for i in range(700)}
    left = {v: next((e for e in range(200) if rnd.random() < (0.0004 if sol > 500_000 else 0.006)), 200) for v, (sol, _) in who.items()}
    voted = {e: {v: who[v][0] for v in who if e < left[v]} for e in range(200)}
    rows = survival.build(voted, {e: DATES[e] for e in voted}, lambda v, e: ("Host", who[v][1], None), LAND.get)["places"]["180"]
    brazil = of(rows["continents"], "SA")
    assert brazil["pct"] > 85 and brazil["low"] < 0 < brazil["high"] and rows["cities"] == []


def test_how_often_the_truth_is_in_the_interval():
    """In Brazil half as many stop. The true difference is that of the rates, the interval should have it 95 times of a hundred."""
    truth, hits, zero = 100 * (0.998 ** 90 - 0.996 ** 90), 0, 0
    for seed in range(60):
        rows = build(100 + seed, lambda sol, cc: 0.002 if cc == "BR" else 0.004, people=400, epochs=120)["places"]["180"]["continents"]
        brazil, america = of(rows, "SA"), of(rows, "NA")
        hits += brazil["low"] <= truth <= brazil["high"]
        zero += america["low"] <= -truth * 10 / 75 <= america["high"]                          # the others stand next to Brazil, too
    assert hits >= 54 and zero >= 53, (hits, zero)


def test_the_years_before_go_on():
    """Months from the chain know their numbers; the year of the last ones is not over, then the names of those who are left help."""
    voted, place = world(7)
    own = {e: rows for e, rows in voted.items() if e >= 100}
    whole = survival.build(voted, {e: DATES[e] for e in voted}, place, LAND.get)["months"]
    early = [i for i, e in enumerate(whole["epochs"]) if e < 100]
    store = {"epochs": [whole["epochs"][i] for i in early], "validators": [whole["validators"][i] for i in early],
             "still_there": {d: [whole["still_there"][d][i] if survival.end_of(DATES, whole["epochs"][i], int(d)) < 150 else None for i in early] for d in ("90", "180", "365")}}
    assert store["still_there"]["365"] == [None] * len(early)
    docs = {v: {"from_epoch": 0, "stake_sol": [voted[e].get(v) for e in range(250)], "performance_pct": [99 if v in voted[e] else None for e in range(250)]} for v in voted[0]}
    dates = {e: DATES[e] for e in voted}
    joined = survival.build(own, dates, place, LAND.get, store, survival.from_docs(docs))
    assert joined["months"] == whole and joined["own_from_epoch"] == 100
    assert survival.build(own, dates, place, LAND.get, store)["months"]["still_there"]["365"][0] is None


def test_the_file_of_the_past(root):
    read = lambda name: json.loads(gzip.decompress((root / "automation" / "past" / f"{name}.json.gz").read_bytes()))
    past, trends = read("survival"), read("trends")
    everybody = dict(zip(trends["epochs"], trends["lines"]["validators"]))
    assert past["epochs"] == survival.months(dict(zip(trends["epochs"], trends["dates"])))
    for i, epoch in enumerate(past["epochs"]):
        there, after = past["validators"][i], [past["still_there"][str(d)][i] for d in survival.DAYS]
        assert 0.9 * everybody[epoch] < sum(there) <= everybody[epoch]
        assert all(a <= b for longer, shorter in zip(after[1:], after) if longer for a, b in zip(longer, shorter)), epoch
        assert all(a <= n for a, n in zip(after[0], there))
