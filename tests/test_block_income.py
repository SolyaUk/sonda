"""What a leader slot brings, on made-up networks in which we know what a place and a software are worth."""

import gzip
import json
import random

import block_income
import stake_sources

LAND = {"DE": "EU", "NL": "EU", "JP": "AS", "SG": "AS", "BR": "SA"}
CITY = {"DE": "Frankfurt am Main", "NL": "Amsterdam", "JP": "Tokyo", "SG": "Singapore", "BR": "São Paulo"}
FEES = {"Agave": 0.020, "Jito": 0.020, "Harmonic": 0.024}
TIPS = {"Agave": 0.0, "Jito": 0.004, "Harmonic": 0.001}


def world(seed, worth=lambda cc: 1.0, epochs=10, mix=None, noise=0.25):
    """300 validators; the fees of a slot are those of its software, times what the country is worth, times luck"""
    rnd, people = random.Random(seed), {}
    for i in range(300):
        cc = rnd.choices(list(LAND), (40, 30, 15, 10, 5))[0]
        people[f"v{i}"] = (cc, rnd.choices(list(FEES), (mix or (lambda cc: (2, 5, 3)))(cc))[0], rnd.choice((40, 120, 400, 1500)), rnd.gauss(1, 0.05))
    kept = []
    for e in range(epochs):
        level, rows = rnd.uniform(0.5, 2), {}                                            # one epoch is worth more than another
        for v, (cc, soft, slots, own) in people.items():
            luck = rnd.gauss(1, noise / (slots / 40) ** 0.5)
            rows[v] = (slots, slots, slots * FEES[soft] * worth(cc) * own * luck * level, slots * TIPS[soft] * worth(cc) * luck * level, 0, False)
        kept.append((1100 + e, rows))
    place = lambda v, e: (f"Host in {people[v][0]}", people[v][0], CITY[people[v][0]])
    return kept, place, lambda v, e: people[v][1]


def build(*args, **more):
    return block_income.build(*world(*args, **more), {}, LAND.get)


def of(doc, part, name):
    return next(x for x in doc[part] if name in x.values())


def test_a_place_that_is_worth_less():
    doc = build(1, lambda cc: 0.9 if LAND[cc] == "AS" else 1.0)
    asia, europe = of(doc, "continents", "AS"), of(doc, "continents", "EU")
    assert abs(asia["fees"]["pct"] + 10) < 3 and asia["fees"]["high"] < 0 < europe["fees"]["low"]
    assert asia["fees"]["low"] < asia["fees"]["pct"] < asia["fees"]["high"] and doc["meta"]["epochs"] == 10


def test_the_software_is_not_the_fault_of_the_place():
    """Everybody in Asia runs Agave, which brings no tips: the plain average there is lower, but the place is not worse."""
    kept, place, software = world(2, mix=lambda cc: (8, 1, 1) if LAND[cc] == "AS" else (1, 5, 5))
    doc = block_income.build(kept, place, software, {}, LAND.get)
    plain = lambda inside: sum(r[2] + r[3] for _, rows in kept for v, r in rows.items() if (LAND[place(v, 0)[1]] == "AS") == inside) / sum(r[0] for _, rows in kept for v, r in rows.items() if (LAND[place(v, 0)[1]] == "AS") == inside)
    asia = of(doc, "continents", "AS")
    assert plain(True) < 0.9 * plain(False) and asia["all"]["low"] < 0 < asia["all"]["high"] and abs(asia["all"]["pct"]) < 4


def test_the_place_is_not_the_merit_of_the_software():
    doc = build(3, lambda cc: 0.8 if LAND[cc] == "AS" else 1.0, mix=lambda cc: (0, 9, 1) if LAND[cc] == "AS" else (4, 1, 5))
    assert 10 < of(doc, "software", "Harmonic")["fees"]["pct"] < 30 and of(doc, "software", "Jito")["tips"]["pct"] > 50


def test_how_often_the_truth_is_in_the_interval():
    hits = tries = 0
    for seed in range(60):
        doc = build(100 + seed, lambda cc: 0.95 if cc == "JP" else 1.0, epochs=4)
        for city, true in (("Tokyo", -5), ("São Paulo", None)):
            line = next((x for x in doc["cities"] if x["city"] == city), None)
            if line and true is not None:
                tries += 1
                hits += line["fees"]["low"] - 0.7 <= true <= line["fees"]["high"] + 0.7           # the others include Tokyo's neighbours, not Tokyo itself
    assert tries > 50 and hits / tries > 0.88


def test_a_slot_without_a_block_counts_as_nothing():
    kept, place, software = world(4)
    for _, rows in kept:
        for v, r in rows.items():
            if place(v, 0)[1] == "BR":
                rows[v] = (r[0], r[0] * 3 // 4, r[2] * 0.75, r[3] * 0.75, 0, False)
    line = of(block_income.build(kept, place, software, {}, LAND.get), "cities", "São Paulo")
    assert line["skipped_pct"] == 25 and -32 < line["fees"]["pct"] < -18


def test_one_big_validator_does_not_make_a_place():
    kept, place, software = world(5)
    small = [v for v in kept[0][1] if place(v, 0)[1] == "BR"]
    for _, rows in kept:
        for v in small:
            rows[v] = (40, 40, 40 * 0.02, 0, 0, False) if v != small[0] else (90_000, 90_000, 90_000 * 0.06, 0, 0, False)
    doc = block_income.build(kept, place, lambda v, e: "Agave", {}, LAND.get)
    assert len(small) >= 5 and not [x for x in doc["cities"] if x["city"] == "São Paulo"]


def test_the_lines_and_nothing_to_say():
    kept, place, software = world(6, epochs=14)
    doc = block_income.build(iter(kept), place, software, {1100: "2026-12-01", 1104: "2026-12-05"}, LAND.get)
    assert len(doc["lines"]["epochs"]) == 14 and doc["meta"]["from_epoch"] == 1104 and doc["meta"]["from"] == "2026-12-05" and doc["meta"]["epochs"] == 10
    slots = sum(r[0] for r in kept[0][1].values())
    assert doc["lines"]["slots"][0] == slots and doc["lines"]["fees_sol"][0] == round(sum(r[2] for r in kept[0][1].values()) / slots, 6)
    assert block_income.build([], place, software, {}, LAND.get) is None


def test_the_files_of_trillium(tmp_path):
    row = lambda i, **more: {"vote_account_pubkey": f"v{i}", "activated_stake": 1000, "stake_pools": {"JITO": 5}, "vote_credits": 1, "leader_slots": 8, "blocks_produced": 7,
                             "total_block_rewards_after_burn": "0.16", "mev_earned": 0.01, "gravity_payments": 0.04 if i % 2 else None, "total_rakurai_tips": 0.02, **more}
    assert stake_sources.save(tmp_path, 1100, [row(i) for i in range(350)] + [row(900, leader_slots=0), row(901, total_block_rewards_after_burn=None)])
    with gzip.open(tmp_path / "900.json.gz", "wt") as f:                                                   # a file from before the blocks were kept
        json.dump({"epoch": 900, "rows": {"v1": [5, 1, {}]}}, f)
    found = dict(block_income.figures(tmp_path))
    assert list(found) == [1100] and len(found[1100]) == 350
    assert found[1100]["v0"] == (8, 7, 0.16, 0.01, 0.02, False) and found[1100]["v1"][5] is True and abs(found[1100]["v1"][4] - 0.06) < 1e-9
    assert not list(block_income.figures(tmp_path, {1099}))


def test_how_many_standard_errors():
    for df, right in ((4, 2.776), (10, 2.228), (30, 2.042), (200, 1.972)):
        assert abs(block_income.surely(df) - right) < 0.05
