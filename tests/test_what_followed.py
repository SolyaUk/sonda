"""What became of the stake after a decision, against peers that did nothing. In the made-up network the right answers are known."""

import pytest
import what_followed as study

FIRST, LAST = 700, 1000
EPOCHS = range(FIRST, LAST + 1)


def network(people):
    """people: {vote: (stake at an epoch, commission at an epoch, points earned at an epoch)}; an epoch lasts a day here"""
    docs = {vote: {"from_epoch": FIRST, "to_epoch": LAST, "stake_sol": [stake(e) for e in EPOCHS], "commission_pct": [commission(e) for e in EPOCHS],
                   "mev_commission_pct": [8] * len(EPOCHS), "performance_pct": [earned(e) for e in EPOCHS]} for vote, (stake, commission, earned) in people.items()}
    axis = {"from_epoch": FIRST, "to_epoch": LAST, "starts": [1_700_000_000 + study.DAY * i for i in range(len(EPOCHS))], "median_performance_pct": [99.0] * len(EPOCHS)}
    return docs, axis


def always(x):
    return lambda epoch: x


QUIET = {f"quiet {i}": (always(50_000 + 100 * i), always(5), always(99.0)) for i in range(40)}


def lines(people, stays=None):
    docs, axis = network({**QUIET, **people})
    return {row["key"]: row["after"] for row in study.build(docs, axis, stays or {}, 1064)["rows"]}


def test_stake_that_doubles_after_the_commission_went_to_zero():
    people = {}
    for i in range(25):
        when = 720 + 5 * i
        people[f"cheap {i}"] = (lambda e, w=when: 50_000 if e < w + 10 else 100_000, lambda e, w=when: 5 if e < w else 0, always(99.0))
    after = lines(people)["commission/zero"]
    assert after["30d"]["cases"] == 25 and after["30d"]["own_pct"] == 100 and after["30d"]["peers_pct"] == 0
    assert after["30d"]["better_than_pct"] > 80 and after["30d"]["more_stake_pct"] == 100        # not 100: some peers do the same a little later
    assert after["180d"]["cases"] < 25                                                   # for the last ones the time is not over yet


def test_what_makes_no_difference_is_fifty():
    people = {f"cheap {i}": (always(50_000), lambda e, w=720 + 4 * i: 5 if e < w else 0, always(99.0)) for i in range(25)}
    after = lines(people)["commission/zero"]["30d"]
    assert (after["own_pct"], after["better_than_pct"], after["low"], after["high"]) == (0, 50, 50, 50)


def test_a_change_that_everybody_makes_at_once_is_a_rule_of_somebody_else():
    people = {f"told {i}": (always(50_000), lambda e: 7 if e < 800 else 5, always(99.0)) for i in range(30)}
    assert lines(people) == {}


def test_a_commission_that_goes_back_is_no_decision():
    people = {f"trick {i}": (always(50_000), lambda e, w=720 + 4 * i: 100 if w <= e < w + 2 else 5, always(99.0)) for i in range(25)}
    assert lines(people) == {}


@pytest.mark.parametrize("points, key", [(5, "dark/2h"), (15, "dark/6h"), (50, "dark/24h")])
def test_hours_without_votes(points, key):
    """An epoch of a day here: 5 points of 100 are 1.2 hours."""
    people = {f"dark {i}": (lambda e, w=720 + 4 * i: 50_000 if e <= w else 40_000, always(5), lambda e, w=720 + 4 * i: 99.0 - points if e == w else 99.0) for i in range(25)}
    after = lines(people)
    assert list(after) == [key]
    assert after[key]["90d"]["own_pct"] == -20 and after[key]["90d"]["peers_pct"] == 0 and after[key]["90d"]["better_than_pct"] < 10


def test_moves_are_sorted_by_where_they_lead():
    frankfurt, lima, tokyo = ("Host", "DE", "Frankfurt am Main"), ("Host", "PE", "Lima"), ("Host", "JP", "Tokyo")
    chain = lambda place, when: [[FIRST, when - 1, frankfurt], [when, LAST, place]]
    stays = {f"far {i}": chain(lima if i < 25 else tokyo, 720 + 2 * i) for i in range(50)}
    stays["short visit"] = [[FIRST, 799, frankfurt], [800, 804, lima], [805, LAST, frankfurt]]
    people = {vote: (always(50_000), always(5), always(99.0)) for vote in stays}
    assert {key: after["30d"]["cases"] for key, after in lines(people, stays).items()} == {"move/SA": 25, "move/AS": 25}


def test_whoever_closes_at_once_is_not_counted():
    people = {f"ends {i}": (lambda e, w=720 + 4 * i: 50_000 if e < w + 3 else None, lambda e, w=720 + 4 * i: 5 if e < w else 100, always(99.0)) for i in range(25)}
    assert "commission/above" not in lines(people)
