"""Validators that leave a provider in a hurry, and everything that looks like it and is not."""

import departures
import network_events

T = 1_796_678_400                     # 7 December 2026, 20:00 UTC
DAY = 86400


def moves(*rows):
    """(minute, who, from, to[, stake])"""
    return [(T + 60 * minute, who, old, new, share[0] if share else 0.6) for minute, who, old, new, *share in rows]


FLIGHT = [(10, "a", "Old", "East"), (12, "b", "Old", "West"), (15, "c", "Old", "East"), (18, "d", "Old", "West"), (20, "e", "Old", "East")]


def judge(rows, operators=None, provider="Old"):
    found = moves(*rows)
    return departures.judge(found, found[-1][0], provider, operators or departures.Operators())


def test_five_operators_that_go_two_ways():
    assert judge(FLIGHT) == {"a": "East", "b": "West", "c": "East", "d": "West", "e": "East"}
    assert judge(FLIGHT[:3]) is None                                                             # not yet enough stake


def test_what_is_no_flight():
    assert judge([(m, w, o, "East") for m, w, o, _ in FLIGHT]) is None                           # all to one place: somebody has moved his house
    assert judge([*FLIGHT, (22, "x", "East", "Old"), (23, "y", "West", "Old")]) is None          # others come
    assert judge([*FLIGHT, *((25 + i, f"r{i}", "Third", "Fourth") for i in range(6))]) is None  # everybody moves: the hour after a release
    assert judge([(10, "a", "Old", "East", 3.0), (12, "b", "Old", "West", 0.1), (13, "c", "Old", "West", 0.1)]) is None      # one large validator and two small ones
    assert judge([*FLIGHT, *((30 + i, w, new, "Old") for i, (_, w, _, new) in enumerate(FLIGHT))]) is None                       # and back again


def test_who_always_moves_together_is_one_operator():
    operators = departures.Operators()
    for day in (30, 20):                                                                         # twice before
        for who in "abcde":
            operators.learn(T - day * DAY, who, "Old", "Spare")
    assert operators.count("abcde", T) == 1 and operators.count("abx", T) == 2 and judge(FLIGHT, operators) is None
    assert departures.Operators(operators.as_json()).count("abcde", T) == 1                      # from the file
    fresh = departures.Operators()
    for who in "abcde":
        fresh.learn(T - 20 * DAY, who, "Old", "Spare")
        fresh.learn(T, who, "Old", "East")
    assert fresh.count("abcde", T) == 5                                                          # once before and today: today does not count


def test_the_history_of_a_flight():
    everybody = {w: "Old" for w in "abcdefgh"} | {"x": "East"}
    stakes, there = [(T - DAY, {w: 0.6 for w in everybody})], [(T - DAY, everybody)]
    changes = [(ts, who, old, new) for ts, who, old, new, _ in moves(*FLIGHT, (300, "a", "East", "Old"), (400, "x", "East", "Old"), (3000, "f", "Old", "West"))]
    (event,), _ = departures.history(changes, stakes, there)
    assert (event["provider"], event["start"], event["noticed"], event["end"]) == ("Old", T + 600, T + 18 * 60, T + 1200)
    assert event["left"] == {"validators": 5, "stake_pct": 3.0, "operators": 5} and event["away_a_day_later"] == {"validators": 4, "stake_pct": 2.4}
    assert event["before"] == {"validators": 8, "stake_pct": 4.8} and event["after"] == {"validators": 5, "stake_pct": 3.0}        # f went two days later
    assert event["to"] == [{"provider": "East", "validators": 3, "stake_pct": 1.8}, {"provider": "West", "validators": 2, "stake_pct": 1.2}]
    assert event["steps"][0] == [T + 600 - 6 * 3600, 8, 4.8] and [s[1] for s in event["steps"]] == [8, 7, 6, 5, 4, 3, 4, 5]
    assert event["wave"] == {"from": T + 600, "to": T + 1200, "validators": 5, "stake_pct": 3.0, "operators": 5}


def test_the_wave_is_the_half_hour_in_which_the_most_stake_went():
    everybody, share = {w: "Old" for w in "abcdefgh"}, dict(zip("abcdefgh", (0.8, 0.8, 0.8, 0.1, 0.1, 3.0, 1.0, 0.1)))
    flight = [(0, "a", "Old", "East"), (5, "b", "Old", "West"), (10, "c", "Old", "East"), (40, "d", "Old", "West"), (50, "f", "Old", "East"), (65, "g", "Old", "West"), (81, "e", "Old", "East")]
    changes = [(T - day * DAY + minute * 60, who, old, new) for day in (30, 20) for minute, who, old, new in [(0, "f", "Old", "Spare"), (3, "g", "Old", "Spare"), (30, "f", "Spare", "Old"), (33, "g", "Spare", "Old")]]
    changes += [(ts, who, old, new) for ts, who, old, new, _ in moves(*flight)]
    (event,), _ = departures.history(changes, [(T - 40 * DAY, share)], [(T - 40 * DAY, everybody)])
    assert event["start"] == T and event["left"] == {"validators": 7, "stake_pct": 6.6, "operators": 6}
    assert event["wave"] == {"from": T + 40 * 60, "to": T + 65 * 60, "validators": 3, "stake_pct": 4.1, "operators": 2}       # f and g always move together


def test_the_channel_hears_of_it_twice():
    home, told, memory = {w: "Old" for w in "abcdefgh"}, [], {}
    for minute in range(0, 14 * 60, 5):
        for m, who, _, new, *_ in FLIGHT:
            if m <= minute:
                home[who] = new
        told += [(minute, text) for text in network_events.leaving(memory, T + 60 * minute, {w: (p, 0.6, p) for w, p in home.items()}, None)]
    (begun, first), (over, second) = told
    assert begun == 20 and "Validators are leaving Old" in first and "5 of them with 3.0% of all stake" in first and "East 3 and West 2" in first and "not why" in first
    assert over > 6 * 60 and "Old: 5 validators have left" in second and "3 validators with 1.8% are still there" in second


def test_the_channel_hears_when_they_come_back():
    home, told, memory = {w: "Old" for w in "abcdefgh"}, [], {}
    for minute in range(0, 14 * 60, 5):
        for m, who, _, new, *_ in FLIGHT:
            home[who] = new if m <= minute < 120 else "Old"
        told += network_events.leaving(memory, T + 60 * minute, {w: (p, 0.6, p) for w, p in home.items()}, None)
    assert len(told) == 2 and "most of the validators that left are back" in told[1]


def test_who_is_off_for_a_moment_has_not_left():
    memory, home = {}, {w: ("Old", 0.6, w) for w in "abcdefgh"}
    network_events.leaving(memory, T, home, None)
    assert network_events.leaving(memory, T + 60, {}, None) == [] and network_events.leaving(memory, T + 120, home, None) == [] and not memory["moves"]


def test_a_database_that_changes_its_mind_is_not_a_departure():
    """Every address stays the same, and in the next minute five of them have another provider."""
    memory, home = {}, {w: ("Old", 0.6, w) for w in "abcdefgh"}
    network_events.leaving(memory, T, home, None)
    renamed = {**home, **{w: (name, 0.6, w) for w, name in zip("abcde", ("East", "East", "West", "East", "West"))}}
    assert network_events.leaving(memory, T + 60, renamed, None) == [] and not memory["moves"]
    moved = {**renamed, **{w: (name, 0.6, f"new {w}") for w, name in zip("abcdefgh", ("North", "North", "Old", "North", "Old", "East", "West", "East"))}}
    network_events.leaving(memory, T + 120, moved, None)
    assert {(who, old, new) for _, who, old, new, _ in memory["moves"]} >= {("a", "East", "North"), ("f", "Old", "East")}                  # from where the database had it last
