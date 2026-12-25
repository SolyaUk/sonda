"""What does a validator earn after it has moved. In the made-up network the right answers are known."""

import after_move
import pytest

ALPENGLOW, FIRST, LAST = 1064, 720, 800
FRANKFURT, TOKYO, AMSTERDAM = ("Host 1", "DE", "Frankfurt am Main"), ("Host 2", "JP", "Tokyo"), ("Host 1", "NL", "Amsterdam")
PLACES = [FRANKFURT, TOKYO, AMSTERDAM]


def network(*validators):
    """validators: (stays, earned): [(first epoch, last epoch or None, place)] and a function of the epoch. The middle one always earns 99."""
    span = range(FIRST, LAST + 1)
    docs = {f"v{i}": {"from_epoch": FIRST, "stake_sol": [1000] * len(span), "performance_pct": [earned(e) for e in span]} for i, (_, earned) in enumerate(validators)}
    stays = {f"v{i}": [[a, b, PLACES.index(p)] for a, b, p in stays] for i, (stays, _) in enumerate(validators)}
    axis = {"from_epoch": FIRST, "to_epoch": LAST, "median_performance_pct": [99.0] * len(span), "starts": [1_700_000_000 + 172_800 * i for i in range(len(span))]}
    moves = {"epochs": list(span), "stays": stays, "places": [dict(zip(("provider", "country_code", "city"), p)) for p in PLACES]}
    seconds, _ = after_move.times(axis)
    return after_move.cases(after_move.levels(docs, axis, ALPENGLOW), after_move.chains(moves), seconds, ALPENGLOW)


MOVED = [(FIRST, 749, FRANKFURT), (750, None, TOKYO)]


def test_before_and_after_are_compared_with_the_middle_of_the_network():
    (move,), _ = network((MOVED, lambda e: 99.2 if e < 750 else 98.9))
    assert (move.epoch, move.old, move.new) == (750, FRANKFURT, TOKYO)
    assert move.before == pytest.approx(0.2) and move.after == pytest.approx(-0.1)


def test_the_hours_of_the_move_are_told_apart_from_the_place():
    (move,), _ = network((MOVED, lambda e: 94.0 if e == 750 else 99.0))                  # 5% of an epoch of 48 hours without votes
    assert move.before == move.after == 0
    assert move.minutes == pytest.approx(0.05 * 48 * 60)


def test_visits_to_a_spare_server_are_not_moves():
    moves, _ = network(([(FIRST, 749, FRANKFURT), (750, 752, AMSTERDAM), (753, None, FRANKFURT)], lambda e: 99.0))
    assert moves == []


def test_those_who_stayed_are_measured_in_the_same_way():
    _, stayed = network(([(FIRST, None, FRANKFURT)], lambda e: 99.0))
    assert [c.epoch for c in stayed] == [732, 754, 776]                                  # windows of 22 epochs that do not overlap
    assert all(c.before == c.after == c.minutes == 0 for c in stayed)


def test_the_kept_past_is_what_the_documentation_says(root):
    import gzip
    import json
    store = json.loads(gzip.decompress((root / "automation" / "past" / "after_move.json.gz").read_bytes()))
    moves = after_move.unpacked(store)
    fine = [c for c in moves if c.before >= after_move.PROBLEM]
    changes = sorted(c.after - c.before for c in fine)
    assert len(fine) > 3800 and abs(changes[len(changes) // 2]) < 0.005
    assert max(c.epoch for c in moves) <= store["to_epoch"] and len({(c.vote, c.epoch) for c in moves}) == len(moves)
