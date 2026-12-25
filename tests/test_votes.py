"""Under Alpenglow the credits of a validator are lamports. The number of its votes is still in them."""

import random

import vote_watch

STAKES = {f"v{i}": 1_000_000 * (i + 1) for i in range(60)}                               # 60 validators of different size
LAMPORTS = {v: s * 7 + 13 for v, s in STAKES.items()}                                    # what one vote brings to each


def count(intervals):
    """intervals: [(votes there were to get, {validator: votes missed}, validators that led a block)] -> {validator: votes missed}"""
    counter, missed = vote_watch.VoteCounter(), {v: 0 for v in STAKES}
    for tag, (possible, misses, leaders) in enumerate(intervals):
        growth = {v: (possible - misses.get(v, 0)) * LAMPORTS[v] for v in STAKES}
        for v in leaders:
            growth[v] += 123_457                                                         # paid for the votes of others as well
        new, late = counter.add(tag, possible, growth, STAKES)
        for (_, most, _), votes in new + late:
            for v, n in votes.items():
                missed[v] += most - n
    return missed


def test_missed_votes_are_counted_exactly():
    rnd = random.Random(1)
    intervals, truth = [], {v: 0 for v in STAKES}
    for _ in range(40):
        misses = {v: rnd.randint(1, 9) for v in rnd.sample(list(STAKES), 5)}
        for v, n in misses.items():
            truth[v] += n
        intervals.append((rnd.randint(80, 100), misses, []))
    assert count(intervals) == truth


def test_an_interval_in_which_a_validator_led_a_block_is_left_out_for_it():
    quiet = [(n, {}, []) for n in (91, 88, 97, 90)]
    assert count(quiet + [(90, {"v7": 30}, ["v7"])])["v7"] == 0                          # nobody can say how many it missed
    assert count(quiet + [(90, {"v7": 30}, [])])["v7"] == 30


def test_a_vote_that_many_miss_together_is_the_fault_of_a_leader():
    from collections import Counter
    assert vote_watch.shared_misses(Counter({90: 50, 88: 10}), 90) == 2
    assert vote_watch.shared_misses(Counter({90: 58, 88: 2}), 90) == 0


def test_a_sample_knows_who_was_in_the_newest_certificate():
    row = lambda vote, stake, root, **more: {"votePubkey": vote, "activatedStake": stake, "epochCredits": [[1123, 500, 400]], "rootSlot": root, "lastVote": root + 2, **more}
    sample = vote_watch.read_sample({"current": [row("a", 60, 1000), row("b", 30, 999), row("c", 10, 0, epochVoteAccount=False)], "delinquent": []}, ts=1)
    assert sample["epoch"] == 1123 and sample["root"] == 1000
    assert round(sample["signed"], 3) == round(60 / 90, 3)                               # c has no ticket, its stake does not count
