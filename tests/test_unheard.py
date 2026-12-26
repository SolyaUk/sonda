"""Which leader leaves out whose votes: found from nothing but the growth of everybody's credits."""

import json
import random
from types import SimpleNamespace

import epochs
import unheard
import vote_watch

N, FIRST, SLOTS = 40, 1_000_000, 6000                   # validators, first slot of the epoch, slots that are played
WHO = [f"v{i:02}" for i in range(N)]
SIZE = dict(zip(WHO, sorted(random.Random(3).sample(range(1000, 9_000_000), N))))   # lamports per vote
ODD = {v: i % 3 == 0 for i, v in enumerate(WHO)}                             # of an odd reward the leader gets the larger half


def play(deaf=(), dark=lambda who, slot: False, without_block=lambda slot: False, size=SIZE):
    """The samples that vote_watch would take. deaf: {(leader, whose votes never come to him)}, dark(who, slot): it does not vote."""
    rnd = random.Random(7)
    leaders = [rnd.choice(WHO) for _ in range(SLOTS // 4)]
    credits, voted, samples, schedule, looks = dict.fromkeys(WHO, 0), dict.fromkeys(WHO, 0), [], {}, {rnd.randint(85, 97) + 92 * i for i in range(SLOTS // 92)}
    for i, who in enumerate(leaders):
        schedule.setdefault(f"node-{who}", []).extend(range(4 * i, 4 * i + 4))
    for slot in range(8, SLOTS):
        leader = leaders[slot // 4]
        if not without_block(slot):
            for v in WHO:
                if (leader, v) not in deaf and not dark(v, slot - 8):
                    voted[v] = FIRST + slot - 8
                    credits[v] += size[v]
                    credits[leader] += size[v] + ODD[v]
        if slot in looks:
            samples.append({"ts": 1000 + 0.216 * slot, "epoch": 5, "root": FIRST + slot - 1, "signed": 1.0,
                            "votes": {v: (size[v] * 1000, credits[v], FIRST + slot - 1, True, voted[v]) for v in WHO}})
    return samples, schedule


def watch(*args, **kwargs):
    samples, schedule = play(*args, **kwargs)
    w = vote_watch.VoteWatch("mainnet-beta", ["http://localhost"], ".", None, persist=False)
    w.turns = unheard.Turns(5, FIRST, schedule, {f"node-{v}": v for v in WHO})
    for s in samples:
        w.add(s)
    return w.now


def regular(ep):
    missed = {v: r["missed"] / r["seen"] for v, r in ep["validators"].items() if r["seen"]}
    return unheard.regular(ep.get("way") or {}, missed)


def test_when_everybody_hears_everybody_nothing_is_said():
    ep = watch()
    turns = [r[0] for r in ep["way"]["leaders"].values()]
    assert sum(turns) > 700 and len(turns) > 35 and all(r[1:] == [0, 0, 0] for r in ep["way"]["leaders"].values()) and not ep["way"]["pairs"]


def test_pairs_that_do_not_hear_each_other_are_found_and_nobody_else():
    deaf = {("v03", "v30"), ("v30", "v03"), ("v11", "v05"), ("v11", "v06"), ("v11", "v39"), ("v20", "v05"), ("v38", "v00")}
    found = regular(watch(deaf))
    assert {(u, v) for u, v, _, _ in found} == deaf
    assert all(lost == of for _, _, lost, of in found)                                          # to the last vote


def test_who_is_dark_is_not_the_fault_of_the_leaders():
    ep = watch(dark=lambda who, slot: who == "v25" and 2000 <= slot < 2900 or who == "v12" and slot % 97 == 0)
    assert regular(ep) == [] and ep["validators"]["v25"]["missed"] > 500


def test_a_slot_without_a_block_loses_votes_of_all_and_is_no_omission():
    ep = watch({("v11", "v05")}, without_block=lambda slot: slot % 101 == 0)
    assert [x[:2] for x in regular(ep)] == [("v11", "v05")] and max(r[1] / r[0] for u, r in ep["way"]["leaders"].items() if u != "v11") < 0.001


def test_two_with_the_same_stake_are_not_mixed_up():
    size = {**SIZE, "v30": SIZE["v31"]}
    ep = watch({("v11", "v30")}, size=size)
    assert [x[:2] for x in regular(ep)] in ([], [("v11", "v30")])                                # not told, or told rightly


def test_the_search():
    me, rows = ("me", 5003), [("a", 1000, 4), ("b", 300, 7), ("c", 77, 2)]
    assert unheard.solve(4000 + 4, me, rows) == [("a", 4)] and sorted(unheard.solve(4000 + 1200 + 6, me, rows)) == [("a", 4), ("b", 4)]
    assert unheard.solve(4 * 5003 + 4000, me, rows) == [("me", 4), ("a", 4)]                      # votes of its own that others have left out
    assert unheard.solve(154, me, rows) == [("c", 2)]                                          # a vote here and there
    assert unheard.solve(555, me, rows) is None                                                # nothing makes this sum
    assert unheard.solve(4000, me, [("a", 1000, 4), ("twin", 1000, 4)]) is None                 # either of them may be meant
    others = [("x", 503), ("y", 901)]                                                          # they have led as well
    assert sorted(unheard.solve(4000 + 2012, me, rows, others=others)) == [("a", 4), ("x", 4)]
    assert sorted(unheard.solve(2012 + 3604, me, rows, others=others)) == [("x", 4), ("y", 4)]
    assert sorted(unheard.solve(8000 + 4024, me, [("a", 1000, 9)], usual=[("x", 503)], turns=2)) == [("a", 8), ("x", 8)]


def test_what_the_page_of_a_validator_gets():
    way = {"leaders": {"A": [52, 0.52, 52, 2], "B": [10, 0.0, 0, 0], "C": [100, 0.0, 0, 0]}, "pairs": {"A": {"B": [200, 50, 0], "C": [4, 1, 20]}, "C": {"B": [8, 2, 50]}}}
    rows, figures, pairs = unheard.report(way, {"B": 0.02, "C": 0.0001}, {"A": 500_000, "B": 100_000, "C": 400_000}, {"A": 0.5, "B": 0.1, "C": 0.4})
    assert pairs == [("A", "B", 200, 200)]                                                      # C lost one turn, and B two of 50 of C: chance
    assert rows["B"]["unheard"] == {"lost_pct": 50.0, "leaders": 1, "cost_sol": 21.6, "partners": 1, "by": [{"vote": "A", "partners": 1, "lost": 200, "of": 200}]}
    assert rows["A"]["leaves_out"] == {"turns": 52, "pct": 1.0, "validators": 1, "cost_sol": 2.16, "partners": 1, "whose": [{"vote": "B", "partners": 1, "lost": 200, "of": 200}]}
    assert "unheard" not in rows["C"] and rows["C"]["leaves_out"]["pct"] == 0.0 and rows["C"]["leaves_out"]["partners"] == 0
    assert (figures["turns"], figures["complete_pct"], figures["pairs"], figures["validators"], figures["leaders"]) == (162, 67.9, 1, 1, 1)
    assert unheard.report({}, {}, {}, {}) == ({}, None, [])
    assert unheard.price(pairs[0], {"B": 100_000}, {"A": 0.5}) == 43.2 == 2 * rows["B"]["unheard"]["cost_sol"] and unheard.price(pairs[0], {}, {"A": 0.5}) is None


def test_two_servers_that_do_not_hear_each_other_both_ways_are_one_couple():
    one_way = {"leaders": {"A": [52, 0.5, 52, 0], "B": [30, 0.3, 30, 0], "C": [40, 0.4, 40, 0]}, "pairs": {"A": {"B": [208, 52, 0]}, "C": {"A": [160, 40, 0]}}}
    both_ways = {**one_way, "pairs": {**one_way["pairs"], "B": {"A": [120, 30, 0]}}}
    count = lambda way: [unheard.report(way, dict.fromkeys("ABC", 0.02), {}, dict.fromkeys("ABC", 0.3))[1][k] for k in ("pairs", "couples")]
    assert count(one_way) == [2, 2] and count(both_ways) == [3, 2]


def test_the_common_point_of_many_pairs():
    """D does not hear A, B and C, and C does not hear E: whoever has it with three or more is where to look."""
    way = {"leaders": {x: [52, 0.5, 52, 0] for x in "ABCDE"}, "pairs": {"D": {x: [208, 52, 0] for x in "ABC"}, "E": {"C": [208, 52, 0]}, "A": {"D": [208, 52, 0]}}}
    rows, figures, pairs = unheard.report(way, dict.fromkeys("ABCDE", 0.02), {}, dict.fromkeys("ABCDE", 0.2))
    assert (figures["pairs"], figures["couples"], figures["hubs"], figures["hub_couples"]) == (5, 4, 1, 3)
    assert {x: len(them) for x, them in unheard.partners(pairs).items()} == {"A": 1, "B": 1, "C": 2, "D": 3, "E": 1}
    assert rows["A"]["unheard"]["partners"] == 1 and rows["A"]["unheard"]["by"][0]["partners"] == 3 and rows["D"]["leaves_out"]["partners"] == 3


def test_since_when():
    kept = {}
    for epoch, pairs in ((1126, ["AB", "CD"]), (1127, ["AB", "CD", "EF"]), (1128, ["AB"]), (1130, ["AB", "EF"]), (1140, ["AB", "CD"])):          # 1129: SONDA was down
        kept = unheard.remember(kept, epoch, {"pairs": len(pairs), "couples": len(pairs), "complete_pct": 90.0}, [(u, v, 8, 8) for u, v in pairs])
    assert kept["epochs"] == [1126, 1127, 1128, 1130, 1140] and kept["lines"]["pairs"] == kept["lines"]["couples"] == [2, 3, 1, 2, 2]
    assert kept["pairs"] == [["A", "B", 1140, 1140, 1], ["C", "D", 1140, 1140, 1], ["E", "F", 1127, 1130, 2], ["A", "B", 1126, 1130, 4], ["C", "D", 1126, 1127, 2]]
    assert unheard.remember(kept, 1140, {"pairs": 9}, []) is not kept and unheard.remember(kept, 1140, {"pairs": 9}, []) == kept              # each epoch once
    begun = unheard.since(kept, 1131)
    assert begun("E", "F") == (1127, True)                                                       # it did not lead in every epoch
    assert begun("A", "B") == (1126, False)                                                      # it was there when the record began, so at least since then
    assert begun("X", "Y") == (1131, True)                                                       # not before today
    assert unheard.since({}, 1126)("A", "B") == (1126, False)
    way = {"leaders": {"A": [52, 0.52, 52, 0], "B": [10, 0.0, 0, 0]}, "pairs": {"A": {"B": [208, 50, 0]}}}
    rows, _, _ = unheard.report(way, {"B": 0.02}, {"A": 500_000, "B": 100_000}, {"A": 0.5, "B": 0.1}, begun)
    assert rows["B"]["unheard"]["by"] == [{"vote": "A", "partners": 1, "lost": 208, "of": 208, "since_epoch": 1126, "since_exact": False}]


def test_the_file_of_all_epochs(tmp_path):
    """The epoch that is over is still the present one for vote_watch.py, or already the one before; what has been missed comes from its archive."""
    way = {"leaders": {"A": [52, 0.52, 52, 0], "B": [10, 0.0, 0, 0]}, "pairs": {"A": {"B": [208, 50, 0]}}}
    epoch = lambda n: {"epoch": n, "validators": {"B": {"missed": 200, "seen": 10_000}}, "way": way}
    (tmp_path / "watch" / "votes" / "testnet").mkdir(parents=True)
    (tmp_path / "watch" / "votes" / "testnet" / "GENESIS1_1126.json").write_text(json.dumps({"genesis": "GENESIS1234", **epoch(1126)}))
    watched = tmp_path / "watch" / "testnet_votes.json"
    rows = [{"A": SimpleNamespace(stake=60.0), "B": SimpleNamespace(stake=40.0)}] * 4
    cluster = SimpleNamespace(cluster="testnet", genesis="GENESIS1234", epochs=[1125, 1126, 1127, 1128], rows=rows, meta=lambda: {"genesis": "GENESIS1234"})
    watched.write_text(json.dumps({"genesis": "GENESIS1234", "lamports_per_vote": {"A": 60, "B": 40}, "now": epoch(1127), "previous": epoch(1125)}))
    doc = epochs.pairs_by_epoch(cluster, tmp_path, {})
    assert doc["epochs"] == [1125, 1126, 1127] and doc["pairs"] == [["A", "B", 1125, 1127, 3]] and len(doc["lines"]["cost_sol"]) == 3
    assert epochs.pairs_by_epoch(cluster, tmp_path, doc)["epochs"] == [1125, 1126, 1127]         # started again in the same epoch
    cluster.genesis = "ANOTHER"
    assert epochs.pairs_by_epoch(cluster, tmp_path, doc) is None                                 # a cluster that began again from the start
