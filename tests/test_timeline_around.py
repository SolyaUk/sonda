"""What happens around a validator: others at its place go dark, others change its shared risk, it is the last one in its country."""

from datetime import datetime, timezone

import epochs
import timeline
from shared_fate import shared_fate
from test_timeline import DATES, FRANKFURT, TOKYO, WARSAW, network, noon, story

NAMES = {"DE": "Germany", "JP": "Japan", "PL": "Poland", "NL": "Netherlands"}
FIVE = ("a", "b", "c", "d", "e")


def test_others_go_dark_and_it_does_not():
    outage = {"start": noon(1003), "minutes": 68, "provider": "Host 1", "validators": 4, "votes": ["b", "c", "d", "e"], "cities": [{"city": "Frankfurt am Main", "country_code": "DE", "validators": 4, "of": 5}]}
    line = (1003, "near", "4 of the 5 validators at Host 1 in Frankfurt am Main went dark for 68 minutes. This one kept voting")
    assert story(cluster=network(votes=FIVE), outages=[outage]) == [line]
    assert story("b", cluster=network(votes=FIVE), outages=[outage]) == [(1003, "outage", "Went dark together with 3 others at Host 1")]
    own = {"a": {"outages": [[noon(1003) + 600, 3]]}}                                                      # it was dark for a moment as well, for a reason of its own
    assert story(cluster=network(votes=FIVE), outages=[outage], record=own) == []
    few = {**outage, "votes": ["b", "c"], "cities": [{**outage["cities"][0], "validators": 2}]}
    assert story(cluster=network(votes=FIVE), outages=[few]) == []                                         # two say nothing about the place
    away = network(votes=FIVE)
    away.homes[3]["a"] = WARSAW
    assert story(cluster=away, outages=[outage]) == []


def test_an_outage_counted_from_the_chain_is_told_by_network():
    chain = {"start": noon(1002), "minutes": 31, "validators": 88, "votes": ["b", "c", "d"], "networks": [{"provider": "Host 1", "validators": 77, "of": 95}, {"provider": "Host 2", "validators": 2, "of": 2}]}
    event = {"start": noon(1002), "minutes": 3, "provider": "Host 1", "validators": 3, "votes": ["b"], "cities": [], "chain": chain}
    assert story(cluster=network(votes=FIVE), outages=[event]) == [(1002, "near", "77 of the 95 validators at Host 1 went dark for about 31 minutes, 88 in all networks. This one kept voting")]


def test_the_same_before_our_own_record():
    dates, stays = {**{e: f"2026-10-{e - 989 + 20:02}" for e in range(990, 1000)}, **DATES}, {"a": [(990, 1009, FRANKFURT)], "gone": [(990, 995, FRANKFURT)]}
    past = {"events": [{"epoch": 993, "provider": "Host 1", "minutes_of_votes": 20.9, "validators": 6, "votes": ["gone"], "cities": [{"city": "Frankfurt am Main", "country_code": "DE", "validators": 6, "of": 11, "minutes_of_votes": 20.9}]}]}
    events = timeline.build(network(), dates, stays, {"validators": {}}, {"events": []}, before=past)["a"]
    assert events == [["2026-10-24", 993, "near", "6 of the 11 validators at Host 1 in Frankfurt am Main lost about 21 minutes of votes together. This one did not"]]


def rows(*shares, place=FRANKFURT):
    """(shared, at the provider, in the country) epoch by epoch"""
    return [(1000 + i, *x, place) for i, x in enumerate(shares)]


def test_others_change_its_shared_risk():
    more = rows((20, 10, 15), (22, 12, 15), *[(26, 16, 15)] * 4, (25, 15, 15))
    line = "Its shared risk rose from 20% to 26% without a move of its own: Host 1 has 16.0% of all stake, in epoch 1000 it was 10.0%"
    assert timeline.risk(more, NAMES) == [(1002, "risk", line)]
    assert timeline.risk(more[:6], NAMES) == []                                                           # four epochs may be somebody who comes back
    assert timeline.risk(rows((20, 10, 15), *[(26, 16, 15)] * 3, (21, 11, 15), *[(26, 16, 15)] * 2), NAMES) == []
    fell = rows((30, 1, 29.5), *[(24.8, 1, 24.3)] * 5, place=("Host 1", "NL", "Amsterdam"))
    assert timeline.risk(fell, NAMES) == [(1001, "risk", "Its shared risk fell from 30% to 25% without a move of its own: the Netherlands has 24.3% of all stake, in epoch 1000 it was 29.5%")]
    moved = rows((20, 10, 15)) + [(e, 40, 30, 25, WARSAW) for e in range(1001, 1009)]
    assert timeline.risk(moved, NAMES) == []                                                              # that was its own doing
    asked = []
    assert timeline.risk(more, NAMES, lambda *x: asked.append(x) or 3.9) == [(1002, "risk", f"{line}. The largest part of it is one validator with 3.9% of all stake that came")]
    assert asked == [(1000, 1002, 0, "Host 1")] and timeline.risk(more, NAMES, lambda *x: 2.9) == timeline.risk(more, NAMES, lambda *x: -3.9) == [(1002, "risk", line)]
    assert timeline.risk(fell, NAMES, lambda *x: -4.0)[0][2].endswith("The largest part of it is one validator with 4.0% of all stake that left")


def test_the_largest_validator_that_came_or_left():
    cluster = network(votes=FIVE)
    stake = {"a": 1, "b": 4, "c": 2, "d": 3, "e": 10}
    for i, x in enumerate(cluster.rows):
        for v, r in x.items():
            x[v] = r._replace(stake=stake[v])
    for i in range(5, 10):
        cluster.homes[i].update(b=TOKYO, c=TOKYO)                                                         # b and c go from Frankfurt to Tokyo
    of = timeline.Largest(cluster)
    assert of(1000, 1009, 0, "Host 2") == 4 and of(1000, 1009, 0, "Host 1") == -4 == of(1000, 1009, 1, "DE") and of(1000, 1004, 0, "Host 1") is None
    del cluster.rows[9]["b"]
    del cluster.homes[9]["b"]
    assert timeline.Largest(cluster)(1000, 1009, 0, "Host 2") == 2                                        # b has left the network altogether


def test_what_a_move_does_to_its_shared_risk():
    stays, shared = {"a": [(1000, 1002, FRANKFURT), (1003, 1009, WARSAW)], "b": [(1000, 1009, FRANKFURT)]}, {"a": [(1002, 30.2, 20, 15, FRANKFURT), (1003, 0.42, 0.2, 0.3, WARSAW)]}
    assert story(stays=stays, shared=shared, countries=NAMES) == [(1003, "moved", "Moved from Frankfurt am Main to Warsaw, at Host 1, the only validator in Poland then. Its shared risk went from 30% to 0.4%")]
    stays["b"] = [(1000, 1001, FRANKFURT), (1002, 1009, WARSAW)]
    shared["a"][1] = (1003, 30.9, 20, 15, WARSAW)
    assert story(stays=stays, shared=shared, countries=NAMES) == [(1003, "moved", "Moved from Frankfurt am Main to Warsaw, at Host 1")]


def test_the_last_one_in_a_country():
    stays = {"a": [(1001, 1009, TOKYO)], "b": [(1000, 1002, TOKYO), (1003, 1009, FRANKFURT)]}
    left = (1003, "risk", "The last other validator has left Japan. This one is the only one there")
    assert story(stays=stays, countries=NAMES)[0] == left
    assert left not in story(stays={**stays, "c": [(1005, 1009, TOKYO)]}, countries=NAMES)                 # somebody came soon after
    assert left not in story(stays={**stays, "c": [(1000, 1009, TOKYO)]}, countries=NAMES)
    seam = {"a": [(998, 1009, TOKYO)], "b": [(998, 999, TOKYO)]}
    assert story(stays=seam, countries=NAMES) == []                                                       # our own snapshots begin there: nobody has left


def test_a_connection_counts_when_it_has_lasted():
    day, begin = 86400, noon(1000)
    states = [(begin, True), (begin + day, False), (begin + 1.5 * day, True), (begin + 4 * day, False), (begin + 8 * day, True), (begin + 9 * day, None)]
    assert [(when[:10], text) for when, _, text in timeline.network(states)] == [(DATES[1004], "Left DoubleZero")]       # half a day without is nothing, and the last day is too young
    assert timeline.together_only([("a", 5, 1), ("a", 6, 0)] + [(str(i), 7, 0) for i in range(101)]) == [("a", 5, 1), ("a", 6, 0)]


def test_days_without_an_interruption():
    since = datetime(2026, 5, 25, tzinfo=timezone.utc).timestamp()
    at = lambda days: since + days * 86400
    assert timeline.steady([], since, at(216)) == [("2026-09-02", "steady", "100 days without an interruption of ten minutes or longer"), ("2026-12-11", "steady", "200 days without an interruption of ten minutes or longer")]
    assert timeline.steady([[at(50), 9], [at(99), 11]], since, at(190)) == []                              # eleven minutes on the day before
    assert [d for d, *_ in timeline.steady([[at(99), 11]], since, at(200))] == ["2026-12-10"]
    assert timeline.steady([[at(90) + i, 1] for i in range(timeline.KEPT)], since, at(180)) == []          # there were more, and nobody knows when


def test_the_shares_of_every_epoch():
    class Calc:
        pass
    Calc.shared_fate = staticmethod(shared_fate)
    cluster = network(votes=("a", "b"))
    cluster.homes[1]["b"] = TOKYO
    shares = epochs.Cluster.shared(cluster, Calc)
    assert shares["a"][:2] == [(1000, 100, 100, 100, FRANKFURT), (1001, 50, 50, 50, FRANKFURT)] and shares["b"][1] == (1001, 50, 50, 50, TOKYO)


def test_the_feed_tells_a_connection_when_it_has_lasted():
    doc = {"vote": "a", "name": "A", "events": [[DATES[1004], 1004, "network", "Left DoubleZero"], [DATES[1003], 1003, "risk", "Its shared risk rose"]]}
    text = timeline.feed(doc, DATES)
    assert f"{DATES[1006]}T00:00:00" in text and f"{DATES[1007]}T00:00:00" in text and f"{DATES[1003]}T" not in text and f"{DATES[1004]}T" not in text
