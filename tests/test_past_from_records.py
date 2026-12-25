"""May 2021 to May 2024 from the records of others: who voted, when an epoch began, what the name of a town meant."""

from types import SimpleNamespace

import past_from_records as records
from past_from_records import Labels, Validator

FRANKFURT, LOS_ANGELES, HELSINKI = ("Host", "DE", "Frankfurt am Main"), ("Host", "US", "Los Angeles"), ("Hetzner", "FI", "Helsinki")


def names():
    """What the program asks of epochs.Names"""
    towns = {"Frankfurt": "Frankfurt am Main", "Piscataway": "New York"}
    return SimpleNamespace(dc={"AS7": {"display_name": "Host"}, "AS9": {"display_name": "Hetzner"}}, city=lambda name: name, metros=SimpleNamespace(of=lambda city, country: towns.get(city, city)))


def world(lines, true):
    """Labels after learn(). lines: {vote: {epoch: (network, name)}}, true: {vote: {epoch: (network, place)}}"""
    labels = Labels(names())
    for vote, line in lines.items():
        for epoch, (network, name) in line.items():
            labels.add(epoch, vote, network, name)
    labels.learn({vote: {epoch: (b"addr", network, place) for epoch, (network, place) in line.items()} for vote, line in true.items()})
    return labels


def test_a_name_in_our_words():
    said = Labels(names()).said
    assert said((7, "DE-Frankfurt")) == FRANKFURT
    assert said((7, "EN-London")) == ("Host", "GB", "London")
    assert said((7, "US-America/Chicago")) == ("Host", "US", None)              # a time zone is no town
    assert said((7, "SG-Asia/Singapore")) == ("Host", "SG", "Singapore")        # but a country that is one city is
    assert said((123456, "NL-Ede")) == ("AS123456", "NL", "Ede")
    assert said((0, "-Unknown")) == (None, None, None)


def test_a_name_means_the_place_where_most_of_its_servers_were():
    wrong = {epoch: (7, "US-Los Angeles") for epoch in range(500, 520)}
    lines = {vote: dict(wrong) for vote in ("a", "b", "c", "d", "stranger")}
    true = {vote: {510: (7, FRANKFURT)} for vote in ("a", "b", "c")}
    labels = world(lines, {**true, "d": {510: (7, LOS_ANGELES)}})
    assert labels.place("a", 501) == FRANKFURT and labels.place("d", 501) == LOS_ANGELES      # whose address is known stood there all the time
    assert labels.place("stranger", 501) == FRANKFURT                                          # three of five voices, one belongs to the name itself
    assert labels.meant((7, "US-Los Angeles"), "a") == ("Host", "US", None)                    # two against two: only what the name says of the country


def test_one_witness_is_not_enough_against_the_name():
    line = {epoch: (7, "US-Los Angeles") for epoch in range(500, 520)}
    labels = world({"a": line, "stranger": line}, {"a": {510: (7, FRANKFURT)}})
    assert labels.place("stranger", 505) == ("Host", "US", None)


def test_an_address_of_another_network_says_nothing():
    line = {**{e: (9, "FI-Helsinki") for e in range(490, 505)}, **{e: (7, "DE-Frankfurt") for e in range(505, 520)}}
    labels = world({"a": line}, {"a": {510: (7, FRANKFURT)}})
    assert labels.known("a", 507) == FRANKFURT and labels.known("a", 500) is None and labels.place("a", 500) == HELSINKI


def test_there_and_back_is_the_table_and_not_the_server():
    line = {e: (9, "DE-Falkenstein" if 215 <= e < 225 else "FI-Helsinki") for e in range(200, 260)}
    labels = world({"a": line}, {})
    assert {labels.place("a", e) for e in range(200, 260)} == {HELSINKI}
    moved = {e: (9, "FI-Helsinki" if e < 225 else "DE-Falkenstein") for e in range(200, 260)}
    labels = world({"a": moved}, {})
    assert labels.place("a", 210) == HELSINKI and labels.place("a", 250) == ("Hetzner", "DE", "Falkenstein")


def test_a_name_that_changes_for_many_at_once_is_the_same_place():
    lines = {vote: {e: (7, "US-Los Angeles" if e < 510 else "DE-Frankfurt") for e in range(480, 540)} for vote in "abc"}
    labels = world(lines, {"a": {530: (7, FRANKFURT)}})
    assert labels.stretches["a"] == [[480, 539]] and labels.known("a", 485) == FRANKFURT


def test_epochs_without_a_record():
    labels = Labels(names())
    for epoch, label in ((572, (9, "FI-Helsinki")), (598, (7, "DE-Frankfurt"))):
        labels.add(epoch, "a", *label)
    averages = {e: {"a": (10.0, "HETZNER" if e < 580 else "HOST")} for e in range(573, 599)}
    labels.fill({600: {"a": 10.0}}, averages)
    assert labels.of["a"][579] == (9, "FI-Helsinki") and labels.of["a"][580] == (7, "DE-Frankfurt")      # when its network changes in the files
    assert labels.of["a"][600] == (7, "DE-Frankfurt")


def test_who_voted_while_only_averages_were_written_down():
    counted = {427: {"stays": Validator(100.0, 9), "gone": Validator(0.0, 0), "silent": Validator(5.0, 0)}}
    exact = {598: {"stays": (120.0, 9, 7, "DE", "Frankfurt")}}
    averages = {e: {"stays": (110.0, "HOST"), **({"gone": (1.0, "HOST")} if e < 436 else {}), **({"guest": (50.0, "HOST")} if 510 <= e <= 530 else {})} for e in range(428, 606)}
    voted = records.voters(counted, averages, exact)
    assert voted[427] == {"stays": 100.0} and voted[598] == {"stays": 120.0} and set(range(428, 598)) <= set(voted)
    assert all("stays" in voted[e] and "gone" not in voted[e] for e in range(428, 598))
    assert [e for e in range(428, 598) if "guest" in voted[e]] == list(range(504, 527))                    # six epochs before the first file, until four before the last


def test_the_beginning_of_an_epoch():
    day, slots = 86400, records.SLOTS
    first = {e: 1_620_000_000 + (e - 180) * 2 * day + records.LATE for e in range(180, 430)}
    first[200] += 1.9 * day                                                                                # this record came late
    for epoch in (428, 429):
        first[epoch] += 4 * day                                                                            # and these two together, days later
    times = {e * slots + 1000: 1_620_000_000 + (e - 180) * 2 * day + 400 for e in range(420, 633)}
    starts = {613: 1_620_000_000 + (613 - 180) * 2 * day}
    begins = records.begins(first, times, starts)
    assert set(begins) == set(range(180, 613)) and all(abs(t - 1_620_000_000 - (e - 180) * 2 * day) < 3600 for e, t in begins.items())


def test_the_stake_of_a_place_goes_to_its_validators():
    accounts = records.Accounts({180: {"one": "a", "two": "b"}})
    voted = {e: {"a": 30.0, "b": 10.0} for e in range(220, 241)}
    out = records.shared_out({180: [(7, "DE-Frankfurt", 100.0, ["one", "two"]), (9, "FI-Helsinki", 8.0, ["unknown"])], 230: []}, accounts, voted)
    assert out == {180: {"a": 75.0, "b": 25.0, "unknown": 8.0}}
