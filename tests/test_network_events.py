"""What the public channel is told: when something begins and when it is over, and nothing in between."""

import json

import network_events

FRANKFURT, TOKYO = ("Example Host", "DE", "Frankfurt am Main"), ("Another Host", "JP", "Tokyo")
BEGIN = 1_790_000_000


def watch(dark_at, minutes=60):
    """Ten validators in Frankfurt and ten in Tokyo, looked at once a minute. dark_at(validator, minute) -> does it not vote? Returns [(minute, message)]"""
    memory, said = {}, []
    for minute in range(minutes):
        rows = {f"v{i}": (dark_at(i, minute), FRANKFURT if i < 10 else TOKYO, 0.5, "4.5.2") for i in range(20)}
        said += [(minute, text) for text in network_events.places(memory, BEGIN + 60 * minute, rows)]
    return said


def test_a_place_that_goes_dark_is_told_about_twice():
    first, second = watch(lambda i, minute: i < 8 and 10 <= minute < 30)
    assert first[0] - 10 <= 5 and "Example Host, Frankfurt am Main: 8 of 10 validators went dark together" in first[1]
    assert "4.0% of all stake" in first[1] and "not why" in first[1]                     # SONDA sees that, and does not blame anybody
    assert second[0] - 30 <= 3 and "the validators are back" in second[1] and "off for 20 minutes" in second[1]


def test_one_validator_or_a_short_restart_is_no_news():
    assert watch(lambda i, minute: i == 3 and minute >= 10) == []
    assert watch(lambda i, minute: i < 8 and minute == 10) == []


def test_restarts_one_after_another_are_no_outage():
    assert watch(lambda i, minute: i < 10 and minute in (10 + 5 * i, 11 + 5 * i), minutes=80) == []


def test_when_everybody_is_dark_it_is_not_the_fault_of_a_place():
    assert watch(lambda i, minute: minute >= 10) == []


def test_what_was_dark_when_we_began_to_look_is_no_news():
    assert watch(lambda i, minute: i < 8 and minute < 30) == []


def test_a_halt_has_a_beginning_and_an_end():
    memory, chain = {}, {"status": "halted", "halted_since": "2026-12-25T10:00:00+00:00"}
    start = 1_798_192_800                                                                # the same moment
    assert network_events.halt(memory, start + 120, "testnet", chain) == []              # it may be over in a moment
    stopped, = network_events.halt(memory, start + 660, "testnet", chain)
    assert "Testnet has stopped" in stopped and "10:00 UTC" in stopped
    assert network_events.halt(memory, start + 1200, "testnet", chain) == []
    again, = network_events.halt(memory, start + 3600, "testnet", {"status": "live"})
    assert "Testnet makes blocks again" in again and "60 minutes" in again


def test_numbers_and_names_in_words():
    assert [network_events.span(s) for s in (20, 60, 600, 6000, 7200, 260000)] == ["1 minute", "1 minute", "10 minutes", "1 h 40 min", "2 hours", "3 days"]
    assert network_events.both(["A"]) == "A" and network_events.both("ABC") == "A, B and C" and network_events.both("ABCDEFG") == "A, B, C and 4 more"


def test_a_rule_that_fails_does_not_silence_the_others(monkeypatch, tmp_path):
    def broken(*_):
        raise KeyError("x")
    monkeypatch.setattr(network_events, "places", lambda *_: ["news"])
    monkeypatch.setattr(network_events, "leaving", broken)
    sent, told = [], []
    events = network_events.NetworkEvents(tmp_path / "memory.json", send=sent.append, tell=told.append)
    row = {"vote_account": "V", "identity_pubkey": "I", "role": "validator", "activated_stake_lamports": 10, "stake_percentage": 1.0}
    snapshot = {"records": [row], "epoch": 1, "metrics": {"chain": {"status": "live"}, "cluster_health": {"delinquent_stake_percent": 25.0}}}
    for minute in range(12):
        events.cycle(network_events.MAINNET, snapshot, BEGIN + 60 * minute)
    assert "news" in sent and len(told) == 1 and "the rule leaving fails" in told[0]      # said once, to the private bot


def test_the_message_of_an_epoch_counts_the_pairs_that_do_not_hear_each_other():
    row = {"vote_account": "V", "identity_pubkey": "I", "role": "validator", "activated_stake_lamports": 10, "stake_percentage": 1.0}
    snapshot = lambda epoch, turns: {"epoch": epoch, "metrics": {"votes": {"previous": {"on_the_way": {"turns": turns, "pairs": 212, "couples": 131, "cost_sol": 41.7}}}}}
    said = lambda turns: network_events.epoch_begins({"figures": network_events.facts(snapshot(1125, turns), [row], ())}, network_events.facts(snapshot(1126, turns), [row], ()))[0]
    assert "131 pairs of servers do not hear each other, which cost them 42 SOL of vote rewards." in said(86000)       # two servers once
    assert "hear each other" not in said(5000)                                                     # the service was off for most of the epoch


def test_who_goes_over_to_its_other_server_has_not_moved():
    two = {"kind": "spare", "main": {"provider": "A", "country_code": "DE", "city": "Berlin"}, "second": {"provider": "B", "country_code": "NL", "city": "Amsterdam"}}

    def snapshot(epoch, *homes):
        rows = [{"vote_account": f"V{i}", "identity_pubkey": f"I{i}", "role": "validator", "activated_stake_lamports": 10, "stake_percentage": 1.0, "second_server": known,
                 "geolocation": {"provider": provider, "country_code": country, "city": "City"}} for i, (provider, country, known) in enumerate(homes)]
        return network_events.facts({"epoch": epoch, "metrics": {}}, rows, ())
    memory = {"figures": snapshot(1125, ("A", "DE", two), ("A", "DE", None), ("A", "DE", {**two, "kind": "maybe"}))}
    memory = json.loads(json.dumps(memory))                                                        # the memory is a file
    said = network_events.epoch_begins(memory, snapshot(1126, ("B", "NL", two), ("B", "DE", None), ("B", "NL", {**two, "kind": "maybe"})))[0]
    assert "Moved: 2 to another host and 1 to another country.\n1 went over to its other server, in another place." in said and "pairs" not in memory["figures"]
    assert "went over" not in network_events.epoch_begins({"figures": snapshot(1125, ("A", "DE", two))}, snapshot(1126, ("C", "FR", two)))[0]      # a third one: that is a move


def test_the_terms_of_doublezero_are_told_once():
    memory, pay = {}, lambda sha=None, hold=False, agreed=0: {"terms": sha and {"sha256": sha, "hold": hold, "agreed": agreed, "of": 368}}
    say = lambda *a: network_events.terms(memory, pay(*a))
    assert say() == [] == say()                                                       # none so far
    first, = say("aa")
    assert "DoubleZero has terms of use for the validators that it pays" in first and "None of the 368 validators" in first and "does not do that yet" in first
    assert say("aa") == [] == say("aa", False, 200)
    held, = say("aa", True, 200)
    assert "holds the pay of validators that have not accepted" in held and "200 of the 368" in held and "Whoever has not is not paid until then" in held
    assert say("aa", True, 210) == [] == say("aa", False, 210)                        # and it is not told that the hold is off
    other, = say("bb", True, 1)
    assert "other terms of use" in other and "1 of the 368 validators that have said where they want to be paid has accepted" in other
    memory.clear()
    assert say("cc", True, 368) == []                                                 # everybody has said yes
