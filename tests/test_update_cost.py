"""What an update costs a validator: found from when its release and its address changed, and when it did not vote."""

import update_cost

T = 1_797_000_000
MINUTE, DAY = 60, 86400


def changes(*rows):
    return sorted((T + minute * MINUTE, who, what, old, new) for minute, who, what, old, new in rows)


def test_a_restart_in_place_and_a_spare_server():
    log = changes((0, "in place", "delinquent", False, True), (4, "in place", "version", "4.5.0", "unknown"), (5, "in place", "version", "unknown", "4.5.1"), (6, "in place", "delinquent", True, False),
                  (10, "spare", "version", "4.5.0", "4.5.1"), (3000, "spare", "delinquent", False, True), (3100, "spare", "delinquent", True, False))
    a, b = update_cost.updates(log, {"spare": [T + 11 * MINUTE], "in place": [T - 5 * DAY]})
    assert a == (T + 5 * MINUTE, "in place", "4.5.0", "4.5.1", 6.0, False) and b == (T + 10 * MINUTE, "spare", "4.5.0", "4.5.1", 0.0, True)          # an outage two days later is another matter


def test_what_is_not_an_update():
    turns = changes((0, "a", "version", "4.5.0", "4.5.1"), (20, "a", "version", "4.5.1", "4.5.0"),                          # tried, and back again
                    (5000, "b", "version", "4.5.0", "4.5.1"), (9000, "b", "version", "4.5.1", "4.5.0"), (12000, "b", "version", "4.5.0", "4.5.1"))         # two servers that take turns
    assert [(r[1], r[2], r[3]) for r in update_cost.updates(turns, {})] == [("b", "4.5.0", "4.5.1")]
    assert update_cost.updates(changes((0, "c", "version", "4.5.1", "unknown"), (9, "c", "version", "unknown", "4.5.1")), {}) == []          # it left gossip for a while


def test_who_has_not_come_back_yet_counts_for_an_hour():
    (row,) = update_cost.updates(changes((0, "a", "delinquent", False, True), (1, "a", "version", "4.5.0", "4.5.1")), {})
    assert row[4] == 61.0


def test_the_figures():
    log, moved, votes = [], {}, {}
    for k in range(40):
        who = f"v{k:02}"; votes[who] = f"vote {who}"
        for n in range(5):
            at = (k + n * 14 * 1440)
            log += [(at, who, "version", f"4.{n}.0", f"4.{n + 1}.0")]
            if k < 30:                                                     # thirty go over a spare server, always
                moved.setdefault(who, []).append(T + at * MINUTE)
            else:                                                          # ten do it in place, and are away for k minutes
                log += [(at - 2, who, "delinquent", False, True), (at - 2 + k, who, "delinquent", True, False)]
    log += [(7, "gone", "version", "4.0.0", "4.1.0")]                      # does not vote any more
    doc = update_cost.summary(update_cost.updates(changes(*log), moved), votes)
    assert (doc["validators"], doc["updates_of_a_validator"], doc["all"]["updates"], doc["all"]["spare_pct"]) == (40, 5, 200, 75.0)
    assert doc["all"]["over_a_spare"] == {"updates": 150, "unseen_pct": 100.0, "minutes": None, "tenth_longest_min": None}
    assert doc["all"]["in_place"] == {"updates": 50, "unseen_pct": 0.0, "minutes": 34.5, "tenth_longest_min": 39.0}
    assert doc["over_a_spare"] == {"of": 40, "always": 30, "sometimes": 0, "never": 10} and "gone" not in str(doc)
    assert len(doc["last"]["vote v35"]) == update_cost.KEPT and doc["last"]["vote v35"][0][1:] == ["4.4.0", "4.5.0", 35.0, False]                      # the newest first
    assert update_cost.summary([], votes) is None


def test_how_often_a_server_fails_when_no_update_is_near():
    year, log, moved, votes, watched = 365.25 * DAY, [], {}, {}, {}
    for k in range(20):
        who = f"v{k:02}"; votes[who] = f"vote {who}"
        for n in range(4):
            log.append((n * 20160, who, "version", f"4.{n}.0", f"4.{n + 1}.0"))
            if k < 10:
                moved.setdefault(who, []).append(T + n * 20160 * MINUTE)
        spans = [(T - 1800, T + 7200, 9000), (T + 5 * DAY, T + 5 * DAY + 60, 60)]                    # because of an update, and a switch of a minute
        if k >= 10:
            spans += [(T + 9 * DAY, T + 9 * DAY + 7200, 7200), (T + 10 * DAY, T + 10 * DAY + 86400, 1800)]      # two hours; a day, but SONDA itself was off for nearly all of it
        watched[who] = (year / 2, spans)
    watched["v19"] = (5 * DAY, watched["v19"][1])                                                    # not watched for long enough
    found = update_cost.summary(update_cost.updates(changes(*log), moved), votes, watched)["without_an_update"]
    assert found["always"] == {"validators": 10, "long_outages": 0, "a_year": 0.0, "had_one_pct": 0, "minutes": None, "hours_a_year": 0.0, "tenth_most_hours_a_year": 0.0}
    assert found["never"] == {"validators": 9, "long_outages": 9, "a_year": 2.0, "had_one_pct": 100, "minutes": 120, "hours_a_year": 5.0, "tenth_most_hours_a_year": 5.0}
    assert found["sometimes"] is None and found["longer_than_min"] == 60
