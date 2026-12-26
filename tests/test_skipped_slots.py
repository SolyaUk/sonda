"""Mainnet that is alive and skips its blocks: how long and how many, from a share that counts since the beginning of the epoch."""

import sqlite3
from datetime import datetime, timezone

import epochs
import network_events
import skipped_slots

T = 1_797_216_000                     # 14 December 2026, 02:40 UTC
EPOCH = 93_600                        # 26 hours


def rows(*trouble, epochs=3, step=60, usual=0.1, blind=()):
    """What the database has after some epochs: a look a minute. trouble: (from, to, per cent), minutes since T, blind: (from, to) without a look."""
    out, skipped, begun = [], 0.0, 0
    for k in range(epochs * EPOCH // step):
        if k * step // EPOCH != begun:
            skipped, begun = 0.0, k * step // EPOCH
        skipped += step * next((x for a, b, x in trouble if a <= k * step / 60 < b), usual)
        if not any(a <= k * step / 60 < b for a, b in blind):
            over = (k + 1) * step - begun * EPOCH
            out.append((T + (k + 1) * step, 1114 + begun, skipped / over, 0.2))
    return out


def test_an_hour_of_trouble_in_the_middle_of_a_day():
    found = skipped_slots.stretches(rows((1800, 1860, 16.0)))
    assert len(found) == 1
    s = found[0]
    assert abs(s["start"] - (T + 1800 * 60)) <= 180 and abs(s["minutes"] - 60) <= 4              # not ten minutes later, not ten minutes longer
    assert 15.5 <= s["max_pct"] <= 16.0 and s["epoch"] == 1115 and abs(s["epoch_minute"] - (1800 - 1560)) <= 3
    assert max(r[2] for r in rows((1800, 1860, 16.0))) < 4                                       # the figure that everybody shows said less than 4%


def test_the_beginning_of_an_epoch():
    s = skipped_slots.stretches(rows((1560, 1590, 9.0)))[0]
    assert s["epoch_minute"] == 0 and s["epoch"] == 1115 and 26 <= s["minutes"] <= 34


def test_what_is_not_in_the_list():
    assert skipped_slots.stretches(rows()) == []
    assert skipped_slots.stretches(rows((1800, 1860, 4.0))) == []                                 # noticeable, but not much
    assert skipped_slots.stretches(rows((1600, 1660, 16.0), blind=[(1550, 1700)])) == []         # nobody saw how that epoch began
    assert len(skipped_slots.stretches(rows((1800, 1830, 12.0), (1850, 1880, 12.0)))) == 1       # a pause of twenty minutes
    assert len(skipped_slots.stretches(rows((1800, 1830, 12.0), (1950, 1980, 12.0)))) == 2


def test_what_happened_while_nobody_looked():
    s = skipped_slots.stretches(rows((1800, 1830, 25.0), blind=[(1799, 1831)]))[0]                # as on 12 August, when SONDA was off the network as well
    assert abs(s["start"] - (T + 1799 * 60)) <= 60 and s["blind_min"] in (32, 33) and 22 <= s["max_pct"] <= 25 and abs(s["minutes"] - 32) <= 3
    assert skipped_slots.stretches(rows(blind=[(1799, 1831)])) == []
    longer = skipped_slots.stretches(rows((1800, 1880, 25.0), blind=[(1799, 1831)]))             # it went on when somebody looked again
    assert len(longer) == 1 and abs(longer[0]["minutes"] - 80) <= 4 and 24 <= longer[0]["max_pct"] <= 25.1
    assert skipped_slots.stretches(rows((1800, 1830, 25.0), blind=[(1700, 1900)])) == []         # after hours the average says nothing
    assert skipped_slots.stretches(rows((1800, 1860, 16.0)))[0]["blind_min"] is None


def test_what_others_know_about_it():
    found = skipped_slots.stretches(rows((1560, 1590, 9.0), (1800, 1860, 16.0)))
    known = [{"from": "2026-12-15T00:00", "to": "2026-12-16T12:00", "epoch_minute": 0, "why": "a bug", "url": "https://example.org"}]
    assert [s["why"] for s in skipped_slots.explained(found, known)] == [None, "a bug"]


def told(found):
    memory, out = {}, []
    for ts, epoch, rate, _ in found:
        begun = T + (epoch - 1114) * EPOCH
        out += [(ts, text) for text in network_events.skipped(memory, ts, epoch, (ts - begun) / EPOCH * 100, rate)]
    return out


def test_the_channel_hears_of_it_twice():
    out = told(rows((1800, 1880, 17.0)))
    assert len(out) == 2 and "skips its blocks" in out[0][1] and "makes its blocks again" in out[1][1]
    assert 10 <= (out[0][0] - T) / 60 - 1800 <= 20 and (out[1][0] - T) / 60 - 1880 <= 30


def test_and_not_of_a_moment():
    assert told(rows()) == []
    assert told(rows((1800, 1802, 100.0))) == []                                                  # two minutes without a block
    assert told(rows((1800, 1805, 100.0))) == []
    assert told(rows((1800, 1860, 8.0))) == []


def test_a_new_epoch_in_the_middle_of_it():
    out = told(rows((1500, 1620, 17.0)))
    assert len(out) == 2 and (out[1][0] - T) / 60 - 1620 <= 30                                   # one trouble, not two


def test_how_much_stake_was_offline_at_the_worst_moment_of_a_day():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE cluster_metrics (ts TEXT, cluster TEXT, delinquent_stake_pct REAL)")
    look = lambda minute, share: conn.execute("INSERT INTO cluster_metrics VALUES (?, 'testnet', ?)", (datetime.fromtimestamp(T + 60 * minute, timezone.utc).isoformat(), share))
    for minute in range(3 * 1440):                                       # from 02:40 UTC on 14 December, so a part of a fourth day as well
        look(minute, {100: 9.0, 1500: 4.0, 1501: 3.5, 1502: 0.1}.get(minute, 0.1))
    found = epochs.offline_days(conn, "testnet", [])
    assert found["typical_pct"] == 0.1 and [d[0] for d in found["days"]] == ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"]
    assert found["days"][0][1] == 0.1                                    # one look only: a node that answered wrongly
    assert found["days"][1][1:] == [3.5, T + 60 * 1500]
    outage = {"start": T + 60 * 1510, "stake_pct": 13.3, "chain": {"start": T + 60 * 1505, "stake_pct": 28.9}}
    assert epochs.offline_days(conn, "testnet", [outage])["days"][1] == ["2026-12-15", 28.9, T + 60 * 1505]          # what the chain knows and nobody saw
    assert epochs.offline_days(conn, "devnet", []) is None
