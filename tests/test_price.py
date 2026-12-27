"""The price of a SOL, from the account that Pyth keeps on the chain."""

import struct

import solana_analyzer

MADE = 1_798_344_000


def account(price=5_991_241_069, power=-8, made=MADE, feed=solana_analyzer.PRICE_FEED, checked=b"\1"):
    return bytes(40) + checked + bytes.fromhex(feed) + struct.pack("<qQiqqqQ", price, 2_086_711, power, made, made - 1, price, 2_000_000) + bytes(8)


def test_the_price():
    assert solana_analyzer.price_of(account(), MADE + 55) == {"value": 59.91, "at": "2026-12-27T04:00:00+00:00", "source": "Pyth"}
    assert solana_analyzer.price_of(account(checked=b"\0\5"), MADE)["value"] == 59.91          # checked by five signatures and not in full


def test_no_price_is_better_than_a_wrong_one():
    assert solana_analyzer.price_of(account(), MADE + 1801) is None                             # old
    assert solana_analyzer.price_of(account(feed="00" * 32), MADE) is None                      # of something else
    assert solana_analyzer.price_of(account(price=0), MADE) is None
