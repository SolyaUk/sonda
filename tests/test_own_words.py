"""What a provider wrote about an outage stands next to it, when it is about the same place and the same time."""

import epochs


def at(minute, hour=4):
    return f"2026-08-12T{hour:02d}:{minute:02d}+00:00"


EVENT = {"start": 1786507260, "cities": [{"city": "Amsterdam", "country_code": "NL"}, {"city": "Tokyo", "country_code": "JP"}]}          # 12 August 2026, 04:01 UTC
TROUBLE = {"id": "a", "provider": "TeraSwitch", "kind": "incident", "part": "site", "title": "Internet Outage Event at Multiple Sites", "from": at(18, 5), "to": at(29, 18), "cities": [], "url": "https://x/a"}


def test_the_page_speaks_later_than_the_servers():
    assert epochs.own_words(EVENT, [TROUBLE]) == {"title": TROUBLE["title"], "kind": "incident", "from": at(18, 5), "to": at(29, 18), "url": "https://x/a"}
    assert epochs.own_words(EVENT, [{**TROUBLE, "from": at(30, 6)}]) is None                             # two and a half hours later: something else
    assert epochs.own_words(EVENT, [{**TROUBLE, "from": at(0, 1), "to": at(30, 3)}]) is None            # over before it began


def test_work_that_was_going_on():
    work = {**TROUBLE, "kind": "maintenance", "from": at(0, 3), "to": at(0, 5)}
    assert epochs.own_words(EVENT, [work]) and epochs.own_words(EVENT, [{**work, "to": at(50, 3)}])
    assert epochs.own_words(EVENT, [{**work, "to": at(30, 3)}]) is None and epochs.own_words(EVENT, [{**work, "from": at(30, 4)}]) is None


def test_another_place_or_only_the_panel():
    assert epochs.own_words(EVENT, [{**TROUBLE, "cities": [{"city": "Dublin", "country_code": "IE"}]}]) is None
    assert epochs.own_words(EVENT, [{**TROUBLE, "cities": [{"city": "Tokyo", "country_code": "JP"}]}])
    assert epochs.own_words(EVENT, [{**TROUBLE, "part": "service"}]) is None and epochs.own_words(EVENT, []) is None
