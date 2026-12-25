"""How concentrated is the stake, and what would go dark together."""

import pytest
import solana_analyzer as analyzer
from shared_fate import shared_fate


def test_nakamoto_counts_the_largest_until_a_third_is_reached():
    assert analyzer.calc_nakamoto([10, 40, 20, 30]) == 1
    assert analyzer.calc_nakamoto([10] * 10) == 4


def test_hhi_and_gini_of_equal_and_unequal_shares():
    assert analyzer.calc_hhi([25] * 4) == 2500
    assert analyzer.calc_hhi([100]) == 10000
    assert analyzer.calc_gini([5, 5, 5, 5]) == 0
    assert analyzer.calc_gini([0, 0, 0, 100]) == pytest.approx(0.75)


def test_shared_fate_is_the_stake_at_the_same_provider_or_in_the_same_country():
    #        stake, provider, country
    rows = [(10, "A", "DE"),            # with A in France and with B in Germany: 60, its own 10 count once
            (20, "A", "FR"),
            (30, "B", "DE"),
            (40, "C", "JP")]
    each, network = shared_fate(rows)
    assert each == pytest.approx([0.6, 0.3, 0.4, 0.4])
    assert network == pytest.approx(0.1 * 0.6 + 0.2 * 0.3 + 0.3 * 0.4 + 0.4 * 0.4)


def test_a_move_away_from_the_crowd_lowers_the_shared_fate_of_everybody():
    crowd = [(10, "A", "DE")] * 5
    assert shared_fate(crowd)[1] == 1
    assert shared_fate(crowd[1:] + [(10, "B", "JP")])[1] == pytest.approx(0.68)          # 0.8 * 0.8 + 0.2 * 0.2


def test_nobody_with_stake():
    assert shared_fate([]) == ([], None)


def test_the_middle_of_the_stake():
    latitude, longitude = analyzer.middle_of([(50, 0, 1), (50, 20, 1)])
    assert longitude == pytest.approx(10) and 50 < latitude < 51                         # on a globe the way there leads over the north
    assert analyzer.middle_of([(0, 0, 1), (0, 180, 1)]) is None                          # opposite sides cancel each other out


def test_suburbs_belong_to_their_city():
    metros = analyzer.Metros()
    assert metros.of("Frankfurt am Main (Ostend)", "DE") == metros.of("Frankfurt am Main", "DE")
    assert metros.of("Slough", "GB") == "London"
    assert metros.of("Nowhere", "DE") == "Nowhere"
