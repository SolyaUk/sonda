"""Whose software knows the next feature of the protocol."""

import hashlib
import struct

import pytest
import upgrades


@pytest.mark.parametrize("older, newer", [("4.5.0-alpha.1", "4.5.0-beta.0"), ("4.5.0-rc.1", "4.5.0"), ("4.5.0", "4.5.1"), ("4.9.9", "4.10.0"), ("v4.5.2", "5.0.0-beta.0")])
def test_releases_come_in_order(older, newer):
    assert upgrades.release(older) < upgrades.release(newer)


def test_what_is_no_release():
    assert upgrades.release("unknown") is None and upgrades.release("") is None and upgrades.release(None) is None


def test_frankendancer_says_which_agave_it_has_inside():
    assert upgrades.software("Frankendancer", "0.808.30014") == ("agave", upgrades.release("3.0.14"))
    assert upgrades.software("Firedancer", "26.12.1") == ("firedancer", upgrades.release("26.12.1"))


def test_a_fix_in_two_lines_of_releases():
    lowest = [upgrades.release("4.0.2"), upgrades.release("4.1.0-rc.1")]
    ready = lambda text: upgrades.reaches(upgrades.release(text), lowest)
    assert ready("4.0.2") and ready("4.1.0") and ready("4.2.0")
    assert not ready("4.0.1") and not ready("4.1.0-beta.3") and not ready("3.9.9")


def test_the_number_that_a_node_announces_is_made_of_the_features_that_it_knows():
    names = [b"one", b"two", b"three"]
    assert upgrades.number(names) == upgrades.number(reversed(names)) == struct.unpack("<I", hashlib.sha256(b"onethreetwo").digest()[:4])[0]
    assert upgrades.number(names) != upgrades.number(names[:2])


def test_ready_needs_both_the_feature_and_the_release():
    gate = {"id": "G", "min": {"agave": ["4.5.0"], "firedancer": ["26.12.1"]}}
    r = upgrades.release
    assert upgrades.ready(gate, "agave", r("4.5.2"), {"G", "H"}) is True
    assert upgrades.ready(gate, "agave", r("4.5.2"), {"H"}) is False                     # a build without it
    assert upgrades.ready(gate, "firedancer", r("26.11.5"), {"G"}) is False              # it lists the feature, but the release is too old
    assert upgrades.ready({"id": "G", "min": {}}, "agave", None, None) is None           # nobody can tell


def test_titles_of_proposals():
    assert upgrades.split_title("SIMD-0437-4: Set lamports per byte to 1322") == (["0437"], "Set lamports per byte to 1322")
    assert upgrades.split_title("Remove a sysvar") == ([], "Remove a sysvar")
