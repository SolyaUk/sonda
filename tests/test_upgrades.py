"""Whose software knows the next feature of the protocol."""

import hashlib
import struct

import pytest
import release_history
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


def test_when_a_change_was_proposed():
    assert upgrades.written("---\nsimd: '0437'\ntitle: x\ncreated: 2025-12-22\n---\n") == "2025-12-22" == upgrades.proposed(["0437"], {})
    assert upgrades.written("---\ncreated: '2026-01-05'\n") == "2026-01-05" and upgrades.written("---\ntitle: x\n---\nIt was created: 2026-01-05") is None
    assert upgrades.proposed(["9998", "0437"], {"proposals": {"9998": "2025-01-01"}}) == "2025-01-01"                  # the first of two
    assert upgrades.proposed([], {}) is None and upgrades.proposed(["9999"], {"proposals": {"9999": None}}) is None


def test_a_new_proposal_is_looked_up_once(monkeypatch):
    """The days of the old ones are in the repository. A number that nobody has merged yet is asked for again the next time."""
    lists = {"Pending Mainnet Beta Activation": [{"Feature ID": "G", "Title": "SIMD-9001: New", "SIMDs": ["9001"], "Min Agave Versions": ["v5.0.0"]}, {"Feature ID": "H", "Title": "SIMD-490: Old", "SIMDs": ["490"]}],
             "Pending Devnet Activation": [], "Pending Testnet Activation": [{"Feature ID": "I", "Title": "SIMD-9002: Not merged"}], "Fully Activated": []}
    asked = []
    def get(url):
        asked.append(url)
        if url == upgrades.QUEUE_URL:
            return upgrades.json.dumps(lists)
        if url == upgrades.PROPOSALS_URL:
            return upgrades.json.dumps([{"name": "9001-new.md"}, {"name": "0490-old.md"}, {"name": "README.txt"}])
        if url.endswith("/proposals/9001-new.md"):
            return "---\ncreated: 2027-01-02\n---"
        raise OSError(url)
    doc = upgrades.update(None, {}, get, lambda text: {}, 1_798_620_000)
    assert [g["simds"] for g in doc["queue"]] == [["9001"], ["0490"], ["9002"]] and doc["proposals"] == {"9001": "2027-01-02"}
    asked.clear()
    doc = upgrades.update({**doc, "heads_ts": 0}, {}, get, lambda text: {}, 1_798_720_000)
    assert upgrades.PROPOSALS_URL in asked and not any("9001-new" in url for url in asked) and doc["proposals"] == {"9001": "2027-01-02"}
    metrics, _ = upgrades.report(doc, [("v", 5, "JitoLabs", "5.0.0", None)], {}, "mainnet-beta")
    assert [g["proposed"] for g in metrics["queue"]] == ["2027-01-02", upgrades.proposed(["0490"], {}), None]


def test_how_long_a_change_is_on_its_way():
    """Every proposal once, until its first gate: one that comes in five steps does not count five times."""
    doc = {"proposals": {"9001": "2026-01-01", "9002": "2025-01-01", "9003": "2026-03-01", "9004": None}}
    gate = lambda date, *simds: {"date": date, "simds": list(simds)}
    done = [gate("2026-12-01", "9001"), gate("2026-01-31", "9001"), gate("2026-01-01", "9002"), gate("2026-06-09", "9003", "9004"), gate("2026-07-01")]
    assert release_history.how_long(done, doc) == {"count": 3, "median": 100, "fastest": 30, "slowest": 365}
    assert release_history.how_long([gate("2026-01-01")], doc) is None
