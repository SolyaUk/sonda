"""The reading of what the Solana Foundation has written down about its delegation program: one question at a time, nothing twice."""

import gzip
import json
import threading

import program_watch
import pytest
from test_delegation_program import about, page

PEOPLE = [{"mainnetBetaPubkey": "A", "testnetPubkey": "TA", "state": "Approved"}, {"mainnetBetaPubkey": "B", "testnetPubkey": None, "state": "Approved"},
          {"mainnetBetaPubkey": "OLD", "testnetPubkey": "TOLD", "state": "Retired"}]


class Foundation:
    """It has judged mainnet up to 1123 and testnet up to 900, and it notes what it was asked"""

    def __init__(self):
        self.asked, self.judged, self.broken, self.half = [], {"mainnet-beta": range(1100, 1124), "testnet": range(890, 901)}, set(), set()

    def __call__(self, path, **p):
        self.asked.append((path.split("/")[-1], p.get("cluster") or p.get("pk"), p.get("epoch")))
        if p.get("pk") in self.broken:
            raise OSError("no answer")
        if path.endswith("sfdp_participants"):
            return PEOPLE
        if path.endswith("epoch-stats"):
            return {"stats": about(), "have_stakebot_data": p["epoch"] not in self.half} if p["epoch"] in self.judged[p["cluster"]] else None
        return {"stats": page()} if p["pk"] in ("A", "TA") else None


@pytest.fixture
def watch(tmp_path):
    for cluster, epoch in (("mainnet-beta", 1125), ("testnet", 901)):
        folder = tmp_path / "current" / cluster
        folder.mkdir(parents=True)
        (folder / "network_summary.json").write_text(json.dumps({"epoch": epoch}))
    w = program_watch.ProgramWatch(tmp_path, threading.Event())
    w.get = Foundation()
    return w


def steps(w, n):
    for _ in range(n):
        w.step()


def test_the_last_epoch_first_then_testnet_then_what_was_before(watch):
    steps(watch, 40)
    order = [(who, epoch) for what, who, epoch in watch.get.asked if what == "epoch-stats"]
    assert order[:4] == [("mainnet-beta", 1124), ("mainnet-beta", 1123), ("testnet", 900), ("mainnet-beta", 1122)]
    assert [x for x in watch.get.asked if x[0] == "details"][:3] == [("details", "A", 1123), ("details", "B", 1123), ("details", "TA", 900)]
    assert not any(x[1] == "OLD" for x in watch.get.asked)
    official = json.loads((watch.folder / "official.json").read_text())
    assert official["mainnet-beta"]["epoch"] == 1123 and list(official["mainnet-beta"]["validators"]) == ["A"] and official["testnet"]["epoch"] == 900


def test_what_the_nodes_ran_when_an_epoch_began(watch, tmp_path):
    """The Foundation has judged testnet up to 900, and 902 is running: 901 and 902 are not judged yet."""
    (tmp_path / "current" / "testnet" / "network_summary.json").write_text(json.dumps({"epoch": 902}))
    for epoch, release, folder in ((900, "4.5.0", "Aold"), (900, "4.5.1", "Bnew"), (901, "4.5.2", "Bnew"), (899, "4.4.0", "Bnew")):
        path = tmp_path / "epochs" / "testnet" / folder / f"epoch-{epoch}.json.gz"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(json.dumps({"records": [{"identity_pubkey": "TA", "client_type": "Agave", "version": release}, {"identity_pubkey": "ELSE", "client_type": "Agave", "version": "1"}]}).encode()))
    steps(watch, 40)
    assert json.loads((watch.folder / "official.json").read_text())["testnet"]["ran"] == {"901": {"TA": ["Agave", "4.5.1"]}, "902": {"TA": ["Agave", "4.5.2"]}}


def test_ten_epochs_of_both_and_nothing_twice(watch):
    steps(watch, 200)
    assert watch.have("mainnet-beta") == list(range(1114, 1124)) and watch.have("testnet") == list(range(891, 901))
    asked = [x for x in watch.get.asked if x[0] == "details"]
    assert len(asked) == len(set(asked)) == 2 * 10 + 10
    assert json.loads((watch.folder / "official.json").read_text())["mainnet-beta"]["epochs"] == list(range(1114, 1124))
    before = len(watch.get.asked)
    steps(watch, 20)                                                                        # nothing is left, and what was not there is asked for again only after a while
    assert len(watch.get.asked) == before
    watch.looked.clear()
    watch.get.judged["mainnet-beta"] = range(1100, 1125)
    steps(watch, 10)
    assert watch.have("mainnet-beta")[-1] == 1124


def test_it_goes_on_where_it_was(watch, tmp_path):
    steps(watch, 3)                                                                         # 1124 is not there, 1123 begins, A is answered
    path = watch.path("mainnet-beta", 1123)
    assert len(path.read_text().splitlines()) == 2
    with open(path, "a") as f:
        f.write('["B",{"sta')                                                              # the power went while it was writing
    again = program_watch.ProgramWatch(tmp_path, threading.Event())
    again.get = Foundation()
    again.looked["mainnet-beta", 1124] = 9e9
    steps(again, 3)
    assert [x for x in again.get.asked if x[0] != "epoch-stats"][:1] == [("details", "B", 1123)] and not path.exists()
    doc = json.loads(gzip.decompress(path.with_name("1123.json.gz").read_bytes()))
    assert list(doc["validators"]) == ["A", "B"] and doc["validators"]["B"] is None and doc["people"] == ["A", "B"]


def test_one_that_never_answers_does_not_hold_the_others_up(watch):
    watch.get.broken = {"B"}
    steps(watch, 3)
    for _ in range(program_watch.TRIES - 1):
        with pytest.raises(OSError):
            watch.step()
    steps(watch, 2)
    assert watch.have("mainnet-beta") == [1123]


def test_an_epoch_that_is_half_done_over_there(watch):
    watch.get.half = {1123}
    steps(watch, 12)
    assert watch.have("mainnet-beta") == [1122] and not any(x[2] == 1123 for x in watch.get.asked if x[0] == "details")


def test_an_epoch_that_is_not_ready(watch, monkeypatch):
    monkeypatch.setattr(program_watch, "EMPTY", 2)
    good, watch.get = watch.get, lambda path, **p: None if path.endswith("details") else good(path, **p)
    steps(watch, 5)
    assert watch.have("mainnet-beta") == [] and not watch.path("mainnet-beta", 1123).exists() and ("mainnet-beta", 1123) not in watch.wanted()
