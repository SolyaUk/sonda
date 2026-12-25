"""How fast the chain runs and what the way costs: a made up chain whose answer is known, and the thread that reads the clock."""
import json
import random
import threading

import pace_watch as pace

EUROPE, AMERICA, ASIA = ["EU", "DE", "Frankfurt am Main"], ["NA", "US", "New York"], ["AS", "JP", "Tokyo"]


def chain(epoch=1200, extra=(0.0, 0.05, 0.15), jito=0.08, readings=2160, seed=1):
    """An epoch: 60 leaders in Europe, 25 in America, 15 in Asia, every third one on Jito, a turn in Europe on BAM lasts 0.82 s."""
    rnd = random.Random(seed)
    leaders = [[f"v{k}", *(EUROPE if k < 60 else AMERICA if k < 85 else ASIA), "Jito" if k % 3 == 0 else "JitoBAM"] for k in range(100)]
    turns = [rnd.randrange(100) for _ in range(readings * 50)]
    now, clock = 1_798_000_000 + rnd.random(), []
    for n, k in enumerate(turns):
        if n % 50 == 0:
            clock.append(int(now))
        now += 0.82 + extra[0 if k < 60 else 1 if k < 85 else 2] + jito * (k % 3 == 0) + rnd.gauss(0, 0.05)
    return {"format": 1, "cluster": "mainnet-beta", "genesis": "G", "epoch": epoch, "first_slot": 0, "step": 200, "leaders": leaders, "turns": turns, "clock": clock}


def test_the_answer_comes_out_of_whole_seconds():
    docs = [chain(1200 + n, seed=n) for n in range(4)]
    out = pace.build(docs, {})
    longer = {c["continent"]: c for c in out["together"]["continents"]}
    assert longer["NA"]["low"] <= 50 <= longer["NA"]["high"] and longer["AS"]["low"] <= 150 <= longer["AS"]["high"]
    assert longer["AS"]["high"] - longer["AS"]["low"] < 30                                       # and it says so with some certainty
    assert abs(out["epochs"][0]["slot_ms"] - (820 + 0.25 * 50 + 0.15 * 150 + 80 * 34 / 100) / 4) < 0.5
    cost = 100 * (0.25 * 50 + 0.15 * 150) / (4 * out["epochs"][0]["slot_ms"])
    assert out["together"]["cost_pct"]["low"] - 0.05 <= cost <= out["together"]["cost_pct"]["high"] + 0.05
    tokyo = next(c for c in out["together"]["cities"] if c["city"] == "Tokyo")
    assert tokyo["leaders"] == 15 and tokyo["low"] <= 150 <= tokyo["high"]


def test_the_error_is_honest():
    """The true value lies within the bounds about 95 times in 100."""
    inside = 0
    for seed in range(40):
        places, _ = pace.by_continent([chain(readings=700, seed=100 + seed)])
        value, error = places["AS"]
        inside += abs(value - 150) <= 1.96 * error
    assert inside >= 34


def test_nothing_is_made_of_nothing():
    places, cost = pace.by_continent([chain(extra=(0, 0, 0))])
    assert all(abs(value) < 3.5 * error for value, error in places.values()) and abs(cost[0]) < 3.5 * cost[1]


def test_a_missing_reading_and_one_large_leader():
    doc = chain(1200)
    doc["clock"][100:110], doc["clock"][500] = [None] * 10, None                                 # the node was away; a slot without a block
    assert sum(r is None for r in pace.intervals(doc)) == 1 and len(pace.intervals(doc)) == 2160 - 11 - 1
    doc["leaders"][99][1:4] = ["EU", "FR", "Paris"]                                              # a place that is one server
    out = pace.build([doc], {})
    assert "Paris" not in [c["city"] for c in out["together"]["cities"]]
    assert pace.build([{**doc, "clock": doc["clock"][:300]}], {}) is None                        # too little to say anything


def test_rows_that_are_known_are_not_counted_again():
    row = {"epoch": 1199, "date": "2026-12-01", "slot_ms": 1}
    assert pace.build([chain(1200)], {}, [row])["epochs"][0] == row


class Node:
    """An RPC node with a chain that goes on."""

    def __init__(self, size=2000, oldest=0, remembers=0):
        self.size, self.slot, self.oldest, self.asked, self.remembers = size, 0, oldest, 0, remembers

    def __call__(self, method, params=None):
        if method == "getEpochInfo":
            return {"epoch": self.slot // self.size, "absoluteSlot": self.slot, "slotIndex": self.slot % self.size, "slotsInEpoch": self.size}
        if method == "getFirstAvailableBlock":
            return self.oldest
        if method == "getLeaderSchedule":
            if params[0] // self.size < self.slot // self.size - self.remembers:
                return None
            return {"v1": [s for s in range(self.size) if s // 4 % 2 == 0], "v2": [s for s in range(self.size) if s // 4 % 2]}
        self.asked += 1
        if params[0] % 1000 == 600:
            raise RuntimeError(f"getBlockTime: no RPC answered (Slot {params[0]} was skipped, or missing in long-term storage)")
        return 1_798_000_000 + params[0] // 5


def watch(tmp_path, node, done):
    home = tmp_path / "current" / "testnet"
    home.mkdir(parents=True, exist_ok=True)
    (home / "validators.json").write_text(json.dumps({"records": [{"identity_pubkey": "v1", "client_type": "Agave", "geolocation": {"continent_code": "EU", "country_code": "DE", "city": "Eschborn", "metro": "Frankfurt am Main"}}]}))
    w = pace.PaceWatch("testnet", ["http://one"], str(tmp_path), threading.Event(), after=done.append)
    w.rpc, w.genesis, w.result = node, "Genesis111", None
    w.stop.wait = lambda seconds: None
    return w


def test_an_epoch_is_read_and_kept(tmp_path):
    node, done = Node(), []
    w = watch(tmp_path, node, done)
    for node.slot in (700, 1300, 1990, 2010):
        w.step()
    assert done == ["testnet"] and w.epoch == 1 and w.clock == []
    doc = pace.shelf(str(tmp_path), "testnet")[0]
    assert doc["epoch"] == 0 and len(doc["clock"]) == 10 and doc["clock"][3] is None and doc["clock"][4] == 1_798_000_160
    assert doc["leaders"] == [["v1", "EU", "DE", "Frankfurt am Main", "Agave"], ["v2", None, None, None, None]] and doc["turns"][:4] == [0, 1, 0, 1]


def test_what_is_known_already_is_published_at_the_first_start(tmp_path):
    done = []
    for _ in range(2):
        w = watch(tmp_path, Node(), done)
        w.result = tmp_path / "epochs" / "testnet" / "pace.json"
        w.step(), w.step()
        assert done == ["testnet"]
        w.result = None
        (tmp_path / "epochs" / "testnet").mkdir(parents=True, exist_ok=True)
        (tmp_path / "epochs" / "testnet" / "pace.json").write_text("{}")


def test_it_goes_on_after_a_restart_and_starts_where_the_node_begins(tmp_path):
    node, done = Node(), []
    node.slot = 1300
    w = watch(tmp_path, node, done)
    w.step()
    asked, state = node.asked, w.state()
    again = watch(tmp_path, node, done)
    again.restore(json.loads(json.dumps(state)))
    again.step()
    assert node.asked == asked and again.clock == w.clock                                        # nothing is asked twice
    late = watch(tmp_path, Node(oldest=850, remembers=9), done)
    late.rpc.slot = 1700
    late.step()
    assert late.clock[:6] == [None] * 6 and late.clock[6] is not None                            # the node has thrown away what was before


def test_what_was_before_the_first_start_is_read_afterwards(tmp_path):
    """The node has the blocks from slot 5000 on and knows the leaders of the last three epochs; now is epoch 5."""
    node, done = Node(oldest=5000, remembers=3), []
    node.slot = 10_700
    w = watch(tmp_path, node, done)
    seen = []
    for _ in range(4):
        w.step()
        seen.append(w.epoch)
    assert seen == [4, 5, 5, 5] and len(done) == 2                                                # 2 is not complete, 3 and 4 are read, then this one
    assert [d["epoch"] for d in pace.shelf(str(tmp_path), "testnet")] == [3, 4]
    again = watch(tmp_path, node, done)
    again.step()
    assert again.epoch == 5 and len(done) == 2                                                    # what is on the shelf is not read again
    old = watch(tmp_path / "other", node, done)
    old.restore({"epoch": 1, "first": 2000, "size": 2000, "clock": [None] * 4})
    old.step()
    assert old.epoch == 4                                                                         # nobody knows any more who led in epoch 1
