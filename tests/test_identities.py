"""A validator that changes its identity, or is out of gossip for a while, is still the same validator in the same place."""

import json
import sqlite3
import threading
from collections import defaultdict
from pathlib import Path

import doublezero_pay as dz
import epochs
import identities
import income
import pytest
import solana_analyzer
import timeline
from solana_analyzer import NodeInfo
from tip_watch import PROGRAM, TipWatch, address

OLD, NEW, OTHER = "O" * 44, "N" * 44, "X" * 44
FRANKFURT = {"asn": "TeraSwitch", "provider": "TeraSwitch", "country": "DE", "city": "Frankfurt am Main", "metro": "Frankfurt am Main"}
TOKYO = {"asn": "TeraSwitch", "provider": "TeraSwitch", "country": "JP", "city": "Tokyo", "metro": "Tokyo"}
NOWHERE = {"asn": "", "provider": None, "country": "", "city": "", "metro": None}


# --- whose identity it is

def test_whose_identity_it_was():
    known = {"a": [[100, 110, OLD], [111, 120, NEW]], "b": [[100, 104, OTHER]], "c": [[105, 120, OTHER]]}
    whose = identities.owners(known)
    assert [identities.owner(whose[OLD], e) for e in (90, 105, 118)] == ["a"] * 3                # also some epochs after the change
    assert identities.owner(whose[OTHER], 102) == "c"                                            # b is closed, and c has gone on under its identity
    assert identities.owner(identities.owners({**known, "b": [[100, 104, OTHER], [105, 120, "Y"]]})[OTHER], 102) == "b"


def test_who_can_lead_now(tmp_path):
    assert identities.leaders(tmp_path, "mainnet-beta", {NEW: "a"}) == {NEW: "a"}                # epochs.py has not been there
    folder = tmp_path / "epochs" / "mainnet-beta"
    folder.mkdir(parents=True)
    (folder / "last_seen.json").write_text(json.dumps({"meta": {}, "validators": {"a": [OLD, "1.1.1.1", "Jito", "4.5.1", 10], "b": [OTHER, "2.2.2.2", "Jito", "4.5.1", 10], "gone": ["G", "3.3.3.3", "Jito", "4.5.1", 9]}}))
    assert identities.leaders(tmp_path, "mainnet-beta", {NEW: "a", OTHER: "c", "B": "b"}) == {OLD: "a", NEW: "a", OTHER: "c", "B": "b"}


# --- the snapshot

def analyzer(tmp_path, records, seen, moved=None, genesis="G"):
    folder = tmp_path / "epochs" / "mainnet-beta"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "last_seen.json").write_text(json.dumps({"meta": {"genesis": "G", "to_epoch": 1127}, "validators": seen}))
    if moved:
        (folder / "moved.json").write_text(json.dumps(moved))
    a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir, a.genesis_hash, a.records, a.all_ips, a.ip_to_records, a.geo_data, a.since = "mainnet-beta", str(tmp_path), genesis, records, set(), defaultdict(list), {}, {}
    for r in records:
        if r.ip_address:
            a.all_ips.add(r.ip_address)
            a.ip_to_records[r.ip_address].append(r)
    a._find_hidden()
    return a


def node(identity, ip, **more):
    return NodeInfo(identity_pubkey=identity, ip_address=ip, role="unknown-node", version="26.11.5", gossip_port=8001, **more)


def hidden(identity, vote, **more):
    return NodeInfo(**{"identity_pubkey": identity, "ip_address": None, "role": "validator-hidden", "is_validator": True, "is_offline": True, "vote_account": vote, "version": "unknown", "client_type": "Unknown", **more})


def test_the_server_still_runs_under_the_identity_of_before(tmp_path):
    a = analyzer(tmp_path, [node(OTHER, "9.9.9.9"), node(OLD, "1.1.1.1"), hidden(NEW, "a", stake_percentage=1.96)], {"a": [OLD, "5.5.5.5", "HarmonicFiredancer", "26.11.4", 1126]})
    assert len(a.records) == 2 and len(a.ip_to_records["1.1.1.1"]) == 1                          # one server, not two
    r = a.records[1]
    assert (r.identity_pubkey, r.ip_address, r.role, r.version, r.client_type, r.gossip_port, r.is_offline) == (OLD, "1.1.1.1", "validator", "26.11.5", "HarmonicFiredancer", 8001, False)
    assert r.identity_next == {"identity": NEW, "from_epoch": None} and r.seen_epoch is None and a.ip_to_records["1.1.1.1"] == [r]
    d = a._build_record(r)
    assert d["identity_pubkey"] == OLD and d["identity_next"]["identity"] == NEW and d["ip_address"] == "1.1.1.1"


def test_an_identity_that_somebody_else_has_by_now_is_not_taken(tmp_path):
    b = NodeInfo(identity_pubkey=OLD, ip_address="1.1.1.1", role="validator", is_validator=True, vote_account="b")
    a = analyzer(tmp_path, [b, hidden(NEW, "a")], {"a": [OLD, "5.5.5.5", "Jito", "4.5.1", 1126]})
    assert [r.identity_next for r in a.records] == [None, None] and (a.records[1].ip_address, a.records[1].seen_epoch) == ("5.5.5.5", 1126)


def test_out_of_gossip_for_a_moment(tmp_path):
    seen = {"a": [OLD, "5.5.5.5", "Jito", "4.5.1", 1126], "off": ["F", "6.6.6.6", "Jito", "4.5.1", 1126], "long ago": ["L", "7.7.7.7", "Jito", "4.5.1", 1116], "moved": ["M", "8.8.8.8", "Jito", "4.5.1", 1126]}
    a = analyzer(tmp_path, [hidden(OLD, "a"), hidden("F", "off", role="validator-inactive", delinquent=True), hidden("L", "long ago"), hidden("M", "moved"), hidden("S", "never seen")], seen,
                 {"moved": ["8.8.4.4", "TeraSwitch", "JP", "Tokyo", "2026-12-28"]})
    assert [(r.ip_address, r.seen_epoch, r.version) for r in a.records] == [("5.5.5.5", 1126, "4.5.1"), (None, None, "unknown"), (None, None, "unknown"), ("8.8.4.4", 1127, "4.5.1"), (None, None, "unknown")]
    a.geo_data["5.5.5.5"] = solana_analyzer.GeolocationData(ip="5.5.5.5", country_code="DE", city="Frankfurt am Main")
    d = a._build_record(a.records[0])
    assert d["ip_address"] is None and d["geolocation"]["city"] == "Frankfurt am Main" and d["geolocation"]["as_of_epoch"] == 1126 and d["role"] == "validator-hidden"      # where it was, and no address that nobody announces
    assert "as_of_epoch" not in (a._build_record(NodeInfo(identity_pubkey="Q", ip_address="5.5.5.5", role="validator", is_validator=True))["geolocation"])


def test_another_chain_or_no_file_changes_nothing(tmp_path):
    a = analyzer(tmp_path, [node(OLD, "1.1.1.1"), hidden(NEW, "a")], {"a": [OLD, "5.5.5.5", "Jito", "4.5.1", 1126]}, genesis="H")
    assert len(a.records) == 2 and a.records[1].ip_address is None
    a.data_dir = str(tmp_path / "empty")
    a._find_hidden()
    assert len(a.records) == 2


def test_from_which_epoch_the_new_identity_leads():
    a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.current_epoch, a.current_slot, a.slot_index, a.slots_in_epoch = "mainnet-beta", 10, 1050, 50, 100
    kept, asked = {}, []
    a.api_cache = type("Cache", (), {"get": lambda _, source, key, ttl: kept.get(key), "set": lambda _, source, key, doc: kept.update({key: doc})})()

    def when(leaders):
        """leaders: {(first slot of an epoch, identity)}, None: the node does not know the epoch"""
        def rpc(method, params):
            asked.append(params)
            if leaders is None:
                return None
            if (params[0], params[1]["identity"]) not in leaders:
                raise RuntimeError(f"getLeaderSchedule: Node {params[1]['identity']} was not in the leader schedule for specified epoch")
            return {params[1]["identity"]: [4, 5, 6, 7]}
        a._rpc_json = rpc
        a.records = [NodeInfo(identity_pubkey=OLD, role="validator", is_validator=True, vote_account="a", identity_next={"identity": NEW, "from_epoch": None})]
        kept.clear()
        a._when_it_leads()
        return a.records[0].identity_next["from_epoch"]

    assert when({(1000, NEW)}) == 10 and when({(1000, OLD), (1100, NEW)}) == 11 and when({(1000, OLD), (1100, OLD)}) == 12
    assert when(set()) is None and when(None) is None                                            # too small to lead in every epoch; a node that says nothing
    when({(1100, NEW)}); asked.clear(); a.records[0].identity_next["from_epoch"] = None
    a._when_it_leads()
    assert not asked and a.records[0].identity_next["from_epoch"] == 11                          # asked once an epoch


# --- epoch by epoch

def database(*snapshots):
    """snapshots: one list of validators for every epoch from 1000 on"""
    c = sqlite3.connect(":memory:")
    c.executescript("CREATE TABLE cluster_state (cluster, genesis_hash); CREATE TABLE epoch_snapshots (cluster, genesis, epoch, ts, snapshot_json); CREATE TABLE ip_changes (ts, cluster, identity, old_ip, new_ip);"
                    "CREATE TABLE new_entities (ts, cluster, identity, ip); CREATE TABLE current_state (cluster, identity, state_json);")
    c.execute("INSERT INTO cluster_state VALUES ('mainnet-beta', 'G')")
    for k, rows in enumerate(snapshots):
        doc = {"validator_locations": rows, "validators": {"active": len(rows)}, "stake": {"total_active_lamports": 4e17}}
        c.execute("INSERT INTO epoch_snapshots VALUES ('mainnet-beta', 'G', ?, ?, ?)", (1000 + k, f"2026-12-{1 + k:02}T04:30:00+00:00", json.dumps(doc)))
    return c


def picture(vote, identity, place, stake=50.0, role="validator", ip="", **more):
    return {"id": identity, "vote": vote, "role": role, "ip": ip, "stake_pct": stake, "client": "Jito", "version": "4.5.1", "delinquent": False, "commission": 5, "mev_commission": 100, **place, **more}


@pytest.fixture(scope="module")
def names():
    return epochs.Names(solana_analyzer, Path(solana_analyzer.__file__).parent)


GONE = {"role": "validator-hidden", "client": "Unknown", "version": "unknown"}


def test_the_epochs_in_which_it_was_not_in_gossip(names):
    b = picture("b", "B", TOKYO, ip="2.2.2.2")
    c = epochs.Cluster(database([picture("a", OLD, FRANKFURT, ip="1.1.1.1"), b], [picture("a", NEW, NOWHERE, **GONE), b], [picture("a", NEW, NOWHERE, **GONE), b], [picture("a", NEW, FRANKFURT, ip="1.1.1.1"), b]), "mainnet-beta", names)
    t = c.trends(solana_analyzer)
    assert t["by"]["city"]["Frankfurt am Main, DE"]["stake_pct"] == [50.0] * 4 and t["by"]["client"] == {"Jito": {"stake_pct": [100.0] * 4, "validators": [2] * 4}}
    assert t["lines"]["located_stake_pct"] == [100.0] * 4 and t["lines"]["last_known_stake_pct"] == [0, 50.0, 50.0, 0]
    assert [rows["a"].identity for rows in c.rows] == [OLD, NEW, NEW, NEW] and c.moves()["moves"] == []
    ran = epochs.software(c)
    assert ran["identities"]["a"] == [[1000, 1002, OLD], [1003, 1003, NEW]] and ran["stays"]["a"] == [[1000, 1003, ran["names"].index("Jito")]]      # whose blocks they were
    assert c.snaps[1]["validator_locations"][0]["version"] == "4.5.1"                            # for the history of releases


def test_not_for_ever_and_not_for_a_new_address(names):
    gone, b = picture("a", OLD, NOWHERE, **GONE), picture("b", "B", TOKYO, ip="2.2.2.2")
    c = epochs.Cluster(database([picture("a", OLD, FRANKFURT, ip="1.1.1.1"), b], *[[gone, b]] * (epochs.LAST_SEEN + 1)), "mainnet-beta", names)
    assert [bool(rows["a"].place) for rows in c.rows] == [True] * (epochs.LAST_SEEN + 1) + [False]
    c = epochs.Cluster(database([picture("a", OLD, FRANKFURT, ip="1.1.1.1"), b], [picture("a", OLD, NOWHERE, ip="7.7.7.7"), b]), "mainnet-beta", names)
    assert c.rows[1]["a"].place is None                                                          # it is there under another address, and nobody knows yet where that is


def test_who_was_where_for_the_analyzer(names):
    b, dead = picture("b", "B", TOKYO, ip="2.2.2.2"), picture("closed", "C", TOKYO, ip="3.3.3.3")
    c = epochs.Cluster(database([picture("a", OLD, FRANKFURT, ip="1.1.1.1"), b, dead], [picture("a", NEW, NOWHERE, **GONE), b]), "mainnet-beta", names)
    assert epochs.last_seen(c) == {"a": [OLD, "1.1.1.1", "Jito", "4.5.1", 1000], "b": ["B", "2.2.2.2", "Jito", "4.5.1", 1001]}
    c = epochs.Cluster(database([picture("a", OLD, FRANKFURT, ip="1.1.1.1"), b], [picture("a", NEW, FRANKFURT, **GONE), b]), "mainnet-beta", names)       # the analyzer has put it back already
    assert epochs.last_seen(c)["a"] == [OLD, "1.1.1.1", "Jito", "4.5.1", 1000] and c.rows[1]["a"].ip == "1.1.1.1" and c.carried[1] == {"a"}


# --- what is counted by identity

def test_blocks_of_the_old_identity_count(tmp_path):
    vote, folder = "A" * 44, tmp_path / "epochs" / "mainnet-beta"
    folder.mkdir(parents=True)
    (folder / "last_seen.json").write_text(json.dumps({"meta": {}, "validators": {vote: [OLD, "1.1.1.1", "Jito", "4.5.1", 9]}}))

    def rpc(method, params=None):
        if method == "getMultipleAccounts":
            return {"value": [{"owner": PROGRAM} if key == address(vote, 9) else None for key in params[0]]}
        return {"getEpochInfo": {"epoch": 10}, "getVoteAccounts": {"current": [{"votePubkey": vote, "nodePubkey": NEW, "activatedStake": 5}], "delinquent": []}, "getBlockProduction": {"value": {"byIdentity": {OLD: [12, 12]}}}}[method]

    w = TipWatch("mainnet-beta", ["http://127.0.0.1:9"], str(tmp_path), threading.Event())
    w.rpc = rpc
    w.step()
    assert w.missing[vote][0] == 12


KNOWN = {"a": [[961, 1010, OLD], [1011, 1066, NEW]], "b": [[961, 1066, OTHER]]}


def test_jito_goes_on_paying_the_old_identity():
    found = income.by_vote({1000: {OLD: (1, 1)}, 1012: {OLD: (2, 0), OTHER: (5, 1)}, 1013: {OLD: (0.5, 1), NEW: (0.25, 0)}, 1014: {NEW: (3, 1), "nobody": (9, 1)}}, KNOWN)
    assert found == {1000: {"a": [(1, 1, OLD)]}, 1012: {"a": [(2, 0, OLD)], "b": [(5, 1, OTHER)]}, 1013: {"a": [(0.5, 1, OLD), (0.25, 0, NEW)]}, 1014: {"a": [(3, 1, NEW)]}}
    rows = income.waiting(found, {e: e + 19 for e in range(1000, 1015)}, 1020, KNOWN)
    assert rows["a"] == {"waits": [[1012, 2, 1031], [1013, 0.25, 1032]], "former": {OLD: 2}, "epoch": 1014, "jitosol": 3, "claimed": True} and rows["b"]["former"] == {}


def subsidy(**more):
    return {"unclaimed": [[1107, 0.3, 1126], [1110, 0.2, 1129]], "unclaimed_jitosol": 0.5, "claim_until_epoch": 1126, "claim_until": "2026-12-28T04:31:00+00:00", "epochs_left": 1, "former": None, **more}


def test_whose_key_is_needed():
    plain = timeline.of_subsidy(subsidy())["bam"]
    assert timeline.of_subsidy(subsidy(former={OLD: 0.3}))["bam"] == plain + ". A part of it waits for the identity that the validator had before, OOOOOOOO..., so the key of that one is needed"
    assert timeline.of_subsidy(subsidy(former={OLD: 0.3, OTHER: 0.2}))["bam"] == plain + ". It waits for the identities that the validator had before, OOOOOOOO... and XXXXXXXX..., so their keys are needed"


def row(**more):
    return {"slots": 0, "led": None, "last": None, "address": False, "months": [], "waits": [], "silent": None, **more}


def test_the_money_of_doublezero_for_all_its_identities():
    rows = {OLD: row(slots=8, last=1066, months=[["2026-10", 80, 20.0], ["2026-11", 40, 10.5]], waits=[["2026-10", 20.0], ["2026-11", 10.5]]), "gone": row(months=[["2026-10", 8, 2.0]]),
            NEW: row(led=16, address=True, months=[["2026-11", 10, 2.5], ["2026-12", 50, 12.0]], silent=3), OTHER: row(slots=4, led=4, last=1066, months=[["2026-10", 4, 1.0]], waits=[["2026-10", 1.0]])}
    found = dz.by_validator(rows, KNOWN)
    assert set(found) == {"a", "b"} and found["b"]["former"] == {} and found["b"]["waits"] == [["2026-10", 1.0]]
    assert found["a"] == {"slots": 8, "led": 16, "last": 1066, "address": True, "months": [["2026-10", 80, 20.0], ["2026-11", 50, 13.0], ["2026-12", 50, 12.0]], "waits": [["2026-10", 20.0], ["2026-11", 10.5]],
                          "silent": 3, "agreed": None, "former": {OLD: 30.5}}
    said = timeline.of_doublezero(solana_analyzer.doublezero_of(found["a"], 1066, False), NEW)
    assert list(said) == ["doublezero 2026-11"] and said["doublezero 2026-11"].startswith("DoubleZero has 30.50 USDC for its blocks of October to November 2026 and cannot pay them out")
    assert said["doublezero 2026-11"].endswith(". It waits for the identity that the validator had before, OOOOOOOO..., so the key of that one is needed")


def test_an_outage_at_the_end_of_an_identity():
    """The old one goes dark at 100 and never comes back, the new one is there from 160 on; it had been seen for a moment long ago."""
    up = object.__new__(epochs.Uptime)
    here, there = (type("Row", (), {"identity": i, "stake": 1, "delinquent": False})() for i in (OLD, NEW))
    up.rows, up.starts, up.first, up.now, up.known, up.pauses = [{"a": here}, {"a": there}], [50, 1000], 0, 1100, {}, []
    up.changes, up.born = {OLD: ([100], [True])}, {OLD: [1], NEW: [2, 160]}
    assert up.dark("a") == ([(50, 1000), (1000, 1100)], [[100, 160]])
    up.known, up.born = {}, {OLD: [1], NEW: [2]}                                                 # it was there before: all of the epoch is judged by the new one
    assert up.dark("a")[1] == []


# --- the same validator on mainnet and on testnet

def test_a_node_of_testnet_knows_its_validator_on_mainnet(tmp_path):
    folder = tmp_path / "current" / "mainnet-beta"
    folder.mkdir(parents=True)
    named = [("small", "node", 3), ("large", "node", 9), ("alone", "other node", 1), ("without", None, 5)]
    (folder / "validators.json").write_text(json.dumps({"records": [{"identity_pubkey": i, "testnet_pubkey": node, "activated_stake_lamports": stake} for i, node, stake in named]}))
    a = object.__new__(solana_analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.data_dir = "testnet", str(tmp_path)
    a.records = [solana_analyzer.NodeInfo(identity_pubkey=i, ip_address="192.0.2.1", role="validator", is_validator=True) for i in ("node", "other node", "a stranger")]
    a._pair_with_mainnet()
    assert [r.mainnet_pubkey for r in a.records] == ["large", "alone", None]              # two name the same node: the larger one
    a.data_dir, a.records[0].mainnet_pubkey = str(tmp_path / "nothing here"), None
    a._pair_with_mainnet()
    assert a.records[0].mainnet_pubkey is None
