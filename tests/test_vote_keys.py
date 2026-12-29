"""The key with which a validator signs its votes: from the bytes of the vote account, and again every hour, because it can change."""
import base64

import pytest

import solana_analyzer as sa
import validator_age as vage

KEY, NEW = bytes(range(48)), bytes(range(100, 148))


def account(key=None, version=3):
    head = version.to_bytes(4, "little") + b"n" * 32 + b"w" * 32 + b"i" * 32 + b"b" * 32 + (500).to_bytes(2, "little") + (10000).to_bytes(2, "little") + (7).to_bytes(8, "little")
    return head + (b"\1" + key if key else b"\0") + b"votes" * 20


def test_the_key_is_where_the_program_puts_it():
    assert sa.bls_of(account(KEY)) == vage.b58encode(KEY)
    assert sa.bls_of(account()) is None                                   # version 4, no key yet
    assert sa.bls_of(account(KEY, version=2)) is None                     # an older version has other things there
    assert sa.bls_of(account(KEY)[:180]) is None and sa.bls_of(b"") is None


def test_the_next_version_of_the_account_has_it_elsewhere():
    """SIMD-0701: the four keys, twelve bytes for the place (SIMD-0674), the rewards that wait, then the key, and everybody has one."""
    data = (4).to_bytes(4, "little") + b"k" * 128 + bytes(12) + (7).to_bytes(8, "little") + NEW + bytes(751)
    assert len(data) == 951 and sa.bls_of(data) == sa.bls_of(data[:200]) == vage.b58encode(NEW)


@pytest.fixture
def network(tmp_path, monkeypatch):
    """25 validators and a node that answers for them."""
    monkeypatch.setenv("HOME", str(tmp_path))
    a = sa.SolanaNetworkAnalyzer(cluster="mainnet-beta")
    a.genesis_hash = "5eykt4UsFv8P"
    a.records = [sa.NodeInfo(identity_pubkey=f"id{i:02}", ip_address=f"10.0.0.{i}", vote_account=f"vote{i:02}", is_validator=True, role="validator") for i in range(25)]
    a.records.append(sa.NodeInfo(identity_pubkey="rpc", ip_address="10.0.1.1"))
    chain, clock, calls = {r.vote_account: account(KEY) for r in a.records if r.vote_account}, [1_800_000_000], []

    def answer(method, params=None, timeout=15):
        calls.append(len(params[0]))
        if len(params[0]) > answer.most:
            raise RuntimeError(f"{method}: HTTP 403")
        cut = params[1]["dataSlice"]
        said = lambda data: base64.b64encode(data[cut["offset"]:cut["offset"] + cut["length"]]).decode()
        return {"value": [{"data": [said(chain[v]), "base64"]} if v in chain else None for v in params[0]]}
    answer.most = 100
    monkeypatch.setattr(a, "_rpc_json", answer)
    monkeypatch.setattr(sa.time, "time", lambda: clock[0])

    def run(minutes=0):
        clock[0] += 60 * minutes
        calls.clear()
        for r in a.records:
            r.bls_pubkey = None
        a._fetch_bls_pubkeys()
        return {r.vote_account: r.bls_pubkey for r in a.records if r.vote_account}
    return a, chain, calls, answer, run


def test_all_keys_in_one_call_and_again_after_an_hour(network):
    a, chain, calls, answer, run = network
    del chain["vote07"]
    chain["vote08"] = account()
    first = run()
    assert calls == [25] and first["vote03"] == vage.b58encode(KEY) and first["vote07"] is None and first["vote08"] is None
    chain["vote03"] = account(NEW)                                        # another authorized voter
    assert run(30) == first and calls == []                               # nothing is asked before the hour is over
    assert run(31)["vote03"] == vage.b58encode(NEW) and calls == [25]


def test_a_new_validator_does_not_wait(network):
    a, chain, calls, answer, run = network
    run()
    a.records.append(sa.NodeInfo(identity_pubkey="new", ip_address="10.0.0.99", vote_account="vote99", is_validator=True, role="validator"))
    chain["vote99"] = account(NEW)
    assert run(1)["vote99"] == vage.b58encode(NEW) and calls == [1]


def test_a_node_that_gives_ten_at_a_time_and_one_that_gives_nothing(network):
    a, chain, calls, answer, run = network
    answer.most = 10
    assert all(run().values()) and calls == [25, 10, 10, 5]
    answer.most = 0
    chain["vote03"] = account(NEW)
    assert run(120)["vote03"] == vage.b58encode(KEY)                      # nobody answers: the last known one stays
    answer.most = 100
    assert run(1)["vote03"] == vage.b58encode(NEW)
