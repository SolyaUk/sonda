"""Who gives a snapshot to a node that wants to join a cluster. The questions go to a small server on this machine."""

import socketserver
import struct
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import snapshot_watch

HASH = "5dkfs1mL7sn4AWgx9nTUFNmDbSiQWgTFDCgzpQhqDSyD"


def node(answers):
    """An RPC node. answers: {path: (status, headers)}, everything else is 404. Returns (its address, stop)."""
    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            status, headers = answers.get(self.path, (404, {}))
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"127.0.0.1:{server.server_port}", server.shutdown


@pytest.fixture
def ask():
    running = []

    def run(answers):
        address, stop = node(answers)
        running.append(stop)
        return snapshot_watch.ask(address)
    yield run
    for stop in running:
        stop()


def test_a_node_with_a_full_and_an_incremental_snapshot(ask):
    full, more = f"/snapshot-1000-{HASH}.tar.zst", f"/incremental-snapshot-1000-1900-{HASH}.tar.zst"
    found = ask({"/snapshot.tar.bz2": (303, {"Location": full}), full: (200, {"Content-Length": "90000000000"}),
                 "/incremental-snapshot.tar.bz2": (303, {"Location": more}), more: (200, {"Content-Length": "700000000"})})
    assert found["kind"] == "gives"
    assert found["full"] == [1000, HASH, 90_000_000_000] and found["incremental"] == [1000, 1900, HASH, 700_000_000]


def test_an_incremental_snapshot_on_top_of_another_full_one_is_of_no_use(ask):
    found = ask({"/snapshot.tar.bz2": (303, {"Location": f"/snapshot-1000-{HASH}.tar.zst"}),
                 "/incremental-snapshot.tar.bz2": (303, {"Location": f"/incremental-snapshot-500-1900-{HASH}.tar.zst"})})
    assert found["kind"] == "gives" and found["incremental"] is None


def test_a_node_that_answers_and_has_nothing(ask):
    assert ask({}) == {"kind": "nothing"}
    assert ask({"/snapshot.tar.bz2": (303, {"Location": "https://example.com/somewhere"})}) == {"kind": "nothing"}


def test_a_node_that_does_not_answer():
    assert snapshot_watch.ask("127.0.0.1:1") == {"kind": "silent"}


@pytest.mark.parametrize("address, open_internet", [("8.8.8.8:8899", True), ("10.0.0.1:8899", False), ("127.0.0.1:8899", False), ("169.254.169.254:80", False), ("nonsense", False)])
def test_nobody_makes_sonda_ask_its_own_machines(address, open_internet):
    assert snapshot_watch.reachable(address) == open_internet


class Door(socketserver.BaseRequestHandler):
    """Another node on its gossip port, as Agave answers there: net-utils/src/ip_echo_server.rs."""
    version, heard = 42917, []

    def handle(self):
        Door.heard.append(self.request.recv(64))
        self.request.sendall((bytes(4) + struct.pack("<I4sBH", 0, bytes([203, 0, 113, 7]), 1, self.version)).ljust(27, b"\0"))


@pytest.fixture
def door():
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Door) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield f"127.0.0.1:{server.server_address[1]}"
        server.shutdown()


def test_an_entrypoint_says_the_shred_version(door, ask):
    assert snapshot_watch.knock(door) == 42917
    assert Door.heard[-1] == bytes(20) + b"\n"                    # and is asked to try none of our ports
    assert snapshot_watch.knock("127.0.0.1:1") is None


def test_a_web_server_is_no_entrypoint():
    address, stop = node({})
    assert snapshot_watch.knock(address) is None
    stop()


def test_nodes_that_are_there_the_longest_become_entrypoints(monkeypatch, tmp_path):
    """Where nobody publishes entrypoints: three that answer now with the shred version of the cluster, and none that is in the list already."""
    def record(n, age, stake, **more):
        return {"identity_pubkey": f"id{n}", "role": "validator", "ip_address": f"8.8.8.{n}", "gossip_port": 8000, "age_epochs": age, "activated_stake_lamports": stake, "name": f"Node {n}",
                "geolocation": {"provider": "Host", "metro": "London", "country_code": "GB"}, **more}

    records = {f"id{n}": r for n, r in enumerate([record(0, 90, 5), record(1, 80, 9), record(2, 90, 7), record(3, 90, 6, delinquent=True), record(4, 90, 4), record(5, 70, 1),
                                                  record(6, 90, 3), record(7, 90, 2, role="rpc")])}
    says = {"8.8.8.0:8000": 42917, "8.8.8.1:8000": 42917, "8.8.8.2:8000": 42917, "8.8.8.4:8000": 11111, "8.8.8.5:8000": 42917, "8.8.8.6:8000": None}
    monkeypatch.setattr(snapshot_watch, "knock", says.__getitem__)
    watch = snapshot_watch.SnapshotWatch("alpenglow-community", ["http://127.0.0.1:1"], str(tmp_path), threading.Event(), persist=False)
    watch.shred = {"version": 42917}
    assert [(e["identity"], e["age_epochs"]) for e in watch.more_entrypoints(records, [])] == [("id2", 90), ("id0", 90), ("id1", 80)]
    found = watch.more_entrypoints(records, [{"address": "8.8.8.2:8000"}])
    assert [e["address"] for e in found] == ["8.8.8.0:8000", "8.8.8.1:8000", "8.8.8.5:8000"]
    assert found[0] == {"address": "8.8.8.0:8000", "identity": "id0", "name": "Node 0", "provider": "Host", "city": "London", "country_code": "GB", "age_epochs": 90}
