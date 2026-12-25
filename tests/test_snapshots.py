"""Who gives a snapshot to a node that wants to join a cluster. The questions go to a small server on this machine."""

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
