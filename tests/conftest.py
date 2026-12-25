"""
The tests run without a server, without keys and without the internet: python3 -m pytest

They check what SONDA says about the network against small made-up networks in which the right answer is known, and that
the data that people have written by hand is in order.
"""

import socket
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "analyzer"), str(ROOT / "automation")]


@pytest.fixture(autouse=True)
def no_internet(monkeypatch):
    """A test may talk to a server that it has started itself, and to nobody else."""
    connect = socket.socket.connect

    def only_here(self, address):
        if isinstance(address, tuple) and address[0] not in ("127.0.0.1", "::1", "localhost"):
            raise OSError("the tests do not use the internet")
        return connect(self, address)

    monkeypatch.setattr(socket.socket, "connect", only_here)


@pytest.fixture
def root():
    return ROOT
