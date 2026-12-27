"""Where the BAM nodes of Jito are, and who finds them after 1 February 2027, when the names in DNS go away."""

from datetime import date

import requests

import bam_registry
import calendar_feed
import solana_analyzer as analyzer
import timeline
from solana_analyzer import load_endpoints

NODES = [{"ip": "192.0.2.7", "grpc_port": 50056, "region": "dfw-testnet-bam-3-tee"}, {"ip": "192.0.2.8", "grpc_port": 50056, "region": "fra-testnet-bam-1-tee"},
         {"ip": None, "grpc_port": 50056, "region": "slc-testnet-bam-1-tee"}]
CONFIG = """
jito:
  testnet:
    bam:
      dallas: {ip: dfw.example.org, check: "tcp:50055", registry: dfw}
      frankfurt: {ip: fra.example.org, check: "tcp:50055", registry: fra}
      seattle: {ip: sea.example.org, check: "tcp:50055", registry: sea}
      new-york: {ip: "192.0.2.99", check: "tcp:50055"}
"""


class Cache(dict):
    old = False                                                       # True: what lies in it is older than anybody allows

    def get(self, source, key="default", ttl_seconds=300):
        return None if self.old and ttl_seconds < 10**8 else super().get((source, key))

    def set(self, source, key="default", data=None):
        self[source, key] = data


class Answer:
    def __init__(self, body, status=200):
        self.body, self.status_code = body, status

    def raise_for_status(self):
        if self.status_code != 200:
            raise requests.exceptions.HTTPError(self.status_code)

    def json(self):
        return self.body


def test_the_registry_is_asked_once_and_remembered_when_it_is_silent(monkeypatch):
    asked = []
    monkeypatch.setattr(requests, "get", lambda url, timeout: asked.append(url) or Answer({"generated_at": "now", "nodes": NODES}))
    cache = Cache()
    known = {"dfw-testnet-bam-3-tee": ("192.0.2.7", 50056), "fra-testnet-bam-1-tee": ("192.0.2.8", 50056)}
    assert bam_registry.nodes("testnet", cache) == bam_registry.nodes("testnet", cache) == known
    assert asked == ["https://testnet.registry.bam.jito.wtf/v1/nodes"]
    cache.old = True
    monkeypatch.setattr(requests, "get", lambda url, timeout: Answer(None, 503))
    assert bam_registry.nodes("testnet", cache) == known               # the last answer is better than none
    assert bam_registry.nodes("testnet", Cache()) == {} and bam_registry.nodes("devnet", cache) == {}


def test_an_address_comes_from_the_registry_and_otherwise_from_dns(monkeypatch, tmp_path):
    (tmp_path / "endpoints.yaml").write_text(CONFIG)
    monkeypatch.setattr(analyzer, "resolve_dns", lambda name: {"dfw.example.org": ["198.51.100.1"], "fra.example.org": ["198.51.100.2"], "sea.example.org": ["198.51.100.3"]}[name])
    registry = {"dfw-testnet-bam-3-tee": ("192.0.2.7", 50056), "fra-testnet-bam-1-tee": ("192.0.2.8", None)}
    got = {e["label"]: (e["ip"], e["check"], e["shared"]) for e in load_endpoints(str(tmp_path / "endpoints.yaml"), "testnet", registry)}
    assert got == {"dallas": ("192.0.2.7", "tcp:50056", False),         # another node of the same region has taken over: no change here
                   "frankfurt": ("192.0.2.8", "tcp:50055", False),      # no port named: the one from the file
                   "seattle": ("198.51.100.3", "tcp:50055", False),     # not listed: DNS, as before
                   "new-york": ("192.0.2.99", "tcp:50055", False)}
    before = {e["label"]: e["ip"] for e in load_endpoints(str(tmp_path / "endpoints.yaml"), "testnet")}
    assert before == {"dallas": "198.51.100.1", "frankfurt": "198.51.100.2", "seattle": "198.51.100.3", "new-york": "192.0.2.99"}


def test_the_file_of_sonda_names_all_five_nodes_of_testnet(monkeypatch, root):
    monkeypatch.setattr(analyzer, "resolve_dns", lambda name: [])       # after 1 February 2027
    registry = {f"{code}-testnet-bam-1-tee": (f"192.0.2.{n}", 50056) for n, code in enumerate(("dfw", "ewr", "fra", "sea", "slc"))}
    got = {e["label"]: e["ip"] for e in load_endpoints(str(root / "analyzer" / "endpoints.yaml"), "testnet", registry) if e["service"] == "bam"}
    assert got == {"dallas": "192.0.2.0", "new-york": "192.0.2.1", "frankfurt": "192.0.2.2", "seattle": "192.0.2.3", "salt-lake-city": "192.0.2.4"}


def node(name, connected=5):
    return {"bam_node": name, "region": name, "connected_validators": connected}


def test_the_mainnet_nodes_have_addresses_without_dns(monkeypatch):
    a = object.__new__(analyzer.SolanaNetworkAnalyzer)
    a.cluster, a.api_cache, a.records, a.endpoint_records, a.all_ips = "mainnet-beta", Cache(), [], [], set()
    a.bam_api_available, a.bam_nodes_api = True, [node("ams-mainnet-bam-2-tee"), node("ams-mainnet-bam-dev"), node("osl-mainnet-bam-1-tee", 0)]
    monkeypatch.setattr(analyzer, "resolve_dns", lambda name: [])
    monkeypatch.setattr(requests, "get", lambda url, timeout: Answer({"nodes": [{"ip": "192.0.2.20", "grpc_port": 50056, "region": "ams-mainnet-bam-2-tee"}]}))
    a._create_bam_endpoints_from_api()
    assert [(n.endpoint_bam_id, n.ip_address, n.endpoint_label, n.endpoint_reachable) for n in a.endpoint_records] == [
        ("ams-mainnet-bam-2-tee", "192.0.2.20", "ams", True), ("ams-mainnet-bam-dev", "192.0.2.20", "ams", True),
        ("osl-mainnet-bam-1-tee", "osl.mainnet.bam.jito.wtf", "osl", None)]
    assert a.all_ips == {"192.0.2.20"}


def test_which_software_reads_the_registry():
    reads = bam_registry.reads
    assert reads("JitoBAM", "4.5.1") and reads("JitoBAM", "4.5.2") and reads("JitoBAM", "5.0.0") and reads("FireBAM", "26.12.0") and reads("FireBAM", "27.1.0")
    assert reads("JitoBAM", "4.5.0") is False and reads("JitoBAM", "4.4.2") is False and reads("JitoBAM", "4.5.0-rc.1") is False and reads("FireBAM", "26.11.5") is False
    assert reads("FireBAM", "0.1.1") is None and reads("JitoBAM", None) is None              # its release cannot be read, so nothing is said about it


PEOPLE = [("JitoBAM", "4.5.2", 1.5), ("JitoBAM", "4.4.2", 0.25), ("FireBAM", "26.11.5", 0.5), ("FireBAM", "26.12.1", None), ("FireBAM", "0.1.1", 0.1)]


def test_how_many_are_ready():
    assert bam_registry.readiness(PEOPLE, "2027-01-31") == {
        "until": "2027-02-01", "needs": {"jito-solana": "4.5.1", "FireBAM": "26.12"}, "url": "https://bam.dev/validators/", "validators": 5, "ready": 2, "not_ready": 2,
        "not_ready_stake_pct": 0.75, "not_ready_by_software": {"jito-solana": 1, "FireBAM": 1}}
    assert bam_registry.readiness(PEOPLE, "2027-02-01") is None and bam_registry.readiness([], "2027-01-01") is None


def test_the_operator_hears_it_and_once_more_in_the_last_week():
    records = [{"vote_account": f"vote {n}", "client_type": c, "version": v, "bam_node": "fra-mainnet-bam-1-tee"} for n, (c, v, _) in enumerate(PEOPLE)] + [
        {"vote_account": "elsewhere", "client_type": "Jito", "version": "4.4.2", "bam_node": None}]
    said = lambda day: timeline.warnings(records, None, None, today=day)
    first = said("2026-12-28")
    assert set(first) == {"vote 1", "vote 2"} and set(first["vote 1"]) == {"reach bam"} and set(said("2027-01-25")["vote 1"]) == {"reach bam again"}
    assert first["vote 1"]["reach bam"] == ("The old addresses of BAM go away on 1 February 2027, and jito-solana 4.4.2 finds it only by them. That takes jito-solana 4.5.1 or later. "
                                            "Without BAM there is no subsidy and no place in the Jito stake pool")
    assert "FireBAM 26.12 or later and the address of the registry in its configuration. On 27 December 2026 that release was still for testnet only. Without BAM" in first["vote 2"]["reach bam"]
    assert said("2027-02-01") == {} and timeline.to_do(first)["vote 1"][0]["kind"] == "upgrade"


def test_the_day_is_in_the_calendar():
    event, = calendar_feed.from_bam(date(2026, 12, 28), bam_registry.readiness(PEOPLE, "2026-12-28"))
    assert event["start"] == "2027-02-01" and not event["done"] and event["text"].endswith("that takes jito-solana 4.5.1 or FireBAM 26.12 or later. 2 of 5 validators on BAM still run something older.")
    assert calendar_feed.from_bam(date(2027, 2, 2), None)[0]["done"] and calendar_feed.from_bam(date(2027, 5, 1), None) == []
