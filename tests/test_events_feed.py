"""The messages of the public channel as a feed."""

import json
import xml.etree.ElementTree as ElementTree

import network_events
from events_feed import KEEP, Feed, entry

ATOM = "{http://www.w3.org/2005/Atom}"
MESSAGE = ("🔴 *Example\\_Host & Sons, Tokyo: 10 of 21 validators went dark together*\n\nThey stopped voting at 17:42 UTC. That is 0.17% of all stake.\n"
           "We see that they went dark together, not why.\n\n[All about this provider](https://sonda.network/datacenter/?provider=example-host&cluster=mainnet-beta)")


def test_a_message_has_a_title_a_text_and_an_address():
    item = entry(MESSAGE, 1_798_220_520)
    assert item["title"] == "Example_Host & Sons, Tokyo: 10 of 21 validators went dark together"
    assert item["content_text"] == "They stopped voting at 17:42 UTC. That is 0.17% of all stake.\nWe see that they went dark together, not why."
    assert item["url"] == "https://sonda.network/datacenter/?provider=example-host&cluster=mainnet-beta" and item["tags"] == ["mainnet-beta"]
    assert item["date_published"] == "2026-12-25T17:42:00+00:00"


def test_a_message_without_an_address_leads_to_the_site():
    item = entry("✅ *Mainnet: a new rule is in force*\n\nSIMD-0437 (Set lamports per byte to 1322), from epoch 1125.", 1)
    assert item["url"] == "https://sonda.network/" and item["title"] == "Mainnet: a new rule is in force"
    assert item["content_text"] == "SIMD-0437 (Set lamports per byte to 1322), from epoch 1125."


def test_every_kind_of_message_of_the_channel_can_be_read():
    chain = {"status": "halted", "halted_since": "2026-12-25T10:00:00+00:00"}
    text, = network_events.halt({}, 1_798_192_800 + 660, "testnet", chain)
    item = entry(text, 1)
    assert item["title"] == "Testnet has stopped" and item["tags"] == ["testnet"] and "[" not in item["content_text"]


def test_the_two_files(tmp_path):
    sent = []
    feed = Feed(tmp_path, publish=lambda path, key: sent.append(key) or True)
    feed.begin(1000)
    assert ElementTree.fromstring((tmp_path / "events.xml").read_text()).findall(ATOM + "entry") == [] and sent == ["events.xml", "events.json"]
    for n in range(KEEP + 5):
        feed.add(MESSAGE.replace("10 of 21", f"{n} of 200"), 2000 + n)
    feed.add(MESSAGE, 2000 + n)                                                          # two in the same second
    atom, doc = ElementTree.fromstring((tmp_path / "events.xml").read_text()), json.loads((tmp_path / "events.json").read_text())
    assert len(doc["items"]) == KEEP == len(atom.findall(ATOM + "entry"))
    assert "10 of 21" in doc["items"][0]["title"] and f"{n} of 200" in doc["items"][1]["title"]                 # the newest first
    assert len({i["id"] for i in doc["items"]}) == KEEP
    first = atom.find(ATOM + "entry")
    assert first.find(ATOM + "title").text == doc["items"][0]["title"] and first.find(ATOM + "link").get("href") == doc["items"][0]["url"]
    assert atom.find(ATOM + "updated").text == doc["items"][0]["date_published"]


def test_a_mistake_does_not_cost_the_message(tmp_path):
    def broken(path, key):
        raise OSError("no connection")
    Feed(tmp_path, publish=broken).add(MESSAGE, 1000)                                    # nothing is raised
    (tmp_path / "events.json").write_text("half a fi")
    Feed(tmp_path).add(MESSAGE, 1001)
    assert len(Feed(tmp_path).items()) == 1
