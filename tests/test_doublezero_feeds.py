"""How many take every feed of DoubleZero, from the last snapshot of each epoch."""

import gzip
import json

import doublezero_feeds as feeds


def archive(folder, epoch, groups, age=None, day="2026-12-26"):
    snapshot = {"epoch": epoch, "metrics": {"doublezero": {"source_age_s": age, "multicast_groups": [{"code": c, "publishers": p, "subscribers": s} for c, (p, s) in groups.items()]}}}
    (folder / f"{epoch}.gz").write_bytes(gzip.compress(json.dumps(snapshot).encode()))
    listed = json.loads((folder / "archive.json").read_text()) if (folder / "archive.json").exists() else []
    (folder / "archive.json").write_text(json.dumps(listed + [{"epoch": epoch, "file": f"{epoch}.gz", "timestamp": f"{day}T00:38:00+00:00"}]))


def test_a_value_for_every_epoch(tmp_path):
    archive(tmp_path, 1123, {"blocks": (800, 157)})                                                    # the list of that day was an old one
    archive(tmp_path, 1124, {"blocks": (848, 124), "prices": (2, 17)})
    archive(tmp_path, 1125, {"blocks": (849, 131), "votes": (1, 0)}, day="2026-12-27")
    archive(tmp_path, 1126, {"blocks": (849, 131)}, age=90000, day="2026-12-28")                       # DoubleZero has not answered for a day
    doc = feeds.build(tmp_path)
    assert doc["epochs"] == [1124, 1125, 1126] and doc["days"] == ["2026-12-26", "2026-12-27", "2026-12-28"]
    assert doc["feeds"] == {"blocks": {"publishers": [848, 849, None], "subscribers": [124, 131, None]}, "prices": {"publishers": [2, None, None], "subscribers": [17, None, None]},
                            "votes": {"publishers": [None, 1, None], "subscribers": [None, 0, None]}}


def test_only_the_new_epoch_is_read(tmp_path):
    archive(tmp_path, 1124, {"blocks": (848, 124), "prices": (2, 17)})
    before = json.loads(json.dumps(feeds.build(tmp_path)))
    (tmp_path / "1124.gz").unlink()                                                                    # it is not asked for a second time
    archive(tmp_path, 1125, {"blocks": (849, 131)}, day="2026-12-27")
    after = feeds.build(tmp_path, before)
    assert after["epochs"] == [1124, 1125] and after["feeds"] == {"blocks": {"publishers": [848, 849], "subscribers": [124, 131]}, "prices": {"publishers": [2, None], "subscribers": [17, None]}}


def test_nothing_to_say(tmp_path):
    assert feeds.build(tmp_path) is None
    archive(tmp_path, 1124, {})
    assert feeds.build(tmp_path) is None
    (tmp_path / "1124.gz").write_bytes(b"half a file")
    archive(tmp_path, 1125, {"blocks": (849, 131)})
    assert feeds.build(tmp_path)["epochs"] == [1125]
