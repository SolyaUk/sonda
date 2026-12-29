"""The nightly copy of the database: it asks for room first, leaves nothing half done behind, and is not tried again every 30 seconds."""

import gzip
import shutil
import sqlite3
from collections import namedtuple
from datetime import datetime, timezone

import pytest

import run_sonda
import timeseries

Usage = namedtuple("Usage", "total used free")
TODAY = datetime.now(timezone.utc).strftime("%Y-%m-%d")


@pytest.fixture
def ts(tmp_path):
    return timeseries.TimeSeries({"paths": {"data_dir": str(tmp_path)}})


def files(ts):
    return sorted(p.name for p in (ts.data_dir / "backups").iterdir())


def test_the_copy_is_the_database(ts, tmp_path):
    with ts._conn() as c:
        c.execute("insert into cluster_metrics (ts, cluster, epoch, validator_count) values ('2026-12-29T00:00:00+00:00', 'mainnet-beta', 1128, 650)")
        c.commit()
    (tmp_path / "backups").mkdir()
    for old in ("timeseries-2026-12-01.db.tmp", "timeseries-2026-12-01.part"):
        (tmp_path / "backups" / old).write_text("the service was stopped in the middle")
    path = ts.backup_db()
    assert files(ts) == [f"timeseries-{TODAY}.db.gz"] and path.endswith(files(ts)[0])
    (tmp_path / "again.db").write_bytes(gzip.open(path).read())
    assert sqlite3.connect(tmp_path / "again.db").execute("select epoch, validator_count from cluster_metrics").fetchall() == [(1128, 650)]


def test_no_room_no_copy(ts, monkeypatch):
    monkeypatch.setattr(shutil, "disk_usage", lambda path: Usage(100, 98, ts.backup_room() - 1))
    with pytest.raises(OSError, match="no room for the copy"):
        ts.backup_db()
    assert files(ts) == []


def test_a_copy_that_breaks_off_leaves_nothing(ts, monkeypatch):
    yesterday = ts.data_dir / "backups" / "timeseries-2026-12-28.db.gz"
    yesterday.parent.mkdir()
    yesterday.write_bytes(b"the one of yesterday")

    def full(src, dst):
        dst.write(b"half of it")
        raise OSError("No space left on device")

    monkeypatch.setattr(shutil, "copyfileobj", full)
    with pytest.raises(OSError, match="No space left"):
        ts.backup_db()
    assert files(ts) == [yesterday.name]


class Bot:
    def __init__(self):
        self.said = []

    def send_data_quality_warning(self, cluster, text):
        self.said.append(text)

    def send_daily_summary(self):
        pass


@pytest.fixture
def chores(ts, monkeypatch):
    """The main loop with a clock of our own; everything else that it does has just been done."""
    clock = [1000.0]
    monkeypatch.setattr(run_sonda.time, "monotonic", lambda: clock[0])
    m = run_sonda.Maintenance({"paths": {"data_dir": str(ts.data_dir), "logs_dir": str(ts.data_dir / "logs")}, "_config_path": "none"}, ts, Bot(), None, {})
    now = run_sonda.time.time() + 10**6
    m.state = {"last_upgrades_ts": now, "upgrades": run_sonda.UPGRADES, "last_pools_ts": now, "pools_say": run_sonda.steward_rules.SAYS, "last_faces_ts": now, "faces": run_sonda.FACES,
               "last_cards_ts": now, "last_daily_date": TODAY, "last_logos_date": TODAY}
    monkeypatch.setattr(run_sonda, "BACKUP_HOUR", 0)
    return m, clock


def test_a_backup_that_fails_is_tried_once_an_hour(chores, monkeypatch):
    m, clock = chores
    tries = []

    def fails():
        tries.append(clock[0])
        raise OSError("no room for the copy: 2.0 GB free, it needs 14.0")

    monkeypatch.setattr(m, "_do_backup", fails)
    for _ in range(2 * 120 + 1):                                   # two hours, every 30 seconds
        m.tick()
        clock[0] += 30
    assert tries == [1000.0, 4600.0, 8200.0]
    assert m.notifier.said == ["SQLite backup failed: no room for the copy: 2.0 GB free, it needs 14.0. The next try is in an hour"]
    monkeypatch.setattr(m, "_do_backup", lambda: tries.append("done"))
    clock[0] += 3600
    m.tick()
    m.tick()
    assert tries[-2:] == [8200.0, "done"] and m.state["last_backup_date"] == TODAY


def test_a_disk_that_gets_full_is_told_once_a_day(chores, ts, monkeypatch):
    m, clock = chores
    m.state["last_backup_date"] = TODAY
    free = [2 * ts.backup_room() + 1]
    monkeypatch.setattr(run_sonda.shutil, "disk_usage", lambda path: Usage(100 * 10**9, 0, free[0]))
    m.tick()
    assert m.notifier.said == []
    free[0] = 3 * 10**9
    m.tick()
    assert m.notifier.said == []                                    # it looks once an hour
    for _ in range(5):
        clock[0] += 3600
        m.tick()
    (text,) = m.notifier.said
    assert text.startswith("The disk gets full: 3 GB free. The nightly copy of the database needs 2 GB for some minutes")
