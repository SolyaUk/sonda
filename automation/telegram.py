#!/usr/bin/env python3
"""
telegram.py
===========
SONDA Telegram bots — debug (private) and public events channel.

Design philosophy:
- What the public channel is told, and when, is decided in network_events.py.
  telegram.py sends it, and keeps the private bot informed about the service.
- First cycle after startup emits NO alerts. The DB is populating and
  everything would look "new". We write a flag to mark startup done after
  the first record, and from the second cycle onward alerts flow normally.
- Startup message is pinned in debug bot (user wants to keep all pinned
  messages for navigation history — we do NOT unpin old ones).
- Tweet drafts use ASCII + a few emoji, no arrow symbols, no bullets.
- Public bot filter: telegram.public_clusters in config decides which
  clusters reach the public channel. Debug bot sees all clusters.

Bot structure:
  Bot 1 (debug, private chat):
    - Startup (pinned): version, host uptime, clusters, intervals
    - Errors: after 3+ consecutive failures per cluster
    - Data quality warnings: when we know we lost/degraded data
    - Feature gates: when one is on the chain and opens with the next epoch
    - Networks: when validators appear in one that the registry does not know
    - Daily summary: 9:00 UTC, aggregate health per cluster
    - Tweet draft: after each epoch change, ready to copy-paste

  Bot 2 (public channel "SONDA Network Events"):
    - One message when something begins, one when it is over, one per epoch:
      see network_events.py

Usage as library:
  from telegram import Notifier
  n = Notifier(config, ts)
  n.process_snapshot(cluster, snapshot)  # sends all triggered events
  n.send_startup_message()
  n.send_error(cluster, stage, consecutive_failures, error_msg)

Usage CLI (for testing):
  python telegram.py --config config.yaml --test         # sends startup + test msg
  python telegram.py --config config.yaml --startup      # sends startup message only
  python telegram.py --config config.yaml --daily-summary
  python telegram.py --config config.yaml --snapshot /path/to.json --cluster mainnet-beta
"""

import argparse
import json
import logging
import shutil
import subprocess
import threading
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

from network_events import NetworkEvents
from timeseries import FIREDANCER_FAMILY

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

TELEGRAM_API = "https://api.telegram.org"
SEND_TIMEOUT = 15
MAX_MESSAGE_LEN = 4096  # Telegram hard limit per message


# ---------------------------------------------------------------------------
# Low-level bot wrapper
# ---------------------------------------------------------------------------

class TelegramBot:
    """Thin wrapper over Telegram Bot API with markdown and pin support."""

    def __init__(self, token: str, chat_id, label: str = ""):
        self.token = token
        self.chat_id = chat_id
        self.label = label  # "debug" or "public" for logs

    def send(self, text: str, parse_mode: str = "Markdown",
             disable_preview: bool = True, silent: bool = False) -> dict:
        """Send a message. Returns response dict (includes message_id on success)."""
        if not self.token or not self.chat_id:
            logger.warning(f"[{self.label}] No token/chat_id configured, skipping send")
            return {}

        # Chunk long messages (rare but possible for summaries)
        if len(text) > MAX_MESSAGE_LEN:
            logger.warning(f"[{self.label}] Message too long ({len(text)} chars), truncating")
            text = text[:MAX_MESSAGE_LEN - 20] + "\n...(truncated)"

        try:
            r = requests.post(
                f"{TELEGRAM_API}/bot{self.token}/sendMessage",
                json={
                    "chat_id": self.chat_id,
                    "text": text,
                    "parse_mode": parse_mode,
                    "disable_web_page_preview": disable_preview,
                    "disable_notification": silent,
                },
                timeout=SEND_TIMEOUT,
            )
            data = r.json() if r.status_code == 200 else {}
            if not data.get("ok"):
                logger.warning(f"[{self.label}] Telegram send failed: "
                               f"{r.status_code} {r.text[:200]}")
            return data.get("result", {})
        except Exception as e:
            logger.warning(f"[{self.label}] Telegram send error: {e}")
            return {}

    def pin(self, message_id: int, disable_notification: bool = True) -> bool:
        """Pin a message. Does NOT unpin previous pins (user preference)."""
        if not message_id:
            return False
        try:
            r = requests.post(
                f"{TELEGRAM_API}/bot{self.token}/pinChatMessage",
                json={
                    "chat_id": self.chat_id,
                    "message_id": message_id,
                    "disable_notification": disable_notification,
                },
                timeout=SEND_TIMEOUT,
            )
            return r.status_code == 200 and r.json().get("ok", False)
        except Exception as e:
            logger.warning(f"[{self.label}] Telegram pin error: {e}")
            return False


# ---------------------------------------------------------------------------
# Formatting helpers — keep messages consistent and readable
# ---------------------------------------------------------------------------

def _esc(text: str) -> str:
    """Escape markdown special chars that break Telegram rendering."""
    if text is None:
        return ""
    text = str(text)
    # Markdown v1 only cares about _ * ` [
    for ch in ("_", "*", "`", "["):
        text = text.replace(ch, f"\\{ch}")
    return text


def _cluster_tag(cluster: str) -> str:
    """Short cluster label for message prefixes."""
    if cluster == "mainnet-beta":
        return "mainnet"
    return cluster


def _fmt_duration(seconds: int) -> str:
    """Human-readable duration: '2h 15m' or '47m' or '4d 3h'."""
    if seconds is None:
        return "?"
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    m = s // 60
    if m < 60:
        return f"{m}m"
    h = m // 60
    m = m % 60
    if h < 24:
        return f"{h}h {m}m" if m else f"{h}h"
    d = h // 24
    h = h % 24
    return f"{d}d {h}h" if h else f"{d}d"


def _short_id(pubkey: str, keep: int = 8) -> str:
    """Truncated pubkey for display."""
    if not pubkey:
        return "?"
    return pubkey[:keep]


# ---------------------------------------------------------------------------
# Notifier — event logic
# ---------------------------------------------------------------------------

class Notifier:
    """
    Central dispatch. Owns two TelegramBot instances and knows which events
    go where. Uses a simple state file on disk to remember what was already
    sent to avoid duplicate alerts across service restarts.
    """

    # Config-file-relative state path for things we don't want to put in SQLite
    STATE_FILENAME = "telegram_state.json"

    def __init__(self, config: dict, timeseries, feed=None):
        """feed: events_feed.Feed, the same messages for those who do not read Telegram."""
        self.config = config
        self.ts = timeseries
        self.feed = feed

        tg = config.get("telegram", {}) or {}
        self.debug_bot = TelegramBot(
            tg.get("debug_bot_token", ""),
            tg.get("debug_chat_id", ""),
            label="debug",
        )
        self.public_bot = TelegramBot(
            tg.get("public_bot_token", ""),
            tg.get("public_chat_id", ""),
            label="public",
        )

        # Which clusters reach the public channel
        self.public_clusters = set(tg.get("public_clusters", ["mainnet-beta"]))
        # Toggle for individual validator delinquency alerts (spammy)
        self.alert_validator_delinquent = tg.get("alert_validator_delinquent", False)

        # Persistent state (ephemeral but must survive restarts)
        logs_dir = Path(config.get("paths", {}).get("logs_dir", "/tmp"))
        logs_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = logs_dir / self.STATE_FILENAME
        self.state = self._load_state()
        data_dir = (config.get("paths") or {}).get("data_dir") or logs_dir
        self.events = NetworkEvents(Path(data_dir) / "network_events.json", send=self._send_public,
                                    tell=lambda text: self.debug_bot.send(text), firedancer=FIREDANCER_FAMILY)

    def _send_public(self, text: str):
        """To the channel, and then to the feed: the cycle does not wait for the second one."""
        self.public_bot.send(text)
        if self.feed:
            threading.Thread(target=self.feed.add, args=(text, time.time()), name="events-feed", daemon=True).start()

    # -- state persistence ---------------------------------------------------

    def _load_state(self) -> dict:
        if self.state_path.exists():
            try:
                return json.loads(self.state_path.read_text())
            except Exception:
                pass
        return {
            "startup_cycles_done": {},  # per-cluster bool: "first cycle processed"
            "consecutive_failures": {},
            "last_daily_summary": None,
        }

    def _save_state(self):
        try:
            self.state_path.write_text(json.dumps(self.state, indent=2))
        except Exception as e:
            logger.warning(f"Failed to save telegram state: {e}")

    def _first_cycle_done(self, cluster: str) -> bool:
        return self.state.get("startup_cycles_done", {}).get(cluster, False)

    def _mark_first_cycle_done(self, cluster: str):
        self.state.setdefault("startup_cycles_done", {})[cluster] = True
        self._save_state()

    # -- startup / shutdown / errors ----------------------------------------

    def send_startup_message(self):
        """Send a pinned startup message to debug bot."""
        import platform
        # Host uptime (Linux)
        host_uptime = ""
        try:
            result = subprocess.run(
                ["uptime", "-p"], capture_output=True, text=True, timeout=3
            )
            if result.returncode == 0:
                host_uptime = result.stdout.strip().replace("up ", "")
        except Exception:
            pass

        # Analyzer version from the script's docstring
        analyzer_version = ""
        try:
            sonda_dir = Path(self.config.get("paths", {}).get("sonda_scripts", ""))
            analyzer_path = sonda_dir / "solana_analyzer.py"
            if analyzer_path.exists():
                with open(analyzer_path) as f:
                    for i, line in enumerate(f):
                        if "Solana Network Decentralization Analyzer" in line:
                            analyzer_version = line.strip().replace(
                                "Solana Network Decentralization Analyzer ", "")
                            break
                        if i > 10:
                            break
        except Exception:
            pass

        clusters_cfg = self.config.get("clusters", {}) or {}
        cluster_lines = []
        for name, c in clusters_cfg.items():
            interval = c.get("interval", "?")
            cluster_lines.append(f"  {_esc(name)}: {interval}s")

        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

        text_lines = [
            "🚀 *SONDA monitoring started*",
            "",
            f"Analyzer: `{_esc(analyzer_version)}`" if analyzer_version else "Analyzer: (version unknown)",
            f"Host: `{_esc(platform.node())}`",
        ]
        if host_uptime:
            text_lines.append(f"Server uptime: {_esc(host_uptime)}")
        text_lines.extend([
            "",
            "*Clusters:*",
            *cluster_lines,
            "",
            f"Started at {now_utc}",
        ])

        result = self.debug_bot.send("\n".join(text_lines))
        mid = result.get("message_id")
        if mid:
            self.debug_bot.pin(mid)

    def send_shutdown_message(self, reason: str = "graceful stop"):
        now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        self.debug_bot.send(
            f"⏸ *SONDA monitoring stopping*\n\n"
            f"Reason: {_esc(reason)}\n"
            f"At {now_utc}"
        )

    def send_error(self, cluster: str, stage: str, error_msg: str):
        """Called by run_sonda.py on a cycle failure. Tracks consecutive failures
        per cluster; alerts only on 3+ consecutive."""
        key = f"{cluster}:{stage}"
        cf = self.state.setdefault("consecutive_failures", {})
        cf[key] = cf.get(key, 0) + 1
        self._save_state()

        count = cf[key]
        if count < 3:
            return

        # Send on 3rd failure, and every 10th after that
        if count == 3 or count % 10 == 0:
            lines = [
                f"🔴 *SONDA error: {_esc(_cluster_tag(cluster))}*",
                "",
                f"Stage: `{_esc(stage)}`",
                f"Consecutive failures: *{count}*",
                "",
                f"Last error:",
                f"`{_esc(error_msg[:300])}`",
            ]
            self.debug_bot.send("\n".join(lines))

    def clear_error(self, cluster: str, stage: str):
        """Called when a stage succeeds. If we were in alerted state (>=3),
        send a recovery message."""
        key = f"{cluster}:{stage}"
        cf = self.state.setdefault("consecutive_failures", {})
        prev = cf.get(key, 0)
        if prev >= 3:
            self.debug_bot.send(
                f"🟢 *Recovery: {_esc(_cluster_tag(cluster))}*\n\n"
                f"Stage `{_esc(stage)}` recovered after {prev} consecutive failures."
            )
        if key in cf:
            del cf[key]
            self._save_state()

    def send_data_quality_warning(self, cluster: str, message: str):
        """For silent-data-loss situations (e.g. Malbec degraded mid-cycle)."""
        self.debug_bot.send(
            f"⚠️ *Data quality: {_esc(_cluster_tag(cluster))}*\n\n"
            f"{_esc(message)}"
        )

    def send_note(self, text: str):
        """Plain text for the debug bot, e.g. the locations that geo_watch.py corrected."""
        self.debug_bot.send(_esc(text))

    def _note_sources(self, cluster: str, sources: dict):
        """metrics.sources of the analyzer (v3.18): one message when an outside source has
        stopped, one when it is alive again. Debug bot only."""
        if not sources:
            return
        known = self.state.setdefault("stale_sources", {}).setdefault(cluster, [])
        stale = sorted(k for k, v in sources.items() if v.get("stale"))
        if stale == known:
            return
        for name in stale:
            if name not in known:
                v = sources[name]
                since = f"its figures are of epoch {v['epoch']}" if v.get("epoch") is not None else \
                    f"nothing in it has changed since {v['changed'][:16].replace('T', ' ')} UTC" if v.get("changed") else "it does not answer"
                hidden = f" Not published until it is back: {', '.join(v['hidden'])}." if v.get("hidden") else ""
                self.send_data_quality_warning(cluster, f"Source {name} has stopped: {since}.{hidden}")
        for name in known:
            if name in sources and name not in stale:
                self.send_data_quality_warning(cluster, f"Source {name} is alive again.")
        self.state["stale_sources"][cluster] = stale
        self._save_state()

    def _note_gates(self, cluster: str, snapshot: dict):
        """metrics.upgrades of the analyzer (v3.21): one message when a feature gate is on the chain and opens with the next
        epoch. These are the last hours for everybody whose software does not know it. Debug bot only."""
        metrics = snapshot.get("metrics") or {}
        up = metrics.get("upgrades")
        if not up:
            return
        waiting = {g["id"]: g for g in [*(up.get("queue") or []), *(up.get("later") or [])] if g.get("waits")}
        known = self.state.setdefault("waiting_gates", {}).get(cluster) or []
        if sorted(waiting) == known:
            return
        slot, done, epoch = (metrics.get("chain") or {}).get("slot_time_ms_typical"), snapshot.get("epoch_completed_percent"), snapshot.get("epoch")
        left = f", in about {max(1, round((100 - done) / 100 * 432000 * slot / 3.6e6))} h" if slot and done is not None else ""
        total = ((metrics.get("validators") or {}).get("location_check") or {}).get("online")
        for g in (g for i, g in waiting.items() if i not in known):
            name = " ".join([*(f"SIMD-{n}" for n in g.get("simds") or []), g.get("title") or g["id"]])
            needs = " or ".join(f"{side.capitalize()} {v}" for side, v in (g.get("min") or {}).items() if v)
            behind = f" ({total - g['ready_validators']} validators are not)" if total and g.get("ready_validators") is not None else ""
            ready = f" Ready: {g['ready_stake_pct']}% of stake{behind}." if g.get("ready_stake_pct") is not None else ""
            self.send_note(f"{_cluster_tag(cluster)}: {name} opens with {f'epoch {epoch + 1}' if epoch is not None else 'the next epoch'}{left}."
                           f"{ready}" + (f" It needs {needs}." if needs else ""))
        self.state["waiting_gates"][cluster] = sorted(waiting)
        self._save_state()

    def _note_networks(self, cluster: str, snapshot: dict):
        """One message for every network with validators that is not in dc_overrides.yaml (metrics.providers, v3.24):
        its name is what the internet registry says, and its site and tags are missing. Debug bot only."""
        metrics = snapshot.get("metrics") or {}
        count = (metrics.get("validators") or {}).get("asn_distribution") or {}
        told = self.state.setdefault("told_networks", [])
        new = [(asn, name) for name, p in (metrics.get("providers") or {}).items() if p.get("in_registry") is False
               for asn in p.get("asns") or [] if count.get(asn) and asn not in told]
        if not new:
            return
        rows = "\n".join(f"{asn} {name}: {count[asn]} validator{'s' if count[asn] > 1 else ''}" for asn, name in sorted(new))
        self.send_note(f"{_cluster_tag(cluster)}: networks that are not in dc_overrides.yaml yet\n{rows}")
        told += sorted({asn for asn, _ in new})
        self._save_state()

    # -- main dispatch per snapshot -----------------------------------------

    def process_snapshot(self, cluster: str, snapshot: dict) -> dict:
        """
        Called by run_sonda.py after each successful record_snapshot.
        Runs all event detectors and dispatches messages.

        Returns a summary dict of what was sent (for logging).
        """
        sent = {"events": 0, "tweet_draft": False}

        # First cycle after startup — populate DB silently, no alerts
        if not self._first_cycle_done(cluster):
            logger.info(f"[{cluster}] First cycle after startup — events suppressed")
            self._mark_first_cycle_done(cluster)
            return sent

        # A new epoch: its first snapshot goes to the database
        current_epoch = snapshot.get("epoch")
        prev_epoch = self.ts.detect_epoch_change(cluster, current_epoch)
        if prev_epoch is not None:
            self.ts.record_epoch_snapshot(cluster, snapshot)
            # Tweet draft always goes to debug bot (user posts manually)
            self._send_tweet_draft(cluster, current_epoch)
            sent["tweet_draft"] = True
        elif current_epoch is not None:
            # No epoch change — check if we've ever stored a snapshot at all
            stored = self.ts.get_epoch_snapshot(cluster, current_epoch)
            if stored is None:
                # First epoch we see for this cluster — record it silently
                self.ts.record_epoch_snapshot(cluster, snapshot)

        # Messages come last, and a mistake in one of them must not cost the others or the epoch above
        metrics = snapshot.get("metrics") or {}
        for name, look in (("sources", lambda: self._note_sources(cluster, metrics.get("sources") or {})), ("gates", lambda: self._note_gates(cluster, snapshot)),
                           ("networks", lambda: self._note_networks(cluster, snapshot)),
                           ("events", lambda: self.events.cycle(cluster, snapshot, time.time()) if cluster in self.public_clusters else 0)):
            try:
                result = look()
                if name == "events":
                    sent["events"] = result
            except Exception as e:
                logger.warning(f"[{cluster}] messages, {name}: {type(e).__name__}: {e}")

        return sent

    # -- draft of a post ----------------------------------------------------

    def _send_tweet_draft(self, cluster: str, epoch: int):
        """Send tweet draft to debug bot for manual copy-paste."""
        draft = self.ts.build_tweet_draft(cluster, epoch)
        if not draft:
            return
        # Wrap in code block so user can copy entire thing cleanly
        text = (
            f"📝 *Tweet draft — {_esc(_cluster_tag(cluster))} epoch {epoch}*\n\n"
            f"```\n{draft}\n```"
        )
        self.debug_bot.send(text)

    # -- daily summary ------------------------------------------------------

    def send_daily_summary(self):
        """Summary sent to debug bot at 9:00 UTC. Covers last 24h per cluster."""
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if self.state.get("last_daily_summary") == today:
            return  # already sent today

        clusters = list((self.config.get("clusters") or {}).keys())
        lines = [
            f"📊 *SONDA daily summary — {today}*",
            "",
        ]

        for cluster in clusters:
            # Aggregate last 24h from cluster_metrics and endpoint_status
            try:
                since = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
                with self.ts._conn() as c:
                    cycles = c.execute(
                        "SELECT COUNT(*) FROM cluster_metrics WHERE cluster=? AND ts>=?",
                        (cluster, since),
                    ).fetchone()[0]
                    endpoint_transitions = c.execute(
                        "SELECT COUNT(*) FROM endpoint_status WHERE cluster=? AND ts>=? "
                        "AND reachable=0",
                        (cluster, since),
                    ).fetchone()[0]
                    ip_changes = c.execute(
                        "SELECT COUNT(*) FROM ip_changes WHERE cluster=? AND ts>=?",
                        (cluster, since),
                    ).fetchone()[0]
                    new_ents = c.execute(
                        "SELECT COUNT(*) FROM new_entities WHERE cluster=? AND ts>=?",
                        (cluster, since),
                    ).fetchone()[0]
            except Exception as e:
                logger.warning(f"daily summary error for {cluster}: {e}")
                continue

            lines.append(f"*{_esc(_cluster_tag(cluster))}*")
            lines.append(f"  Cycles: {cycles}")
            lines.append(f"  Endpoint unreachable events: {endpoint_transitions}")
            lines.append(f"  IP changes: {ip_changes}")
            lines.append(f"  New entities seen: {new_ents}")
            lines.append("")

        try:
            disk = shutil.disk_usage(self.ts.data_dir)
            lines.append(f"Disk: {disk.free // 10**9} GB free of {disk.total // 10**9}")
        except OSError as e:
            logger.warning(f"daily summary, disk: {type(e).__name__}")

        self.debug_bot.send("\n".join(lines))
        self.state["last_daily_summary"] = today
        self._save_state()


# ---------------------------------------------------------------------------
# CLI — for testing and manual invocations
# ---------------------------------------------------------------------------

def _load_config_and_ts(config_path: str):
    """Helper: load config and TimeSeries instance."""
    import yaml
    with open(config_path) as f:
        cfg = yaml.safe_load(f)
    # Lazy import to avoid circular deps
    import sys
    sys.path.insert(0, str(Path(__file__).parent))
    from timeseries import TimeSeries
    ts = TimeSeries(cfg)
    return cfg, ts


def main():
    parser = argparse.ArgumentParser(description="SONDA Telegram bot orchestrator")
    parser.add_argument("--config", required=True, help="Path to config.yaml")
    parser.add_argument("--test", action="store_true",
                        help="Send a test message to both bots")
    parser.add_argument("--startup", action="store_true",
                        help="Send and pin startup message to debug bot")
    parser.add_argument("--shutdown", action="store_true",
                        help="Send shutdown message to debug bot")
    parser.add_argument("--daily-summary", action="store_true",
                        help="Send daily summary to debug bot")
    parser.add_argument("--snapshot", help="Process a snapshot JSON file "
                                           "(detects and sends all events)")
    parser.add_argument("--cluster", default="mainnet-beta",
                        help="Cluster name for --snapshot")
    parser.add_argument("--tweet-draft", type=int,
                        help="Send tweet draft for given epoch to debug bot")
    parser.add_argument("--epoch-summary", type=int,
                        help="Send epoch summary for given epoch to public bot")
    args = parser.parse_args()

    cfg, ts = _load_config_and_ts(args.config)
    n = Notifier(cfg, ts)

    if args.test:
        n.debug_bot.send("✅ SONDA debug bot — test OK")
        n.public_bot.send("✅ SONDA public bot — test OK")
        print("Sent test messages")

    if args.startup:
        n.send_startup_message()
        print("Sent startup")

    if args.shutdown:
        n.send_shutdown_message("manual CLI shutdown")
        print("Sent shutdown")

    if args.daily_summary:
        n.send_daily_summary()
        print("Sent daily summary")

    if args.snapshot:
        with open(args.snapshot) as f:
            snap = json.load(f)
        result = n.process_snapshot(args.cluster, snap)
        print(f"Processed: {result}")

    if args.tweet_draft is not None:
        n._send_tweet_draft(args.cluster, args.tweet_draft)
        print(f"Sent tweet draft for epoch {args.tweet_draft}")

    if args.epoch_summary is not None:
        n._send_epoch_summary(args.cluster, args.epoch_summary)
        print(f"Sent epoch summary for epoch {args.epoch_summary}")


if __name__ == "__main__":
    main()