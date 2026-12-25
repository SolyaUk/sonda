#!/bin/bash
# update.sh - update a running SONDA from GitHub with one command
#
#   first time    git -C ~/sonda fetch -q && bash <(git -C ~/sonda show origin/main:automation/update.sh)
#   after that    ~/sonda-update              (the first run puts this shortcut in place)
#   go back       ~/sonda-update --back       (to the version before the last update)
#   last log      ~/sonda-update --log
#   outside watch ~/sonda-update --watch ADDRESS   (see heartbeat.py)
#
# Steps. Nothing live changes before step 3:
#   1. See what is new on GitHub, and that no local change is in its way.
#   2. Rehearsal in a temporary copy: compile, then a real analyzer run for devnet
#      and mainnet (nothing is uploaded, the database is not touched).
#   3. Move the repository forward, refresh the pool cache, restart the service.
#   4. Wait until the service publishes data made by the new code. If it does not,
#      go back to the previous version and restart again.
#
# The work runs in the background: a closed terminal or a lost connection does not
# stop it, and the same command shows it again. The result also goes to the debug
# bot. The service is restarted with one systemctl call and is never left stopped.

set -u
REPO=${SONDA_REPO:-$HOME/sonda}
SERVICE=${SONDA_SERVICE:-sonda.service}
BRANCH=${SONDA_BRANCH:-main}
RUN=${SONDA_UPDATE_DIR:-$HOME/.sonda-update}
SMOKE=${SONDA_UPDATE_SMOKE-devnet mainnet-beta}   # clusters of the rehearsal
WAIT=${SONDA_UPDATE_WAIT:-600}                    # seconds to wait for new data
PY=${SONDA_PYTHON:-/usr/bin/python3}
CONFIG=$REPO/automation/config.yaml
LOG=$RUN/update.log
export PATH="$HOME/.local/share/solana/install/active_release/bin:$PATH"

say()  { printf '%s\n' "$*"; }
step() { printf '\n%s  %s\n' "$(date +%H:%M:%S)" "$*"; }
die()  { say ""; say "STOP: $*"; exit 1; }
short() { git -C "$REPO" rev-parse --short "$1"; }

worker_pid() {   # prints the pid of a running update, fails when there is none
  local pid
  pid=$(cat "$RUN/pid" 2>/dev/null) || return 1
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && grep -q worker "/proc/$pid/cmdline" 2>/dev/null && printf '%s\n' "$pid"
}

follow() {       # shows the log of the running update until it ends
  local pid=$1
  say "${2:-(you can close this window, the update goes on by itself)}"
  tail -n +1 --pid="$pid" -f "$LOG"
  case "$(cat "$RUN/result" 2>/dev/null)" in
    ok) return 0 ;;
    *)  return 1 ;;
  esac
}

# ---------------------------------------------------------------------------
# foreground: checks, then the worker is started and its log is shown
# ---------------------------------------------------------------------------
start() {
  local mode=$1 pid old new incoming dirty clash note=""
  [ "$(id -u)" != 0 ] || die "run this as the user that owns SONDA, not as root"
  [ -d "$REPO/.git" ] || die "no repository at $REPO"
  [ -f "$CONFIG" ] || die "no config at $CONFIG"
  mkdir -p "$RUN" || die "cannot create $RUN"
  if pid=$(worker_pid); then say "An update is already running:"; follow "$pid"; return; fi

  git -C "$REPO" fetch -q origin "$BRANCH" || die "GitHub did not answer. Nothing was changed."
  old=$(git -C "$REPO" rev-parse HEAD)
  if [ "$mode" = back ]; then
    new=$(cat "$RUN/previous" 2>/dev/null) || die "there is no earlier version to go back to"
    [ "$new" != "$old" ] || die "already on the earlier version $(short "$old")"
  else
    new=$(git -C "$REPO" rev-parse "origin/$BRANCH")
    if [ "$new" = "$old" ]; then say "Already up to date: $(short "$old")"; shortcut; return 0; fi
    git -C "$REPO" merge-base --is-ancestor "$old" "$new" \
      || die "this copy has commits that are not on GitHub ($(short "$old")). Nothing was changed."
  fi

  # a local edit is fine as long as the update does not touch the same file
  incoming=$(git -C "$REPO" diff --name-only "$old" "$new" | sort)
  dirty=$(git -C "$REPO" diff --name-only HEAD | sort)
  clash=$(comm -12 <(printf '%s\n' "$incoming") <(printf '%s\n' "$dirty") | sed '/^$/d')
  [ -z "$clash" ] || die "changed on this server and in the update: $clash. Nothing was changed."

  say "SONDA $(short "$old") -> $(short "$new")"
  if [ "$mode" = back ]; then git -C "$REPO" log --format='  - undo: %s' "$new..$old" | cut -c1-100
  else git -C "$REPO" log --reverse --format='  + %s' "$old..$new" | cut -c1-100; fi

  if ! sudo -n true 2>/dev/null; then
    say ""; say "Restarting the service needs your sudo password, once:"
    sudo -v || die "no sudo, nothing was changed"
    note="(keep this window open until the end: the restart needs this sudo session)"
  fi

  # the worker must not run from a file that the update replaces
  git -C "$REPO" show "origin/$BRANCH:automation/update.sh" > "$RUN/worker.new" \
    && mv "$RUN/worker.new" "$RUN/worker.sh" || die "cannot read update.sh"
  rm -f "$RUN/result"; : > "$LOG"
  if [ -z "$note" ]; then
    setsid nohup bash "$RUN/worker.sh" --worker "$mode" "$old" "$new" >> "$LOG" 2>&1 < /dev/null &
  else   # the sudo ticket belongs to this terminal, so the worker stays in it
    nohup bash "$RUN/worker.sh" --worker "$mode" "$old" "$new" >> "$LOG" 2>&1 < /dev/null &
  fi
  pid=$!; echo "$pid" > "$RUN/pid"
  shortcut
  follow "$pid" "$note"
}

shortcut() {     # ~/sonda-update always runs the newest update.sh from GitHub
  local f=$HOME/sonda-update
  [ "$REPO" = "$HOME/sonda" ] || return 0
  cat > "$f.tmp" <<'EOF' && chmod +x "$f.tmp" && mv "$f.tmp" "$f"
#!/bin/bash
# Update SONDA from GitHub, see automation/update.sh in the repository.
d=$HOME/.sonda-update; mkdir -p "$d"
git -C "$HOME/sonda" fetch -q origin main || { echo "GitHub did not answer. Nothing was changed."; exit 1; }
git -C "$HOME/sonda" show origin/main:automation/update.sh > "$d/update.new" && mv "$d/update.new" "$d/update.sh" \
  && exec bash "$d/update.sh" "$@"
EOF
}

# ---------------------------------------------------------------------------
# worker
# ---------------------------------------------------------------------------
RESULT=""
finish() {       # last words: result file and a message in the debug bot
  local text
  [ -n "$RESULT" ] || RESULT="failed"
  if [ "$RESULT" = ok ]; then text="SONDA updated: $OLD7 to $NEW7. $SUMMARY"; else text="SONDA update to $NEW7 failed: ${WHY:-stopped}. $SUMMARY"; fi
  notify "$text"
  echo "$RESULT" > "$RUN/result"
  [ -z "${TMP:-}" ] || rm -rf "$TMP"
  rm -f "$RUN/pid"
}

notify() {       # best effort, never prints the token
  "$PY" - "$CONFIG" "$REPO/automation" "$1" > /dev/null 2>&1 <<'EOF' || true
import sys, yaml
cfg = yaml.safe_load(open(sys.argv[1])); sys.path.insert(0, sys.argv[2])
from telegram import TelegramBot, _esc
tg = cfg.get("telegram") or {}
TelegramBot(tg.get("debug_bot_token", ""), tg.get("debug_chat_id", ""), "debug").send(_esc(sys.argv[3]))
EOF
}

fail() { WHY=$1; say ""; say "FAILED: $1"; [ -z "${2:-}" ] || say "$2"; exit 1; }

rehearse() {     # $1 = cluster: the new analyzer against live data, compared with what is published now
  "$PY" - "$TMP/repo" "$CONFIG" "$1" <<'EOF'
import json, os, re, subprocess, sys, time
import yaml
repo, config, cluster = sys.argv[1:4]
cfg = yaml.safe_load(open(config)); c = (cfg.get("clusters") or {}).get(cluster) or {}
if not c or not c.get("enabled", True):
    print(f"  {cluster}: not in the config, skipped"); sys.exit(0)
urls = c.get("rpc_urls") or [c.get("rpc_url")]
urls = [urls] if isinstance(urls, str) else [u for u in urls if u]
keys, data_dir = cfg.get("api_keys") or {}, cfg["paths"]["data_dir"]
out = os.path.join(repo, f"rehearsal-{cluster}.json")
argv = [sys.executable, repo + "/analyzer/solana_analyzer.py", "--cluster", cluster, "--export", "--output", out,
        "--dbip-key", keys.get("dbip_key", ""), "--ipinfo-token", keys.get("ipinfo_token", ""),
        "--endpoints", repo + "/analyzer/endpoints.yaml", "--geo-overrides", repo + "/analyzer/geo_overrides.yaml",
        "--data-dir", data_dir]
for u in urls:
    argv += ["--rpc-url", u]
t0 = time.time()
r = subprocess.run(argv, capture_output=True, text=True, timeout=880)
if r.returncode or not os.path.exists(out):
    tail = "\n".join((r.stdout + r.stderr).strip().splitlines()[-12:])
    print(re.sub(r"((?:api-key|key|token)[= ])[^&\s\"']+", r"\1***", tail)); sys.exit(1)
count = lambda recs: sum(1 for x in recs if str(x.get("role", "")).startswith("validator"))
snap = json.load(open(out)); n = count(snap["records"]); old = 0
try:
    old = count(json.load(open(f"{data_dir}/current/{cluster}/validators.json"))["records"])
except Exception:
    pass
if n < 0.7 * old:
    print(f"  {cluster}: only {n} validators, the live data has {old}"); sys.exit(1)
print(f"  {cluster}: {n} validators, epoch {snap.get('epoch')}, {time.time() - t0:.0f} s")
EOF
}

published() {    # $1 = unix time of the restart; prints one line per cluster, 0 when mainnet (or the only cluster) is new
  "$PY" - "$CONFIG" "$1" "$2" <<'EOF'
import json, sys
from datetime import datetime
import yaml
cfg = yaml.safe_load(open(sys.argv[1])); since = float(sys.argv[2]); final = sys.argv[3] == "final"
ok, waiting, lines = [], [], []
for name, c in (cfg.get("clusters") or {}).items():
    if not c.get("enabled", True):
        continue
    try:
        s = json.load(open(f"{cfg['paths']['data_dir']}/current/{name}/network_summary.json"))
        t = datetime.fromisoformat(s["timestamp"]).timestamp(); end = datetime.fromisoformat(s["split_at"]).timestamp()
    except Exception:
        waiting.append(name); continue
    if t < since:
        waiting.append(name); continue
    ok.append(name); ch = (s.get("metrics") or {}).get("chain") or {}
    rpc = f", RPC {ch['active_rpc']} of {ch['configured_rpcs']}" if ch.get("active_rpc") else ""
    lines.append(f"  {name}: {end - t:.0f} s per run{rpc}")
if final:
    print("\n".join(lines + [f"  {n}: no new data yet" for n in waiting]))
main = "mainnet-beta" if "mainnet-beta" in (cfg.get("clusters") or {}) else None
sys.exit(0 if not waiting else (2 if (main in ok if main else ok) else 1))
EOF
}

restart_and_check() {   # restart, then wait for data made after it; 0 = good
  local since t0 main_since rc=1
  since=$(date +%s); main_since=""
  sudo -n systemctl reset-failed "$SERVICE" 2>/dev/null   # earlier failures must not block this start
  sudo -n systemctl restart "$SERVICE" || { WHY="systemctl could not restart the service"; return 1; }
  WHY="the new version did not publish data"
  t0=$SECONDS
  while [ $((SECONDS - t0)) -lt "$WAIT" ]; do
    sleep "${SONDA_UPDATE_POLL:-10}"
    [ "$(systemctl is-active "$SERVICE" 2>/dev/null)" = active ] || { sleep 5; [ "$(systemctl is-active "$SERVICE" 2>/dev/null)" = active ] || return 1; }
    published "$since" quiet > /dev/null 2>&1; rc=$?
    if [ $rc = 0 ]; then break; fi
    # mainnet is there: the slower clusters get two more minutes, then only a note
    if [ $rc = 2 ]; then
      [ -n "$main_since" ] || main_since=$SECONDS
      [ $((SECONDS - main_since)) -lt "${SONDA_UPDATE_GRACE:-120}" ] || break
    fi
  done
  SINCE=$since
  [ "$rc" = 0 ] || [ "$rc" = 2 ]
}

worker() {
  local mode=$1 old=$2 new=$3 c
  trap '' HUP
  OLD7=$(short "$old"); NEW7=$(short "$new"); SUMMARY=""; WHY=""; TMP=""; SINCE=0
  trap finish EXIT
  exec 9> "$RUN/lock"; flock -n 9 || fail "another update holds the lock"

  step "1/3 rehearsal in a temporary copy"
  TMP=$(mktemp -d) && mkdir "$TMP/repo" || fail "no temporary folder"
  git -C "$REPO" archive "$new" | tar x -C "$TMP/repo" || fail "cannot unpack $NEW7"
  # the analyzer keeps this file up to date by itself, so the rehearsal starts from the live copy
  git -C "$REPO" diff --quiet HEAD -- analyzer/geo_overrides.yaml || cp "$REPO/analyzer/geo_overrides.yaml" "$TMP/repo/analyzer/"
  "$PY" -m py_compile "$TMP"/repo/analyzer/*.py "$TMP"/repo/automation/*.py || fail "the code does not compile" "Nothing was changed."
  for c in run_sonda timeseries telegram vote_watch pq_watch geo_watch epochs; do   # what the service loads at its start
    [ ! -f "$TMP/repo/automation/$c.py" ] || (cd "$TMP/repo/automation" && "$PY" -c "import $c") \
      || fail "$c.py does not load" "Nothing was changed."
  done
  say "  compiles and loads"
  for c in $SMOKE; do
    rehearse "$c" || fail "the rehearsal on $c did not pass" "Nothing was changed, the service runs the old version."
  done

  step "2/3 switch to $NEW7 and restart"
  if [ "$mode" = back ]; then git -C "$REPO" reset -q --keep "$new"; else git -C "$REPO" merge -q --ff-only "$new"; fi \
    || fail "git could not switch to $NEW7" "Nothing was changed."
  if ! git -C "$REPO" diff --quiet "$old" "$new" -- automation/pools_fetch.py; then
    if (cd "$REPO/automation" && "$PY" pools_fetch.py --config "$CONFIG" --only jito,shinobi,solstrategies,jpool_perf,jagpool,stake > "$RUN/pools.log" 2>&1); then say "  pool cache refreshed"
    else say "  pool cache not refreshed, the service will try again in 30 minutes"; fi
  fi
  say "  restarting (the current cycle is allowed to finish, up to 3 minutes)"

  if restart_and_check; then
    step "3/3 the service publishes data of the new version"
    published "$SINCE" final
    [ "$mode" = back ] || echo "$old" > "$RUN/previous"
    SUMMARY="Service $(systemctl is-active "$SERVICE"), new data is published."
    RESULT=ok
    say ""; say "DONE: $OLD7 -> $NEW7"
    return 0
  fi

  say "  no good data after the restart, going back to $OLD7"
  journalctl -u "$SERVICE" -n 8 --no-pager 2>/dev/null | sed -E 's/((api-key|key|token)[= ])[^& ]+/\1***/g' | cut -c1-160
  c=$WHY
  if git -C "$REPO" reset -q --keep "$old" && restart_and_check; then
    SUMMARY="Back on $OLD7, service $(systemctl is-active "$SERVICE")."
  else
    SUMMARY="Now on $(short HEAD), service $(systemctl is-active "$SERVICE" 2>/dev/null). LOOK AT IT."
  fi
  say "  $SUMMARY"
  fail "$c"
}

main() {
  case "${1:-}" in
    "")       start forward ;;
    --back)   start back ;;
    --log)    cat "$LOG" ;;
    --watch)  shift
              [ -f "$REPO/automation/heartbeat.py" ] || die "update first: ~/sonda-update"
              exec "$PY" "$REPO/automation/heartbeat.py" --config "$CONFIG" "$@" ;;
    --worker) shift; worker "$@" ;;
    *)        say "options: --back  go to the version before the last update,  --log  show the last run,  --watch  the outside watch" ;;
  esac
}
main "$@"; exit $?   # one line, so that bash never reads the file again after this point
