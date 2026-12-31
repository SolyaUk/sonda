# automation/

Orchestration layer: runs the analyzer for every cluster on intervals, processes
output, uploads to R2, sends Telegram alerts.

## Files

### Orchestrator
- **`run_sonda.py`**: main process. Reads config, spawns worker threads
  per cluster. Each worker on its own interval runs: analyze, split,
  upload, record, telegram. Started by systemd, NOT meant to be run
  by hand in production.
- **`run_once.py`**: diagnostic. Runs the full pipeline once for one
  cluster and exits. Useful for testing changes before restarting service.

### Watchers (threads of the orchestrator)
- **`vote_watch.py`** - one `getVoteAccounts` call every 20 seconds per cluster.
  Counts missed votes and the share in finalization of every validator from the
  rewards that the network pays for votes. The method is described in the file.
- **`ticket_watch.py`** - who can pay for the next epochs. Reads the first block of
  every epoch, where the admission ticket is taken from the vote accounts and the
  commission on inflation comes in, and the balances every half an hour.
- **`pq_watch.py`** - reads the newest blocks once a minute on clusters with
  version 2 transactions and counts post-quantum signatures.
- **`geo_watch.py`** - one thread for all clusters. Proves the location of every
  validator by ping from [Globalping](https://globalping.io/) probes, 230 tests an
  hour, the largest stake first; the first round takes about two days, then every
  address is measured again once a week. When ping proves nothing, it traces the
  route and reads the names of the last routers (`geo_route.py`), or asks the lists
  of Amazon and Google (`cloud_regions.py`). Corrected locations go to the debug bot.
- **`snapshot_watch.py`** - how to join a cluster today: its shred version, and which
  nodes give a snapshot, asked every ten minutes without downloading anything. It
  publishes `current/<cluster>/snapshots.json` itself, and tells the debug bot when
  the shred version changes, that is when the cluster was restarted.

- **`source_watch.py`** - how much of the stake of mainnet the Foundation and the pools gave. The analyzer
  keeps the figures of Trillium for every epoch that ends, in `sonda_data/stake_sources/`, also
  what the blocks of every validator brought; this
  thread fetches the epochs that are missing, one request every four minutes, about eleven hours
  the first time, and publishes `stake_sources.json`, `after_foundation.json` and, by **`block_income.py`**,
  `block_income.json` (what a leader slot brings, by place and by software) in `epochs/mainnet-beta/`. So does
  **`earnings.py`** with `earnings.json`: does a validator pay for its admission ticket. What the chain says about that is
  kept by `validator_series.py` in `sonda_data/series/paid.json`. **`income.py`** keeps the epochs apart: a file for every
  validator, `income/<vote>.json`, and `income.json` for all of them. It also asks the open API of Jito for the subsidy for
  BAM, an epoch at a time, and keeps the answers in `sonda_data/income/`. **`pool_fees.py`** adds what the stake pools charge
  for their stake: every three hours one question to the chain, where a bill of the auction of Marinade stands for three
  days, and per epoch one file of The Vault and one answer of Marinade Select, kept in `sonda_data/pool_fees/`. The first time
  it reads all epochs of Select, about five minutes. The auctions of the past are in `past/pool_fees.json.gz`.

- **`program_stake.py`** - what the Solana Foundation does with the stake of its delegation program. One small question every
  five minutes; the accounts, one request for all of them, only when the key that delegates has signed something. The first
  node asked is the open one of the Foundation, so it costs none of our own credits. Writes `sonda_data/program/stake.json`
  for the analyzer and keeps how every epoch ended in `sonda_data/program/stake/`. By hand: `python3 program_stake.py`.

- **`pace_watch.py`** - how fast mainnet and testnet run, and how much longer a turn lasts when its leader stands far from
  most of the stake. It asks one block in 200 for its time, eight small requests in two minutes, keeps every epoch in
  `sonda_data/watch/pace/<cluster>/` (170 KB) and publishes `epochs/<cluster>/pace.json` itself.

They write to `sonda_data/watch/`; the analyzer adds the numbers to the snapshot.
A failure there never stops the workers. `watch: false` in a cluster's config
turns all but `geo_watch.py` off for it, `geo_watch: false`, `snapshot_watch: false`,
`source_watch: false` and `pace_watch: false` at the top level these four. The first ones can be run by hand and then write nothing:

```bash
python3 vote_watch.py --config config.yaml --cluster testnet --minutes 3
python3 ticket_watch.py --config config.yaml --cluster mainnet-beta
python3 pq_watch.py --config config.yaml
python3 geo_watch.py --ip 64.130.37.11 --at 50.11,8.68
python3 snapshot_watch.py --config config.yaml --cluster testnet
```

### Pipeline steps (called by orchestrator)
- **`split_snapshot.py`**: splits the full snapshot JSON (5+ MB) into
  5 smaller cluster-specific files (`network_summary.json`, `validators.json`,
  `rpc.json`, `infrastructure.json`, `cards.json`, on mainnet also `check.json`, `jito.json` and `jagpool.json`) for frontend consumption.
- **`r2_upload.py`**: uploads split files to Cloudflare R2 bucket
  (`sonda-data`, exposed via `data.sonda.network`).
- **`timeseries.py`**: analyzes the snapshot against historical state
  in SQLite (`/home/solya/sonda_data/timeseries.db`). Records changes
  (node_changes, ip_changes), tracks cluster_state (genesis_hash, slot)
  for rollback detection, builds epoch summaries when epoch wraps.
- **`epochs.py`** - after a start and at the beginning of every epoch. Writes
  `trends.json` (stake by continent, country, provider, city and client, concentration,
  adoption, shared fate), `moves.json` (where every validator was, when it moved,
  with how much stake; the coordinates of the places come from **`cities.json`**, a new
  city takes them from the validators that stand there), `outages.json` (validators of one provider that went dark
  together, steadiness of every place) and `record.json` (time offline, changes of commission;
  the analyzer puts the short form on every validator) from the database, archives
  the last full snapshot of the finished epoch, uploads all of it to
  `epochs/<cluster>/`. On mainnet it reads the ValidatorHistory account of every
  new validator once. The years before our own snapshots, May 2024 to April 2026, are in
  **`past/`**, rebuilt once from the chain by **`past_from_chain.py`**; common outages of that time by **`past_outages.py`**.
  The first one also needs what is proven by ping: `--watched` with a copy of `watch/geo.json` from the server.
  **`past_from_records.py`** did the same for May 2021 to May 2024 from three repositories in which others had written down the
  stake and the places of that time.
  What a provider wrote about an outage comes from `provider_notices.py`; for a provider that it does not read, add the notice to
  **`announced.json`** by hand: `start` is the start of the event in `outages.json`. **`provider_series.py`** adds a small file for every hosting
  provider, epoch by epoch, and **`series_upload.py`** sends only what has changed. **`release_history.py`** (mainnet)
  adds `releases.json`: how fast the stake moves to a new release and how ready it was for every feature gate.
  **`weeks.py`** (mainnet) adds `week.json` and `weeks/`: who came, left, moved or changed the commission in a week.
  **`timeline.py`** (mainnet) writes down what has happened to every validator, one line for each event, into
  `timeline/<vote>.json` and as a feed into `feeds/<vote>.xml`. Its warnings (tickets that cannot be paid, a rule that the
  software does not know, a place in the Jito pool that would be lost, work of the provider) are kept in `timeline_notes.json`, they
  cannot be made again.
  **`survival.py`** (mainnet) writes `survival.json`: who still votes 90, 180 and 365 days after the first epoch of a month, by
  stake and by place. The months before April 2026 are in `past/`, made by hand from the accounts of `past_from_chain.py`.
  **`datasets.py`** (mainnet) writes all of it once more as eleven CSV tables into `datasets/`, with an index that explains
  every column. By hand, without an upload: `python3 datasets.py --data ~/sonda_data --out DIR`.
- **`after_move.py`** - used by `validator_series.py` once an epoch, mainnet. What every validator earned
  by voting before and after each of its moves, and those that stayed for comparison, into `after_move.json`
  and `after_move_cases.json` in `epochs/mainnet-beta/`. The moves until 13 December 2026 (epoch 1113) are in `past/`.
- **`what_followed.py`** - by hand, now and then. What became of the stake after a move, a change of commission or
  an outage, next to peers that did nothing. The result is kept in `past/` and published by `epochs.py`.
- **`pools_fetch.py`** - every 30 minutes, mainnet. Ranks, funded places and stake of
  Jito, xSHIN, SOL Strategies, JPool and JagPool into `pools_cache.json`. What a pool keeps
  on chain is read from the chain: the scores and shares of Jito come from the
  account of its steward program, the stake of all four from their validator lists.
  Every six hours it also applies the rules of the steward itself
  (**`steward_rules.py`**): why a score is zero, who keeps a place at the next scoring,
  and the smallest change that gives a place to the others (`jito.json`).
- **`validator_logos.py`** - once a day. Loads the logos that validators publish in
  their validator-info, turns them into 96x96 PNG and uploads them to
  `assets/validators/`, so that a visitor's browser does not have to ask 275
  hosts of strangers. Private addresses, unusual ports, large and slow answers
  are refused. A copy of up to 304x304 stays on the server for the next step.
- **`link_cards.py`** - every hour. Draws the picture that a messenger shows with a link
  to a validator or a provider, from the published files and our copies of the logos, and
  uploads it to `og/<cluster>/`. Only what has changed is drawn again: about 1500 pictures
  and two minutes the first time, a few seconds after that. Needs Pillow 8.2 or newer.
- **`index_now.py`** - every hour, speaks once an epoch. One request to
  [IndexNow](https://www.indexnow.org) with the pages of the site that have changed,
  so that search engines come to look. The key is public: it lies in the root of the site.
- **`provider_notices.py`** - every hour. Reads the status pages of the providers with most of the stake (`PAGES` at the top
  of the file) and writes `notices.json`. `python3 automation/provider_notices.py --config automation/config.yaml --print`
  shows what it finds without writing anything. What a notice means for a validator, where the provider does not say it, goes
  by hand into **`notices_by_hand.json`** under the id of the notice; it disappears with the notice. Everything seen once stays
  in `sonda_data/notices/seen.json`: do not delete it, the pages forget.
- **`calendar_feed.py`** - every hour. What comes next as `calendar.ics`, one file for each cluster and one with the next
  epochs of mainnet, and as `calendar.json` for the site: the schedule of the Agave releases that `upgrades.py` has read, rules that
  open with the next epoch, the next scoring of the Jito pool. Only what has changed is sent. `--print` shows it and writes nothing.
- **`telegram.py`**: sends messages to the debug bot (private) and to the public
  channel, based on `config.yaml` settings.
- **`network_events.py`** - what the public channel
  ([t.me/sonda_network_events](https://t.me/sonda_network_events)) is told: a cluster that
  stands or skips its blocks (**`skipped_slots.py`**), validators of one provider that go
  dark together or leave it in a hurry (**`departures.py`**), stake that does not vote,
  endpoints that do not answer, new rules of the protocol. One message when it begins and
  one when it is over, and once an epoch how mainnet is doing. The rules were played back
  over seven months of our own records: some 170 messages, where the thresholds before
  them gave 1,900.
- **`events_feed.py`** - the same messages as files, for those who do not read Telegram:
  `events.xml` (Atom; in Slack: `/feed subscribe https://data.sonda.network/events.xml`)
  and `events.json` (JSON Feed).

### Outside watch
- **`heartbeat.py`** - a server that is down cannot say so. After every publication of
  mainnet it calls an address at [healthchecks.io](https://healthchecks.io); when the
  calls stop, that service writes to Telegram, WhatsApp or by mail. Set it with
  `~/sonda-update --watch https://hc-ping.com/<uuid>`, look with `~/sonda-update --watch`,
  stop with `~/sonda-update --watch off`. The address stays on the server.

### Updating
- **`update.sh`** - updates a running deployment from GitHub with one command,
  see [Updating the server](#updating-the-server).

### Utilities
- **`split_history.py`**: one-time tool that split historical validator
  data (from `solana_history.py` output) into per-validator files. Already
  ran; kept for archival reference.
- **`diagnose_geo_cache.py`**: debugging tool. Inspects geo cache state,
  shows hit/miss patterns, recent failures.

### Config
- **`config.example.yaml`**: template with placeholders.
- **`config.yaml`**: real config (NEVER committed, lives only on server).
  Copy from example and fill in API keys, R2 credentials, Telegram tokens.

## First-time setup

```bash
cd /home/solya/sonda/automation
cp config.example.yaml config.yaml
nano config.yaml
# Fill in:
#   - api_keys.dbip_key (your DB-IP key)
#   - api_keys.ipinfo_token (your IPInfo token)
#   - r2.* (Cloudflare R2 credentials)
#   - telegram.* (bot tokens and chat IDs)
#   - clusters.*.rpc_url (if different from defaults)
```

Then install the systemd unit (see `../systemd/README.md`).

## Updating the server

First time (it also creates the shortcut `~/sonda-update`):

```bash
git -C ~/sonda fetch -q && bash <(git -C ~/sonda show origin/main:automation/update.sh)
```

After that:

```bash
~/sonda-update          # update to the newest commit on GitHub
~/sonda-update --back   # return to the version before the last update
~/sonda-update --log    # show the last run
```

What it does: compares the server with GitHub, compiles the new code and runs
the new analyzer for devnet and mainnet in a temporary copy, and only then moves
the repository forward and restarts the service. If the service does not publish
data made by the new version, it goes back to the previous commit and restarts
again. The update runs in the background, so a lost connection does not stop it:
the same command shows it again, and the result comes to the debug bot.

It stops before touching anything if a file changed on the server is also part of
the update. `analyzer/geo_overrides.yaml` is rewritten by the analyzer itself and
is not in the way.

## Configuration reference

See `config.example.yaml` for all available options. Key sections:

- **`clusters`**: per-cluster settings. Each cluster needs `interval`
  (seconds), `rpc_urls` (an ordered list, the first one that answers is used),
  `enabled` (boolean). Disabling a cluster makes the orchestrator skip its
  worker entirely.
- **`telegram.public_clusters`**: which clusters' events reach the
  public channel. Do NOT include `alpenglow-community` here.

## Critical: secrets management

`config.yaml` contains real API keys, R2 credentials, and Telegram bot
tokens. It MUST NOT be committed to git. Protection layers:

1. `.gitignore` blocks `automation/config.yaml` from being staged
2. `.githooks/pre-commit` checks staged content for obvious secret
   patterns (Telegram tokens, Helius API keys) and blocks commit
3. To install the pre-commit hook (one-time):
   ```bash
   cd /home/solya/sonda
   git config core.hooksPath .githooks
   ```

If you ever accidentally commit secrets:
1. Rotate ALL exposed secrets IMMEDIATELY (Helius, DB-IP, IPInfo, R2, Telegram)
2. Force-push corrected history (or accept it's public and rotate)
3. Github bots scan public repos for tokens within minutes

## Logs

- `/home/solya/sonda/automation/logs/run_sonda.log`: orchestrator log
- `journalctl -u sonda.service -f`: service-level log (same content)
- Per-cluster analyzer output:
  `/home/solya/sonda/automation/logs/analyze-{cluster}.log`
