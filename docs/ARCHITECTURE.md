# How SONDA is built, and how to run it

What runs when, which program does what, and what it takes to run all of it. What the figures mean is in [METHODS.md](METHODS.md), which file has them in [DATA.md](DATA.md). One scan of a cluster takes no server: [Quick Start](../README.md#quick-start).

- [Real-time pipeline](#real-time-pipeline)
- [Repository Layout](#repository-layout)
- [Full production automation](#full-production-automation)
- [API keys](#api-keys)
- [Cluster rollback detection](#cluster-rollback-detection)
- [API cache TTL strategy](#api-cache-ttl-strategy)
- [Historical data collector](#historical-data-collector)
- [Production Status](#production-status)

---

## Real-time pipeline

```
run_sonda.py (systemd)
    │
    ├── Worker [mainnet-beta]            60s interval
    ├── Worker [testnet]                 300s interval
    ├── Worker [devnet]                  300s interval
    └── Worker [alpenglow-community]     60s interval
            │
            ▼
        Each worker cycle:
        ┌─────────────────────────────────────────┐
        │  1. analyzer/solana_analyzer.py         │
        │     ├── Gossip + validators (Solana CLI)│
        │     ├── Genesis hash, features          │
        │     ├── BLS pubkeys, validator age      │
        │     ├── External APIs (BAM, DZ, etc.)   │
        │     ├── 4-source geolocation engine     │
        │     └── Write snapshot JSON (~6MB)      │
        │                                          │
        │  2. automation/split_snapshot.py        │
        │     └── The files of current/<cluster>/ │
        │                                          │
        │  3. automation/r2_upload.py             │
        │     └── Push to data.sonda.network      │
        │                                          │
        │  4. automation/timeseries.py            │
        │     ├── Diff against previous state     │
        │     ├── Record node_changes, ip_changes │
        │     ├── Detect cluster rollback         │
        │     └── Record epoch snapshot on wrap   │
        │                                          │
        │  5. telegram.py, network_events.py      │
        │     └── Private bot, public channel     │
        └─────────────────────────────────────────┘
```

What does not belong into every cycle runs at its own pace, so that a slow answer from outside holds up nothing:

| When | What |
|---|---|
| Every 20 seconds | Who votes, and whose votes do not reach which leader: `vote_watch.py` |
| Every minute, every 5 minutes | Post-quantum signatures, the money for the admission tickets, whether the Foundation has moved the stake of its program: `pq_watch.py`, `ticket_watch.py`, `program_stake.py` |
| All the time, slowly | Every address is measured again once a week: `geo_watch.py`, `geo_route.py` |
| Every 10 minutes | Who gives a snapshot, who makes blocks without an account for tips: `snapshot_watch.py`, `tip_watch.py` |
| Every hour | Pictures of links, what providers announce, the calendars, the lists of upgrades: `link_cards.py`, `provider_notices.py`, `calendar_feed.py`, `upgrades.py` |
| Every 6 hours | The rules of the Jito pool and the series of every validator, from the chain: `steward_rules.py`, `validator_series.py` |
| Every day, every week | Copies of the database, logos: `timeseries.py`, `validator_logos.py`, `dc_logos.py` |
| Once an epoch | Trends, moves, outages, weeks, timelines, feeds, tables, what a block brings, who is still there, what the way costs, how the Foundation has judged its program: `epochs.py` and the modules that it calls, `source_watch.py`, `pace_watch.py`, `program_watch.py` |

## Repository Layout

```
sonda/
├── analyzer/                       Core network analysis pipeline
│   ├── solana_analyzer.py          Real-time snapshot collector
│   ├── validator_age.py            Validator age (JIP-25) from on-chain data
│   ├── upgrades.py                 What is about to be switched on, and whose software is ready for it
│   ├── proposals.json              On which day every proposal (SIMD) was written
│   ├── solana_history.py           Historical geo data collector
│   ├── endpoints.yaml              Infrastructure endpoint configuration
│   ├── dc_overrides.yaml           Hosting provider registry (names, sites, status pages)
│   ├── metros.yaml                 Large cities with their suburbs and data center towns
│   ├── network_names.yaml          Network names in epochs recorded before December 2026
│   ├── geo_overrides.yaml          DZ-verified location overrides
│   ├── geo_measured.yaml           Locations measured by ping and checked by hand
│   ├── proven_places.py            Where a node stands that does not answer to ping
│   ├── stake_sources.py            On how few decisions the stake hangs: the Foundation, pools, all others
│   ├── delegation_program.py       What the delegation program of the Foundation asks for, and who passes
│   ├── unheard.py                  Which leaders do not get whose votes
│   ├── second_server.py            Which server of a validator is its spare one, and on which it runs
│   ├── bam_registry.py             Where the BAM nodes are, and which software finds them after 1 February 2027
│   ├── steady.py                   Has a validator ever raised its commission, and was it offline lately
│   ├── shared_fate.py              How much of the stake would go dark together
│   └── README.md                   Detailed usage and reference
│
├── automation/                     Orchestration and pipeline glue
│   ├── run_sonda.py                Multi-cluster orchestrator (systemd entry point)
│   ├── run_once.py                 Single-cluster pipeline for testing
│   ├── split_snapshot.py           Splits 5MB snapshot into per-role files
│   ├── split_history.py            Splits history into per-validator files
│   ├── r2_upload.py                Cloudflare R2 upload (multi-mode)
│   ├── timeseries.py               SQLite state tracking, event detection
│   ├── epochs.py                   Trends, moves, records and the archive of epochs
│   ├── provider_series.py          Every hosting provider, epoch by epoch
│   ├── weeks.py                    What has changed on mainnet in a week
│   ├── timeline.py                 What has happened to every validator, and a feed for each of them
│   ├── host_feeds.py               What happens at every hosting provider, as a feed
│   ├── release_history.py          How fast the stake moves to a new release, how ready it was for every feature
│   ├── past_from_chain.py          Where validators stood from May 2024 to April 2026, rebuilt once from the chain
│   ├── past_from_records.py        Where validators stood from May 2021 to May 2024, from public records of that time
│   ├── past_outages.py             When a whole place lost votes together before SONDA watched, from vote credits
│   ├── past/                       The results of these three, of after_move.py, survival.py and what_followed.py
│   ├── announced.json              What providers said about outages before December 2026, by hand
│   ├── departures.py               When validators leave a provider in a hurry
│   ├── skipped_slots.py            When mainnet is alive and yet skips its blocks
│   ├── endpoint_history.py         When block engines, BAM nodes and entrypoints did not answer
│   ├── validator_logos.py          Our own copies of the logos that validators publish
│   ├── link_cards.py               The picture that a link to a validator or a provider shows in a messenger
│   ├── link_cards_files/           Its fonts, flags and map, with their licenses
│   ├── index_now.py                Tells search engines which pages of the site have changed, once an epoch
│   ├── provider_notices.py         What hosting providers say about their own work and troubles, once an hour
│   ├── notices_by_hand.json        What such a notice means for a validator, where the provider does not say it
│   ├── calendar_feed.py            What comes next on Solana, as a calendar to subscribe to
│   ├── datasets.py                 The whole history as tables, for spreadsheets and notebooks
│   ├── cities.json                 Where every city of moves.json is on the map
│   ├── vote_watch.py               Missed votes and share in finalization, every 20 s
│   ├── ticket_watch.py             Who can pay the admission ticket of the next epochs
│   ├── tip_watch.py                Who makes blocks without an account for tips
│   ├── pq_watch.py                 Post-quantum signatures in recent blocks
│   ├── geo_watch.py                Locations of validators proven by ping
│   ├── geo_route.py                Where ping does not reach: what the names of the last routers say
│   ├── cloud_regions.py            In which region Amazon and Google keep an address, by their own lists
│   ├── snapshot_watch.py           How to join a cluster today: shred version, who gives a snapshot
│   ├── source_watch.py             How much of the stake the Foundation and the pools gave since May 2024
│   ├── stake_flow.py               How much stake comes and goes in the whole network, epoch by epoch
│   ├── pace_watch.py               How fast the chain runs, and what the way between its leaders costs
│   ├── program_watch.py            How the Solana Foundation has judged the validators of its delegation program
│   ├── program_stake.py            Where the stake of that program is right now, and when it was moved
│   ├── pools_fetch.py              Stake pool ranks and on-chain pool stake
│   ├── wiz_days.py                 The average of 30 days, by which the pool of SOL Strategies chooses
│   ├── pool_files.py               The same as a small file for each of the pools with a public ranking
│   ├── validator_series.py         Stake and performance of every validator, epoch by epoch, from the chain
│   ├── after_move.py               What validators earned before and after every move since May 2024
│   ├── block_income.py             What a leader slot brings, by place and by software
│   ├── earnings.py                 Does a validator pay for its admission ticket, and out of what
│   ├── income.py                   The same epoch by epoch, source by source, with the subsidy of Jito
│   ├── identities.py               A validator that changes its identity is still the same validator
│   ├── pool_fees.py                What the stake pools charge a validator for their stake
│   ├── doublezero_pay.py           What DoubleZero pays for the blocks of a validator, and whose money waits for an address
│   ├── doublezero_feeds.py         How many send to every feed of DoubleZero and how many take it, epoch by epoch
│   ├── survival.py                 Who is still there after 90, 180 and 365 days, by stake and by place
│   ├── what_followed.py            What became of the stake after a move, a new commission or an outage
│   ├── update_cost.py              How long validators are offline when they update, with a spare server and without
│   ├── series_upload.py            Many small files to R2, only those that have changed
│   ├── steward_rules.py            Rules of the Jito stake pool, repeated from the chain
│   ├── outage_from_credits.py      An outage counted from vote credits, for the time before SONDA saw it
│   ├── dc_logos.py                 Hosting provider logos
│   ├── logo_tile.py                A tile for logos that the dark or the light theme would swallow
│   ├── telegram.py                 Public and debug bot notifications
│   ├── network_events.py           What the public channel is told: when something begins and when it is over
│   ├── events_feed.py              The same messages as Atom and JSON Feed
│   ├── heartbeat.py                Signal for an outside watch that notices when SONDA is silent
│   ├── diagnose_geo_cache.py       By hand: what the cache of locations holds and what it costs
│   ├── test_features_rpc.py        By hand: feature gates read over RPC, next to what the CLI says
│   ├── generate_dc_overrides_template.py  By hand: a draft for networks that dc_overrides.yaml does not know
│   ├── update.sh                   One-command server update with rehearsal and rollback
│   ├── config.example.yaml         Configuration template
│   └── README.md                   Configuration and operation guide
│
├── systemd/                        Service definitions
│   ├── sonda.service               systemd unit (multi-worker orchestrator)
│   ├── sonda-logrotate             Log rotation config
│   └── README.md                   Installation and troubleshooting
│
├── docs/DATA.md                    Which public file has what, and what its fields mean
├── docs/FIELDS.md                  The snapshots field by field
├── docs/METHODS.md                 How everything is counted, and what has come out
├── docs/ARCHITECTURE.md            This page
├── examples/                       A notebook that draws five years of Solana from the public tables
├── tests/                          What SONDA says, checked against small networks where the answer is known
├── requirements.txt                Python packages
├── .github/workflows/tests.yml     Runs the tests on every push
├── .githooks/pre-commit            Blocks accidental secret commits
├── .gitignore                      Protects config.yaml with real keys
├── CHANGELOG.md                    What has changed for those who use SONDA
├── CITATION.cff                    How to cite it
├── LICENSE                         MIT
└── README.md                       What SONDA is
```

`sonda_data/` (snapshots, SQLite, history, R2 staging) lives separately at `/home/solya/sonda_data/` on the production server. Not part of this repository.

## Full production automation

For a continuously-running, multi-cluster, R2-publishing, Telegram-alerting deployment:

```bash
# 1. Set up directories
mkdir -p ~/sonda_data/{snapshots,backups,current,history,imports}
mkdir -p ~/sonda/automation/logs

# 2. Configure
cp automation/config.example.yaml automation/config.yaml
nano automation/config.yaml   # Fill in API keys, R2 credentials, Telegram tokens

# 3. Install systemd service (one-time)
sudo ln -s ~/sonda/systemd/sonda.service /etc/systemd/system/sonda.service
sudo cp ~/sonda/systemd/sonda-logrotate /etc/logrotate.d/sonda
sudo chown root:root /etc/logrotate.d/sonda
sudo systemctl daemon-reload
sudo systemctl enable sonda.service

# 4. Enable pre-commit hook (one-time, after cloning)
git config core.hooksPath .githooks

# 5. Start
sudo systemctl start sonda.service
journalctl -u sonda.service -f

# 6. Update later: rehearsal on a copy, restart, automatic way back if the new version publishes nothing
bash automation/update.sh
```

Detailed operational instructions: [`systemd/README.md`](../systemd/README.md), [`automation/README.md`](../automation/README.md).

## API keys

| Service | Required for | Free tier |
|---|---|---|
| [DB-IP](https://db-ip.com/) | Primary geo + ASN lookup | 1K lookups/day on free tier (paid Starter plan: 10K/day with Extended API) |
| [IPInfo](https://ipinfo.io/) | Secondary geo verification | 50K lookups/month |
| GeoJS | Tertiary geo (no key needed) | Unlimited |
| ip-api | Discrepancy resolution (no key needed) | 45 req/min |
| RIPE Stat | ASN name lookup (no key needed) | Unlimited |
| [Cloudflare R2](https://cloudflare.com/products/r2/) | Public data hosting (automation only) | 10 GB of storage and 1M writes a month, SONDA needs about 0.7M |
| [Helius](https://helius.dev/) | Recommended mainnet and devnet RPC (automation) | 1M credits/month on free tier, SONDA needs about 0.65M; the public RPC takes over when they run out |
| [Telegram BotFather](https://t.me/BotFather) | Notification bots (automation only) | Free |

## Cluster rollback detection

The `alpenglow-community` cluster is restarted from a new genesis or from a snapshot whenever its tests need it. SONDA's timeseries layer distinguishes three rollback types using `genesis_hash`, `epoch`, and `slot`:

| Scenario | Signal | Response |
|---|---|---|
| **Regenesis** | genesis_hash changed | Skip all comparisons, warn |
| **Epoch rollback** | Same genesis, lower epoch | Skip epoch comparison, warn |
| **Slot rollback within epoch** | Same genesis, same epoch, lower slot | Info-level log |

The same logic protects other clusters from incorrect epoch summaries during rare restart events.

## API cache TTL strategy

Not all data changes at the same rate. SONDA caches intelligently.

| Source | TTL | Rationale |
|---|---|---|
| Gossip, Validators, Epoch | Always fresh | Core monitoring, never cached |
| DZ devices, users, multicast | 5 min | Three clusters share one source |
| BAM validators, nodes | 2 min | Fast-changing connections |
| Trillium | 30 min | Updates several times per epoch |
| Rakurai | 1 hour | Validator list changes slowly |
| BAM IBRL, stake | 1 hour | IBRL appears an hour after the epoch ends; two epochs behind, and the same score is counted from Trillium |
| Stake pools | 30 min | Pools rescore from several times per epoch to once in ten epochs |
| validator-info | 15 min | On-chain names, sites and icons |
| Geolocation | 7 to 30 days | Adaptive TTL with jitter, separate SQLite DB |
| SFDP epoch data | Permanent | Historical data, never changes |

## Historical data collector

For per-validator location history back to epoch 196 (2021):

```bash
mkdir -p ~/sonda_data/imports
cd ~/sonda_data/imports

# Initial collection for mainnet (takes around 6 hours, resumable)
python3 ~/sonda/analyzer/solana_history.py \
    --cluster mainnet-beta \
    --dbip-key YOUR_DBIP_KEY \
    --ipinfo-token YOUR_IPINFO_TOKEN

# Resume after interruption (Jito phase re-fetches in 40s, SFDP continues from checkpoint)
python3 ~/sonda/analyzer/solana_history.py --resume

# Incremental update later (add new epochs, preserve all SFDP data)
python3 ~/sonda/analyzer/solana_history.py --update --dbip-key YOUR_KEY
```

See [`analyzer/README.md`](../analyzer/README.md) for the full collection-to-R2-upload workflow.

## Production Status

| Component | Status | Notes |
|---|---|---|
| Real-time analyzer | Live | Running every 60s (mainnet, alpenglow-community), 300s (testnet, devnet) |
| Historical collector | Complete | Initial pull done April 2026; re-runnable for gap fills |
| Multi-source geolocation | Live | DB-IP Starter plan + IPInfo + GeoJS + ip-api |
| Proven locations | Live | All clusters, every address once a week: ping, neighbours, routers, the lists of the providers |
| Upgrades, joining a cluster | Live | All clusters, in the public JSON |
| Notices of hosting providers | Live | Five providers with almost two thirds of the stake, every hour |
| Cluster rollback detection | Live | Three-type detection deployed May 2026 with Alpenglow integration |
| BLS pubkey tracking | Live | All clusters |
| Validator age, stake pool ranks | Live | Age on all clusters, pool ranks on mainnet |
| Missed votes, share in finalization | Live | All clusters, in the public JSON |
| Trends, moves, archive of epochs | Live | Trends for every epoch since May 2021, places and moves of every validator since May 2024, full snapshots since December 2026 |
| Tables, feeds, calendar | Live | [`datasets/`](DATA.md#tables-for-spreadsheets-and-notebooks), `feeds/`, `events.xml`, `calendar.ics` |
| Shared fate, time offline, checks | Live | All clusters, in the public JSON; record of commission on mainnet |
| systemd service | Live | 4 workers, auto-restart, daily log rotation |
| Cloudflare R2 publishing | Live | data.sonda.network, public read |
| Telegram notifications | Live | [SONDA Network Events](https://t.me/sonda_network_events): outages of hosts, halts, new rules, one message per epoch; debug bot (private) |
| Tests | On every push | [`tests/`](../tests), Python 3.10 and 3.13 |
| Public dashboard | Live | [sonda.network](https://sonda.network), all 4 clusters: validators, hosting providers, history, outages, endpoints, where to run a node, the Jito stake pool |
