# What the files contain

Everything that SONDA counts is public at `https://data.sonda.network/`, without a key. This page says which file has what, and what its fields mean; the snapshots have so many that they are in [FIELDS](FIELDS.md), one by one. How the figures are made and what they rest on: [METHODS](METHODS.md). What has changed lately: [CHANGELOG](../CHANGELOG.md).

| You want | Take |
|---|---|
| The state of a network now | [`current/mainnet-beta/network_summary.json`](https://data.sonda.network/current/mainnet-beta/network_summary.json), [its fields](FIELDS.md#the-summary-of-a-cluster); the same for `testnet`, `devnet` and `alpenglow-community` |
| Every validator in one line | [`current/mainnet-beta/cards.json`](https://data.sonda.network/current/mainnet-beta/cards.json), [its columns](FIELDS.md#cardsjson-every-validator-in-one-line) |
| Is a validator all right, for those who stake with it | [`current/mainnet-beta/check.json`](https://data.sonda.network/current/mainnet-beta/check.json), [its columns](FIELDS.md#checkjson-what-else-a-staker-asks), beside `cards.json` |
| Everything about every validator | [`current/mainnet-beta/validators.json`](https://data.sonda.network/current/mainnet-beta/validators.json), [its fields](FIELDS.md#the-record-of-a-node) |
| The history in a spreadsheet or a notebook | [eleven tables](#tables-for-spreadsheets-and-notebooks) |
| The history for a program | [`trends.json`, `past.json`, `past_2021.json`](#epochs-trends-moves-records-outages-endpoints-and-series) |
| What the operator of each validator should know today | [`current/mainnet-beta/todo.json`](https://data.sonda.network/current/mainnet-beta/todo.json) |
| What happens at one hosting provider | as a feed: `feeds/host/{slug}.xml`; epoch by epoch: `epochs/mainnet-beta/providers/{slug}.json` |
| What has happened to one validator | `epochs/mainnet-beta/timeline/{vote account}.json`, as a feed `feeds/{vote account}.xml` |
| What is happening to the network | [`events.json`](https://data.sonda.network/events.json), as a feed [`events.xml`](https://data.sonda.network/events.xml) |
| What comes next | [`calendar.json`](https://data.sonda.network/calendar.json), for a calendar [`calendar.ics`](https://data.sonda.network/calendar.ics) |

Good to know:

- **null means "not known"**, never zero. A source that has stopped is not published as if it were alive, see [How old a figure may be](METHODS.md#how-old-a-figure-may-be).
- Times are UTC. The end of a name says the unit: `_pct` percent, `_sol` SOL, `_lamports` lamports, `_min` minutes, `_ms` milliseconds.
- `current/` is written every minute for mainnet and `alpenglow-community`, every five minutes for testnet and devnet, and `check.json`, `jito.json`, `jagpool.json`, `sfdp.json`, `unheard.json` and `todo.json` every five minutes everywhere; `epochs/` at the beginning of every epoch.
- No key and no account: `curl`, `pandas.read_csv(address)`, a spreadsheet, everything may ask.
- Please name SONDA (https://sonda.network) as the source. The places of the servers contain data of [DB-IP](https://db-ip.com).

## Public data on Cloudflare R2

The automation pipeline publishes split files to `data.sonda.network` on every cycle.

```
data.sonda.network/
├── current/
│   ├── mainnet-beta/
│   │   ├── network_summary.json     ~160 KB (meta + metrics, no records)
│   │   ├── validators.json          ~4.4 MB, 600 KB on the way (~690 validators)
│   │   ├── rpc.json                 ~130 KB
│   │   ├── infrastructure.json      ~160 KB (DZ, BAM, Jito, Harmonic)
│   │   ├── cards.json               ~250 KB, 90 KB on the way: every validator in one line, for lists, previews and widgets
│   │   ├── check.json               ~180 KB, 50 KB on the way, mainnet only: what else somebody asks who stakes with one of them
│   │   ├── snapshots.json           ~5 to 40 KB, every ten minutes: how to join the cluster, who gives a snapshot
│   │   ├── jito.json                ~140 KB, mainnet only: who keeps a place in the Jito pool, the way in, when the stake of the others goes, and who is back before that
│   │   ├── todo.json                ~60 KB, what the operator of a validator should know today
│   │   ├── unheard.json             ~20 KB, which leaders do not get whose votes
│   │   ├── jagpool.json             ~25 KB, mainnet only: the validators of JagPool, where each stands and how that is known
│   │   ├── pools/{name}.json        ~50 to 180 KB, mainnet only: xshin, sol-strategies and jpool, whom the pool ranks where and what it has against somebody
│   │   └── sfdp.json                ~120 KB, mainnet only: the validators in the delegation program of the Foundation, and which of its rules they miss
│   ├── testnet/
│   ├── devnet/
│   └── alpenglow-community/
├── history/
│   ├── mainnet-beta/
│   │   ├── _index.json
│   │   └── {identity}.json          ~5 KB each, 787 files
│   ├── testnet/                     761 files
│   └── devnet/                      36 files (mostly empty)
├── epochs/
│   ├── mainnet-beta/
│   │   ├── trends.json              ~200 KB, one number per epoch since April 2026
│   │   ├── moves.json               ~350 KB, where every validator was and when it moved
│   │   ├── past.json                ~580 KB, the same as trends.json from May 2024 to April 2026
│   │   ├── past_2021.json           ~780 KB, the same from May 2021 to May 2024
│   │   ├── past_stays.json          ~280 KB, where every validator was from May 2024 to April 2026
│   │   ├── past_voted.json          ~135 KB, the epochs of that time in which every validator voted
│   │   ├── record.json              ~400 KB, outages and changes of commission
│   │   ├── releases.json            ~30 KB, mainnet only: how fast every release was taken, readiness for every feature gate
│   │   ├── outages.json             ~50 KB, common outages of a provider, steadiness of every place
│   │   ├── past_outages.json        ~60 KB, the same from December 2024 to May 2026, from vote credits (mainnet)
│   │   ├── departures.json          ~5 KB, mainnet only: the hours in which validators left a provider in a hurry, minute by minute
│   │   ├── stake_sources.json       ~20 KB, mainnet only: stake of the Foundation, of all pools together and of all others since May 2024
│   │   ├── after_foundation.json    ~60 KB, mainnet only: what became of the validators that the Foundation has left
│   │   ├── stake_flow.json          ~20 KB, mainnet only: how much stake comes and leaves in every epoch since May 2024
│   │   ├── closed_accounts.json     Mainnet only: vote accounts that had stake once and are closed today, to complete the past
│   │   ├── block_income.json        ~40 KB, mainnet only: what a leader slot brings, by place and by software
│   │   ├── earnings.json            ~65 KB, mainnet only: what an epoch brings to every validator, next to the price of its ticket
│   │   ├── income.json              ~65 KB, mainnet only: what the epochs since May 2024 have brought to all validators, by source and by stake
│   │   ├── income/{vote}.json       ~10 KB, mainnet only: the same for one validator, a row per epoch
│   │   ├── doublezero.json          ~5 KB, mainnet only: how many of the blocks arrive at DoubleZero, and what it pays for them month by month
│   │   ├── doublezero_feeds.json    ~10 KB, mainnet only: how many send to every feed of DoubleZero and how many take it, epoch by epoch
│   │   ├── after_move.json          ~15 KB, mainnet only: what validators earned before and after they moved, and those who stayed
│   │   ├── after_move_cases.json    ~340 KB, mainnet only: every single move since May 2024
│   │   ├── what_followed.json       ~10 KB, mainnet only: the stake 30, 90 and 180 days after a move, a change of commission or an outage
│   │   ├── survival.json            ~40 KB, mainnet only: how many validators are still there after 90, 180 and 365 days, by stake and by place
│   │   ├── updates.json             ~150 KB, mainnet only: what an update of the software costs, and the last ones of every validator
│   │   ├── week.json                ~20 KB, mainnet only: what has changed in the last seven days
│   │   ├── weeks/{year}-W{nn}.json  The same for every week from Monday to Monday since 27 April 2026; index.json is the list
│   │   ├── halts.json               ~15 KB, times when the cluster made no blocks, since April 2026, when mainnet skipped many, and the stake offline at the worst moment of every day
│   │   ├── unheard.json             Which leaders do not get whose votes, epoch by epoch, and since when
│   │   ├── pace.json                ~4 KB, mainnet and testnet: the time of a slot by epoch, and how much longer a turn lasts far from the stake
│   │   ├── endpoints.json           ~35 KB, availability of public endpoints by day, and their outages
│   │   ├── timeline/{vote}.json     ~3 KB, mainnet only: what has happened to a validator since May 2024, one line for each event
│   │   ├── series/{vote}.json       ~10 KB, stake, performance, commissions and places of a validator since May 2024
│   │   ├── providers/{slug}.json    ~10 KB, stake, validators, arrivals and time offline of a hosting provider since May 2024
│   │   ├── index.json               List of the archived snapshots
│   │   └── 5eykt4Us/epoch-N.json.gz Last full snapshot of epoch N
│   ├── testnet/
│   ├── devnet/
│   └── alpenglow-community/
├── events.xml, events.json          The last 100 messages of the public channel, as Atom and as JSON Feed
├── feeds/{vote}.xml                 The last 30 events of a validator of mainnet as Atom
├── feeds/host/{slug}.xml            The last 40 of a hosting provider: who came and left, common outages, announced work
├── datasets/*.csv                   The whole history as tables; index.json explains every column
├── notices.json                    What hosting providers say on their status pages: now, ahead, the last 60 days
├── calendar.ics, calendar.json      What comes next: releases, new rules, the scores of the Jito pool; also calendar/{cluster}.ics, calendar/epochs.ics, calendar/providers/{slug}.ics
├── assets/
│   ├── dc/AS<n>.png                 Logos of hosting providers
│   └── validators/<vote>.png        Logos of validators, 96x96; index.json says what could not be loaded and why
└── og/
    └── <cluster>/<vote>.jpg         The picture of a link to a validator, 1200x630; of a provider: providers/<slug>.jpg
```

## Tables for spreadsheets and notebooks

Written once an epoch, one row for one fact, UTF-8. [`datasets/index.json`](https://data.sonda.network/datasets/index.json) has the title, the number of rows, the time span and the meaning of every column of every table.

| Table | One row is | Since |
|---|---|---|
| [`network.csv`](https://data.sonda.network/datasets/network.csv) | an epoch: validators, stake, Nakamoto coefficients, shared fate, the centre of the stake | May 2021 |
| [`providers.csv`](https://data.sonda.network/datasets/providers.csv) | a hosting provider in an epoch | May 2021 |
| [`countries.csv`](https://data.sonda.network/datasets/countries.csv) | a country in an epoch | May 2021 |
| [`cities.csv`](https://data.sonda.network/datasets/cities.csv) | a city in an epoch | May 2024 |
| [`clients.csv`](https://data.sonda.network/datasets/clients.csv) | a validator client in an epoch | May 2024 |
| [`validators.csv`](https://data.sonda.network/datasets/validators.csv) | a validator today: place, proof of the place, stake, commissions, votes, income | today |
| [`validator_places.csv`](https://data.sonda.network/datasets/validator_places.csv) | a stay of a validator in one place | May 2024 |
| [`commissions.csv`](https://data.sonda.network/datasets/commissions.csv) | a change of a commission | May 2024 |
| [`outages.csv`](https://data.sonda.network/datasets/outages.csv) | validators at one provider that went dark together | December 2024 |
| [`halts.csv`](https://data.sonda.network/datasets/halts.csv) | a time when a cluster made no blocks | mainnet: its launch in 2020, the others: April 2026 |
| [`feature_gates.csv`](https://data.sonda.network/datasets/feature_gates.csv) | a new rule of the network, and how much of the stake was ready | May 2024 |

```python
import pandas as pd
url = "https://data.sonda.network/datasets/providers.csv"
providers = pd.read_csv(url)
providers.pivot(index="date", columns="provider", values="stake_pct")[["Amazon", "Hetzner", "TeraSwitch"]].plot()
```

A notebook that begins where this ends: [`examples/where_solana_stands.ipynb`](../examples/where_solana_stands.ipynb), [in the browser](https://colab.research.google.com/github/SolyaUk/sonda/blob/main/examples/where_solana_stands.ipynb).

In a spreadsheet: `=IMPORTDATA("https://data.sonda.network/datasets/network.csv")` in Google Sheets, or Data, From Web in Excel. Please name SONDA (https://sonda.network) as the source. The places contain [DB-IP](https://db-ip.com) Lite data, CC BY 4.0.

## Real-time snapshot (`solana_analyzer.py`)

`validators.json`, `rpc.json` and `infrastructure.json` have one record for each node of a cluster, `network_summary.json` has the figures of the whole cluster. **Every field of them is explained in [FIELDS.md](FIELDS.md)**; this page goes on with those that need an example. In short:

```json
// validators.json
{
  "meta": { "cluster": "mainnet-beta", "epoch": 1128, "timestamp": "2026-12-29T09:58:01+00:00", "count": 693 },
  "records": [{
    "identity_pubkey": "HwN6eoEe...", "vote_account": "HwcVgFSg...", "role": "validator", "client_type": "JitoBAM", "version": "4.5.2",
    "geolocation": { "country_code": "HK", "city": "Quarry Bay", "metro": "Hong Kong", "provider": "Amarutu", "asn": "AS206264",
                     "basis": "ping", "measured": { "rtt_ms": 1.8, "from": "Tsuen Wan", "networks": 2, "checked": "2026-12-25" } },
    "activated_stake_lamports": 152019100446044, "stake_percentage": 0.0365, "commission": 0.0, "delinquent": false,
    "uptime": { "online_90d_pct": 100.0, "offline_90d_min": 0 }, "shared_fate": { "pct": 1.3 }, "checks": { "votes": true, "passed": 5, "failed": 0 }
  }]
}

// network_summary.json
{
  "cluster": "mainnet-beta", "epoch": 1128, "timestamp": "2026-12-29T09:58:01+00:00", "genesis_hash": "5eykt4Us...",
  "metrics": {
    "chain": { "status": "live", "slot_time_ms": 221.4, "tps": 1576.9 },
    "validators": {
      "total": 648, "stake_by_country": { "DE": 34.82, "NL": 18.5 }, "stake_by_provider": { "TeraSwitch": 33.15 },
      "decentralization": { "current": { "nakamoto_validator": { "value": 18, "rating": "Good" }, "hhi_country": { "value": 1957.2, "rating": "Moderately concentrated" } },
                            "shared_fate": { "pct": 30.15 } }
    }
  }
}
```

Since 24 December 2026 the last snapshot of every epoch is kept whole, all records and all figures in one file: `epochs/<cluster>/index.json` lists them with their size and sha256.

`genesis_hash`, `features`, `consensus` and the per-validator `bls_pubkey` are populated on every cluster.

`identity_pubkey` is the identity under which the server of a validator runs. When its vote account names another one already, that one is in `identity_next`, `{ "identity": "...", "from_epoch": 1128 }`, with the first epoch in which the network wants its blocks (null = not known); otherwise `identity_next` is null. A validator that votes while nobody in gossip has its identity keeps the last known place and software for ten epochs: then `role` is `validator-hidden`, `ip_address` is null, and `geolocation.as_of_epoch` says of which epoch they are.

Many validators have a second server. Their identity goes over to it when the first one is updated or fails, and later it comes back. SONDA sees at which address every identity is once a minute, so it can tell the two apart. `second_server` of a validator, on every cluster:

```json
"second_server": {
  "kind": "spare",                   // spare: it went there twice or more and came back; by_turns: it stays long at one, then long at the other, there is no first one;
                                     // maybe: it was there once, or for the last time more than a month ago and no node waits there now
  "times": 17, "last": 1797973016,   // how often it was there in the last seven months, and until when for the last time (Unix time)
  "second": { "provider": "...", "country_code": "DE", "city": "Frankfurt am Main", "basis": "ping" },       // null = the place is not known; basis as in geolocation
  "main": { "provider": "...", "country_code": "HK", "city": "Hong Kong", "basis": "ping" },                 // where it stayed for three days or longer for the last time
  "apart": "elsewhere",              // what the two share: same_place (provider and city), same_provider, same_city, same_country, elsewhere = none of these
  "runs_on": "main",                 // main, second, another; null = it is not in gossip
  "since": 1797973016,               // since when it runs there
  "waits": { "in_gossip": true, "version": "4.5.2" }      // the node without stake on the other server; false = none is in gossip there right now
}
```

It is null when SONDA has not seen the validator at a second server since 25 May 2026. That does not say that there is none: maybe nobody has needed it. The address of a server that waits is not published. `metrics.second_servers` counts the validators that vote right now: `kinds` and `apart` (without the ones that are `maybe`) with `validators` and `stake_pct`, `on_the_second_now` those that run on their spare server at this moment, `waits_in_gossip`, and the `providers` with the most second servers. `if_it_goes_dark` says what could go somewhere else: for every provider and every country with 1% of the stake or more

```json
"if_it_goes_dark": {
  "providers": [{ "provider": "TeraSwitch", "validators": 100, "stake_pct": 31.4, "elsewhere": 30, "elsewhere_pct": 10.7 }],    // elsewhere: for how many of these a node waits at another provider right now
  "countries": [{ "country_code": "DE", "validators": 177, "stake_pct": 36.5, "elsewhere": 42, "elsewhere_pct": 10.5 }] }       // or in another country; percent of all stake
```

That is what we see, and somebody has to move the identity. A second server where no node is in gossip does not count, because some were left behind. For questions about several places at once `cards.json` has `other_server`, `[provider, country code, city]` of the server where a node of this validator waits, or null.

What is about to be switched on is in `metrics.upgrades`, on every cluster, and what a validator is missing in `upgrades` of its record:

```json
{
  "queue": [{ "id": "3jcLEDNB...", "simds": ["0550"], "title": "Double disinflation rate", "next": "testnet", "waits": false,
              "min": { "agave": "4.5.0", "firedancer": "26.12.1" }, "ready_stake_pct": 81.55, "ready_validators": 517, "unknown_stake_pct": 0.33,
              "proposed": "2026-06-02" }],              // the day on which its proposal (SIMD) was written; null = it has no number, or it is not in the repository of the proposals yet
  "later": [], "opened": [], "identified_stake_pct": 99.54,
  "floor": { "now": { "agave": "4.4.1", "firedancer": "26.10.6" }, "next": { "agave": null, "firedancer": null }, "below_validators": 1, "below_stake_pct": 0.03 },
  "calendar": [{ "release": "5.0", "recommended": ["2027-01-25", null], "activations": ["2027-02-01", null] }]
}

"upgrades": { "ready": 7, "of": 10, "misses": ["CJytyQPp...", "3jcLEDNB...", "646WmqJe..."], "below_floor": false }
```

Who misses votes is in `votes` of every validator, the epoch so far and, under `previous`, the last one, on every cluster:

```json
"votes": {
  "epoch": 1125, "admitted": true, "possible": 39120, "missed": 1002, "missed_own": 1002, "missed_own_pct": 2.561, "missed_sol": 0.6176, "finality_pct": 99.1, "outages": [],
  "unheard": {                                        // leaders that do not get its votes, null = none
    "lost_pct": 2.516, "leaders": 1, "cost_sol": 6.701, "partners": 1,      // of all its votes; what it is not paid for them in an epoch; with how many servers it has this trouble
    "by": [{ "vote": "51JBzSTU...", "partners": 1, "lost": 100, "of": 100, "since_epoch": 1121, "since_exact": true }]   // the ten that cost most
  },
  "leaves_out": {                                     // whose votes are missing in its own blocks, null = none of its turns has been looked at
    "turns": 6, "pct": 2.514, "validators": 1, "cost_sol": 6.701, "partners": 1,
    "whose": [{ "vote": "51JBzSTU...", "partners": 1, "lost": 24, "of": 24, "since_epoch": 1121, "since_exact": true }]
  },
  "previous": null
}
```

The figures of the cluster are in `metrics.votes.now.on_the_way`, all pairs in `current/<cluster>/unheard.json`, one row for each in the order of `fields` (`leader, validator, lost, of, since_epoch, since_exact, cost_sol`), the most expensive first, for the epoch so far (`now`) and the one before it (`previous`). A pair is in it when at least half of the votes were lost since the first loss, in two turns or more, and chance can be ruled out. A row is one direction, the votes of one server in the blocks of the other; `couples` counts every two servers once, `pairs` the rows. `hubs` is the number of servers that have this trouble with three others or more, `hub_couples` in how many couples there is such a one: that is the side on which to look. `networks` says between which two providers three couples or more are, `[provider, provider, couples]`: then the reason is most likely on the way between them, or inside of the one. `partners` on a validator says with how many servers it has it, in either direction, and in a row of `by` and `whose` the same of the other one. `since_epoch` is the epoch in which it began; `since_exact: false` means that it was so already when the record began. `cost_sol` is what the two of them are not paid for it in an epoch, half of it the voter and half the leader.

How that has changed from epoch to epoch is in `epochs/<cluster>/unheard.json`: under `lines` the pairs, couples, hubs, validators and leaders, the share of complete turns and of votes left out, and the cost, one value for each of `epochs`; under `pairs` every pair with the first and the last epoch in which it was seen and the number of epochs (`fields`). A pair that has not been seen for more than five epochs begins anew when it comes back.

What the operator of a validator should know today is in `current/<cluster>/todo.json`, the most urgent first. Who is not in it has nothing to do:

```json
{
  "meta": { "cluster": "mainnet-beta", "epoch": 1125, "timestamp": "2026-12-26T01:22:13.427436+00:00", "count": 266 },
  "kinds": { "program": 105, "pool": 63, "offline": 54, "votes": 41, "ticket": 3 },          // how many validators each kind concerns
  "validators": { "HwcVgFSg...": [{ "kind": "program", "text": "From epoch 1129, about 30 December, the delegation program of the Solana Foundation takes no Agave older than 4.5.2, and this validator runs 4.5.1" }] }
}
```

`kind` is one of `offline` (it does not vote right now, and since when), `tips` (it makes blocks without an account for tips), `ticket` (the SOL for the admission tickets runs out), `subsidy` (money that waits for its operator, from Jito for BAM or from DoubleZero), `upgrade` (a rule opens with the next epoch that the software does not know, or it does not find BAM after 1 February 2027), `provider` (a trouble there on which its customers have to act), `program` (the delegation program of the Foundation), `votes` (servers that do not hear each other), `doublezero` (it is set up to send its blocks to DoubleZero, and none arrive), `pool` (a place in the Jito pool), `maintenance` (work announced for its city).

What reaches the people who stake is in `rewards` of every validator and in `metrics.rewards` (mainnet):

```json
"rewards": { "kept_pct": 94.9, "earned_pct": 99.89, "apy_pct": 4.86, "epochs": 30, "silent_epochs": 0 }

{ "from_epoch": 1093, "to_epoch": 1122, "epochs": 30, "epoch_days": 1.075, "possible_apy_pct": 5.13, "validators": 612, "median_kept_pct": 94.91,
  "median_apy_pct": 4.86, "stake_kept_pct": 95.87, "keep_everything": { "validators": 61, "stake_pct": 23.63 } }
```

`earned_pct` is the share of the inflation rewards that the stake of the validator could have earned in the last 30 epochs, `kept_pct` what the commission of each epoch left of it, `apy_pct` what that gives in a year, added to the stake every epoch. An epoch in which its stake was active and the validator did not vote, because it was offline or its ticket was not paid, counts with nothing, because that is what the people who stake with it got; `silent_epochs` says how many of the `epochs` were like that. The first epoch of a newcomer does not count. An epoch appears here and in `series/` when its figures are final, up to an hour after it has ended. Inflation only: MEV gave the stakers less than 0.1% a year in December 2026. All of it is read from the chain, and what the validators got adds up to 99.9% of what the network paid. Validators with a commission of 100% are private or pay their customers themselves, so they are counted apart in `keep_everything`. The method: `staker_rewards()` in [`automation/validator_series.py`](../automation/validator_series.py).

What an epoch brings to the operator is in `earnings` of the validator (averages in SOL) and in `metrics.earnings` (mainnet):

```json
"earnings": { "epochs": 10, "slots": 154.8, "commission_sol": 0.0, "blocks_sol": 1.858, "others_sol": 0.059, "tips_sol": 0.0, "net_sol": 1.117, "without_foundation_sol": 0.898, "bam_sol": 0.31 }

{ "from_epoch": 1114, "to_epoch": 1123, "epochs": 10, "ticket_sol": 0.8, "validators": 646, "covered": 581, "covered_by_commission_alone": 291,
  "not_covered": { "validators": 65, "stake_pct": 0.47 },
  "at_other_prices": [{ "ticket_sol": 0.4, "covered": 611, "not_covered": 35, "not_covered_stake_pct": 0.07 }],
  "foundation": { "validators": 337, "covered": 330, "covered_without": 221, "by_continent": { "AS": { "validators": 73, "covered": 72, "covered_without": 40 } } }, "per_100k_sol": { "blocks_sol": 1.242, "others_sol": 0.05, "tips_sol": 0.36, "inflation_sol": 14.78 },
  "needed": [{ "commission_pct": 0, "stake_sol": 61900 }, { "commission_pct": 5, "stake_sol": 39400 }, { "commission_pct": 10, "stake_sol": 28900 }],
  "by_stake": [{ "from_sol": 0, "to_sol": 25000, "validators": 47, "covered": 11, "median_income_sol": 0.13, "median_net_sol": -0.67 }] }
```

`bam_sol` is the subsidy of Jito for validators that run BAM (JIP-31, by [JIP-39](https://forum.jito.network/t/jip-39-maximising-jitosol-performance-the-next-phase-of-jitosol-economics/988) smaller step by step in 2027), counted in SOL. The epochs one by one are in `epochs/mainnet-beta/income/{vote}.json`. The form, with made-up numbers:

```json
{ "vote": "...", "format": 1,
  "fields": ["epoch", "stake_sol", "slots", "skipped", "commission_sol", "fees_sol", "tips_sol", "gravity_sol", "rakurai_sol", "landx_sol", "preconf_sol", "bam_sol", "cost_sol", "net_sol", "pool_fees_sol"],
  "rows": [[613, 80000, 84, 1, null, 4.1, 0.5, 0, 0, 0, 0, 0, null, null, 0], [1125, 130000, 155, 0, 0.0, 1.8, 0.0, 0.04, 0, 0.02, 0, 0.25, 0.8, 1.31, 0.12]],
  "bam": { "unclaimed": [[1124, 0.32], [1125, 0.25]], "never_claimed_sol": 0 },
  "doublezero": { "fields": ["month", "slots", "usdc"], "months": [["2026-10", 3704, 22.08], ["2026-11", 1680, 9.28]], "address": true, "waits_usdc": 0 } }
```

The rows are the epochs since 1080 and every fourth one from 613 (May 2024) to there. `fees_sol` is what the operator keeps of the fees in its blocks, `gravity`, `rakurai`, `landx` and `preconf` are paid next to the block. null = not known: before Alpenglow (epoch 1064) the commission on inflation and the cost of voting, and in an epoch without votes whether a ticket was paid. `net_sol` is all of it less `cost_sol`, the ticket. `bam` is null for a validator that never got the subsidy; `unclaimed` is what still waits, [epoch, SOL], for `claim_epochs` epochs of `income.json`.

`pool_fees_sol` is what stake pools have charged the validator for their stake in this epoch, all of them together. It is not taken off `net_sol`. 0 = no bill, null = the bills are not there yet (they come one to five hours after the end of the epoch), were never published, or were more than the bond of the validator held in an auction of the past, and nobody knows whether they were paid. Counted are the two pools whose bills are public, The Vault and Marinade; another agreement between a pool and a validator cannot be seen from here. In `income.json` the sum of the network is `all.pool_fees_sol`.

Who of them has charged what is in `pool_fees` of the validator, null when it never had a bill:

```json
"pool_fees": {
  "fields": ["epoch", "the_vault_sol", "marinade_sol", "marinade_select_sol"],            // names to show: meta.pools of income.json
  "rows": [[657, 0, 0.0257, 0], [1125, 0.0124, 0, 0]],                                    // every epoch with a bill since 652, also those that have no row above
  "total_sol": [9.297, 77.336, 0],                                                        // of all rows, in the same order
  "unknown": [1, 18, 0]                                                                   // in so many epochs nobody knows, they are not in the total
}
```

What of the subsidy waits for its operator is in `bam_subsidy` of the validator, null for one that does not get it:

```json
"bam_subsidy": { "epoch": 1125, "jitosol": 0.1944, "claimed": false, "unclaimed": [[1122, 0.1908, 1141], [1125, 0.1944, 1144]], "unclaimed_jitosol": 0.3852,
                 "claim_until_epoch": 1141, "claim_until": "2027-01-13T05:10+00:00", "epochs_left": 15, "former": null }
```

`epoch`, `jitosol` and `claimed` are of the last epoch that Jito has counted, `unclaimed` what still can be claimed: [epoch, JitoSOL, the last epoch in which it can be]. That last epoch stands on the chain, in the account from which the subsidy of an epoch is paid; what nobody has claimed by its end goes back to Jito. `claim_until` is the end of the first of them. From five epochs before on it is a line in `todo.json` (kind `subsidy`) and in the feed. Jito pays the identity: what waits for one that the validator had before is in `former`, `{identity: JitoSOL}`, null if nothing does, and to claim it takes the key of that identity. `metrics.bam_subsidy` has the sums, and in `next` what goes back first: how many validators, how much, when.

`tip_account` says whether a validator that takes tips has opened an account for them in this epoch: `{ "epoch": 1126, "open": false, "blocks": 12, "since": "2026-12-27T14:00+00:00", "last_epoch_blocks": null }`. `open` is null as long as it has made fewer than eight blocks, `blocks` are those that it has made without the account, and `last_epoch_blocks` the same of the epoch before, when it had none until its end. Null for a validator that took no tips in the last epoch. `metrics.tip_accounts` has the sums.

What DoubleZero pays for the blocks of a validator is in `doublezero` of its file in `income/`, in USDC and month by month, because it is paid once a month: it is in none of the rows and not in `net_sol`. Null for a validator that has never got anything there. Before August 2026 another program paid, and its accounts are gone. On the record, for every validator that has sent something or is set up to:

```json
"doublezero_pay": { "epoch": 1125, "slots": 184, "led": 192, "last_epoch": 1125, "silent_epochs": null, "address": false,
                    "months": [["2026-10", 3718, 22.17], ["2026-11", 4224, 23.34]], "waits": [["2026-10", 22.17], ["2026-11", 23.34]], "waits_usdc": 45.51, "former": null, "terms": null }
```

`slots` of the `led` leader slots of `epoch` have arrived, `last_epoch` is the last one in which any did. `silent_epochs`: it is set up to send its blocks right now, and in so many epochs in a row it has led and none has arrived; null = nothing to say. `address`: it has said where it wants to be paid. What it cannot be paid is in `waits`, as long as DoubleZero keeps it, three months. All identities that a validator has had are counted together; `address` and `silent_epochs` are about the one of today, and `former` says what waits for those of before, `{identity: USDC}`. `terms` is null as long as DoubleZero asks for no yes to terms of use; then it is `{ "agreed": false, "hold": true }`, `hold` = whoever has not agreed is not paid. `metrics.doublezero_pay` has the sums, and `epochs/mainnet-beta/doublezero.json` the whole time since August 2026: under `epochs` the slots that have arrived (`slots`, `slots_pct` of all leader slots of mainnet) and from how many `validators`, under `months` what the feeds have brought (`usdc`), what the validators get of it (`validators_usdc`, null until the month has been counted) and what waits for those without an address (`no_address`, `no_address_usdc`). An epoch belongs to the month in which it ends.

How many send to every feed of DoubleZero and how many take it is in `metrics.doublezero.multicast_groups` for this moment, and at the end of every epoch since 26 December 2026 in `epochs/mainnet-beta/doublezero_feeds.json`: under `feeds` by the name of the feed the lines `publishers` and `subscribers`, a value for each of `epochs`, whose last day is in `days`; null = there was no such feed then, or DoubleZero did not answer. It keeps no such history itself.

The old addresses of BAM go away on 1 February 2027, and from then on a validator needs software that [reads the registry of Jito](https://bam.dev/validators/). `metrics.bam.registry` says how many have it (null from that day on), and in `todo.json` the others find a line of the kind `upgrade`:

```json
"registry": { "until": "2027-02-01", "needs": { "jito-solana": "4.5.1", "FireBAM": "26.12" }, "url": "https://bam.dev/validators/", "validators": 366, "ready": 306,
              "not_ready": 59, "not_ready_stake_pct": 4.35, "not_ready_by_software": { "jito-solana": 36, "FireBAM": 23 } }
```

`ready` and `not_ready` do not always add up to `validators`: some builds do not tell their release.

`epochs/mainnet-beta/income.json` has the sums of all validators by source (`all`, one number for each of `epochs`) and for every group of stake how many validators voted, their income and what was left for the one in the middle (`by_stake`). `free` and `paid` in a group are those that took no commission of the rewards in that epoch and those that did, `{ validators, median_income_sol }`, null before Alpenglow: most of the difference between two validators of the same size comes from there.

`epochs` has every fourth epoch until 1080. What the fees in all blocks have brought is there without a gap since 30 December 2023, one number for every epoch from `from_epoch` to `to_epoch`, and next to it when the epoch began and what a SOL was worth then:

```json
"blocks": { "from_epoch": 553, "to_epoch": 1129, "fees_sol": [5508.9, 5557.3], "fees_sol_a_day": [2391.6, 2433.4],       // a day: an epoch took more than two of them in 2024 and takes one since October 2026
            "starts": [1703941617, 1704140634], "sol_usd": [null, null] }                                                  // dollars, of Trillium, since epoch 700 (19 November 2024)
```

`epochs/mainnet-beta/stake_flow.json` says how much stake comes and leaves, in the same form:

```json
{ "meta": { "cluster": "mainnet-beta", "source": "Solana, SysvarStakeHistory1111111111111111111111111", "limit_pct": 9 },      // so much of all stake can come in one epoch, and as much can leave
  "from_epoch": 616, "to_epoch": 1127, "dates": ["2024-05-16", "2024-05-18"],
  "active_sol": [368299365, 368831695],                    // at work in this epoch
  "coming_sol": [3061532, 3149151],                        // put to work during it, counts from the next one
  "leaving_sol": [2647150, 3568790] }                      // taken out during it; who goes to another validator is here first and an epoch later in coming_sol
```

What that is in dollars: `metrics.sol_usd` (mainnet), the price of a SOL that Pyth writes to an account on the chain about once a minute, null when it is older than half an hour:

```json
"sol_usd": { "value": 59.91, "at": "2026-12-27T04:18:52+00:00", "source": "Pyth" }
```

`current/mainnet-beta/pools/{name}.json` has the ranking of a stake pool in small, for `xshin`, `sol-strategies` and `jpool`: one row in the order of `fields` for every validator that the pool ranks, by its rank. `place` = it gets stake for its rank, `member` = it has stake of the pool for whatever reason, `waits` = a place in JPool or xSHIN whose stake has not come yet, `why` = what keeps it out of xSHIN, `cost` = the points that its place costs at SOL Strategies (`network`, `city`, `both` at once, `all` together), `score` from 0 to 100. The ranks and scores are those of the pools, at this moment. SOL Strategies chooses by the average of 30 days: `score_30d`, over how many days it is (`days_30d`), and the rank by it, `rank_30d`; null for the other pools and as long as we do not have the 30 days of all validators. `pool` has its stake, what a place is worth (`share_sol`, the one in the middle), the number of `members` and `places`, at xSHIN also how many are `eligible`, the lowest score inside (`cut`, at SOL Strategies the average of 30 days at the last place), and `network_risk_pct`, the shared fate of the average SOL of the network next to `shared_fate_pct` of every row.

A change of the commission that does not count yet is in `commission_ahead` of the validator and in `metrics.commission_ahead` (mainnet):

```json
"commission_ahead": { "from_pct": 0, "to_pct": 95, "from_epoch": 1125, "pays": [0, 95, 95] }    // null for everybody else

{ "epoch": 1124, "raises": { "validators": 2, "stake_pct": 0.41 }, "cuts": { "validators": 1, "stake_pct": 0.02 } }
```

Who is in the delegation program of the Solana Foundation has `sfdp`, everybody else null (mainnet). The counts and the releases by epoch are in `metrics.sfdp`, all of them together in `current/mainnet-beta/sfdp.json`, one row for each in the order of `fields`:

```json
"sfdp": {
  "fails": [],                       // the rules that it misses: version, commission, mev_commission, stake, votes, metrics, testnet, provider, site
  "will_fail": ["metrics"],          // rules that are announced and not yet in force, and that it would miss: votes, metrics, testnet_metrics
  "version_from_epoch": 1129,        // the first epoch for which its release is too old, null = none that is known
  "version_needed": "4.5.2",         // the release that is enough for all epochs known so far
  "votes_pct": 99.97,                // votes that arrived in the last epoch (metrics.sfdp.votes_epoch), 100 = the validator in the middle
  "votes_now_pct": 99.99,            // the same in this epoch so far
  "votes_below": 0, "votes_of": 10,  // in how many of the epochs that the Foundation has judged, ten at most, it was under 95
  "votes_count": true,               // it has 25,000 SOL or more, so the rule about votes is for it
  "others_sol": 70912,               // stake that is not from the Foundation: with more than 1,000,000 a validator leaves the program
  "testnet": { "seen": true, "client": "JitoBAM", "version": "4.5.1", "delinquent": false, "version_from_epoch": null, "version_needed": null,
               "place": { "provider": "...", "country_code": "DE", "city": "Frankfurt am Main" } },
                                     // its node on testnet, by the epochs of testnet; null when testnet could not be read; place: null when it is not in gossip
  "place": { "provider_pct": 0.92, "site_pct": 0.06, "over": null },
                                     // how much of all stake is at its provider and in its data centre; over: "provider" (25%) or "site" (15%)
  "official": {                      // how the Foundation has judged the epoch metrics.sfdp.official.epoch, null = it has no page for this validator
    "state": "Bonus",                // Bonus: all of the stake, Baseline: without the part that matches the stake of others, None: nothing
    "issues": [],                    // why it was less than all, the codes of the Foundation; what they mean is in metrics.sfdp.official.issues
    "metrics_missed": 21,            // hours of the epoch without metrics, five are accepted
    "metrics_epochs": 3,             // in so many epochs in a row, up to this one, there were too few
    "without": 0,                    // epochs in a row without stake, 10 = ten or more: by the rules of the program that ends it
    "votes_pct": 99.92,              // votes_pct by the count of the Foundation, which it takes out of the rewards
    "skipped_pct": 0.04,             // of its blocks in the last five epochs: with more than metrics.sfdp.rules.skipped_pct nothing matches the stake of others
    "testnet": { "state": "None", "issues": ["INELIGIBLE_VERSION"], "metrics_missed": 0, "metrics_epochs": 0, "passed": 5,
                 "of_ten": { "passed": 4, "too_few_after": 1125, "enough_after": 1132, "from_epoch": 1128 } }
  },                                 // its node on testnet in the epoch metrics.sfdp.official.testnet_epoch; passed and of_ten: see below
  "stake": "stays"                   // the stake of the program right now, from the chain: stays, leaves (taken back in this epoch, it still counts until
}                                    // the end), comes (given in this epoch, it counts from the next one on), none; null = nobody has looked for two hours
```

The node on testnet has to pass in five of the last ten epochs there. `passed` is what the page of the Foundation says, with the epochs before the one that it judges. `of_ten` counts the last judged epoch of testnet as well: that number decides next. `too_few_after` is the epoch of testnet after which it will have passed too seldom if it keeps its release, null = none. For the epochs that have begun and are not judged yet the release at their beginning counts. `enough_after` is there when nothing can change that any more: the first epoch after which it has passed often enough again if it passes in every one from `from_epoch` on. The stake goes and comes with the second visit of the Foundation after that. `of_ten` is null as long as SONDA does not know all ten epochs. `metrics.sfdp.testnet.too_few_after` has the sums, one entry for each such epoch: `[{ "epoch": 1125, "validators": 5, "with_stake": 3, "sol": 206820 }]`.

In `metrics.sfdp`, `fail` and `will_fail` count the validators by rule, `rules` has the limits as the Foundation applied them last, and `official` how the last epoch that it has judged came out:

```json
"official": { "epoch": 1123, "begun": "2026-12-23T20:43+00:00", "testnet_epoch": 1124, "validators": 331, "states": { "Bonus": 326, "None": 5 }, "testnet_states": { "Bonus": 322, "None": 7, "Baseline": 2 },
  "issues": [{ "code": "HIGH_THIRD_PARTY_STAKE", "text": "it had more stake from others than the program allows", "validators": 3 }],
  "metrics": { "hours": 25, "too_few": 31, "none": 21, "testnet_too_few": 25, "with_stake": 30, "stake_sol": 2058807, "stake_pct": 9.4 },
  "epochs": [{ "epoch": 1123, "validators": 331, "states": { "Bonus": 326, "None": 5 }, "too_few_metrics": 31, "too_few_votes": 0 }], "url": "https://solana.org/sfdp-validators/" }
```

Where the stake of the program is right now is in `metrics.sfdp.stake`, read from its stake accounts within five minutes after the Foundation has moved something:

```json
"stake": { "at": "2026-12-26T16:00:00+00:00", "epoch": 1125, "acted": "2026-12-26T15:16:52+00:00", "until": "2026-12-27T02:40+00:00", "sol": 21155376, "validators": 326, "next_sol": 19934898,
  "leaves": { "validators": 19, "sol": 1169681, "issues": [{ "code": "INELIGIBLE_VERSION", "text": "its release was too old", "validators": 19 }], "ours": null },
  "comes": { "validators": 0, "sol": 0 },
  "runs": [{ "epoch": 1124, "at": "2026-12-25T15:29:40+00:00", "hours": 16.8 }, { "epoch": 1125, "at": "2026-12-26T15:16:52+00:00", "hours": 14.6 }] }
```

`sol` counts in this epoch, `next_sol` from the next one on, `until` is when this one ends. `leaves`: validators from which the program took back all that it had given, `acted` when it began with that, null = not in this epoch; `issues` why, as soon as the Foundation has said it, `ours` the rules that they miss right now by our own count, in the same form and before that. `comes`: validators that had nothing and get stake. `runs`: when the Foundation went through its program in the last ten epochs, and how many hours after the beginning of the epoch. In `versions`, `at_risk` counts the validators that have stake of the program and still need a newer release for that epoch, and `will_fail_sol` says how much of it those have who would miss an announced rule.

`epochs` has the same validators in the last ten epochs, one entry for each. `too_few` missed more than five of the `hours`, `none` all of them; `with_stake` are those of them that got stake in spite of it, `stake_sol` is what they have from the program together, and `stake_pct` its share of all that the program gives: the rule about metrics would take that. `url` and the identity of a validator lead to its page at the Foundation. The Foundation judges an epoch about a day after its end, so what only it knows is one or two epochs old.

`pays` is the commission on the rewards of this epoch, of the next one and of the one after it, `from_epoch` the first epoch whose rewards pay `to_pct`: stake that is deactivated before it begins does not pay it.

In `metrics.upgrades`, `queue` is the official order, the gates that mainnet gets next come first; `next` is the cluster on which a gate is opened next, `waits` = it is on this chain already and opens with the next epoch. `later` has the gates that are in the code and in no queue yet. `calendar` gives the planned day and the day on which it happened.

## Epochs: trends, moves, records, outages, endpoints and series

The files are written again at the start of every epoch. `epochs` and `dates` are the axis; every list next to them has one value per epoch.

SONDA has snapshots of its own since epoch 961, 24 April 2026. `lines.last_known_stake_pct` is the stake of the validators that voted when the epoch began and were not in gossip: they are counted in the place and with the client of the last epoch in which they were, for ten epochs. `past.json` and `past_stays.json` have the form of `trends.json` and of `stays` in `moves.json` and end one epoch before, so the lists can be put one after the other. `lines.validators` counts whoever voted in that epoch: `past_voted.json` has them by name, `lines.unnamed` says how many more there were, at most ten: they have closed their vote account since, and nobody has found their address yet. `lines.covered_stake_pct` says how much of the stake is there without them, never less than 99.3%. `meta.unsure` names the epochs in which the Jito client said that it runs BAM whether it did or not; they have only the sum of both. How it was done and how right it is: [`automation/past_from_chain.py`](../automation/past_from_chain.py). The location tables of the past are [DB-IP](https://db-ip.com) Lite, CC BY 4.0.

`past_2021.json` has the same form for epochs 180 to 612, without clients. `lines.validators`, the figures by validator and the numbers of validators in `by` are null before epoch 220, when nobody counted them; epochs 186, 192 and 211 are missing. `lines.known_stake_pct` says for how much of the stake the place follows from an address, 6% in 2021 and 90% in 2024; for the rest it follows from what the name of the town meant for other validators. `meta.right_pct` says how often that is right: `known_later` for the first kind, `by_name` for the second.

`lines.centre` is the middle of the stake, `[latitude, longitude]`: the point under which it would balance if every city were a weight on the globe, the way economists find the center of the world economy. `lines.half_km` is the radius of the circle around Frankfurt with half of the stake in it.

`past_outages.json` begins with epoch 709, December 2024, because since then every minute without votes costs a validator vote credits that can be counted, and ends where our own record by the minute begins. An event needs at least three operators of a place that lost votes in the same epoch, at least half of all that stood there, and a chance of less than one in a million that this is a coincidence; with a notice of the provider about that day one in a thousand is enough. Nodes whose software always changes in the same epochs count as one operator, because somebody who restarts ten servers one after another is not an outage. With all places mixed up at random the method finds nothing. `minutes_of_votes` is the loss of the validator in the middle; at what time of the epoch it happened the credits do not tell. A place where fewer than three operators stood could not be judged, that is what `days` is for. The method: [`automation/past_outages.py`](../automation/past_outages.py).

```json
// trends.json
{
  "epochs": [961, 962], "dates": ["2026-04-24", "2026-04-26"],
  "lines": { "validators": [760, 757], "nakamoto_provider": [1, 1], "hhi_country": [1684, 1566], "dz_stake_pct": [51.13, 51.25],
             "centre": [[63.21, 1.84], [63.14, 1.82]], "half_km": [409, 364] },
  "by": { "provider": { "TeraSwitch": { "stake_pct": [34.65, 34.52], "validators": [120, 118] } }, "continent": { "EU": {} }, "country": {}, "city": {}, "client": {} }
}

// releases.json: the share of the Agave stake on this line or a later one; gates that were opened, and those that are still closed
{
  "releases": [{ "release": "4.5", "recommended": "2026-12-08", "from_epoch": 1102, "epochs": [1102, 1103], "dates": ["2026-12-02", "2026-12-03"],
                 "stake_pct": [1.4, 5.2], "reached": { "20": "2026-12-04", "50": "2026-12-06", "95": "2026-12-09", "99": null }, "days_to_95": 1 }],
  "opened": [{ "id": "B8JJXCy5...", "simds": ["0500"], "title": "Disable deployment of SBPF v0, v1 and v2 programs", "epoch": 1111, "date": "2026-12-11",
               "ready_pct": 100.0, "unknown_stake_pct": 0.72, "proposed": "2026-03-17" }],
  "from_proposal_days": { "count": 81, "median": 304, "fastest": 21, "slowest": 887 },      // from a proposal to its first gate on mainnet, every proposal once, only those that came there
  "ready": { "epochs": [1125, 1126], "gates": { "3jcLEDNB...": [81.9, 84.3] } }
}

// moves.json
{
  "places": [{ "provider": "Edgevana", "country_code": "SG", "city": "Singapore", "lat": 1.3, "lon": 103.82 },
             { "provider": "Amarutu", "country_code": "HK", "city": "Hong Kong", "lat": 22.37, "lon": 114.11 }],
  "moves": [{ "epoch": 1045, "vote": "HwcVgFSg...", "identity": "...", "from": 0, "to": 1, "stake_pct": 0.032, "returns": false }],
  "stays": { "HwcVgFSg...": [[977, 1044, 0], [1045, null, 1]] }
}

// record.json: the last 50 outages as [start, minutes], changes of commission as [epoch, from, to]
{
  "not_seen": [[1797638944, 701]],
  "validators": { "HwcVgFSg...": { "uptime": {}, "outages": [], "commission_record": {}, "commission": [[639, 7, 0]], "mev_commission": [[640, 100, 5]] } }
}

// outages.json: validators of one provider that went dark together, and how steady every place is
{
  "events": [{ "start": 1786508365, "minutes": 3, "provider": "TeraSwitch", "validators": 38, "together": 35, "of": 96, "stake_pct": 13.28,
               "cities": [{ "city": "Tokyo", "country_code": "JP", "validators": 9, "of": 11 }], "blind_before_min": 32, "votes": [],
               "chain": { "epoch": 1015, "minutes": 31, "minutes_of_votes": 22, "validators": 88, "stake_pct": 28.86, "networks": [], "cities": [], "votes": [] },
               "announced": { "title": "Internet Outage Event at Multiple Sites", "kind": "incident", "from": "2026-08-12T05:18+00:00", "to": "2026-08-12T18:29+00:00",
                              "url": "https://www.teraswitchstatus.com/incidents/kwg2ffkjg5q1" } }],
  "places": [{ "provider": "ServeTheWorld", "country_code": "NO", "city": "Oslo", "validators": 4, "stake_pct": 0.14, "shared_fate_pct": 0.16,
               "watched": 6, "offline_90d_min": 0, "never_offline_90d": 5, "events": 0, "events_90d": 0, "before": { "days": 532, "events": 0, "minutes_of_votes": 0 },
               "since_2024": { "days": 747, "events": 0 },
               "validators_90d_ago": 3, "came_90d": 2, "left_90d": 1, "quit_90d": 0 }],
  "status_pages": { "TeraSwitch": "https://www.teraswitchstatus.com/history" }
}

// past_outages.json, mainnet only: the same before SONDA watched the validators by the minute, from vote credits.
// One event is one epoch, about two days, in which the validators of a place lost votes together
{
  "meta": { "from_epoch": 709, "to_epoch": 976, "from": "2024-12-09T00:39+00:00", "to": "2026-05-25T12:02+00:00", "status_pages": {} },
  "events": [{ "epoch": 758, "from": "2025-03-17T23:58+00:00", "to": "2025-03-19T23:56+00:00", "provider": "Latitude.sh", "minutes_of_votes": 9.3,
               "validators": 25, "of": 26, "stake_pct": 6.29,
               "cities": [{ "city": "Frankfurt am Main", "country_code": "DE", "validators": 25, "of": 26, "minutes_of_votes": 9.3 }],
               "announced": { "title": "Frankfurt - Core Layer Maintenance", "kind": "maintenance", "from": "2025-03-17T23:00+00:00", "to": "2025-03-18T05:00+00:00",
                              "url": "https://status.latitude.sh/incidents/v27t45mwzf8f" }, "votes": [] }],
  "places": [{ "provider": "Latitude.sh", "country_code": "US", "city": "Ashburn", "days": 532, "events": 4, "minutes_of_votes": 57 }]
}
```

```json
// endpoints.json: when the public endpoints did not answer
{
  "dates": ["2026-09-26", "2026-09-27"],
  "endpoints": [{ "provider": "jito", "service": "bam", "region": "tyo", "since": "2026-06-01", "down_since": null,
                  "up_30d_pct": 100, "up_90d_pct": 99.926, "up_pct": 98.676, "down_30d_min": 0, "down_90d_min": 95, "down_min": 3904,
                  "outages_90d": 1, "days": [100, 100], "outages": [[1783125525, 3669], [1793972291, 95]] }]
}
```

```json
// stake_sources.json, mainnet only: how much of the stake the Foundation and all pools together gave, and where that of the Foundation stood
{
  "epochs": [1119, 1123], "dates": ["2026-12-18", "2026-12-23"], "stake_sol": [415980000, 416236728], "validators": [643, 642], "shared_fate_pct": [29.2, 29.3],
  "foundation": { "stake_sol": [25900000, 25851766], "validators": [338, 337], "shared_fate_pct": [20.6, 20.5], "effect": [-1.19, -1.2],
                  "more_than_half_of": [137, 136], "under_50k_without_it": [104, 105] },
  "pools": { "stake_sol": [82100000, 82196489] }, "others": { "stake_sol": [307980000, 308188473] }
}

// after_foundation.json: the validators that the Foundation has left, and how many of them went on
{
  "fields": ["vote", "epoch", "own_sol", "foundation_sol", "stake_now_sol", "last_epoch"], "rows": [["<vote account>", 1101, 70000, 81000, 71500, 1123]],
  "left": 900, "together": 300, "stayed": 600, "vote_now": 250, "median_stake_now_sol": 90000, "all": { "90d": { "of": 590, "vote_pct": 60.5 } },
  "by_own_stake": [{ "own_from_sol": 50000, "own_to_sol": 100000, "validators": 120, "vote_now": 80, "365d": { "of": 90, "vote_pct": 71.1 } }]
}
```

The figures in these two examples are made up. "Together" are validators that did not vote any more by the next record after the Foundation had left: which of the two came first cannot be told, so they are not part of the shares.

```json
// block_income.json, mainnet only: how much more or less a leader slot has brought than elsewhere with the same software, in percent, with the range of 95% certainty
{ "meta": { "from_epoch": 1114, "to_epoch": 1123, "epochs": 10 },
  "lines": { "epochs": [1122, 1123], "slots": [432044, 432032], "skipped_pct": [0.022, 0.151], "fees_sol": [0.013718, 0.011875], "tips_sol": [0.003893, 0.003], "others_sol": [0.000535, 0.000508] },
  "continents": [{ "continent": "AS", "validators": 105, "slots": 437208, "slots_pct": 10.12, "skipped_pct": 0.08,
                   "fees": { "pct": -4.1, "low": -9.4, "high": 1.3 }, "tips": { "pct": -11.5, "low": -22.7, "high": -0.3 }, "others": null, "all": { "pct": -6.5, "low": -12.2, "high": -0.8 } }],
  "countries": [], "cities": [], "software": [] }                 // the same; software is compared on the same continent
```

```json
// after_move.json, mainnet only: the change of performance_pct against the middle validator, ten epochs after a move minus ten before
{
  "moved": { "cases": 4138, "median": 0.0, "p10": -0.1, "p25": -0.025, "p75": 0.025, "p90": 0.11, "much_worse_pct": 4.0, "much_better_pct": 1.6 },
  "stayed": { "cases": 17669, "median": 0.0, "p10": -0.1, "p25": -0.02, "p75": 0.005, "p90": 0.035, "much_worse_pct": 3.7, "much_better_pct": 1.0 },
  // the same for left_europe, came_to_europe, inside_europe, to_continent, by_way, to_country, to_city, by_rules
  "had_a_problem": { "moved": { "cases": 380, "median": 1.33 }, "stayed": { "cases": 771, "median": 0.63 } },
  // how many percent of the changes lie below -1, from -1 to -0.5 and so on
  "bins": [-1, -0.5, -0.2, -0.1, -0.05, -0.02, 0.02, 0.05, 0.1, 0.2, 0.5, 1], "shape": { "moved": [1.5, 2.5, 2.5, 3.3, 5.0, 11.2, 44.9, 10.7, 7.8, 5.0, 4.1, 0.6, 1.1] },
  // what the move itself cost, in minutes without votes
  "minutes": { "moved": { "cases": 4133, "median": 1.1, "p75": 13.1, "p90": 83.7, "under_1_pct": 49.5 }, "by_year": [{ "year": 2026, "cases": 950, "median": 0.4 }] }
}
```

```json
// what_followed.json, mainnet only: what became of the stake, next to peers that had as much and did nothing
{ "meta": { "from": "2024-05-09", "to": "2026-12-23", "least_stake_sol": 5000, "peers_within": 1.4 },
  "rows": [{ "key": "move/SA", "title": "Moved to South America", "validators": 44, "after": {
    "30d": { "cases": 46, "own_pct": 34, "peers_pct": -1, "better_than_pct": 82, "low": 73, "high": 89, "closed_pct": 0, "peers_closed_pct": 5, "more_stake_pct": 89 } } }] }
```

```json
// updates.json, mainnet only: how long the validators that vote today were offline when they updated their software, since 25 May 2026
{ "validators": 631, "updates_of_a_validator": 15,             // in the middle
  "all": { "updates": 9247, "spare_pct": 79.1,                 // over_a_spare: the address changed within half an hour of the release
    "over_a_spare": { "updates": 7315, "unseen_pct": 95.8, "minutes": 3.2, "tenth_longest_min": 32.8 },    // unseen: no minute offline; minutes: in the middle of the others
    "in_place": { "updates": 1932, "unseen_pct": 3.6, "minutes": 4.4, "tenth_longest_min": 21.0 } },
  "months": [{ "month": "2026-06" }],                          // the same for every month with 30 restarts in place or more
  "over_a_spare": { "of": 593, "always": 353, "sometimes": 145, "never": 95 },                             // validators with four updates or more
  "without_an_update": { "longer_than_min": 60,                 // how often they were offline when no update was near, by how they update
    "always": { "validators": 353, "long_outages": 107, "a_year": 0.53, "had_one_pct": 16, "minutes": 160,    // a_year: for each of them; had_one_pct: since 25 May; minutes: in the middle of the long ones
      "hours_a_year": 0.18, "tenth_most_hours_a_year": 6.8 } },                    // all outages of 3 minutes and more: the validator in the middle, and one in ten more than
  "fields": ["time", "before", "after", "minutes", "over_a_spare"],
  "last": { "HwcVgFSg...": [[1797969890, "4.5.0", "4.5.1", 0.0, true]] } }                                 // the last four of every validator, the newest first
```

```json
// week.json, mainnet only: the difference between two epochs a week apart, and what happened in between
{ "meta": { "from_epoch": 1116, "to_epoch": 1123, "from": "2026-12-16", "to": "2026-12-23", "days": 7.6 },
  "numbers": { "validators": [647, 651], "shared_fate": [28.887, 29.485],          // a week ago and now, at that very moment
               "there": [637, 642] },                                               // with stake, by the rule of came and left: 637 + 11 - 6 = 642
  "came": [{ "vote": "...", "name": "...", "stake_sol": 250140, "date": "2026-12-17", "place": { "provider": "Latitude.sh", "country_code": "SG", "city": "Singapore" }, "returns": false }],
  "moved": [{ "vote": "...", "date": "2026-12-19", "from": { "provider": "TeraSwitch", "city": "New York" }, "to": { "provider": "TeraSwitch", "city": "Amsterdam" }, "returns": false }],
  "commission": [{ "vote": "...", "date": "2026-12-23", "from": 0, "to": 4 }],     // also left, mev_commission, outages, opened
  "shares": { "country": { "up": [{ "name": "DE", "stake_pct": [37.9, 41.47], "change": 3.57 }], "down": [{ "name": "NL", "change": -2.71 }] } } }
```

```json
// timeline/{vote}.json, mainnet only: the newest first
{ "vote": "HwcVgFSg...", "name": "Solya", "fields": ["date", "epoch", "kind", "text"],
  "events": [["2026-12-23", 1123, "software", "Updated from 4.5.0 to 4.5.1"],
             ["2026-09-28", 1045, "moved", "Moved from Edgevana in Singapore to Amarutu in Hong Kong"],
             ["2025-10-24", 869, "mev_commission", "Lowered the commission on MEV from 2% to 0%"]] }
// kinds: first, moved, commission, mev_commission, dark, outage, software, program, stake, warning, and what happens around it:
//   near     others at its provider in its city went dark together and it did not
//   risk     others have changed its shared risk by five points or more, for five epochs or longer: "Its shared risk rose from 27% to 34% without a move of its own: Germany has 34.0% of all stake, in epoch 961 it was 27.2%",
//            or the last other validator has left its country
//   network  connected to DoubleZero or left it, for two days or longer
//   steady   100, 200 or 365 days without an interruption of ten minutes, since 25 May 2026
// since April 2026 a move says what it did to its shared risk, and whether it was the only validator in the country then
```

Every endpoint is asked once a minute from one server: a TCP connection, an HTTPS request, or, for the BAM nodes of mainnet, the list that BAM publishes. An outage is at least two failed checks in a row, given as start and minutes. Checks in which half of all endpoints fail at once say something about our server and do not count. Services on UDP do not answer such questions and are not listed. The method: [`automation/endpoint_history.py`](../automation/endpoint_history.py).

```json
// series/{vote}.json, mainnet only: what the chain remembers, one value per epoch
{ "vote": "HwcVgFSg...", "from_epoch": 612, "to_epoch": 1123, "stake_sol": [33184, 33252], "performance_pct": [95.75, 95.85],
  "commission_pct": [7, 7], "mev_commission_pct": [100, 100],
  // where it stood before our own snapshots, first and last epoch; null = still there when they began, moves.json goes on
  "stays": [[802, 804, "Edgevana", "DE", "Frankfurt am Main"], [805, null, "Edgevana", "BR", "São Paulo"]],
  // every move: the epoch, the distance to the middle validator before and after, minutes of votes that it cost
  "after_moves": [[1045, 0.02, 0.0, 1.2]] }

// series/axis.json: when every epoch began, and the validator in the middle to compare with
{ "from_epoch": 612, "to_epoch": 1123, "alpenglow_from_epoch": 1064, "starts": [1715085038, 1715282153], "validators": [300, 301],
  "median_stake_sol": [218347.5, 203315], "median_performance_pct": [95.77, 95.87], "median_commission_pct": [5, 5], "median_mev_commission_pct": [8, 8] }
```

`performance_pct` is 100 for everything that could be earned by voting: until epoch 1063 vote credits compared with the best validator of the epoch, from epoch 1064 (Alpenglow) inflation rewards compared with what the stake and the leader slots of the validator could have earned. The method: [`automation/validator_series.py`](../automation/validator_series.py).

```json
// providers/{slug}.json: a hosting provider, one value per epoch from its first to its last epoch with a validator
// (two epochs here), on mainnet since epoch 613
{ "provider": "Latitude.sh", "from_epoch": 961, "to_epoch": 1123, "stake_pct": [9.072, 9.021], "stake_sol": [38521262, 38604253], "rank": [3, 3],
  "validators": [126, 126], "cities": [19, 19], "came": [null, 0], "left": [null, 0], "offline_pct": [null, null], "performance_pct": [99.96, 99.98] }

// providers/axis.json: when every epoch began, the whole network to compare with, and the list of files
{ "from_epoch": 961, "to_epoch": 1123, "starts": [1777053580, 1777186753], "validators": [775, 780], "offline_pct": [null, null],
  "median_performance_pct": [99.96, 99.98], "files": { "latitude-sh": { "provider": "Latitude.sh", "from_epoch": 961, "to_epoch": 1123 } } }
```

`offline_pct` is the share of time in which the validators of the provider were delinquent, known since 25 May 2026, without those that stayed dark for more than a day. `performance_pct` (mainnet) is the validator in the middle, measured as in `series/`. The method: [`automation/provider_series.py`](../automation/provider_series.py).

```json
// halts.json: when a cluster made no blocks; genesis = when it began again from the start
{ "since": "2026-04-24", "halts": [{ "start": 1788864900, "end": 1789398540, "minutes": 8894, "epoch": 1031, "offline_max_pct": 39.5, "seen_by": "blocks" }], "genesis": [],
  "skipped": [{ "start": 1797229612, "minutes": 81, "max_pct": 18.7, "offline_pct": 3.6, "epoch": 1114, "epoch_minute": 217, "blind_min": null, "why": "A project wrote an AI model of 21 GB on the chain", "url": "https://..." }],
  "offline": { "typical_pct": 0.05, "ordinary_day_pct": 0.86, "days": [["2026-05-25", 0.23, 1779717965]] } }
```

`skipped` is there on mainnet only: times when at least 5% of the slots of ten minutes had no block. `max_pct` is the worst of these ten minutes, `epoch_minute` how long after the beginning of the epoch it began, `why` what others have written about it, or null. `blind_min`: for so many minutes SONDA could not look itself, and `max_pct` is the average of that time; null = it saw all of it.

`offline` says how close a cluster has come to stopping: the largest share of the stake that did not vote at one moment (in two looks in a row) of every day since 25 May 2026, and when that was. `ordinary_day_pct` is that share on the day in the middle, `typical_pct` the share at any moment. Under Alpenglow 20% offline end finality in one round and 40% end finality itself; before, a third did. The share of 12 August on mainnet is counted from the vote credits, because SONDA was off the network as well.

`seen_by`: `blocks` = the counters of the cluster stood still, `silence` = it did not answer, `parts` = it stopped more than once in that time, then `minutes` is the time without blocks. Mainnet has had none since we watch.

`not_seen` lists the time in which SONDA itself was not running; it does not count against anybody.

A common outage needs at least three validators, a third of all that the provider has in the city, or at least seven at the provider, that were delinquent at the same moment after they had gone dark within three minutes of each other. Moments when the rest of the network was hit too do not count. That they went dark together is what SONDA sees; why they did, the provider or an operator with several servers, it does not. `blind_before_min` means that SONDA itself had no data right before, so the beginning is missing. Then `chain` says how large the outage was according to the vote credits of that epoch, which every validator without votes is missing; it is counted once, by hand, with [`automation/outage_from_credits.py`](../automation/outage_from_credits.py). `announced` is the notice of the provider itself, looked up by hand on the pages in `status_pages`: `maintenance`, `incident`, or `repair` when it only came afterwards. `null` at one of these providers means that there is none, at any other that nobody has looked. `before` sums up `past_outages.json` for the place: how many days could be judged, events, and the minutes of votes lost in them; `since_2024` adds what we have seen ourselves since then, with every city that an outage counted from the chain has reached. `offline_90d_min` of a place is the time offline of the validator in the middle, `shared_fate_pct` is what a newcomer would share there. `watched` counts everybody who stood there for at least 30 of the last 90 days, also those who have left. `validators` = `validators_90d_ago` + `came_90d` - `left_90d` (now somewhere else) - `quit_90d` (no longer validating).

A move needs a new address, a new provider or city, and at least two epochs in both places. Validators that switch to a spare server and come back are not counted, and a database that corrects itself about an old address is not a move. `returns`: the validator had been in that place before, at any time since May 2024. That is true for two of three moves, because many validators have two servers and stay on each of them for weeks: whoever wants to know how many go somewhere new counts the others. The method: [`automation/epochs.py`](../automation/epochs.py).

## Historical timeline (`solana_history.py`)

Per-validator datacenter history from epoch 196 (2021) to present.

```json
{
  "meta": {
    "cluster": "mainnet-beta",
    "fetched_at": "2026-03-27T12:26:40Z",
    "sources": ["jito_kobe", "sfdp", "stakewiz"],
    "total_validators": 788
  },
  "epoch_dates": { "500": "2023-02-15", "947": "2026-03-25" },
  "validators": {
    "<vote account>": {
      "identity": "...",
      "vote_account": "...",
      "location_changes": [
        {
          "from_epoch": 231, "to_epoch": 499,
          "ip": null,
          "country_code": "CA", "city": "Beauharnois",
          "asn": "AS16276", "asn_name": "OVH",
          "source": "sfdp",
          "dc_stake_percent": 1.79
        },
        {
          "from_epoch": 500, "to_epoch": 804,
          "ip": "15.235.13.5",
          "country_code": "CA", "city": "Montreal",
          "region": "Quebec", "latitude": 45.50, "longitude": -73.57,
          "asn": "AS16276", "asn_name": "OVH", "isp": "Ovh Sas",
          "source": "jito"
        }
      ]
    }
  }
}
```
