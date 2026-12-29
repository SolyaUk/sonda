# SONDA

**Solana Observatory for Network Decentralization Analysis**

> Network analytics and tactical infrastructure intelligence for Solana validator operators.

[![Status](https://img.shields.io/badge/status-live-brightgreen)]()
[![Tests](https://github.com/SolyaUk/sonda/actions/workflows/tests.yml/badge.svg)](https://github.com/SolyaUk/sonda/actions/workflows/tests.yml)
[![Python](https://img.shields.io/badge/python-3.10+-blue)]()
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

- **The site:** [sonda.network](https://sonda.network)
- **Public data, without a key:** [what the files are](docs/DATA.md), [every field of a snapshot](docs/FIELDS.md), for example [the numbers of mainnet](https://data.sonda.network/current/mainnet-beta/network_summary.json)
- **How it is counted, and what came out:** [docs/METHODS.md](docs/METHODS.md)
- **Events as they happen:** [SONDA Network Events](https://t.me/sonda_network_events) in Telegram, and the same as a feed: [Atom](https://data.sonda.network/events.xml), [JSON Feed](https://data.sonda.network/events.json)
- **What is new:** [CHANGELOG.md](CHANGELOG.md)
- **Project Twitter:** [@SondaNetwork](https://x.com/SondaNetwork)

> [!NOTE]
> SONDA is built and maintained by [Solya Validator](https://solya.studio) as a public good. The pipeline runs continuously on production, updating every 60 seconds for mainnet and alpenglow-community, every 5 minutes for testnet and devnet. The first version shipped as part of [Colosseum Frontier 2026](https://colosseum.org/frontier); since then the lists and pages of validators and hosting providers, the history of the network since May 2021 and the methodology have gone live.

Cited in [The State of Solana: Network Health and Resilience](https://www.fcatalyst.com/trends-and-signals/the-state-of-solana-network-health-and-resilience) by the Fidelity Center for Applied Technology, October 2026.

---

## Contents

- [What the data has said so far](#what-the-data-has-said-so-far)
- [Why SONDA?](#why-sonda)
- [Who is this for?](#who-is-this-for)
- [What SONDA counts](#what-sonda-counts)
- [The data](#the-data)
- [How it works](#how-it-works)
- [Quick Start](#quick-start)
- [Roadmap](#roadmap)
- [Built By](#built-by)
- [Contributing](#contributing)

---

## What the data has said so far

- **Leaving Europe costs no votes.** After 619 moves out of Europe since May 2024 the vote rewards were, in the middle, exactly what they had been. [What a move costs](docs/METHODS.md#what-a-move-costs)
- **The distance costs the network 2.7% of its time.** A turn led from Tokyo takes 175 milliseconds longer than one led from Frankfurt, because the signatures come from where the stake is. [What the way costs](docs/METHODS.md#what-the-way-costs)
- **It takes about 62,000 SOL of stake to pay for the admission ticket without any commission.** Nine of ten validators earn more than the ticket costs. [Does a validator pay for itself](docs/METHODS.md#does-a-validator-pay-for-itself)
- **With less than 100,000 SOL of stake fewer than half of the validators are still there a year later,** with more it is eight of ten. [Who is still there](docs/METHODS.md#who-is-still-there)
- **Four of five votes that are lost on the way are lost between the same few pairs of servers,** which do not hear each other at all. SONDA names them, and what they cost. [Who does not hear whom](docs/METHODS.md#who-does-not-hear-whom)
- **On 7 December 2026 8.8% of all stake left one hosting provider within an hour,** four hours before the provider asked its customers to change their passwords, and the chain did not notice any of it. [When they leave in a hurry](docs/METHODS.md#when-they-leave-in-a-hurry)
- **Two of three validators have a second server, and it does not switch itself.** When 88 validators in one network went dark together on 12 August 2026, 11 of the 32 that are known to have had a second server in another network went over to it, and the others waited. [Where the second server stands](docs/METHODS.md#where-the-second-server-stands)
- **In November 2022 one provider blocked Solana and 23% of the stake had to go within days.** The stake was spread best in January 2023 and in May 2024; since then it has gathered again. [Since 2021](docs/METHODS.md#since-2021)
- **Databases put servers into the wrong city,** so nine of ten places are proven by ping. [Locations proven by ping](docs/METHODS.md#locations-proven-by-ping)

![The share of six hosting providers in the stake of Solana from May 2021 to December 2026: Hetzner falls from 23 per cent to nothing in November 2022, TeraSwitch grows to 31 per cent](docs/pictures/providers_since_2021.png)

---

## Why SONDA?

SONDA is built for a specific question: how to make tactical decisions about Solana validator infrastructure. Operators face concrete trade-offs every week, and the data needed to answer them is scattered across half a dozen tools.

**Tactical placement for operators.** Where should the next validator node go? Which cities and ASNs already concentrate too much stake? Which datacenters have a track record of stability versus recurring delinquency? SONDA aggregates the data you would otherwise collect by hand.

**Per-validator and per-datacenter history.** Validators move datacenters. Operators switch to backup nodes. ASNs grow and shrink. SONDA tracks all of this over time: every validator since May 2024, the stake by provider and country since May 2021.

**Verified data foundation.** Every IP is checked against four independent geolocation providers (DB-IP, IPInfo, GeoJS, ip-api), with DoubleZero device locations used as protocol-verified ground truth. Databases are often wrong about rented servers, so SONDA also proves the location of validators: by ping from a public network of probes, and where ping does not reach by their neighbours, the routers before them and the lists of the providers themselves. Without this foundation, every map and metric on top of it would inherit the errors of whichever single source was chosen. [What it was checked against](docs/METHODS.md#what-it-was-checked-against).

**Multi-cluster coverage.** Mainnet, testnet, devnet, and `alpenglow-community`, the community cluster where protocol changes run before the public networks. It started with the Alpenglow consensus, which mainnet has been running since epoch 1064, and has been testing post-quantum transaction signatures since December 2026. Each cluster looks very different. SONDA covers all four with the same pipeline.

**Decentralization metrics as foundation, not headline.** Nakamoto, HHI, Gini, and Shannon entropy across four dimensions (country, ASN, city, validator) are computed every cycle and published as part of the data. They support the tactical pages rather than being the primary product.

---

## Who is this for?

| Audience | What SONDA gives them |
|---|---|
| **Validator operators** (primary) | Tactical decisions on placement, datacenter and ASN selection, backup-node patterns, infrastructure timing |
| **Stake pool operators** | Due diligence on validator candidates, datacenter and provider risk visibility |
| **Researchers and journalists** | Measurable decentralization data across four dimensions, full historical context |
| **SOL stakers** | Where stake actually concentrates, which providers and regions dominate |

---

## What SONDA counts

Every line leads to how it is counted, what has come out so far, and which file has the numbers.

**Where validators stand**

| What | What it tells |
|---|---|
| [Locations](docs/METHODS.md#locations-proven-by-ping) | Four databases, then ping from a public network of probes, neighbours and routers. Nine of ten places on mainnet are proven |
| [The second server](docs/METHODS.md#where-the-second-server-stands) | Where the spare server of a validator stands, what it shares with the first one, and on which of them the validator runs |
| [Changed identities](docs/METHODS.md#when-a-validator-changes-its-identity) | A validator keeps its place, its blocks and its money when its operator changes the key |
| [Decentralization](docs/METHODS.md#decentralization-metrics) | Nakamoto, HHI, Gini and entropy by country, network, provider, city and validator |
| [Shared fate, time offline, commission](docs/METHODS.md#what-a-validator-does-for-the-network) | How much of the stake would go dark together with a validator, and other plain facts about it |
| [The history](docs/METHODS.md#since-2021) | The stake by provider and country since May 2021, every validator since May 2024 |

**How they vote**

| What | What it tells |
|---|---|
| [Votes under Alpenglow](docs/METHODS.md#voting-under-alpenglow) | Missed votes, outages, share in finalization, the money for admission tickets, post-quantum signatures |
| [Who does not hear whom](docs/METHODS.md#who-does-not-hear-whom) | The pairs of servers between which votes are lost, and what that costs both of them |
| [What helps then](docs/METHODS.md#what-helps-when-two-servers-do-not-hear-each-other) | What began and what ended such pairs in 62 epochs |
| [What the way costs](docs/METHODS.md#what-the-way-costs) | How much longer the chain waits when a leader stands far from most of the stake |
| [Missing blocks](docs/METHODS.md#when-blocks-are-missing) | When the chain was alive and blocks were missing, and how close a cluster came to stopping |

**What they earn and pay**

| What | What it tells |
|---|---|
| [Income](docs/METHODS.md#does-a-validator-pay-for-itself) | What every epoch brings, source by source, next to the price of the admission ticket |
| [Blocks](docs/METHODS.md#what-a-block-brings) | What a leader slot is worth in each place, with the same software |
| [Stake that has a price](docs/METHODS.md#what-stake-costs) | The bills of The Vault and Marinade, epoch by epoch |
| [DoubleZero](docs/METHODS.md#what-doublezero-pays) | What it pays for the blocks of a validator, and whose money waits for an address |
| [Updates](docs/METHODS.md#what-an-update-costs) | How long validators are offline when they update, over a spare server and without one |

**What follows from a decision**

| What | What it tells |
|---|---|
| [A move](docs/METHODS.md#what-a-move-costs) | The votes before and after every move since May 2024 |
| [A new commission, a night offline](docs/METHODS.md#what-followed) | The stake 90 days later, next to peers that did nothing |
| [Staying](docs/METHODS.md#who-is-still-there) | How many validators still vote after 90, 180 and 365 days, by stake and by place |
| [Who delegates](docs/METHODS.md#who-delegates-the-stake) | The Foundation, stake pools and everybody else, and how much hangs on a single decision |
| [How much stake moves](docs/METHODS.md#how-much-stake-moves) | What comes and what leaves in every epoch since May 2024, and whether anybody had to wait longer than one epoch |
| [The program of the Foundation](docs/METHODS.md#the-program-of-the-foundation) | Who misses its rules today, and from which epoch on somebody will |

**What is around them, and what comes next**

| What | What it tells |
|---|---|
| [Networks, pools and upgrades](docs/METHODS.md#infrastructure-intelligence) | DoubleZero, BAM, 90+ endpoints, five stake pools, the outlook for the Jito pool, who is ready for the next upgrades |
| [Joining a cluster](docs/METHODS.md#joining-a-cluster) | Who gives a snapshot right now, the shred version, the entrypoints that answer |
| [Announced work](docs/METHODS.md#what-the-providers-announce) | The status pages of the large hosting providers, once an hour, for everybody who stands there |
| [A run on the exit](docs/METHODS.md#when-they-leave-in-a-hurry) | The hours in which validators left a hosting provider all at once |

And what the figures were checked against: [the count of votes that the Solana Foundation makes itself, the scores on the chain, places, pairs, the numbers of 2022](docs/METHODS.md#what-it-was-checked-against). A source that has stopped is [not published as if it were alive](docs/METHODS.md#how-old-a-figure-may-be).

---

## The data

Everything the pipeline counts is public at `data.sonda.network`, without a key: JSON for programs, [tables for spreadsheets and notebooks](docs/DATA.md#tables-for-spreadsheets-and-notebooks), feeds and a calendar. **[docs/DATA.md](docs/DATA.md)** says which file has what, and what its fields mean.

```bash
curl https://data.sonda.network/current/mainnet-beta/network_summary.json
```

- **Follow one validator:** a feed for each of them, `https://data.sonda.network/feeds/{vote account}.xml`: moves and what they did to its shared risk, commissions, outages of its own and next to it, who else comes to its place, software, whether the Foundation delegates to it, and warnings for its operator. No account, no bot. What concerns each of them today is in one file: `current/mainnet-beta/todo.json`.
- **Follow one hosting provider:** `https://data.sonda.network/feeds/host/{provider}.xml`, for example [TeraSwitch](https://data.sonda.network/feeds/host/teraswitch.xml): validators that come and go, outages that they share, announced work. In Slack: `/feed subscribe` and the address.
- **What comes next, in your calendar:** [calendar.ics](https://data.sonda.network/calendar.ics) for Google Calendar, Apple Calendar or Outlook: when testnet, devnet and mainnet move to the next release, when its new rules begin to open, which rule opens with the next epoch, when the Jito pool counts its scores. One cluster only: `calendar/testnet.ics`, `calendar/devnet.ics`, `calendar/mainnet-beta.ics`; the next epochs of mainnet: `calendar/epochs.ics`; the work that a hosting provider has announced: `calendar/providers/teraswitch.ics` and [others](docs/METHODS.md#what-the-providers-announce).
- **The whole history as tables:** eleven CSV files for spreadsheets and notebooks: the network, its providers, countries, cities and clients epoch by epoch since 2021, where every validator stood, commissions, outages. [How to read them](docs/DATA.md#tables-for-spreadsheets-and-notebooks)

[A notebook](examples/where_solana_stands.ipynb) draws five years of Solana from the public tables; it runs in the browser.

---

## How it works

One service with a worker for each cluster. A cycle takes a snapshot of all nodes, finds out where they stand, splits it into small files, uploads them, writes what has changed into a database and says so in a public channel. What is slow, or belongs to a whole epoch, runs beside it at its own pace. The programs one by one, how to run all of it, which keys it takes and what is live: **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**.

---

## Quick Start

### Prerequisites

- Python 3.10+
- [Solana CLI](https://docs.anza.xyz/cli/install) in PATH
- Optional, for better locations: free keys of [DB-IP](https://db-ip.com/) and [IPInfo](https://ipinfo.io/)
- Optional: `doublezero` CLI for DZ data

### One scan of a cluster

```bash
git clone https://github.com/SolyaUk/sonda.git
cd sonda
pip install -r requirements.txt

python3 analyzer/solana_analyzer.py \
    --cluster mainnet-beta \
    --endpoints analyzer/endpoints.yaml \
    --geo-overrides analyzer/geo_overrides.yaml \
    --export \
    --output /tmp/snapshot.json
```

It asks a public RPC, takes a few minutes the first time and less than one after that, and writes one JSON file of 5 MB: a record for every node and the figures of the cluster, [explained field by field](docs/FIELDS.md). Add your keys with `--dbip-key` and `--ipinfo-token`: without them the places rest on one free database and on what SONDA has proven by ping.

`testnet` and `devnet` work the same way. For the Alpenglow community cluster name a node that answers: `--cluster alpenglow-community --rpc-url http://YOUR_NODE:8899`.

The whole pipeline, with the site's files, the history and the notifications, takes a server and [some more keys](docs/ARCHITECTURE.md#full-production-automation).

---

## Roadmap

The same steps as on [sonda.network](https://sonda.network/#roadmap).

**First scripts, 2023 to March 2026. Done.** Written to choose a datacenter for the Solya validator by the results of validators that already run there. They grew into a pipeline that checks the location of every node.

**The site, April to May 2026. Done.** sonda.network on four clusters: decentralization metrics and the state of the services that validators depend on.

**Every validator and datacenter, May to December 2026. Done.** Lists with filters and a page for every [validator](https://sonda.network/validators/) and every [provider](https://sonda.network/datacenters/): shared risk, votes and finality, [who hears whom](https://sonda.network/who-hears-whom/), [what a validator earns](https://sonda.network/validator-earnings/), the [rules of the delegation program](https://sonda.network/sfdp/), and the [methodology](https://sonda.network/methodology/).

**History, since December 2026. In progress.** Where the stake was since [May 2021](https://sonda.network/history/?days=2021), the places and [moves](https://sonda.network/history/) of every validator since May 2024, [outages](https://sonda.network/outages/), and the results of every validator and provider by epoch. What came with it: [where to run a node](https://sonda.network/where/), [how to join a cluster](https://sonda.network/join/), [announced work](https://sonda.network/maintenance/), the [next upgrades](https://sonda.network/upgrades/), [what if it fails](https://sonda.network/what-if/), [what a move changes](https://sonda.network/moving/), [the year 2026](https://sonda.network/solana-validators-2026/) and [this week](https://sonda.network/week/).

**Open data, since December 2026. In progress.** The data is open as files, the whole history also as [tables](docs/DATA.md#tables-for-spreadsheets-and-notebooks), and every page with numbers can be taken as [Markdown](https://sonda.network/datacenters.md), JSON or CSV. An [API](https://sonda.network/api/) answers questions by a plain address, [AI assistants](https://sonda.network/mcp/) can ask as well, there is a feed for every validator, a [calendar](https://sonda.network/upgrades/#calendar) to subscribe to and [charts](https://sonda.network/embed/#charts) for other sites. Next: credits for tools built on SONDA.

**Validator Score and Datacenter Score. Vision.** One score for a validator and one for a datacenter, with public weights, so that anyone can repeat the count. Then ratings, a stake pool that delegates by the score, alerts, more languages.

---

## Built By

Created and maintained by [Solya Validator](https://solya.studio), an independent Solana validator running since September 2021. Hosted in Hong Kong since September 2026 (AS206264, Amarutu Technology).

Identity: `HwN6eoEe9N3kwHi66hpQDBMFPk6ASQGthWKPX5MZmisp`
Vote: [`HwcVgFSgmfeeF7zGFUBLoVA8Hpx8rtwyfCrJ1npBaSVC`](https://stakewiz.com/validator/HwcVgFSgmfeeF7zGFUBLoVA8Hpx8rtwyfCrJ1npBaSVC)

Project Twitter: [@SondaNetwork](https://x.com/SondaNetwork)
Operator Twitter: [@SolyaOS](https://x.com/SolyaOS)

---

## Contributing

SONDA is open source under MIT. Contributions welcome via pull requests. For larger changes, open an issue first to discuss the approach.

The tests need no server, no keys and no internet, and take a few seconds:

```bash
pip install -r requirements.txt pytest
python3 -m pytest
```

They are made-up networks in which the right answer is known: a node in Tokyo that every database puts in Frankfurt, a validator that misses nine votes, a place that goes dark. If you change how something is counted, add the case that made you change it.

When working with the codebase, note the security model: `automation/config.yaml` contains live API keys and is gitignored. The `.githooks/pre-commit` hook blocks accidental commits of this file and detects obvious secret patterns. Enable hooks after cloning:

```bash
git config core.hooksPath .githooks
```

---

## License

[MIT](LICENSE)
