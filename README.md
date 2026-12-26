# SONDA

**Solana Observatory for Network Decentralization Analysis**

> Network analytics and tactical infrastructure intelligence for Solana validator operators.

[![Status](https://img.shields.io/badge/status-live-brightgreen)]()
[![Tests](https://github.com/SolyaUk/sonda/actions/workflows/tests.yml/badge.svg)](https://github.com/SolyaUk/sonda/actions/workflows/tests.yml)
[![Python](https://img.shields.io/badge/python-3.10+-blue)]()
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

- **Live dashboard:** [sonda.network](https://sonda.network)
- **Public data:** [what the files are](#public-data-on-cloudflare-r2), for example [the numbers of mainnet](https://data.sonda.network/current/mainnet-beta/network_summary.json)
- **Events as they happen:** [SONDA Network Events](https://t.me/sonda_network_events) in Telegram, and the same as a feed for readers, Slack and Discord: [Atom](https://data.sonda.network/events.xml), [JSON Feed](https://data.sonda.network/events.json)
- **Follow one validator:** a feed for each of them, `https://data.sonda.network/feeds/{vote account}.xml`: moves, commissions, outages, software, whether the Foundation delegates to it, and warnings for its operator. No account, no bot
- **What comes next, in your calendar:** [calendar.ics](https://data.sonda.network/calendar.ics) for Google Calendar, Apple Calendar or Outlook: when testnet, devnet and mainnet move to the next release, when its new rules begin to open, which rule opens with the next epoch, when the Jito pool counts its scores. One cluster only: `calendar/testnet.ics`, `calendar/devnet.ics`, `calendar/mainnet-beta.ics`; the next epochs of mainnet: `calendar/epochs.ics`; the work that a hosting provider has announced: `calendar/providers/teraswitch.ics` and [others](#what-the-providers-announce).
- **The whole history as tables:** eleven CSV files for spreadsheets and notebooks: the network, its providers, countries, cities and clients epoch by epoch since 2021, where every validator stood, commissions, outages. [How to read them](#tables-for-spreadsheets-and-notebooks)
- **Project Twitter:** [@SondaNetwork](https://x.com/SondaNetwork)

> [!NOTE]
> SONDA is built and maintained by [Solya Validator](https://solya.studio) as a public good. The pipeline runs continuously on production, updating every 60 seconds for mainnet and alpenglow-community, every 5 minutes for testnet and devnet. The first version shipped as part of [Colosseum Frontier 2026](https://colosseum.org/frontier); since then the lists and pages of validators and hosting providers, the history of the network since May 2021 and the methodology have gone live.

Cited in [The State of Solana: Network Health and Resilience](https://www.fcatalyst.com/trends-and-signals/the-state-of-solana-network-health-and-resilience) by the Fidelity Center for Applied Technology, October 2026.

---

## Contents

- [Why SONDA?](#why-sonda)
- [What the data has said so far](#what-the-data-has-said-so-far)
- [Who is this for?](#who-is-this-for)
- [What SONDA Analyzes](#what-sonda-analyzes)
- [Repository Layout](#repository-layout)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Output Format](#output-format)
- [Production Status](#production-status)
- [Roadmap](#roadmap)
- [Built By](#built-by)
- [Contributing](#contributing)

---

## Why SONDA?

SONDA is built for a specific question: how to make tactical decisions about Solana validator infrastructure. Operators face concrete trade-offs every week, and the data needed to answer them is scattered across half a dozen tools.

**Tactical placement for operators.** Where should the next validator node go? Which cities and ASNs already concentrate too much stake? Which datacenters have a track record of stability versus recurring delinquency? SONDA aggregates the data you would otherwise collect by hand.

**Per-validator and per-datacenter history.** Validators move datacenters. Operators switch to backup nodes. ASNs grow and shrink. SONDA tracks all of this over time: every validator since May 2024, the stake by provider and country since May 2021.

**Verified data foundation.** Every IP is checked against four independent geolocation providers (DB-IP, IPInfo, GeoJS, ip-api), with DoubleZero device locations used as protocol-verified ground truth. Databases are often wrong about rented servers, so SONDA also proves the location of validators: by ping from a public network of probes, and where ping does not reach by their neighbours, the routers before them and the lists of the providers themselves. Without this foundation, every map and metric on top of it would inherit the errors of whichever single source was chosen.

**Multi-cluster coverage.** Mainnet, testnet, devnet, and `alpenglow-community`, the community cluster where protocol changes run before the public networks. It started with the Alpenglow consensus, which mainnet has been running since epoch 1064, and has been testing post-quantum transaction signatures since December 2026. Each cluster looks very different. SONDA covers all four with the same pipeline.

**Decentralization metrics as foundation, not headline.** Nakamoto, HHI, Gini, and Shannon entropy across four dimensions (country, ASN, city, validator) are computed every cycle and published as part of the data. They support the tactical pages rather than being the primary product.

---

## What the data has said so far

- **Leaving Europe costs no votes.** After 619 moves out of Europe since May 2024 the vote rewards were, in the middle, exactly what they had been. [What a move costs](#what-a-move-costs)
- **The distance costs the network 2.7% of its time.** A turn led from Tokyo takes 175 milliseconds longer than one led from Frankfurt, because the signatures come from where the stake is. [What the way costs](#what-the-way-costs)
- **It takes about 62,000 SOL of stake to pay for the admission ticket without any commission.** Nine of ten validators earn more than the ticket costs. [Does a validator pay for itself](#does-a-validator-pay-for-itself)
- **With less than 100,000 SOL of stake fewer than half of the validators are still there a year later,** with more it is eight of ten. [Who is still there](#who-is-still-there)
- **On 7 December 2026 8.8% of all stake left one hosting provider within an hour,** four hours before the provider asked its customers to change their passwords, and the chain did not notice any of it. [When they leave in a hurry](#when-they-leave-in-a-hurry)
- **Databases put servers into the wrong city,** so nine of ten places are proven by ping. [Locations proven by ping](#locations-proven-by-ping)

---

## Who is this for?

| Audience | What SONDA gives them |
|---|---|
| **Validator operators** (primary) | Tactical decisions on placement, datacenter and ASN selection, backup-node patterns, infrastructure timing |
| **Stake pool operators** | Due diligence on validator candidates, datacenter and provider risk visibility |
| **Researchers and journalists** | Measurable decentralization data across four dimensions, full historical context |
| **SOL stakers** | Where stake actually concentrates, which providers and regions dominate |

---

## What SONDA Analyzes

### Network Nodes (5,000+ per scan on mainnet)

| Category | Description |
|---|---|
| Validators | Active, hidden (no gossip), inactive (delinquent) |
| RPC Nodes | Public RPC endpoints in gossip |
| DoubleZero | DZ devices, connected validators, multicast groups |
| BAM / Jito | Block engines, shred receivers, NTP servers, BAM nodes |
| Harmonic | Auction engines, TPU relayers, bundles |
| Other | Entrypoints, co-hosted nodes, backup nodes |

### Geolocation: 4-source cross-verification

```
DB-IP ───── IPInfo ───── GeoJS ───── ip-api (used only for discrepancies)
                                       │
                       DoubleZero ─────┘  (protocol-verified ground truth)
```

Each IP receives a confidence score (high, medium, low) based on source agreement. Discrepancies are preserved with full alternatives for audit. Geo overrides from DZ devices automatically correct mislocated carrier IPs.

### Locations proven by ping

No answer comes back faster than light travels in fiber: 1 ms means that a server is at most about 100 km away. A detour only makes the answer longer, so it can hide a right location but never make up a wrong one. SONDA asks probes of different networks near the place that the databases name. If they are not close, it searches the world for probes that are.

A location counts as proven when probes of two different networks in one city get an answer within 2 ms and no other answer contradicts it. If three networks or more agree, a single contradicting probe is taken for one that is recorded in a wrong place; if only two do, one probe on every continent is asked as well. A few cities have probes of one or two networks only; there a single answer within 0.5 ms is published too, as one network, and not counted as proven. A proven location wins over every database, and what the database said stays in the record. An answer in 2 ms cannot come from farther than 200 km, and since no route is a straight line, in practice the server is in that city or right next to it. A suburb and its city are one place here.

Published per validator (`geolocation.measured`: the shortest answer, the city it came from, number of networks, date) and per cluster (`metrics.validators.location_check`: proven locations, their share of stake, how many the databases had wrong). Every location is measured again once a week. The method: [`automation/geo_watch.py`](automation/geo_watch.py). Probes: [Globalping](https://globalping.io/).

About one node in fourteen on mainnet does not answer to ping. Then its neighbours speak for it: the internet has no routes smaller than 256 addresses in a row, so such a block stands in one place. On 25 December 2026 there were 446 proven addresses with proven neighbours in the same block, and these named the right city 442 times and a town 55 km away 4 times.

Next come the routers. Operators name them after the site where they stand: `et-0-0-5.er201a-qfx-pit1-bb.teraswitch.com` is in Pittsburgh. When the traces of two probes in different networks end at routers that name the same city, no trace names another one, and the node answers within 1 ms of those routers, it is in that city ([`automation/geo_route.py`](automation/geo_route.py)). Tried on 48 nodes of 48 providers whose place was proven by ping: with two traces each the routers named the city of 22 of them, all correctly.

Last comes what the provider says itself. Amazon and Google publish which addresses belong to which region ([`automation/cloud_regions.py`](automation/cloud_regions.py)), and when a provider has data centers in only one city of a country, a database that names another town there shows where the addresses were registered.

What a location rests on is in `geolocation.basis`: `ping`, `neighbours`, `route`, `only_site` (the provider's own word) or `databases`, and for the whole cluster in `location_check.basis`. The same rules correct the places of the past, see [`analyzer/proven_places.py`](analyzer/proven_places.py).

`geolocation.since` is the day on which a validator came to the place where it is now, on mainnet back to May 2024. A new address at the same provider in the same city does not count as a move. `since_exact: false` means that it was there already when the record began.

### Decentralization Metrics

| Metric | Dimensions | What it reveals |
|---|---|---|
| **Nakamoto Coefficient** | Country, ASN, Provider, City, Validator | Minimum entities to control 33% of stake |
| **Superminority** | Country, ASN, Provider, Validator (at 20 / 33 / 40 / 50 / 66%) | Geographic and organizational concentration thresholds. 20 and 40 are the Alpenglow lines: that much stake offline ends one-round finality, and finality itself |
| **HHI** | Country, ASN, Provider, Validator | Market concentration (competitive vs monopolistic) |
| **Gini Coefficient** | Validators | Stake inequality distribution |
| **Shannon Entropy** | Country, ASN, Provider, Validator | Diversity and evenness of distribution |

Stake whose location is unknown (validators that are down) is published separately and is not counted as a country or a provider.

### What a validator does for the network

A list sorted by stake or by a performance score puts exchanges and private nodes on top. These numbers answer another question: does stake given to this validator make the network harder to stop? They are plain facts, without weights or points.

| Metric | What it is |
|---|---|
| **Shared fate** | The share of stake at the same provider or in the same country: everything that would go dark together with this validator. It has happened: in November 2022 one provider took over 20% of Solana's stake offline in a day. The number of the network is the average over stake. Stake given to a validator below the average lowers it, stake given to one above it raises it, exactly |
| **Time offline** | Minutes and outages in the last 30 and 90 days and since May 2026, from snapshots taken every minute. Checked against vote credits on the chain over 52,000 pairs of validator and epoch |
| **Record of commission** | When a validator raised its commission or its share of MEV, on mainnet from the chain for up to 512 epochs |
| **Commission ahead** | Since June 2026 ([SIMD-0249](https://github.com/solana-foundation/solana-improvement-documents/blob/main/proposals/0249-delay-commission-updates.md)) the rewards of an epoch are paid with the commission that stood on chain when the epoch before began. So a raise is there to be seen at least one full epoch before it costs anything, and stake that is deactivated in that time does not pay it. SONDA shows it within a minute |
| **Checks** | Misses less than 1% of votes, at least 99.9% online in 90 days, does not hold its leader slots for too long, takes 10% or less, has a name. Each one is passed, failed, or left open when there is nothing to judge by |

Published per validator (`shared_fate`, `uptime`, `commission_record`, `commission_ahead`, `checks`), per cluster (`metrics.validators.decentralization.shared_fate`, `metrics.validators.checks`) and per epoch since April 2026 (`trends.json`), where every change of shared fate is split into three parts: validators that moved, stake that was delegated somewhere else, validators that came and left.

### Who delegates the stake

What one decision has given to a validator, one decision can take away. And a validator does not choose who stands next to it, but whoever delegates to it does. [Trillium](https://trillium.so) sorts the stake accounts of mainnet by their authorities and says how much of the stake of a validator comes from the Solana Foundation, how much from stake pools, and how much from owners that nobody has a name for. SONDA asks what that means for the network:

| Metric | What it is |
|---|---|
| **Dependence** | The shares of the Foundation, of all pools together and of everybody else in the stake of a validator, and how large its largest source is. The larger it is, the more depends on a single decision |
| **The Foundation on the map** | For the average SOL that the Foundation delegates: how much of all stake stands at the same provider or in the same country. Lower than the number of the network: it goes where others are not. And its effect: the shared fate of the network minus what it would be without this stake |
| **After the Foundation** | What became of the validators to which the Foundation stopped delegating since May 2024: how many still vote after 30, 90 and 365 days, by the stake that they had from others |

Per validator `stake_sources`, for the network `metrics.stake_sources`, epoch by epoch since May 2024 `epochs/mainnet-beta/stake_sources.json` and `after_foundation.json`. The method: [`analyzer/stake_sources.py`](analyzer/stake_sources.py), [`automation/source_watch.py`](automation/source_watch.py).

### What a move costs

Does a validator earn less when it leaves Frankfurt? Every move is an experiment: the same validator, another place. For each one on mainnet since May 2024 SONDA compares what the validator earned by voting in the ten epochs before and in the ten after, always against the middle validator of the same epoch, and does the same with those that stayed where they were.

| As of 25 December 2026 | Cases | Change in the middle, points of 100 | Half of them lie between |
|---|---|---|---|
| Moves | 4,138 | 0.00 | -0.03 and +0.03 |
| of these, out of Europe | 619 | 0.00 | -0.03 and +0.04 |
| Validators that stayed | 17,669 windows | 0.00 | -0.02 and +0.01 |

So for the votes the place makes no difference. Validators that did badly before are counted apart: 85% of those that moved did much better afterwards, 57% of those that stayed. The move itself cost 10 minutes of votes in the middle in 2024 and less than half a minute in 2026.

The summary is `epochs/mainnet-beta/after_move.json`, also by the way they went, by country, by city and by the rules of voting that were in force; all moves are in `after_move_cases.json`, and those of one validator in `after_moves` of its file in `series/`. The method: [`automation/after_move.py`](automation/after_move.py).

### What a block brings

The other half of what a validator earns are its blocks. Who leads a slot is drawn by lot, so the slots of one validator are worth as much as those of another, and what they have brought (fees, Jito tips, other payments to the leader) says what a place is worth. SONDA counts it per leader slot, for the last ten epochs, always against the average of the same epoch, and compares a place with the rest of the world with the same software, because the software decides where the tips come from. With every number comes the range in which it lies with 95% certainty.

From 14 to 23 December 2026 a slot led from Asia brought 6% less (between 1 and 12% less), from Hong Kong 13% less (6 to 21%); for Europe, North America, Tokyo and Singapore there was no clear difference. In numbers: with 100,000 SOL of stake the blocks bring about 1.3 SOL an epoch besides the tips, so 6% are less than a tenth of a SOL.

The result is `epochs/mainnet-beta/block_income.json`, by continent, country, city and software, together with what a slot has brought on average in every epoch. The figures of the blocks are those of [Trillium](https://trillium.so). The method: [`automation/block_income.py`](automation/block_income.py).

### Does a validator pay for itself

Since Alpenglow every epoch costs a validator the admission ticket, 0.8 SOL in December 2026, however small its stake is. SONDA adds up what an epoch brings to the operator: the commission on inflation, as the chain has paid it, the fees of the blocks, what is paid beside the blocks, and the commission on Jito tips.

In the ten epochs until 23 December 2026 nine of ten validators earned more than the ticket costs; by commission alone it would be fewer than half of them, the others live on their blocks. It takes about 62,000 SOL of stake to pay for the ticket without any commission, and about 39,000 with a commission of 5%. What a server costs is not in these numbers. Of the 337 validators to which the Solana Foundation delegates 330 earn their ticket, and without its stake 221 of them would: one in three depends on it for that, in Asia more than two in five (`foundation`). `at_other_prices` says how many validators would earn a ticket that costs a quarter, half or twice as much, for the [discussion](https://github.com/solana-foundation/solana-improvement-documents/discussions/730) about its price.

Per validator `earnings`, for the network `metrics.earnings`, and all of it in `epochs/mainnet-beta/earnings.json`. The method: [`automation/earnings.py`](automation/earnings.py).

### Who is still there

Mainnet had 1,727 validators in May 2024 and has 650 in December 2026. For the first epoch of every month since then SONDA takes everybody who voted in it with at least 1,000 SOL and looks who still votes 90, 180 and 365 days later.

| Stake on 2 December 2025 | Validators | Still there a year later |
|---|---|---|
| 1,000 to 30,000 SOL | 70 | 46% |
| 30,000 to 60,000 | 102 | 44% |
| 60,000 to 100,000 | 107 | 46% |
| 100,000 to 300,000 | 319 | 81% |
| more than 300,000 | 203 | 85% |

A year before, from December 2024 on, 38 of 100 were still there after a year, now it is 70. The place is compared among validators of the same size on the same day: half a year later 20 of 100 more were still there in South America than elsewhere (between 10 and 29 with 95% certainty), in Europe 6 less (between 1 and 11). That says what followed, not why: who goes where few others are may be more serious from the beginning, and some stake pools prefer such places.

It was the same before (`places_by_year`). Of the validators of 2025 so many more or fewer of 100 were still there a year later: South America +23 (10 to 36), Africa +29 (14 to 44), Asia and North America no clear difference, Europe -6 (-10 to -2).

Validators whose vote account is closed today are counted as well: their history stays on the chain, for whoever knows the address, and SONDA has found nearly all of them. All months, sizes and places are in `epochs/mainnet-beta/survival.json`. The method: [`automation/survival.py`](automation/survival.py).

### Since 2021

Where the stake of mainnet stood, epoch by epoch since May 2021:

| | September 2021 | October 2022 | May 2024 | December 2026 |
|---|---|---|---|---|
| Validators | 971 | 2,155 | 1,727 | 651 |
| Largest provider | Amazon 38% | Hetzner 23% | Latitude.sh 18% | TeraSwitch 31% |
| Largest country | Germany 20% | Germany 23% | United States 23% | Germany 36% |
| Shared fate | 25.6 | 22.4 | 18.1 | 29.5 |

From July 2021 to June 2022 Amazon alone had more than a third of the stake, enough to stop the network. At the beginning of November 2022 Hetzner, where 23% of the stake and half of all validators were, blocked Solana, and within a few days they were gone from there. The stake was spread best in January 2023 and in May 2024. Since then it has gathered again: in February 2026 the shared fate was 31, the highest of all these years, and Germany has never had as much of the stake as in 2026.

The files are `epochs/mainnet-beta/past_2021.json`, `past.json` (from May 2024) and `trends.json` (from April 2026). The first one is put together from public records of the time; the provider is reliable, the country is right for about nine tenths of the stake. Validator Health Reports of the Solana Foundation from 2022 and 2023 name the same numbers of validators to within 1.5%. The method: [`automation/past_from_records.py`](automation/past_from_records.py), [`automation/past_from_chain.py`](automation/past_from_chain.py).

### What followed

And the stake? For everything of that kind that validators did on mainnet from May 2024 to December 2026 SONDA compares their stake 90 days later with peers that had about the same stake in the same epoch and did nothing.

| What the validator did | Cases | Its stake after 90 days | Its peers | Did better than so many of 100 peers |
|---|---|---|---|---|
| Moved to South America | 46 | +21% | -3% | 71 (61 to 82) |
| Moved to Asia | 205 | +4% | -3% | 60 (56 to 65) |
| Moved within the continent | 2,006 | -4% | -7% | 53 (52 to 55) |
| Lowered the commission to 0% | 430 | +11% | -5% | 61 (57 to 65) |
| Raised the commission, to 5% at most | 340 | -26% | -4% | 42 (38 to 46) |
| Lowered the commission on MEV to 0% | 639 | -8% | -6% | 53 (49 to 56) |
| Did not vote for 6 to 24 hours | 491 | -18% | -5% | 44 (42 to 46) |

50 of 100 means no difference; in brackets where the number lies with 95% certainty. This is what followed, not proof of a cause: whoever lowers the commission may do other things as well. After 30 and 180 days, and everything else: `epochs/mainnet-beta/what_followed.json`. The method: [`automation/what_followed.py`](automation/what_followed.py).

### Infrastructure Intelligence

| Source | Data |
|---|---|
| **DoubleZero** | Device locations, validator connections, multicast groups |
| **BAM** | Node topology, validator mapping, stake %; IBRL: how long every validator holds its leader slots |
| **Rakurai** | MEV-optimized validator detection, geo distribution |
| **Trillium** | Client types, vote latency, slot duration, SFDP status, stake accounts sorted by who delegates them |
| **Endpoints** | 90+ infrastructure endpoints with per-service reachability checks |
| **Stake pools** | Ranks and stake in Jito, xSHIN, SOL Strategies, JPool and JagPool, the pool's own reasons, number of funded places. Scores and shares of Jito come from the account of its steward program on chain |
| **Outlook for the Jito pool** | The rules of the steward applied to the same accounts by SONDA, every six hours: who keeps a place at the next scoring if everybody goes on as now, what the last place takes now, took in the past epochs and will take, and for everybody without a place the smallest change that gives one, with the epoch in which it does. The last scoring is repeated every time, and the outlook is published only while at least 98% of its scores come out the same as on chain; a forecast made as many epochs before it is compared with what came |
| **Validator age** | Epochs with vote credits, counted the way Jito does it (JIP-25) from on-chain ValidatorHistory |
| **Where validators stood since May 2024** | The ValidatorHistory program of Jito keeps the stake, the address and the client of every validator for 512 epochs. With the routing tables (iptoasn.com) and location tables (DB-IP Lite) of those months SONDA turned the addresses into providers, countries and cities, back to 9 May 2024. For the epochs that we have seen ourselves the provider comes out right for 99.4 to 100% of the stake |
| **Where they stood since May 2021** | What others wrote down at that time and put on GitHub: the delegation program of the [Solana Foundation](https://github.com/solana-labs/stake-o-matic/wiki) every data center with its stake, Marinade Finance ([1](https://github.com/marinade-finance/staking-status), [2](https://github.com/marinade-finance/delegation-strategy-pipeline)) the stake and the vote credits of every validator. The names of the towns come from the location tables of the time, which are often wrong about servers; where the address of a validator is known, SONDA uses it to find out what a name really meant |
| **Ready for the next upgrades** | A new feature is switched on by a feature gate, for everybody at once. From then on a validator whose software does not know the gate counts differently from the others and falls off the network. Every node announces a number made of all the gates it knows. SONDA calculates the same numbers from the source code of every release of Agave and Firedancer, so it can tell for each of the next activations how much of the stake is ready, and what a single validator is missing. The order of the activations, the lowest releases for them and the version floor are published by Anza. The past is there as well: how ready mainnet was for about a hundred gates that were opened since May 2024, and how fast the stake moved to every release |
| **Protocol** | Consensus mode, feature gates, BLS pubkeys, genesis hash, rollback detection, cluster status from every configured RPC |

### Voting under Alpenglow

Vote credits are lamports now and only repeat the stake. The number of votes can still be read from them, and SONDA does it every 20 seconds on every cluster.

| Metric | What it is |
|---|---|
| **Missed votes** | Exact count per validator and epoch: growth of credits divided by the lamports of one vote. Votes that many validators missed together, because the leader wrote few votes into its block, are counted apart |
| **Outages** | When a validator stopped voting, for how long, and how many votes it cost |
| **Share in finalization** | How often a validator's signature is in the certificate that makes a block final. By continent, country, provider and city it is shown next to the share of stake |
| **Admission tickets** | Under Alpenglow every epoch costs a validator 0.8 SOL from its vote account, and an account without the money is left out. For how many more epochs the balance and the commission pay, and whether anybody tops it up |
| **Post-quantum signatures** | On clusters with version 2 transactions: the share of ML-DSA-44 signatures and the size of such transactions. On every cluster: how much of the stake runs software that can read them |

The method and how it was checked: [`automation/vote_watch.py`](automation/vote_watch.py), [`automation/ticket_watch.py`](automation/ticket_watch.py), [`automation/pq_watch.py`](automation/pq_watch.py).

### What the way costs

Under Alpenglow a leader may begin when validators with 60% of the stake have signed the block before its own, and three quarters of the stake stand in Europe. So the chain waits longer when its leader is far from there. How long, the chain can say itself: one block in 200 is asked in which second it was made, the schedule says who led the turns in between, and an epoch gives 2,160 such equations. Epochs 1123 and 1124, 24 to 26 December 2026, places compared on the same software:

| A turn led from | is longer by | |
|---|---|---|
| North America | 55 ms (44 to 66) | than a turn led from Europe |
| Asia | 148 ms (135 to 161) | |
| Amsterdam, London, New York, Chicago | 20, 32, 36, 51 ms | than one led from Frankfurt |
| Singapore, Hong Kong, Tokyo | 150, 171, 175 ms | |

A turn is four blocks and lasts 866 ms on average. All together this takes 2.7% of the time of the chain (2.4 to 2.9), against a chain with all its leaders in Europe: that is the price of a network that does not stand in one place. The leader itself pays nothing: a move out of Europe costs no votes, and blocks are not skipped more often after a distant leader. The Solana Foundation measured the [first block of a turn](https://solana.com/news/lowering-slot-time-and-validators-economic) in the summer, before Alpenglow: 28 ms late when the leader before stood within 500 km, 122 ms beyond 8,000 km.

The feature gate `Alpenglow fast leader handover` lets a leader begin before the signatures have arrived, and most of this should go away. SONDA measures it every epoch, on mainnet and testnet, so the difference will be seen: `epochs/<cluster>/pace.json`. The method: [`automation/pace_watch.py`](automation/pace_watch.py).

### Joining a cluster

A node that starts takes a snapshot of all accounts from another node. What its operator has to know for that changes without notice, so SONDA asks every ten minutes, with the same question that a starting node asks (`HEAD /snapshot.tar.bz2`), and downloads nothing. `current/<cluster>/snapshots.json` has the answers:

| What | Why it matters |
|---|---|
| **Shred version** | It is new after every restart of a cluster, and nodes with another one are not heard. Taken from what most of the stake runs on |
| **Validators from the documentation** | Agave recommends a few for `--known-validator`. Which of them are still online, and which give a snapshot now |
| **Who gives a snapshot** | Every node that does, on all four clusters: how many slots one would have to replay after it, the size, how often it was there in the last seven days |
| **The same file elsewhere** | Nobody can check a snapshot before using it, but all nodes make the full ones at the same slots. How many others have the same hash for that slot, and how many another one |
| **Entrypoints** | Which of them answer |

The method: [`automation/snapshot_watch.py`](automation/snapshot_watch.py).

### What the providers announce

Planned work can take a validator down as surely as an accident, and it is public days before, on a page where no operator looks every morning. Once an hour SONDA reads the status pages of TeraSwitch, Cherry Servers, OVHcloud, Servers.com and Latitude.sh, in the way these pages offer to programs. `notices.json` has what is going on now, what is ahead and what was in the last 60 days, each with its time, the cities it names, how many validators stand there and what it is about:

| `part` | Means |
|---|---|
| `site` | The network or the power of a place: a validator there can lose votes |
| `rack` | One rack or room: most validators there will not notice |
| `backbone` | A line between places: packets take a longer way |
| `service` | The panel, virtual servers and the like: a server that runs does not care |

The operator of a validator finds work of the first kind in its feed (`feeds/{vote account}.xml`) up to two weeks before, and every provider has a calendar to subscribe to, for example [`calendar/providers/teraswitch.ics`](https://data.sonda.network/calendar/providers/teraswitch.ics). Next to a common outage stands what the provider wrote about it. The method: [`automation/provider_notices.py`](automation/provider_notices.py).

### When they leave in a hurry

On 7 December 2026 somebody broke into Latitude.sh, where 102 validators with 15.1% of Solana's stake stood. Within one hour of that evening twelve of them took 8.8% of all stake to other providers, and nearly all of it belonged to two operators with five validators each; by the next morning twenty had gone, with 10.2%. Four hours after the rule below would have spoken, the provider asked its customers to change their passwords. The chain did not notice any of it.

SONDA sees every address every minute, so it can tell such an hour from the many others: validators go to a spare server and back for every new release, and one operator moves eighteen of them at once. The rule asks for at least 2% of all stake within an hour, three operators, two destinations, hardly anybody who arrives, and no wave through the whole network. Played over seven months and 27,000 changes of an address it speaks up twice: when TeraSwitch was down on 12 August, and on this evening, at 21:22 UTC. From now on the [public channel](https://t.me/sonda_network_events) hears of it within a minute.

`epochs/mainnet-beta/departures.json` has both, minute by minute: how many stood there, in which half hour the most stake went and how many operators that were, how many went where, how many were back a day later. The method: [`automation/departures.py`](automation/departures.py).

### When blocks are missing

Every slot has a leader who should make a block, and on a normal day one or two slots in a thousand stay empty. The share that everybody shows counts from the beginning of the epoch, so an hour of trouble drowns in the day around it. SONDA takes the difference between two looks and knows what the last ten minutes were like. On 14 December 2026 that was up to 18.7% from 06:26 to 07:47 UTC, while the share of the epoch said 3.8%.

`halts.json` of mainnet lists such times since 25 May 2026 under `skipped`, sixteen until 24 December. Nine of them are the beginning of an epoch in the first two weeks of Alpenglow, a bug that Agave 4.4 repaired; the last was on 1 November. The public channel hears of it when a tenth of the blocks is missing and it goes on. The method: [`automation/skipped_slots.py`](automation/skipped_slots.py).

### How old a figure may be

An outside source can stop without an error: it keeps answering, with the figures of last month. One score did that for 59 epochs before anybody noticed. So every source is judged in every snapshot, by the epoch of its figures where it names one, otherwise by the last time that the value of any validator changed. `metrics.sources` in `network_summary.json` has the result:

| Field | Meaning |
|---|---|
| `epoch` | Epoch of the figures, when the source names it |
| `changed` | Last time that something in it changed, when it does not |
| `max_epochs`, `max_days` | The age that is still accepted |
| `stale` | Older than that |
| `hidden` | Fields of the validators that are not published until the source is back |

---

## Repository Layout

```
sonda/
├── analyzer/                       Core network analysis pipeline
│   ├── solana_analyzer.py          Real-time snapshot collector
│   ├── validator_age.py            Validator age (JIP-25) from on-chain data
│   ├── upgrades.py                 What is about to be switched on, and whose software is ready for it
│   ├── solana_history.py           Historical geo data collector
│   ├── endpoints.yaml              Infrastructure endpoint configuration
│   ├── dc_overrides.yaml           Hosting provider registry (names, sites, status pages)
│   ├── metros.yaml                 Large cities with their suburbs and data center towns
│   ├── network_names.yaml          Network names in epochs recorded before December 2026
│   ├── geo_overrides.yaml          DZ-verified location overrides
│   ├── geo_measured.yaml           Locations measured by ping and checked by hand
│   ├── proven_places.py            Where a node stands that does not answer to ping
│   ├── stake_sources.py            On how few decisions the stake hangs: the Foundation, pools, all others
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
│   ├── pq_watch.py                 Post-quantum signatures in recent blocks
│   ├── geo_watch.py                Locations of validators proven by ping
│   ├── geo_route.py                Where ping does not reach: what the names of the last routers say
│   ├── cloud_regions.py            In which region Amazon and Google keep an address, by their own lists
│   ├── snapshot_watch.py           How to join a cluster today: shred version, who gives a snapshot
│   ├── source_watch.py             How much of the stake the Foundation and the pools gave since May 2024
│   ├── pace_watch.py               How fast the chain runs, and what the way between its leaders costs
│   ├── pools_fetch.py              Stake pool ranks and on-chain pool stake
│   ├── validator_series.py         Stake and performance of every validator, epoch by epoch, from the chain
│   ├── after_move.py               What validators earned before and after every move since May 2024
│   ├── block_income.py             What a leader slot brings, by place and by software
│   ├── earnings.py                 Does a validator pay for its admission ticket, and out of what
│   ├── survival.py                 Who is still there after 90, 180 and 365 days, by stake and by place
│   ├── what_followed.py            What became of the stake after a move, a new commission or an outage
│   ├── series_upload.py            Many small files to R2, only those that have changed
│   ├── steward_rules.py            Rules of the Jito stake pool, repeated from the chain
│   ├── outage_from_credits.py      An outage counted from vote credits, for the time before SONDA saw it
│   ├── dc_logos.py                 Hosting provider logos
│   ├── logo_tile.py                A tile for logos that the dark or the light theme would swallow
│   ├── telegram.py                 Public and debug bot notifications
│   ├── network_events.py           What the public channel is told: when something begins and when it is over
│   ├── events_feed.py              The same messages as Atom and JSON Feed
│   ├── heartbeat.py                Signal for an outside watch that notices when SONDA is silent
│   ├── update.sh                   One-command server update with rehearsal and rollback
│   ├── config.example.yaml         Configuration template
│   └── README.md                   Configuration and operation guide
│
├── systemd/                        Service definitions
│   ├── sonda.service               systemd unit (multi-worker orchestrator)
│   ├── sonda-logrotate             Log rotation config
│   └── README.md                   Installation and troubleshooting
│
├── tests/                          What SONDA says, checked against small networks where the answer is known
├── requirements.txt                Python packages
├── .github/workflows/tests.yml     Runs the tests on every push
├── .githooks/pre-commit            Blocks accidental secret commits
├── .gitignore                      Protects config.yaml with real keys
├── LICENSE                         MIT
└── README.md                       This file
```

`sonda_data/` (snapshots, SQLite, history, R2 staging) lives separately at `/home/solya/sonda_data/` on the production server. Not part of this repository.

---

## Architecture

### Real-time pipeline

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
        │     └── Write snapshot JSON (~5MB)      │
        │                                          │
        │  2. automation/split_snapshot.py        │
        │     └── 4 role-specific JSON files      │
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
| Every 20 seconds | Who votes: `vote_watch.py` |
| Every minute, every 5 minutes | Post-quantum signatures, the money for the admission tickets: `pq_watch.py`, `ticket_watch.py` |
| All the time, slowly | Every address is measured again once a week: `geo_watch.py`, `geo_route.py` |
| Every 10 minutes | Who gives a snapshot: `snapshot_watch.py` |
| Every hour | Pictures of links, what providers announce, the calendars, the lists of upgrades: `link_cards.py`, `provider_notices.py`, `calendar_feed.py`, `upgrades.py` |
| Every 6 hours | The rules of the Jito pool and the series of every validator, from the chain: `steward_rules.py`, `validator_series.py` |
| Every day, every week | Copies of the database, logos: `timeseries.py`, `validator_logos.py`, `dc_logos.py` |
| Once an epoch | Trends, moves, outages, weeks, timelines, feeds, tables, what a block brings, who is still there: `epochs.py` and the modules that it calls, `source_watch.py` |

### Cluster rollback detection

The `alpenglow-community` cluster is restarted from a new genesis or from a snapshot whenever its tests need it. SONDA's timeseries layer distinguishes three rollback types using `genesis_hash`, `epoch`, and `slot`:

| Scenario | Signal | Response |
|---|---|---|
| **Regenesis** | genesis_hash changed | Skip all comparisons, warn |
| **Epoch rollback** | Same genesis, lower epoch | Skip epoch comparison, warn |
| **Slot rollback within epoch** | Same genesis, same epoch, lower slot | Info-level log |

The same logic protects other clusters from incorrect epoch summaries during rare restart events.

### API cache TTL strategy

Not all data changes at the same rate. SONDA caches intelligently.

| Source | TTL | Rationale |
|---|---|---|
| Gossip, Validators, Epoch | Always fresh | Core monitoring, never cached |
| DZ devices, users, multicast | 5 min | Three clusters share one source |
| BAM validators, nodes | 2 min | Fast-changing connections |
| Trillium | 30 min | Updates several times per epoch |
| Rakurai | 1 hour | Validator list changes slowly |
| BAM IBRL, stake | 1 hour | IBRL appears an hour after the epoch ends; scores older than 3 epochs are not shown |
| Stake pools | 30 min | Pools rescore from several times per epoch to once in ten epochs |
| validator-info | 15 min | On-chain names, sites and icons |
| Geolocation | 7 to 30 days | Adaptive TTL with jitter, separate SQLite DB |
| SFDP epoch data | Permanent | Historical data, never changes |

---

## Quick Start

### Prerequisites

- Python 3.10+
- Solana CLI in PATH
- Optional: `doublezero` CLI for DZ data
- For automation: Cloudflare R2 bucket, Telegram bots, DB-IP and IPInfo accounts

### Standalone analyzer (no automation needed)

For a single one-off scan of any cluster:

```bash
git clone https://github.com/SolyaUk/sonda.git
cd sonda
pip install -r requirements.txt

# Mainnet scan
python3 analyzer/solana_analyzer.py \
    --cluster mainnet-beta \
    --dbip-key YOUR_DBIP_KEY \
    --ipinfo-token YOUR_IPINFO_TOKEN \
    --endpoints analyzer/endpoints.yaml \
    --geo-overrides analyzer/geo_overrides.yaml \
    --export \
    --output /tmp/snapshot.json

# Alpenglow community cluster
python3 analyzer/solana_analyzer.py \
    --cluster alpenglow-community \
    --rpc-url http://YOUR_ALPENGLOW_NODE:8899 \
    --dbip-key YOUR_DBIP_KEY \
    --ipinfo-token YOUR_IPINFO_TOKEN \
    --endpoints analyzer/endpoints.yaml \
    --export \
    --output /tmp/snapshot-alpenglow.json
```

### Historical data collector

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

See [`analyzer/README.md`](analyzer/README.md) for the full collection-to-R2-upload workflow.

### Full production automation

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

Detailed operational instructions: [`systemd/README.md`](systemd/README.md), [`automation/README.md`](automation/README.md).

### API keys

| Service | Required for | Free tier |
|---|---|---|
| [DB-IP](https://db-ip.com/) | Primary geo + ASN lookup | 1K lookups/day on free tier (paid Starter plan: 10K/day with Extended API) |
| [IPInfo](https://ipinfo.io/) | Secondary geo verification | 50K lookups/month |
| GeoJS | Tertiary geo (no key needed) | Unlimited |
| ip-api | Discrepancy resolution (no key needed) | 45 req/min |
| RIPE Stat | ASN name lookup (no key needed) | Unlimited |
| [Cloudflare R2](https://cloudflare.com/products/r2/) | Public data hosting (automation only) | 10 GB storage free |
| [Helius](https://helius.dev/) | Recommended mainnet and devnet RPC (automation) | 1M credits/month on free tier, SONDA needs about 0.65M; the public RPC takes over when they run out |
| [Telegram BotFather](https://t.me/BotFather) | Notification bots (automation only) | Free |

---

## Output Format

### Real-time snapshot (`solana_analyzer.py`)

Structured JSON with predictable field schemas per node role.

```json
{
  "timestamp": "2026-05-26T09:55:00.000000+00:00",
  "cluster": "alpenglow-community",
  "epoch": 30,
  "slot": 1641261,
  "epoch_completed_percent": 39.37,
  "genesis_hash": "3QWCajStkp68qAAgCjofJ3BpCyYfPQFxSVZppkYrSpju",
  "features": {
    "total_count": 278,
    "active_count": 278,
    "pending_count": 0,
    "pending": []
  },
  "record_counts": {
    "validator": 82, "rpc": 4, "infrastructure-node": 2
  },
  "records": [
    {
      "identity_pubkey": "...",
      "role": "validator",
      "ip_address": "1.2.3.4",
      "geolocation": {
        "country_code": "US", "city": "Ashburn",
        "asn": "AS24940", "asn_name": "HETZNER-AS",
        "confidence": "high", "discrepancy": false
      },
      "version": "0.3.2",
      "client_type": "Anza Alpenglow (1)",
      "bls_pubkey": "7B34dCYCh9wkUUmBpxrbNNsuU1gxMjRgLBs6PhDCdzMbJeyUu2tgUPkw7zJLLdobuT",
      "stake_percentage": 1.72,
      "is_rakurai": null,
      "dz_connected": false
    }
  ],
  "metrics": {
    "validators": {
      "decentralization": {
        "nakamoto": { "country": 3, "asn": 4, "city": 5, "validator": 9 },
        "hhi": { "country": 1842, "asn": 1201 },
        "gini": 0.847,
        "shannon_entropy": { "country": 0.71, "asn": 0.68 }
      }
    }
  }
}
```

`genesis_hash`, `features`, `consensus` and the per-validator `bls_pubkey` are populated on every cluster.

What is about to be switched on is in `metrics.upgrades`, on every cluster, and what a validator is missing in `upgrades` of its record:

```json
{
  "queue": [{ "id": "3jcLEDNB...", "simds": ["0550"], "title": "Double disinflation rate", "next": "testnet", "waits": false,
              "min": { "agave": "4.5.0", "firedancer": "26.12.1" }, "ready_stake_pct": 81.55, "ready_validators": 517, "unknown_stake_pct": 0.33 }],
  "later": [], "opened": [], "identified_stake_pct": 99.54,
  "floor": { "now": { "agave": "4.4.1", "firedancer": "26.10.6" }, "next": { "agave": null, "firedancer": null }, "below_validators": 1, "below_stake_pct": 0.03 },
  "calendar": [{ "release": "5.0", "recommended": ["2027-01-25", null], "activations": ["2027-02-01", null] }]
}

"upgrades": { "ready": 7, "of": 10, "misses": ["CJytyQPp...", "3jcLEDNB...", "646WmqJe..."], "below_floor": false }
```

What reaches the people who stake is in `rewards` of every validator and in `metrics.rewards` (mainnet):

```json
"rewards": { "kept_pct": 94.9, "earned_pct": 99.89, "apy_pct": 4.86, "epochs": 30 }

{ "from_epoch": 1093, "to_epoch": 1122, "epochs": 30, "epoch_days": 1.075, "possible_apy_pct": 5.13, "validators": 606, "median_kept_pct": 94.91,
  "median_apy_pct": 4.86, "stake_kept_pct": 95.89, "keep_everything": { "validators": 61, "stake_pct": 23.63 } }
```

`earned_pct` is the share of the inflation rewards that the stake of the validator could have earned in the last 30 epochs, `kept_pct` what the commission of each epoch left of it, `apy_pct` what that gives in a year, added to the stake every epoch. Inflation only: MEV gave the stakers less than 0.1% a year in December 2026. All of it is read from the chain, and what the validators got adds up to 99.9% of what the network paid. Validators with a commission of 100% are private or pay their customers themselves, so they are counted apart in `keep_everything`. The method: `staker_rewards()` in [`automation/validator_series.py`](automation/validator_series.py).

What an epoch brings to the operator is in `earnings` of the validator (averages in SOL) and in `metrics.earnings` (mainnet):

```json
"earnings": { "epochs": 10, "slots": 154.8, "commission_sol": 0.0, "blocks_sol": 1.858, "others_sol": 0.059, "tips_sol": 0.0, "net_sol": 1.117, "without_foundation_sol": 0.898 }

{ "from_epoch": 1114, "to_epoch": 1123, "epochs": 10, "ticket_sol": 0.8, "validators": 646, "covered": 581, "covered_by_commission_alone": 291,
  "not_covered": { "validators": 65, "stake_pct": 0.47 },
  "at_other_prices": [{ "ticket_sol": 0.4, "covered": 611, "not_covered": 35, "not_covered_stake_pct": 0.07 }],
  "foundation": { "validators": 337, "covered": 330, "covered_without": 221, "by_continent": { "AS": { "validators": 73, "covered": 72, "covered_without": 40 } } }, "per_100k_sol": { "blocks_sol": 1.242, "others_sol": 0.05, "tips_sol": 0.36, "inflation_sol": 14.78 },
  "needed": [{ "commission_pct": 0, "stake_sol": 61900 }, { "commission_pct": 5, "stake_sol": 39400 }, { "commission_pct": 10, "stake_sol": 28900 }],
  "by_stake": [{ "from_sol": 0, "to_sol": 25000, "validators": 47, "covered": 11, "median_income_sol": 0.13, "median_net_sol": -0.67 }] }
```

A change of the commission that does not count yet is in `commission_ahead` of the validator and in `metrics.commission_ahead` (mainnet):

```json
"commission_ahead": { "from_pct": 0, "to_pct": 95, "from_epoch": 1125, "pays": [0, 95, 95] }    // null for everybody else

{ "epoch": 1124, "raises": { "validators": 2, "stake_pct": 0.41 }, "cuts": { "validators": 1, "stake_pct": 0.02 } }
```

`pays` is the commission on the rewards of this epoch, of the next one and of the one after it, `from_epoch` the first epoch whose rewards pay `to_pct`: stake that is deactivated before it begins does not pay it.

In `metrics.upgrades`, `queue` is the official order, the gates that mainnet gets next come first; `next` is the cluster on which a gate is opened next, `waits` = it is on this chain already and opens with the next epoch. `later` has the gates that are in the code and in no queue yet. `calendar` gives the planned day and the day on which it happened.

### Historical timeline (`solana_history.py`)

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
    "HwcVgFSg...": {
      "identity": "HwN6eoEe...",
      "vote_account": "HwcVgFSg...",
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

### Public data on Cloudflare R2

The automation pipeline publishes split files to `data.sonda.network` on every cycle.

```
data.sonda.network/
├── current/
│   ├── mainnet-beta/
│   │   ├── network_summary.json     ~100 KB (meta + metrics, no records)
│   │   ├── validators.json          ~1.9 MB (~690 validators)
│   │   ├── rpc.json                 ~130 KB
│   │   ├── infrastructure.json      ~160 KB (DZ, BAM, Jito, Harmonic)
│   │   ├── cards.json               ~180 KB, a few fields of every validator, for previews and widgets
│   │   ├── snapshots.json           ~5 to 40 KB, every ten minutes: how to join the cluster, who gives a snapshot
│   │   ├── jito.json                ~115 KB, mainnet only: who keeps a place in the Jito pool, and the way in
│   │   └── jagpool.json             ~25 KB, mainnet only: the validators of JagPool, where each stands and how that is known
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
│   │   ├── closed_accounts.json     Mainnet only: vote accounts that had stake once and are closed today, to complete the past
│   │   ├── block_income.json        ~40 KB, mainnet only: what a leader slot brings, by place and by software
│   │   ├── earnings.json            ~65 KB, mainnet only: what an epoch brings to every validator, next to the price of its ticket
│   │   ├── after_move.json          ~15 KB, mainnet only: what validators earned before and after they moved, and those who stayed
│   │   ├── after_move_cases.json    ~340 KB, mainnet only: every single move since May 2024
│   │   ├── what_followed.json       ~10 KB, mainnet only: the stake 30, 90 and 180 days after a move, a change of commission or an outage
│   │   ├── survival.json            ~40 KB, mainnet only: how many validators are still there after 90, 180 and 365 days, by stake and by place
│   │   ├── week.json                ~20 KB, mainnet only: what has changed in the last seven days
│   │   ├── weeks/{year}-W{nn}.json  The same for every week from Monday to Monday since 27 April 2026; index.json is the list
│   │   ├── halts.json               Times when the cluster made no blocks, since April 2026, and when mainnet skipped many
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
├── datasets/*.csv                   The whole history as tables; index.json explains every column
├── notices.json                    What hosting providers say on their status pages: now, ahead, the last 60 days
├── calendar.ics, calendar.json      What comes next: releases, new rules, the scores of the Jito pool; also calendar/{cluster}.ics, calendar/epochs.ics, calendar/providers/{slug}.ics
├── assets/
│   ├── dc/AS<n>.png                 Logos of hosting providers
│   └── validators/<vote>.png        Logos of validators, 96x96; index.json says what could not be loaded and why
├── og/
│   └── <cluster>/<vote>.jpg         The picture of a link to a validator, 1200x630; of a provider: providers/<slug>.jpg
└── backups/
    └── daily/timeseries-YYYY-MM-DD.db.gz  Nightly SQLite backups
```

### Tables for spreadsheets and notebooks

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
providers = pd.read_csv(url, storage_options={"User-Agent": "pandas"})      # without a name the server answers 403
providers.pivot(index="date", columns="provider", values="stake_pct")[["Amazon", "Hetzner", "TeraSwitch"]].plot()
```

In a spreadsheet: `=IMPORTDATA("https://data.sonda.network/datasets/network.csv")` in Google Sheets, or Data, From Web in Excel. Please name SONDA (https://sonda.network) as the source. The places contain [DB-IP](https://db-ip.com) Lite data, CC BY 4.0.

### Epochs: trends, moves, records, outages, endpoints and series

The files are written again at the start of every epoch. `epochs` and `dates` are the axis; every list next to them has one value per epoch.

SONDA has snapshots of its own since epoch 961, 24 April 2026. `past.json` and `past_stays.json` have the form of `trends.json` and of `stays` in `moves.json` and end one epoch before, so the lists can be put one after the other. `lines.validators` counts whoever voted in that epoch: `past_voted.json` has them by name, `lines.unnamed` says how many more there were, at most ten: they have closed their vote account since, and nobody has found their address yet. `lines.covered_stake_pct` says how much of the stake is there without them, never less than 99.3%. `meta.unsure` names the epochs in which the Jito client said that it runs BAM whether it did or not; they have only the sum of both. How it was done and how right it is: [`automation/past_from_chain.py`](automation/past_from_chain.py). The location tables of the past are [DB-IP](https://db-ip.com) Lite, CC BY 4.0.

`past_2021.json` has the same form for epochs 180 to 612, without clients. `lines.validators`, the figures by validator and the numbers of validators in `by` are null before epoch 220, when nobody counted them; epochs 186, 192 and 211 are missing. `lines.known_stake_pct` says for how much of the stake the place follows from an address, 6% in 2021 and 90% in 2024; for the rest it follows from what the name of the town meant for other validators. `meta.right_pct` says how often that is right: `known_later` for the first kind, `by_name` for the second.

`lines.centre` is the middle of the stake, `[latitude, longitude]`: the point under which it would balance if every city were a weight on the globe, the way economists find the center of the world economy. `lines.half_km` is the radius of the circle around Frankfurt with half of the stake in it.

`past_outages.json` begins with epoch 709, December 2024, because since then every minute without votes costs a validator vote credits that can be counted, and ends where our own record by the minute begins. An event needs at least three operators of a place that lost votes in the same epoch, at least half of all that stood there, and a chance of less than one in a million that this is a coincidence; with a notice of the provider about that day one in a thousand is enough. Nodes whose software always changes in the same epochs count as one operator, because somebody who restarts ten servers one after another is not an outage. With all places mixed up at random the method finds nothing. `minutes_of_votes` is the loss of the validator in the middle; at what time of the epoch it happened the credits do not tell. A place where fewer than three operators stood could not be judged, that is what `days` is for. The method: [`automation/past_outages.py`](automation/past_outages.py).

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
               "ready_pct": 100.0, "unknown_stake_pct": 0.72 }],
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
// week.json, mainnet only: the difference between two epochs a week apart, and what happened in between
{ "meta": { "from_epoch": 1116, "to_epoch": 1123, "from": "2026-12-16", "to": "2026-12-23", "days": 7.6 },
  "numbers": { "validators": [647, 651], "shared_fate": [28.887, 29.485] },        // a week ago and now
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
// kinds: first, moved, commission, mev_commission, dark, outage, software, program, stake, warning
```

Every endpoint is asked once a minute from one server: a TCP connection, an HTTPS request, or, for the BAM nodes of mainnet, the list that BAM publishes. An outage is at least two failed checks in a row, given as start and minutes. Checks in which half of all endpoints fail at once say something about our server and do not count. Services on UDP do not answer such questions and are not listed. The method: [`automation/endpoint_history.py`](automation/endpoint_history.py).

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

`performance_pct` is 100 for everything that could be earned by voting: until epoch 1063 vote credits compared with the best validator of the epoch, from epoch 1064 (Alpenglow) inflation rewards compared with what the stake and the leader slots of the validator could have earned. The method: [`automation/validator_series.py`](automation/validator_series.py).

```json
// providers/{slug}.json: a hosting provider, one value per epoch from its first to its last epoch with a validator
// (two epochs here), on mainnet since epoch 613
{ "provider": "Latitude.sh", "from_epoch": 961, "to_epoch": 1123, "stake_pct": [9.072, 9.021], "stake_sol": [38521262, 38604253], "rank": [3, 3],
  "validators": [126, 126], "cities": [19, 19], "came": [null, 0], "left": [null, 0], "offline_pct": [null, null], "performance_pct": [99.96, 99.98] }

// providers/axis.json: when every epoch began, the whole network to compare with, and the list of files
{ "from_epoch": 961, "to_epoch": 1123, "starts": [1777053580, 1777186753], "validators": [775, 780], "offline_pct": [null, null],
  "median_performance_pct": [99.96, 99.98], "files": { "latitude-sh": { "provider": "Latitude.sh", "from_epoch": 961, "to_epoch": 1123 } } }
```

`offline_pct` is the share of time in which the validators of the provider were delinquent, known since 25 May 2026, without those that stayed dark for more than a day. `performance_pct` (mainnet) is the validator in the middle, measured as in `series/`. The method: [`automation/provider_series.py`](automation/provider_series.py).

```json
// halts.json: when a cluster made no blocks; genesis = when it began again from the start
{ "since": "2026-04-24", "halts": [{ "start": 1788864900, "end": 1789398540, "minutes": 8894, "epoch": 1031, "offline_max_pct": 39.5, "seen_by": "blocks" }], "genesis": [],
  "skipped": [{ "start": 1797229612, "minutes": 81, "max_pct": 18.7, "offline_pct": 3.6, "epoch": 1114, "epoch_minute": 217, "why": "A project wrote an AI model of 21 GB on the chain", "url": "https://..." }] }
```

`skipped` is there on mainnet only: times when at least 5% of the slots of ten minutes had no block. `max_pct` is the worst of these ten minutes, `epoch_minute` how long after the beginning of the epoch it began, `why` what others have written about it, or null.

`seen_by`: `blocks` = the counters of the cluster stood still, `silence` = it did not answer, `parts` = it stopped more than once in that time, then `minutes` is the time without blocks. Mainnet has had none since we watch.

`not_seen` lists the time in which SONDA itself was not running; it does not count against anybody.

A common outage needs at least three validators, a third of all that the provider has in the city, or at least seven at the provider, that were delinquent at the same moment after they had gone dark within three minutes of each other. Moments when the rest of the network was hit too do not count. That they went dark together is what SONDA sees; why they did, the provider or an operator with several servers, it does not. `blind_before_min` means that SONDA itself had no data right before, so the beginning is missing. Then `chain` says how large the outage was according to the vote credits of that epoch, which every validator without votes is missing; it is counted once, by hand, with [`automation/outage_from_credits.py`](automation/outage_from_credits.py). `announced` is the notice of the provider itself, looked up by hand on the pages in `status_pages`: `maintenance`, `incident`, or `repair` when it only came afterwards. `null` at one of these providers means that there is none, at any other that nobody has looked. `before` sums up `past_outages.json` for the place: how many days could be judged, events, and the minutes of votes lost in them; `since_2024` adds what we have seen ourselves since then, with every city that an outage counted from the chain has reached. `offline_90d_min` of a place is the time offline of the validator in the middle, `shared_fate_pct` is what a newcomer would share there. `watched` counts everybody who stood there for at least 30 of the last 90 days, also those who have left. `validators` = `validators_90d_ago` + `came_90d` - `left_90d` (now somewhere else) - `quit_90d` (no longer validating).

A move needs a new address, a new provider or city, and at least two epochs in both places. Validators that switch to a spare server and come back are not counted, and a database that corrects itself about an old address is not a move. The method: [`automation/epochs.py`](automation/epochs.py).

---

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
| Tables, feeds, calendar | Live | [`datasets/`](#tables-for-spreadsheets-and-notebooks), `feeds/`, `events.xml`, `calendar.ics` |
| Shared fate, time offline, checks | Live | All clusters, in the public JSON; record of commission on mainnet |
| systemd service | Live | 4 workers, auto-restart, daily log rotation |
| Cloudflare R2 publishing | Live | data.sonda.network, public read |
| Telegram notifications | Live | [SONDA Network Events](https://t.me/sonda_network_events): outages of hosts, halts, new rules, one message per epoch; debug bot (private) |
| Tests | On every push | [`tests/`](tests), Python 3.10 and 3.13 |
| Public dashboard | Live | [sonda.network](https://sonda.network), all 4 clusters: validators, hosting providers, history, outages, endpoints, where to run a node, the Jito stake pool |

---

## Roadmap

The same steps as on [sonda.network](https://sonda.network/#roadmap).

**First scripts, 2023 to March 2026. Done.** Written to choose a datacenter for the Solya validator by the results of validators that already run there. They grew into a pipeline that checks the location of every node.

**The site, April to May 2026. Done.** sonda.network on four clusters: decentralization metrics and the state of the services that validators depend on.

**Every validator and datacenter, May to December 2026. Done.** Lists with filters and a page for every [validator](https://sonda.network/validators) and every [provider](https://sonda.network/datacenters), shared fate, votes and finality, the [methodology](https://sonda.network/methodology).

**History, since December 2026. In progress.** Where the stake stood since [May 2021](#since-2021), the places and moves of every validator since [May 2024](https://sonda.network/history), [outages](https://sonda.network/outages) of places since December 2024, [availability of endpoints](https://sonda.network/endpoints), [where to run a node](https://sonda.network/where), every provider epoch by epoch, the [next upgrades](https://sonda.network/upgrades/) of the network and who is ready for them, [how to join a cluster](#joining-a-cluster) today, [what the providers announce](#what-the-providers-announce).

**Open data, since December 2026. In progress.** Everything the pipeline counts is public as files, the whole history also as [tables](#tables-for-spreadsheets-and-notebooks), every page with numbers can be taken as [Markdown](https://sonda.network/datacenters.md), JSON or CSV, there is a feed for every validator, a calendar to subscribe to and a [card](https://sonda.network/embed) for other sites. Next: a public API, credits for tools built on SONDA.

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
