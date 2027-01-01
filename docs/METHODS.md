# How SONDA counts

What SONDA measures, how it does that, what has come out, and which file has the numbers. The files themselves are described in [DATA.md](DATA.md), the programs in [ARCHITECTURE.md](ARCHITECTURE.md). Readers who want it shorter find it on [sonda.network/methodology](https://sonda.network/methodology/).

**Where validators stand**

- [Network Nodes (5,000+ per scan on mainnet)](#network-nodes-5000-per-scan-on-mainnet)
- [Geolocation: 4-source cross-verification](#geolocation-4-source-cross-verification)
- [Locations proven by ping](#locations-proven-by-ping)
- [When a validator changes its identity](#when-a-validator-changes-its-identity)
- [Where the second server stands](#where-the-second-server-stands)
- [Decentralization Metrics](#decentralization-metrics)
- [What a validator does for the network](#what-a-validator-does-for-the-network)
- [Since 2021](#since-2021)

**How they vote**

- [Voting under Alpenglow](#voting-under-alpenglow)
- [Who does not hear whom](#who-does-not-hear-whom)
- [What helps when two servers do not hear each other](#what-helps-when-two-servers-do-not-hear-each-other)
- [What the way costs](#what-the-way-costs)
- [When blocks are missing](#when-blocks-are-missing)

**What they earn and pay**

- [Does a validator pay for itself](#does-a-validator-pay-for-itself)
- [What a block brings](#what-a-block-brings)
- [What stake costs](#what-stake-costs)
- [What DoubleZero pays](#what-doublezero-pays)
- [What an update costs](#what-an-update-costs)

**What follows from a decision**

- [What a move costs](#what-a-move-costs)
- [What followed](#what-followed)
- [Who is still there](#who-is-still-there)
- [Who delegates the stake](#who-delegates-the-stake)
- [The program of the Foundation](#the-program-of-the-foundation)

**What is around them**

- [Infrastructure Intelligence](#infrastructure-intelligence)
- [Joining a cluster](#joining-a-cluster)
- [What the providers announce](#what-the-providers-announce)
- [When they leave in a hurry](#when-they-leave-in-a-hurry)

**How far the figures can be trusted**

- [How old a figure may be](#how-old-a-figure-may-be)
- [What it was checked against](#what-it-was-checked-against)

---

## Network Nodes (5,000+ per scan on mainnet)

| Category | Description |
|---|---|
| Validators | Active, hidden (no gossip), inactive (delinquent) |
| RPC Nodes | Public RPC endpoints in gossip |
| DoubleZero | DZ devices, connected validators, multicast groups |
| BAM / Jito | Block engines, shred receivers, NTP servers, BAM nodes |
| Harmonic | Auction engines, TPU relayers, bundles |
| Other | Entrypoints, co-hosted nodes, backup nodes |

## Geolocation: 4-source cross-verification

```
DB-IP ───── IPInfo ───── GeoJS ───── ip-api (used only for discrepancies)
                                       │
                       DoubleZero ─────┘  (protocol-verified ground truth)
```

Each IP receives a confidence score (high, medium, low) based on source agreement. Discrepancies are preserved with full alternatives for audit. Geo overrides from DZ devices automatically correct mislocated carrier IPs.

## Locations proven by ping

No answer comes back faster than light travels in fiber: 1 ms means that a server is at most about 100 km away. A detour only makes the answer longer, so it can hide a right location but never make up a wrong one. SONDA asks probes of different networks near the place that the databases name. If they are not close, it searches the world for probes that are.

A location counts as proven when probes of two different networks in one city get an answer within 2 ms and no other answer contradicts it. If three networks or more agree, a single contradicting probe is taken for one that is recorded in a wrong place; if only two do, one probe on every continent is asked as well. A few cities have probes of one or two networks only; there a single answer within 0.5 ms is published too, as one network, and not counted as proven. A proven location wins over every database, and what the database said stays in the record. An answer in 2 ms cannot come from farther than 200 km, and since no route is a straight line, in practice the server is in that city or right next to it. A suburb and its city are one place here.

Published per validator (`geolocation.measured`: the shortest answer, the city it came from, number of networks, date) and per cluster (`metrics.validators.location_check`: proven locations, their share of stake, how many the databases had wrong). Every location is measured again once a week. The method: [`automation/geo_watch.py`](../automation/geo_watch.py). Probes: [Globalping](https://globalping.io/).

About one node in fourteen on mainnet does not answer to ping. Then its neighbours speak for it: the internet has no routes smaller than 256 addresses in a row, so such a block stands in one place. On 25 December 2026 there were 446 proven addresses with proven neighbours in the same block, and these named the right city 442 times and a town 55 km away 4 times.

Next come the routers. Operators name them after the site where they stand: `et-0-0-5.er201a-qfx-pit1-bb.teraswitch.com` is in Pittsburgh. When the traces of two probes in different networks end at routers that name the same city, no trace names another one, and the node answers within 1 ms of those routers, it is in that city ([`automation/geo_route.py`](../automation/geo_route.py)). Tried on 48 nodes of 48 providers whose place was proven by ping: with two traces each the routers named the city of 22 of them, all correctly.

Last comes what the provider says itself. Amazon and Google publish which addresses belong to which region ([`automation/cloud_regions.py`](../automation/cloud_regions.py)), and when a provider has data centers in only one city of a country, a database that names another town there shows where the addresses were registered.

What a location rests on is in `geolocation.basis`: `ping`, `neighbours`, `route`, `only_site` (the provider's own word) or `databases`, and for the whole cluster in `location_check.basis`. The same rules correct the places of the past, see [`analyzer/proven_places.py`](../analyzer/proven_places.py).

`geolocation.since` is the day on which a validator came to the place where it is now, on mainnet back to May 2024. A new address at the same provider in the same city does not count as a move. `since_exact: false` means that it was there already when the record began.

## When a validator changes its identity

The identity is the key of the server. An operator can change it, and the vote account stays. The new one is written into the vote account first. Who leads in an epoch is fixed when the one before it begins, so for one or two epochs the network still wants the blocks from the old identity, and the server goes on under that one. All this time the vote account names an identity that nobody in gossip has: in 14 of the 32 changes between 7 November and 26 December 2026 an epoch began like this. SONDA then looks for the server under the identity of before, and so finds its place, its software and its blocks. `identity_next` of the validator says which identity comes and from which epoch on it leads.

Who votes and is out of gossip for another reason keeps the last known place for ten epochs, and `geolocation.as_of_epoch` says of when it is. From April to December 2026 the validator was back in the same place 34 times out of 36, and the other two had moved.

Jito and DoubleZero pay the identity, not the vote account. After a change Jito went on paying the old one for up to five epochs, and what DoubleZero has for the old one waits for a command signed with the old key. So the income of a validator counts all identities that it has had, and its operator reads for which of them something is left. The method: [`automation/identities.py`](../automation/identities.py).

## Where the second server stands

Nobody writes down who has a second server. But everybody can see at which address the identity of a validator is, and a server to which it goes and from which it comes back, again and again, is the one that waits. The 690 validators of 24 December 2026, since 25 May:

| | Validators | Share of the stake |
|---|---|---|
| Went to a spare server twice or more, and came back | 388 | 57% |
| Take turns: long at one server, then long at the other | 75 | 23% |
| Were at another server once, or not for a month | 100 | 6% |
| Were never seen anywhere else | 127 | 14% |

The last line does not say that they have none: maybe nobody has needed it. In the middle a validator went to its spare server 15 times in these seven months and stayed for 26 minutes. A server where it was not for a month counts only while a node waits there: of 402 changes of the address after such a month 78 went to that server, of 5,263 others 87% did. How right the rule is can be tested on the past: with what was known on the first day of September, October, November and December, the next change was to a server that it had named in 81 to 90 of 100 cases, and to a network and country that it had named in 86 to 95.

Of the 463 validators in the first two lines 108 have both servers in the same network and the same country, and 210 in different networks and different countries. That matters when a whole data centre goes dark, but only if somebody moves the identity. On 12 August 88 validators in the network of TeraSwitch were dark together for 31 minutes. Of those that still run today 32 had been at a server in another network before: 11 went over to it, the first ones after 18 minutes and four when it was over already, and 21 waited. And once dark for ten minutes or longer, validators with a second server did not come back sooner than the others in these months: after 21 to 40 minutes in the middle, by where it stands, and after 25 without one.

So the share of a provider in the stake is not what would be missing for good. On 28 December 31.4% of the stake stood in the network of TeraSwitch, and for a third of that, 10.7%, a node waited at a second server in another one. If all of these went over at once, 20% would still be missing, as much as it takes to end finality in one round. Of the 36.5% in Germany 10.5% had a node that waited in another country. A second server where no node is seen does not count here, however often the validator has been there: some were left behind, as those at Latitude.sh after the break-in of 7 December 2026. `metrics.second_servers.if_it_goes_dark` counts it for every large provider and country, as far as SONDA sees.

Two servers also make most of what looks like moving. From 25 May to 24 December 2026 validators of mainnet changed their provider or city 1,024 times and stayed there, and 671 times it was a place where they had been before. In the last of these weeks 17 of 26 went back and 9 went somewhere new. `returns` in `moves.json` and `week.json` tells the two apart, and the history of a validator says that it went back.

`second_server` of a validator says where its second server stands, what the two share, how often it was there, on which one it runs right now and whether a node waits on the other. The address of that node is left out. For the network `metrics.second_servers`. The method: [`analyzer/second_server.py`](../analyzer/second_server.py).

## Decentralization Metrics

| Metric | Dimensions | What it reveals |
|---|---|---|
| **Nakamoto Coefficient** | Country, ASN, Provider, City, Validator | Minimum entities to control 33% of stake |
| **Superminority** | Country, ASN, Provider, Validator (at 20 / 33 / 40 / 50 / 66%) | Geographic and organizational concentration thresholds. 20 and 40 are the Alpenglow lines: that much stake offline ends one-round finality, and finality itself |
| **HHI** | Country, ASN, Provider, Validator | Market concentration (competitive vs monopolistic) |
| **Gini Coefficient** | Validators | Stake inequality distribution |
| **Shannon Entropy** | Country, ASN, Provider, Validator | Diversity and evenness of distribution |

Stake whose location is unknown (validators that are down) is published separately and is not counted as a country or a provider.

## What a validator does for the network

A list sorted by stake or by a performance score puts exchanges and private nodes on top. These numbers answer another question: does stake given to this validator make the network harder to stop? They are plain facts, without weights or points.

| Metric | What it is |
|---|---|
| **Shared fate** | The share of stake at the same provider or in the same country: everything that would go dark together with this validator. It has happened: in November 2022 one provider took over 20% of Solana's stake offline in a day. The number of the network is the average over stake. Stake given to a validator below the average lowers it, stake given to one above it raises it, exactly |
| **Time offline** | Minutes and outages in the last 30 and 90 days and since May 2026, from snapshots taken every minute. Checked against vote credits on the chain over 52,000 pairs of validator and epoch |
| **Record of commission** | When a validator raised its commission or its share of MEV, on mainnet from the chain for up to 512 epochs |
| **Commission ahead** | Since June 2026 ([SIMD-0249](https://github.com/solana-foundation/solana-improvement-documents/blob/main/proposals/0249-delay-commission-updates.md)) the rewards of an epoch are paid with the commission that stood on chain when the epoch before began. So a raise is there to be seen at least one full epoch before it costs anything, and stake that is deactivated in that time does not pay it. SONDA shows it within a minute |
| **Slots in time** | How long a validator holds its leader slots, the IBRL score. 100 when a slot lasts up to 203.5 ms, half of that with every 20 ms more, times the part of its slots that it has filled. The score comes from the explorer of BAM; the formula we have read from its numbers, and it gives every score of epoch 1124 to four digits. When the explorer stops, as it did after that epoch, SONDA counts the same score from the slot times of Trillium (`ibrl.source`): nine of ten are then within 4 points of what the explorer says |
| **Checks** | Misses less than 1% of votes, at least 99.9% online in 90 days, does not hold its leader slots for too long, takes 10% or less, has a name. Each one is passed, failed, or left open when there is nothing to judge by |

Published per validator (`shared_fate`, `uptime`, `commission_record`, `commission_ahead`, `checks`), per cluster (`metrics.validators.decentralization.shared_fate`, `metrics.validators.checks`) and per epoch since April 2026 (`trends.json`), where every change of shared fate is split into three parts: validators that moved, stake that was delegated somewhere else, validators that came and left.

## Since 2021

Where the stake of mainnet stood, epoch by epoch since May 2021:

| | September 2021 | October 2022 | May 2024 | December 2026 |
|---|---|---|---|---|
| Validators | 971 | 2,155 | 1,727 | 651 |
| Largest provider | Amazon 38% | Hetzner 23% | Latitude.sh 18% | TeraSwitch 31% |
| Largest country | Germany 20% | Germany 23% | United States 23% | Germany 36% |
| Shared fate | 25.6 | 22.4 | 18.1 | 29.5 |

![The share of six hosting providers in the stake of Solana from May 2021 to December 2026: Hetzner falls from 23 per cent to nothing in November 2022, TeraSwitch grows to 31 per cent](pictures/providers_since_2021.png)

From July 2021 to June 2022 Amazon alone had more than a third of the stake, enough to stop the network. At the beginning of November 2022 Hetzner, where 23% of the stake and half of all validators were, blocked Solana, and within a few days they were gone from there. The stake was spread best in January 2023 and in May 2024. Since then it has gathered again: in February 2026 the shared fate was 31, the highest of all these years, and Germany has never had as much of the stake as in 2026.

[A notebook](../examples/where_solana_stands.ipynb) draws this picture and four more from the public tables; it runs in the browser, without a key. The files are `epochs/mainnet-beta/past_2021.json`, `past.json` (from May 2024) and `trends.json` (from April 2026). The first one is put together from public records of the time; the provider is reliable, the country is right for about nine tenths of the stake. Validator Health Reports of the Solana Foundation from 2022 and 2023 name the same numbers of validators to within 1.5%. The method: [`automation/past_from_records.py`](../automation/past_from_records.py), [`automation/past_from_chain.py`](../automation/past_from_chain.py).

---

## Voting under Alpenglow

Vote credits are lamports now and only repeat the stake. The number of votes can still be read from them, and SONDA does it every 20 seconds on every cluster.

| Metric | What it is |
|---|---|
| **Missed votes** | Exact count per validator and epoch: growth of credits divided by the lamports of one vote. Votes that many validators missed together, because the leader wrote few votes into its block, are counted apart |
| **Outages** | When a validator stopped voting, for how long, and how many votes it cost |
| **Share in finalization** | How often a validator's signature is in the certificate that makes a block final. By continent, country, provider and city it is shown next to the share of stake |
| **Admission tickets** | Under Alpenglow every epoch costs a validator 0.8 SOL from its vote account, and an account without the money is left out. For how many more epochs the balance and the commission pay, and whether anybody tops it up |
| **Post-quantum signatures** | On clusters with version 2 transactions: the share of ML-DSA-44 signatures and the size of such transactions. On every cluster: how much of the stake runs software that can read them |

The method and how it was checked: [`automation/vote_watch.py`](../automation/vote_watch.py), [`automation/ticket_watch.py`](../automation/ticket_watch.py), [`automation/pq_watch.py`](../automation/pq_watch.py).

## Who does not hear whom

A vote goes to all validators, but only one can put it into a block and have it paid: the leader of the eighth slot after it. When it does not reach this one, it is lost, although everybody else has it. Operators call it a vote blackhole: the validator that loses them sees that votes are missing, but not with whom. SONDA names the leaders, for every validator on every cluster:

- For a vote in its block a leader is paid as much as the voter. So its credits say how much was in its blocks, to the lamport.
- Nine turns of ten have every vote there is, and all these leaders get the same sum.
- Whoever gets less has left out votes. Every validator is paid another amount per vote, so the difference says whose they were.

What comes out is seldom a late vote. In the first 80 minutes on mainnet, on 26 December 2026, 4,509 of 5,078 turns had every vote, and in nearly all the others the missing votes could be named. Four of five belong to 45 pairs of servers, most of which do not hear each other at all, turn after turn, while both are fine with everybody else: a firewall, a broken route, an identity that was changed and not noticed. The others were lost here and there, or by validators that were just going off or coming back. Distance plays a small part: apart from these pairs the leaders in Europe lack 0.005% of the votes, and those in Asia 0.02%.

Some pairs come in groups: five servers at one provider and five at another, in five cities, that do not hear each other in either direction; two servers in Amsterdam and seven in Asia, nearly all of them at the same provider. One pair were two servers of the same operator in the same data centre, and it cost them 27 SOL in every epoch, half of it as voters and half as leaders. Twice since October one of the two had stood in another city for some days: neither lost a vote then, and both did again as soon as it was back.

`unheard` and `leaves_out` in `votes` of every validator with the epoch in which it began, all pairs in `current/<cluster>/unheard.json`, epoch by epoch in `epochs/<cluster>/unheard.json`, and a line in the feed of both. The method: [`analyzer/unheard.py`](../analyzer/unheard.py).

## What helps when two servers do not hear each other

[Vortex](https://vx.tools) finds the same pairs in another way, from the signatures in every block, and has them for every epoch since Alpenglow began on 21 October 2026. All 53 that SONDA had found in 95 minutes from the credits of the leaders are in its list. We put this list, 62 epochs, next to the times at which servers were moved, started again or offline:

- **In nine pairs of ten one of the two has the same trouble with three servers or more.** So their number says on which side to look: who is not heard by thirty others does not have thirty bad neighbours. The feed of a validator says it in words: look at home, at the other one, or at the way between two providers, when several servers at the one do not hear several at the other.
- **Three times in four neither a new start nor another server helps.** Since 30 October a server with this trouble was started again at the same address 91 times, with a new release: 68 times nothing changed, 14 times some of its pairs were gone, 9 times all of them. It was moved to another server 317 times, and 241 times nothing changed. At any other moment 6 or 7 cases of 100 would have ended by themselves, so both do something, but not much. The largest case of all did end that way: one server did not hear 214 others, and all these pairs were gone when it was started again on 30 October.
- **What began and what ended them.** A server with all its pairs that came or went at the same time is one case. In 86 of 145 cases nothing is to be seen from outside when they began: neither of the two had been moved, started again or offline. The same is true for 57 of the 118 cases in which they ended. What is left then is a firewall, a route, or the state inside of one of the two.
- Until 30 October there were 210 to 424 such pairs in every epoch, since then 12 to 189, and on 25 December 2026 91.

Data: [Vortex (vx.tools)](https://vx.tools), CC BY 4.0. The counting is ours.

## What the way costs

Under Alpenglow a leader may begin when validators with 60% of the stake have signed the block before its own, and three quarters of the stake stand in Europe. So the chain waits longer when its leader is far from there. How long, the chain can say itself: one block in 200 is asked in which second it was made, the schedule says who led the turns in between, and an epoch gives 2,160 such equations. Epochs 1123 and 1124, 24 to 26 December 2026, places compared on the same software:

| A turn led from | is longer by | |
|---|---|---|
| North America | 54 ms (43 to 64) | than a turn led from Europe |
| Asia | 149 ms (136 to 162) | |
| Amsterdam, London, New York, Chicago | 19, 29, 35, 47 ms | than one led from Frankfurt |
| Singapore, Hong Kong, Tokyo | 148, 168, 175 ms | |

A turn is four blocks and lasts 866 ms on average. All together this takes 2.7% of the time of the chain (2.4 to 2.9), against a chain with all its leaders in Europe: that is the price of a network that does not stand in one place. The leader itself pays nothing: a move out of Europe costs no votes, and blocks are not skipped more often after a distant leader. The Solana Foundation measured the [first block of a turn](https://solana.com/news/lowering-slot-time-and-validators-economic) in the summer, before Alpenglow: 28 ms late when the leader before stood within 500 km, 122 ms beyond 8,000 km.

The feature gate `Alpenglow fast leader handover` lets a leader begin before the signatures have arrived, and most of this should go away. SONDA measures it every epoch, on mainnet and testnet, so the difference will be seen: `epochs/<cluster>/pace.json`. The method: [`automation/pace_watch.py`](../automation/pace_watch.py).

## When blocks are missing

Every slot has a leader who should make a block, and on a normal day one or two slots in a thousand stay empty. The share that everybody shows counts from the beginning of the epoch, so an hour of trouble drowns in the day around it. SONDA takes the difference between two looks and knows what the last ten minutes were like. On 14 December 2026 that was up to 18.7% from 06:26 to 07:47 UTC, while the share of the epoch said 3.8%.

`halts.json` of mainnet lists such times since 25 May 2026 under `skipped`, sixteen until 24 December. The worst was on 12 August: validators with 28.9% of the stake were dark together, and every fourth block was missing for half an hour. Nine of them are the beginning of an epoch in the first two weeks of Alpenglow, a bug that Agave 4.4 repaired; the last was on 1 November. The public channel hears of it when a tenth of the blocks is missing and it goes on. The method: [`automation/skipped_slots.py`](../automation/skipped_slots.py).

How close has a cluster come to stopping? `offline` in the same file has the largest share of the stake that was offline at one moment of every day. On mainnet that is 0.9% on an ordinary day, 28.9% on 12 August, and 6.7% at most since Alpenglow, on the day of the change. It takes 20% to end finality in one round, and 40% to end finality.

---

## Does a validator pay for itself

Since Alpenglow every epoch costs a validator the admission ticket, 0.8 SOL in December 2026, however small its stake is. SONDA adds up what an epoch brings to the operator: the commission on inflation, as the chain has paid it, the fees of the blocks, what is paid beside the blocks, the commission on Jito tips, and the subsidy that Jito gives to those who run BAM until the middle of 2027.

In the ten epochs until 23 December 2026 nine of ten validators earned more than the ticket costs; by commission alone it would be fewer than half of them, the others live on their blocks. It takes about 62,000 SOL of stake to pay for the ticket without any commission, and about 39,000 with a commission of 5%. What a server costs is not in these numbers. Of the 337 validators to which the Solana Foundation delegates 330 earn their ticket, and without its stake 221 of them would: one in three depends on it for that, in Asia more than two in five (`foundation`). `at_other_prices` says how many validators would earn a ticket that costs a quarter, half or twice as much, for the [discussion](https://github.com/solana-foundation/solana-improvement-documents/discussions/730) about its price.

Per validator `earnings`, for the network `metrics.earnings`, and all of it in `epochs/mainnet-beta/earnings.json`. The method: [`automation/earnings.py`](../automation/earnings.py).

An average hides when something has changed. So every validator has a file with a row per epoch, `epochs/mainnet-beta/income/{vote account}.json`: each source by itself, the slots that it led and skipped, the ticket and what is left. It has every epoch since November 2026 and every fourth one since May 2024; before Alpenglow only the blocks and the tips, because the chain did not write down the rest. The subsidy has to be claimed within twenty epochs, and one JitoSOL of six never is: `bam_subsidy` of a validator says what waits and until when, and five epochs before the end its operator reads it in `todo.json` and in the feed. `income.json` has the sums of the network by source, and the validator in the middle among those with as much stake. What DoubleZero pays comes once a month and stands beside it. The method: [`automation/income.py`](../automation/income.py).

What the blocks of all validators together have brought is known for every single epoch since 30 December 2023, `blocks` in `income.json`, and as a figure for a day: an epoch took more than two days in 2024 and takes one since October 2026. The best days were those from 19 to 21 January 2025 with 55,400 SOL a day. In December 2026 it is between 3,600 and 5,500. The epochs before November 2026 of which SONDA has no file of its own are totals of Trillium; in the 118 epochs that both of us have they differ by less than 1%. What a SOL was worth in every epoch since November 2024 stands next to them, also from Trillium: with it the income of a year can be counted in the prices of the days on which it came in.

## What a block brings

A good part of what a validator earns comes from its blocks. Who leads a slot is drawn by lot, so the slots of one validator are worth as much as those of another, and what they have brought (fees, Jito tips, other payments to the leader) says what a place is worth. SONDA counts it per leader slot, for the last ten epochs, always against the average of the same epoch, and compares a place with the rest of the world with the same software, because the software decides where the tips come from. With every number comes the range in which it lies with 95% certainty.

From 14 to 23 December 2026 a slot led from Asia brought 6% less (between 1 and 12% less), from Hong Kong 13% less (6 to 21%); for Europe, North America, Tokyo and Singapore there was no clear difference. In numbers: with 100,000 SOL of stake the blocks bring about 1.3 SOL an epoch besides the tips, so 6% are less than a tenth of a SOL.

The result is `epochs/mainnet-beta/block_income.json`, by continent, country, city and software, together with what a slot has brought on average in every epoch. The figures of the blocks are those of [Trillium](https://trillium.so). The method: [`automation/block_income.py`](../automation/block_income.py).

**Blocks without tips.** A validator that takes tips opens an account for them in every epoch, with its first block. When that does not happen, no tips reach it and its stakers before the next epoch, and nothing says so. From 7 November to 23 December 2026 there were 44 such epochs of single validators, with 43,732 blocks. And in all four epochs in which the blocks of a validator, 68 to 192 of them, brought no fees at all, that account was missing as well. SONDA looks every ten minutes who has one and tells the operator after eight blocks: `tip_account` of the validator and a line of the kind `tips` in `todo.json`. The method: [`automation/tip_watch.py`](../automation/tip_watch.py).

## What stake costs

Not all stake is a gift. The Vault sends a validator a bill for a quarter of what its stake brings, Marinade sells its stake in an auction and lets validators hand on to institutions what is above an agreed part, and both keep their bills where everybody can read them. For epoch 1125 there were bills for 166 validators, 142 SOL together, half of them below 0.14 SOL. Since August 2024 it was more than 200,000 SOL, and the most in one epoch 2,357 SOL, at the end of January 2025.

`pool_fees_sol`, the last field of a row in `income/{vote account}.json`, is what all of them together have charged a validator for this epoch, and `pool_fees` in the same file says which of them how much, for every epoch and in all. It is not taken off `net_sol`, and it is null until the bills are there, a few hours after the end of the epoch, and where nobody can tell: for an auction of the past we have what it asked for, and a bond that did not hold that much has sometimes paid and sometimes not. What it asked for agrees with the bills that still stand on the chain, 152 of three epochs, to 0.4%. The method: [`automation/pool_fees.py`](../automation/pool_fees.py).

## What DoubleZero pays

DoubleZero sells a feed of fresh blocks. A validator that sends its blocks there gets a part of what the customers pay, by the number of its leader slots that arrive, and since August 2026 a program on Solana pays that once a month. For November it was 28,796 USDC for 386 validators, 22 USDC for the one in the middle. SONDA reads the program and the public export of the DoubleZero Foundation, which has the slots of every epoch. The two agree to the slot: for each of the four months the slots of the export are the weights on the chain.

Three things that an operator easily misses:

- **No address.** The program cannot pay a validator that has not said where to. On 27 December 2026 there were 20,965 USDC waiting for 158 validators, a fifth of every month. One command is enough, with the key of the identity: `doublezero-solana feeds publisher-rewards configure --node-id <identity> --rewards-token-owner <wallet> -k <keypair of the identity>`. It pays in 2Z, or in USDC with `--rewards-token-mint usdc`. A validator that ran it on 15 December had the money of four months three minutes later. By its code DoubleZero keeps what it cannot pay for three months.
- **Silence.** Of the 356 validators that are set up to send their blocks, not one block had arrived from 35 in five epochs. Their tunnel is up, so everything looks well. Whoever has just been set up is not counted. From August to December there were 122 times in which nothing arrived from a validator for three epochs or longer although it led blocks, and 62 of them began in the very epoch in which it had updated its software; by chance it would have been 13. So it is worth a look after every update.
- **Terms.** Since December 2026 the program of DoubleZero can ask for a yes to terms of use and hold the pay of whoever has not given it. On 29 December it did not do that yet. SONDA looks every six hours: when it does, every validator that is paid gets a line in `todo.json` and in its feed, and the [channel](https://t.me/sonda_network_events) a message.

`doublezero_pay` of a validator says how many of its blocks have arrived, what it got month by month, what waits, and for how many epochs it has been silent. In `todo.json` and in the feed its operator reads both. For the network `metrics.doublezero_pay`, and since August 2026 epoch by epoch `epochs/mainnet-beta/doublezero.json`: in August 56% of all leader slots of mainnet arrived at DoubleZero, now it is 41%. The method: [`automation/doublezero_pay.py`](../automation/doublezero_pay.py).

## What an update costs

A validator that is started again with a new release does not vote before it has caught up. Whoever has a second server lets it do that there, and moves the identity over when it is ready. SONDA writes down every minute which release a validator runs, at which address, and whether it votes, so it can compare the two ways. The validators that vote today, from 25 May to 24 December 2026:

| | Updates | Not seen offline at all | The others were offline, in the middle | One in ten longer than |
|---|---|---|---|---|
| Over a spare server | 7,315 | 96% | 3 minutes | 33 minutes |
| Restarted in place | 1,932 | 4% | 4.4 minutes | 21 minutes |

A validator updates every two weeks. Of 593 that have done it four times or more 353 always go over a spare server, and 95 never do. A restart took 6.6 minutes in June and 3.2 in December. In votes that is little, 0.02% of them, so nobody earns the price of a second server with updates. An interruption of less than a minute is not seen.

What a spare server is for shows when no update is near, in the same seven months:

| Updates over a spare server | Validators | Offline for more than an hour | Offline in a year, in the middle | One in ten more than |
|---|---|---|---|---|
| Always | 353 | 0.5 times a year | 11 minutes | 7 hours |
| Sometimes | 145 | 1.1 times | 1.8 hours | 45 hours |
| Never | 95 | 2.4 times | 2.5 hours | 5 days |

So it does little in a common year, and a lot in a bad one. Part of the difference is care and not the server: among validators with more than 400,000 SOL there is hardly any.

All of it by month, with the last updates of every validator: `epochs/mainnet-beta/updates.json`. The method: [`automation/update_cost.py`](../automation/update_cost.py).

---

## What a move costs

Does a validator earn less when it leaves Frankfurt? Every move is an experiment: the same validator, another place. For each one on mainnet since May 2024 SONDA compares what the validator earned by voting in the ten epochs before and in the ten after, always against the middle validator of the same epoch, and does the same with those that stayed where they were.

| As of 25 December 2026 | Cases | Change in the middle, points of 100 | Half of them lie between |
|---|---|---|---|
| Moves | 4,138 | 0.00 | -0.03 and +0.03 |
| of these, out of Europe | 619 | 0.00 | -0.03 and +0.04 |
| Validators that stayed | 17,669 windows | 0.00 | -0.02 and +0.01 |

So for the votes the place makes no difference. Validators that did badly before are counted apart: 85% of those that moved did much better afterwards, 57% of those that stayed. The move itself cost 10 minutes of votes in the middle in 2024 and less than half a minute in 2026.

The summary is `epochs/mainnet-beta/after_move.json`, also by the way they went, by country, by city and by the rules of voting that were in force; all moves are in `after_move_cases.json`, and those of one validator in `after_moves` of its file in `series/`. The method: [`automation/after_move.py`](../automation/after_move.py).

## What followed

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

50 of 100 means no difference; in brackets where the number lies with 95% certainty. This is what followed, not proof of a cause: whoever lowers the commission may do other things as well. After 30 and 180 days, and everything else: `epochs/mainnet-beta/what_followed.json`. The method: [`automation/what_followed.py`](../automation/what_followed.py).

## Who is still there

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

Validators whose vote account is closed today are counted as well: their history stays on the chain, for whoever knows the address, and SONDA has found nearly all of them. All months, sizes and places are in `epochs/mainnet-beta/survival.json`. The method: [`automation/survival.py`](../automation/survival.py).

## Who delegates the stake

What one decision has given to a validator, one decision can take away. And a validator does not choose who stands next to it, but whoever delegates to it does. [Trillium](https://trillium.so) sorts the stake accounts of mainnet by their authorities and says how much of the stake of a validator comes from the Solana Foundation, how much from stake pools, and how much from owners that nobody has a name for. SONDA asks what that means for the network:

| Metric | What it is |
|---|---|
| **Dependence** | The shares of the Foundation, of all pools together and of everybody else in the stake of a validator, and how large its largest source is. The larger it is, the more depends on a single decision |
| **The Foundation on the map** | For the average SOL that the Foundation delegates: how much of all stake stands at the same provider or in the same country. Lower than the number of the network: it goes where others are not. And its effect: the shared fate of the network minus what it would be without this stake |
| **After the Foundation** | What became of the validators to which the Foundation stopped delegating since May 2024: how many still vote after 30, 90 and 365 days, by the stake that they had from others |

Per validator `stake_sources`, for the network `metrics.stake_sources`, epoch by epoch since May 2024 `epochs/mainnet-beta/stake_sources.json` and `after_foundation.json`. The method: [`analyzer/stake_sources.py`](../analyzer/stake_sources.py), [`automation/source_watch.py`](../automation/source_watch.py).

## How much stake moves

At the end of every epoch Solana writes down how much stake was at work, how much was on its way in and how much on its way out. After 512 epochs the chain forgets the line, so SONDA keeps them: `epochs/mainnet-beta/stake_flow.json` has every finished epoch since May 2024.

In the epoch in the middle 0.7% of all stake leaves and as much comes. Much of that is the same SOL: whoever moves to another validator takes it out in one epoch and puts it in again in the next one. So this is how much moves, not how many people begin or stop. Over a longer time the difference between the two columns is what really came or left.

No more than 9% of all stake can leave in one epoch. If more wants to, everybody waits for a part of it. That has not happened since May 2024: the most was 2.9%, in the epoch that began on 20 August 2024. So whoever unstakes has waited until the end of the epoch, and not longer.

Only the network as a whole is in that account, no validator, no pool and no owner. The method: [`automation/stake_flow.py`](../automation/stake_flow.py).

## The program of the Foundation

Half of the validators get stake from the Solana Foundation, and its [delegation program](https://solana.org/delegation-criteria) takes it back from everybody who does not meet its rules. SONDA tells an operator in time. A part of the rules can be compared from outside, minutes after something has changed. The other part only the Foundation can see. It judges every epoch about a day after its end and writes the result on a page for each validator, and SONDA reads all of these pages.

| Rule | What SONDA compares |
|---|---|
| Release | The one that a validator runs with the lowest one of this epoch and of the next five, read from the Foundation once an hour. What counts is the beginning of an epoch, give or take a few hours |
| Commission | At most 5% on inflation rewards and 10% on MEV |
| Stake from others | At most 1,000,000 SOL. Whoever has more has grown out of the program |
| Votes, from 4 January 2027 | At least 95% of the validator in the middle, for everybody with 25,000 SOL or more. SONDA counts what has arrived in the last epoch and in this one so far |
| Metrics, from 4 January 2027 | At most 5 hours of an epoch without them, on testnet too. Only the Foundation knows it |
| The node on testnet, which has to pass in five of the last ten epochs there | Its release with the lowest one of testnet, and whether it votes, as it is now. In how many epochs it has passed, and why not, is on the page of the Foundation. Both together say after which epoch it will have passed too seldom |
| Less than 25% of all stake at the provider, not more than 15% in the data centre | Its own count of both, a data centre being what a provider has in one city. On 26 December TeraSwitch had 30.73% of all stake, by the count of the Foundation too, and one of the 331, which gets nothing |

On 26 December 2026 106 of the 331 validators in the program ran something older than what it takes from epoch 1129 on. In epoch 1123 the Foundation got too few metrics from 31 of them, from 21 none at all. That does not count yet; on 4 January it would cost 30 validators 2.1 million SOL together, almost a tenth of what the program gives. On Agave metrics are switched on with [`SOLANA_METRICS_CONFIG`](https://docs.anza.xyz/clusters/available), on Firedancer with `telemetry = true` in its configuration.

It does what it says. Epoch 1124 was the first one that asked for Agave 4.5.1 or Firedancer 26.11.5, and at noon of 25 December 2026, thirteen hours after its beginning, 19 of the 331 still ran something older. On 26 December from 15:17 to 15:24 UTC the Foundation took back what its program had given these 19, 1.17 million SOL, and with the beginning of epoch 1126 the stake was gone. Nobody else lost anything for that reason.

By the rules the beginning of an epoch counts. In fact the Foundation goes through its program once in every epoch: in the 24 epochs from 1 to 26 December that was 8.5 to 19 hours after the beginning, and never between 5 and 14 UTC. What it finds then counts, and the stake is moved the next time. On 25 December it came at 15:29 UTC: a validator that had updated in the morning kept its stake, one that did it an hour later lost it. When it came in the last ten epochs is in `metrics.sfdp.stake.runs`.

A node on testnet can cost the stake on mainnet. On 27 December 2026 three validators lost 206,820 SOL of the program. On mainnet all three had met every rule, but their nodes on testnet ran releases that were too old there, and had passed in only four of the last ten epochs. SONDA reads these ten epochs and knows which release a node had when the next ones began. So it says days before after which epoch there will be too few, and to whoever has lost the stake after which one there can be enough again: at least five epochs later.

`sfdp` on every validator in the program, all of them in `current/mainnet-beta/sfdp.json`: `fails` are the rules that it misses, `will_fail` those that are announced. Who is concerned finds it in `todo.json`, in the feed (`feeds/{vote account}.xml`) and in the calendar. `metrics.sfdp.stake` says where the stake of the program is right now, from its accounts on the chain: how much stays, leaves and comes with the next epoch, and when the Foundation has moved it. The method: [`analyzer/delegation_program.py`](../analyzer/delegation_program.py), the reading: [`automation/program_watch.py`](../automation/program_watch.py), [`automation/program_stake.py`](../automation/program_stake.py).

---

## Infrastructure Intelligence

| Source | Data |
|---|---|
| **DoubleZero** | Device locations, validator connections, multicast groups; the leader slots that have arrived there, from the public export of the DoubleZero Foundation, and what they are paid, from its program on Solana |
| **BAM** | Node topology, validator mapping, stake %; IBRL: how long every validator holds its leader slots, see [Slots in time](#what-a-validator-does-for-the-network) |
| **Rakurai** | MEV-optimized validator detection, geo distribution |
| **Trillium** | Client types, vote latency, slot duration, SFDP status, stake accounts sorted by who delegates them; the fees of all blocks and the price of a SOL by epoch (CC BY 4.0) |
| **Endpoints** | 90+ infrastructure endpoints with per-service reachability checks |
| **Stake pools** | Ranks and stake in Jito, xSHIN, SOL Strategies, JPool and JagPool, the pool's own reasons, number of funded places. Scores and shares of Jito come from the account of its steward program on chain. SOL Strategies chooses by the average of 30 days: on 29 December 2026 it had 75 validators, 73 of them among the 75 best by that and 68 by the score of the moment. SONDA keeps that average (`score_30d`, `rank_30d`) |
| **Outlook for the Jito pool** | The rules of the steward applied to the same accounts by SONDA, every six hours: who keeps a place at the next scoring if everybody goes on as now, what the last place takes now, took in the past epochs and will take, and for everybody without a place the smallest change that gives one, with the epoch in which it does. The last scoring is repeated every time, and the outlook is published only while at least 98% of its scores come out the same as on chain; a forecast made as many epochs before it is compared with what came. A lost place is not a lost stake yet: after a scoring the program takes back at most 3.75% of what it spreads itself, from the lowest raw score up, and SONDA follows that queue to the end |
| **Validator age** | Epochs with vote credits, counted the way Jito does it (JIP-25) from on-chain ValidatorHistory |
| **Where validators stood since May 2024** | The ValidatorHistory program of Jito keeps the stake, the address and the client of every validator for 512 epochs. With the routing tables (iptoasn.com) and location tables (DB-IP Lite) of those months SONDA turned the addresses into providers, countries and cities, back to 9 May 2024. For the epochs that we have seen ourselves the provider comes out right for 99.4 to 100% of the stake |
| **Where they stood since May 2021** | What others wrote down at that time and put on GitHub: the delegation program of the Solana Foundation every data center with its stake (its wiki has no page any more, but it can still be cloned: `https://github.com/solana-labs/stake-o-matic.wiki.git`), Marinade Finance ([1](https://github.com/marinade-finance/staking-status), [2](https://github.com/marinade-finance/delegation-strategy-pipeline)) the stake and the vote credits of every validator. The names of the towns come from the location tables of the time, which are often wrong about servers; where the address of a validator is known, SONDA uses it to find out what a name really meant |
| **Ready for the next upgrades** | A new feature is switched on by a feature gate, for everybody at once. From then on a validator whose software does not know the gate counts differently from the others and falls off the network. Every node announces a number made of all the gates it knows. SONDA calculates the same numbers from the source code of every release of Agave and Firedancer, so it can tell for each of the next activations how much of the stake is ready, and what a single validator is missing. The order of the activations, the lowest releases for them and the version floor are published by Anza. The past is there as well: how ready mainnet was for about a hundred gates that were opened since May 2024, how fast the stake moved to every release, and how long a change is on its way: from the day on which its proposal was written until its first gate was opened on mainnet it takes 304 days in the middle (81 proposals; the fastest took 21 days, the slowest 887). Only those that came there are in that figure, not what still waits or was given up |
| **Protocol** | Consensus mode, feature gates, BLS pubkeys, genesis hash, rollback detection, cluster status from every configured RPC |

## Joining a cluster

A node that starts takes a snapshot of all accounts from another node. What its operator has to know for that changes without notice, so SONDA asks every ten minutes, with the same question that a starting node asks (`HEAD /snapshot.tar.bz2`), and downloads nothing. `current/<cluster>/snapshots.json` has the answers:

| What | Why it matters |
|---|---|
| **Shred version** | It is new after every restart of a cluster, and nodes with another one are not heard. Taken from what most of the stake runs on |
| **Validators from the documentation** | Agave recommends a few for `--known-validator`. Which of them are still online, and which give a snapshot now |
| **Who gives a snapshot** | Every node that does, on all four clusters: how many slots one would have to replay after it, the size, how often it was there in the last seven days |
| **The same file elsewhere** | Nobody can check a snapshot before using it, but all nodes make the full ones at the same slots. How many others have the same hash for that slot, and how many another one |
| **Entrypoints** | Which of them answer. Where the documentation names none, as for the community cluster, three validators that are there the longest and answer like an entrypoint, asked anew every ten minutes: `more_entrypoints` |

The method: [`automation/snapshot_watch.py`](../automation/snapshot_watch.py).

## What the providers announce

Planned work can take a validator down as surely as an accident, and it is public days before, on a page where no operator looks every morning. Once an hour SONDA reads the status pages of TeraSwitch, Cherry Servers, OVHcloud, Servers.com, Latitude.sh and of Vultr, on whose network the servers of Edgevana stand, in the way these pages offer to programs. `notices.json` has what is going on now, what is ahead and what was in the last 60 days, each with its time, the cities it names, how many validators stand there and what it is about:

| `part` | Means |
|---|---|
| `site` | The network or the power of a place: a validator there can lose votes |
| `rack` | One rack or room: most validators there will not notice |
| `backbone` | A line between places: packets take a longer way |
| `service` | The panel, virtual servers and the like: a server that runs does not care |

The operator of a validator finds work of the first kind in its feed (`feeds/{vote account}.xml`) up to two weeks before, and every provider has a calendar to subscribe to, for example [`calendar/providers/teraswitch.ics`](https://data.sonda.network/calendar/providers/teraswitch.ics). Next to a common outage stands what the provider wrote about it. The method: [`automation/provider_notices.py`](../automation/provider_notices.py).

## When they leave in a hurry

On 7 December 2026 somebody broke into Latitude.sh, where 102 validators with 15.1% of Solana's stake stood. Running servers went on running, [says the company](https://status.latitude.sh/incidents/a723910e3e094c11b727e16b53f2265f). Within one hour of that evening twelve of them took 8.8% of all stake to other providers, and nearly all of it belonged to two operators with five validators each; by the next morning twenty had gone, with 10.2%. Four hours after the rule below would have spoken, the provider asked its customers to change their passwords. The chain did not notice any of it.

SONDA sees every address every minute, so it can tell such an hour from the many others: validators go to a spare server and back for every new release, and one operator moves eighteen of them at once. The rule asks for at least 2% of all stake within an hour, three operators, two destinations, hardly anybody who arrives, and no wave through the whole network. Played over seven months and 27,000 changes of an address it speaks up twice: when TeraSwitch was down on 12 August, and on this evening, at 21:22 UTC. From now on the [public channel](https://t.me/sonda_network_events) hears of it within a minute.

`epochs/mainnet-beta/departures.json` has both, minute by minute: how many stood there, in which half hour the most stake went and how many operators that were, how many went where, how many were back a day later. The method: [`automation/departures.py`](../automation/departures.py).

---

## How old a figure may be

An outside source can stop without an error: it keeps answering, with the figures of last month. One score did that for 59 epochs before anybody noticed. So every source is judged in every snapshot, by the epoch of its figures where it names one, otherwise by the last time that the value of any validator changed. `metrics.sources` in `network_summary.json` has the result:

| Field | Meaning |
|---|---|
| `epoch` | Epoch of the figures, when the source names it |
| `changed` | Last time that something in it changed, when it does not |
| `max_epochs`, `max_days` | The age that is still accepted |
| `stale` | Older than that |
| `hidden` | Fields of the validators that are not published until the source is back |
| `instead` | Only for `ibrl`: the source that stands in while the explorer of BAM is two epochs behind or more, and `explorer_epoch`, where that one stands |

## What it was checked against

A figure that is counted from outside should be the same as the one of those who know. Where such a figure exists, we put ours next to it:

| What SONDA says | Compared with | Result |
|---|---|---|
| How many votes of a validator have arrived, epoch 1124 | The count that the Solana Foundation makes for its delegation program | 330 validators: in the middle 0.01 points apart, 329 of them less than half a point. Both find one below 95% |
| Where a server stands, epoch 1123 | The places that the Foundation uses for the same program | The same network for 334 of 335 validators (one was moving that day) and the same city for 328. Of the other six we have proven five by ping |
| The city of a server that does not answer to ping, told by its neighbours | 446 servers whose city is proven by ping | 442 times the same city, 4 times a town 55 km away |
| The scores of the Jito pool in epoch 1120, by its rules | The scores on the chain, 24 December 2026 | 627 of 627 the same, to the last bit |
| Who has a place in that pool after a scoring, said four to six epochs before | The scoring | 248 of 250 |
| Whose stake that pool takes back first | 92 decreases on the chain, 21 December 2026 | The queue stopped at the same validator |
| Whose stake the Foundation takes back for an old release | What it did on 26 December 2026 | All 18 that SONDA had named lost it. One more did as well: it had updated too late for that epoch, and SONDA had taken it for ready. Now the accounts on the chain are watched too |
| Which servers do not hear each other | [Vortex](https://vx.tools), which reads the signatures in every block | 53 of 53 pairs are in its list |
| How long validators hold their slots, counted from Trillium, epochs 1122 to 1124 | The scores of the explorer of BAM | 1,743 scores: half of them the same, nine of ten within 4 points, on average 0.1 more |
| How many validators there were in 2022 and 2023 | Validator Health Reports of the Foundation | To within 1.5% |
