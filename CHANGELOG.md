# Changelog

What has changed for those who use SONDA, the newest first. File names are paths below `https://data.sonda.network/`, and [docs/DATA.md](docs/DATA.md) says what is in them. The number in brackets is the version of the analyzer, `analyzer_version` in every snapshot. The site has a [history of its own](https://github.com/SolyaUk/sonda-network/commits/main).

## 1 January 2027 (3.41.3 to 3.41.4)

New:

- **Is the validator with which I stake all right?** `current/mainnet-beta/check.json` has what `cards.json` does not say: how long it was offline in 30 and 90 days, in how many of the last epochs it did not vote, when it raised its commission, for how long its tickets last, the rules of the Foundation that it does not meet, and its second server. 50 KB on the way, [every column is explained](docs/FIELDS.md#checkjson-what-else-a-staker-asks)
- `silent_epochs` in `rewards` of every validator: in how many of the last 30 epochs it did not vote at all
- `epochs/mainnet-beta/doublezero_feeds.json`: how many send to every feed of DoubleZero and how many take it, at the end of every epoch since 26 December
- **What a SOL was worth in every epoch** since November 2024: `sol_usd` in `blocks` of `epochs/mainnet-beta/income.json` and at the end of `datasets/network.csv`. With it the income of a year can be counted in the prices of the days on which it came in
- What the blocks brought to all validators is known since 30 December 2023 now, 60 epochs more: `blocks` begins with epoch 553, and `starts` in it says when every epoch began

Fixed:

- **The last epoch counts when its figures are final.** The accounts from which SONDA reads what a validator has earned get their last figures up to an hour after an epoch has ended. SONDA read them fourteen minutes after it and then again after six hours, so for a quarter of every day all validators seemed to have missed every tenth vote of the last epoch, and `apy_pct` was 5.10% instead of 5.13% for one without a commission. Now such an epoch appears in `series/` and in `rewards` an hour later, and right
- **An epoch without a vote is an epoch without rewards.** When a validator was offline for a whole epoch, or was not let in because its ticket was not paid, `rewards` left that epoch out, and so did `kept_pct` and `apy_pct` in `cards.json` and in `datasets/validators.csv`. Now it counts with nothing, as it did for the people who stake there: a validator that was silent in five of thirty epochs has given them 4.3% a year and not 5.1%. With the figures of 31 December that lowers seven validators that vote and 29 that do not, and 13 that had no figure, because they were silent nearly all the time, get one
- `metrics.sfdp.testnet` was null now and then for a minute, when a snapshot of mainnet read the one of testnet while it was being written. Every file of `current/` is replaced in one step now
- A `co-hosted` node in `validators.json` had no field `vote_account`. It is null

## 30 December 2026 (3.41.1 to 3.41.2)

New:

- **`cards.json` is enough for a list of validators.** Ten more columns at the end: is it seen and voting, DoubleZero, BAM, its state in the program of the Foundation, outages in 90 days, whether it has raised a commission since May 2024, what is paid until an announced one counts, its tickets and its skipped slots. 90 KB on the way instead of 600 for `validators.json`. All 43 columns are [explained](docs/FIELDS.md#cardsjson-every-validator-in-one-line)
- `no_fees_steady` in `metrics.validators`: how many validators take nothing of the rewards and of MEV, have not raised either commission since May 2024 and were not offline in the last 90 days. 38 today
- **How long a change takes from its proposal to mainnet.** `proposed`, the day on which the proposal was written, for everything in `metrics.upgrades` and for every gate in `opened` of `epochs/mainnet-beta/releases.json`, and `from_proposal_days` there: 304 days in the middle of the 81 proposals that came to mainnet since May 2024, the fastest took 21, the slowest 887

Changed:

- The nightly copies of the whole database in `backups/` are closed. They have the address of every node minute by minute, also of the servers that wait, and those we do not publish. The history without them is in `datasets/` and `epochs/`

Fixed:

- One gate in `releases.json` had the number of its proposal as `490`. Now all have four digits
- `stake_flow.json` had no date for epoch 963, in which SONDA kept no record of its own. Now it is the day on which the epoch began, by the clock of the chain

## 29 December 2026 (3.41.0)

New:

- **How much stake moves.** `epochs/mainnet-beta/stake_flow.json`: what comes and what leaves in every epoch since May 2024, for the network as a whole. Solana writes it down itself and forgets it after 512 epochs. In the epoch in the middle 0.7% of all stake leaves and as much comes; the limit is 9%, the most in one epoch was 2.9%, so nobody had to wait longer than until the end of the epoch
- What the fees in all blocks have brought, for every single epoch since May 2024 and as a figure for a day: `blocks` in `epochs/mainnet-beta/income.json`. Until now it was every fourth epoch, and the second and the third best day of these years fell in between
- Both of them in the table [`datasets/network.csv`](https://data.sonda.network/datasets/network.csv), as its last four columns
- The pool of SOL Strategies chooses by the average score of 30 days, and we only had the score of the moment: `score_30d`, `days_30d` and `rank_30d` in `pool_ranks` and in `pools/sol-strategies.json`, `cut` there is the average at the last place. The first hours after the start the ranks are null, until the past of all validators is there
- `finality_lag_slots_avg` and `finality_ms_avg` in `metrics.chain`: finality on average over an hour. One moment says 0 or 1, and which of the two is chance
- `todo.json` and the feeds also say when a provider has announced work in the city where the other server of a validator stands. It has to be there when it is needed

Changed:

- `place` in `pools/xshin.json` is true for a validator that is `joining`: the pool has chosen it and the stake comes with the next epoch. `waits` says so, as for JPool

## 29 December 2026 (3.40.1)

New:

- [docs/FIELDS.md](docs/FIELDS.md): what every field of a snapshot says, one by one, for the record of a node and for the summary of a cluster. Half of the 765 names had no explanation until now, and the first example in `docs/DATA.md` showed a format of last summer
- `terms` in `doublezero_pay`: DoubleZero is about to ask the validators that it pays for a yes to terms of use, and can hold back the pay of those who have not given it. null until then. On that day it is a line in `todo.json` and in the feed of everybody whom it concerns

Fixed:

- The command that `todo.json` and the feeds give to whoever has no address at DoubleZero is complete now. Without `--node-id` and `--rewards-token-owner` it was refused
- `bls_pubkey`, the key with which a validator signs its votes, was up to a week old: we took it for something that never changes, and it changes together with the authorized voter. On 29 December two of 648 were old. Now it is read from the vote accounts every hour, for validators that do not vote too
- `features.pending` had accounts that are no features. Anybody can make an account of the feature program, and it waits forever: two on mainnet, one on testnet, five on devnet, none of them in any release of Agave or Firedancer. They are in `features.unknown` now and do not count

## 29 December 2026 (3.40.0)

New:

- `free` and `paid` in every group of `by_stake` in `epochs/mainnet-beta/income.json`: what an epoch brought to the validators that take no commission and to those that do
- `mainnet_pubkey` on the records of testnet and last in its `cards.json`: the identity of the same validator on mainnet, the way back from `testnet_pubkey`
- `ibrl` goes on when the explorer of BAM stops, as it did after epoch 1124: the same score by the same formula from the slot times of Trillium. `ibrl.source` and `metrics.sources.ibrl` say where it comes from

Changed:

- The history of a validator says "Went over to its other server" in the first epoch there, and "Moved" only when it stays

## 28 December 2026 (3.39.0)

Changed:

- **A second server has to be alive.** `kind` in `second_server` is `maybe` when the validator was not there for a month and no node waits there now, before it took three months. Of 402 changes after such a month only 78 went to that server. By this rule 463 of the 690 validators of 24 December have a second one
- `if_it_goes_dark` in `metrics.second_servers` and `other_server` in `cards.json` count a second server only while a node waits there. One that was left behind is no place to go to: some validators had theirs at Latitude.sh until the break-in of 7 December and have not been there since

## 28 December 2026 (3.38.0)

New:

- **What could go somewhere else.** `metrics.second_servers.if_it_goes_dark`: of the stake at every large provider and in every large country, how much has a second server that is not there. A third of the stake at the largest provider does, for the others it is between nothing and nearly all
- `other_server`, the last field in `cards.json`: provider, country and city of the server on which a validator does not run now

## 28 December 2026 (3.37.0)

New:

- **The second server of a validator.** `second_server`: where the server stands to which its identity goes when the first one is updated or fails, how often it was there and when for the last time, what the two share (the data centre, the provider, the city, the country or nothing), on which one it runs right now and since when, and whether a node waits on the other. SONDA reads it from the addresses that it has seen once a minute since 25 May 2026: 421 of 690 validators have a spare server, 80 take turns between two. `metrics.second_servers` has the sums, and the README what the figures say
- SONDA pings the servers on which a validator waits as well, so their places are proven like all others
- `place` in `sfdp.testnet` of a validator: provider, country and city of its node on testnet

Changed:

- **Two of three moves are a way back.** 671 of the 1,024 moves since 25 May 2026 went to a place where the validator had been before, mostly between two servers that it has. The history and the feed of a validator say "Went back" then, no longer "Moved". `returns` in `moves.json` and `week.json` marks them, now also when it was there before April 2026, back to May 2024
- The message about a new epoch in the public channel no longer counts those as moved that only went over to their other server
- The front page of the repository is short again. How everything is counted and what has come out is in [docs/METHODS.md](docs/METHODS.md), the programs, how to run them and what is live in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## 28 December 2026 (3.36.0)

New:

- `identity_next` of a validator: the identity that its vote account names already while the server still runs under the old one, and the first epoch in which the network wants its blocks. `identity_pubkey` is now always the identity under which the server runs
- `geolocation.as_of_epoch`: the validator votes and is not in gossip right now, and this is where it was in that epoch. `lines.last_known_stake_pct` in `trends.json`: how much of the stake was in such a place when an epoch began
- `former` in `bam_subsidy` and `doublezero_pay` of a validator: what waits for an identity that it had before. The line for the operator says so, because it takes the key of that identity

Fixed:

- **A validator that is changing its identity keeps its place.** For one or two epochs the vote account names an identity that nobody in gossip has yet, and in that time SONDA knew neither the place nor the client nor the blocks of such a validator. On 28 December one with 2% of the stake was in that state, and so the share of Frankfurt fell from 35.8% to 34.4% and that of the clients with the code of Firedancer by two points, although nothing had moved. The epochs of the past are corrected as well, 35 of them: in two of these one provider had no stake at all, and now it has 3.0%
- The income of a validator lost the subsidy of Jito for BAM after a change of its identity, because Jito goes on paying the old one for up to five epochs; the same for what DoubleZero had paid for the blocks of the old identity
- An outage during a change of the identity was not always counted

## 28 December 2026 (3.35.0)

New:

- **Which pool has charged what.** `pool_fees` in `epochs/mainnet-beta/income/{vote}.json`: the bills of The Vault, of the auction of Marinade and of Marinade Select, each by itself, for every epoch since August 2024, and their totals

Fixed:

- After an update of SONDA `leaving.lose` of `jito.json` said for up to six hours that nobody wins a place back. The forecast is now made again at once, and until then it is null

## 28 December 2026 (3.34.0)

New:

- **What stake costs.** `pool_fees_sol`, the last field of a row in `epochs/mainnet-beta/income/{vote}.json`: what stake pools have charged the validator for their stake in this epoch, since August 2024. In epoch 1125 it was 142 SOL for 166 validators. `net_sol` is what it was, before these bills; the sum of the network is `all.pool_fees_sol` in `income.json`
- **Who wins a place in the Jito pool back in time.** Not everybody that loses a place loses stake: of the 63 that the forecast sees without one after 31 December, 34 lose their stake in one of five scorings, 13 have a place again before their turn comes, and 16 have nothing from the pool that the score could take. `back` in the rows of `current/mainnet-beta/jito.json`, the three numbers in `leaving.lose`, and a line for the operator
- `offline_180d_min` and `outages_180d` in `uptime` of a validator: the last half year beside the last month and quarter

Fixed:

- `leaving.cycles` of `jito.json` counted also validators with less than 100 SOL from the pool: 18 instead of 13 for the next scoring
- `pools/xshin.json`: a validator whose stake the pool is taking back (`leaving`) had a `place`
- Who would have the very last place at a later scoring of the Jito pool was told in `way` to wait for the one after it

## 28 December 2026 (3.33.0)

New:

- **What happens around a validator.** Until now its history and its feed told what it had done itself. Now they also say when others at its provider in its city went dark and it did not (`near`), when others have changed its shared risk by five points or more, for five epochs or longer, while it stayed where it was, or have left it alone in its country (`risk`), when it connected to DoubleZero or left it (`network`), and when it has gone 100, 200 or 365 days without an interruption of ten minutes (`steady`). A move says what it did to the shared risk, and whether the validator was the only one in the country then: "Moved from Edgevana in Singapore to Amarutu in Hong Kong. Its shared risk went from 6% to 1%"
- Who skips too many blocks gets nothing from the Foundation for the stake of others: `sfdp.official.skipped_pct`, the limit in `metrics.sfdp.rules.skipped_pct`, and a line for the operator
- Python reads the data as it is: `pandas.read_csv("https://data.sonda.network/datasets/providers.csv")` needs no `User-Agent` any more
- Half of the times in which nothing arrives at DoubleZero from a validator began in the epoch of an update: 62 of 122 since August. The line for the operator says so

## 28 December 2026 (3.32.0)

New:

- **What DoubleZero pays, and who does not get it.** A validator that sends its blocks to DoubleZero is paid for them once a month, 28,796 USDC for 386 validators in November. The program that pays needs an address from everybody, and on 27 December 20,965 USDC were waiting for 158 validators that had never given one. SONDA tells their operators how much it is and which command brings it, and shows the months of every validator: `doublezero_pay`, `metrics.doublezero_pay`, `doublezero` in the files of `income/`, a line of the kind `subsidy` in `todo.json`
- **Blocks that never arrive.** 35 of the 356 validators that are set up to send their blocks to DoubleZero had not one block there in five epochs. A new kind in `todo.json`, `doublezero`, says so after two epochs. How much of mainnet arrives, epoch by epoch since August 2026: `epochs/mainnet-beta/doublezero.json`
- **A node on testnet that will cost the stake on mainnet.** The delegation program of the Solana Foundation asks for a node on testnet that passes in five of the last ten epochs. On 27 December three validators lost 206,820 SOL for that alone. SONDA now reads all ten epochs, knows the release with which the next ones began, and says after which epoch there will be too few, and after which one there can be enough again: `sfdp.official.testnet.of_ten`, `metrics.sfdp.testnet.too_few_after`, `testnet_too_few_after` and `testnet_enough_after` in `sfdp.json`, and in the text of `todo.json`
- `client` and `version` in `cards.json`, `stake` in the rows of `sfdp.json`: whether the stake of the program stays, leaves or comes
- `metrics.sfdp.stake.leaves.ours`: why the stake of the program goes, by the rules as SONDA sees them, a day before the Foundation has said it

## 27 December 2026 (3.31.0)

New:

- **Blocks without tips, while there is still time.** A validator that takes tips opens an account for them in every epoch. When that fails, no tips reach it and its stakers until the epoch is over: 44 times from 7 November to 23 December 2026, for 43,732 blocks, and in the worst of these epochs the blocks brought no fees either. SONDA looks every ten minutes and says it after eight blocks: `tip_account` of a validator, `metrics.tip_accounts`, a line of the kind `tips` in `todo.json` and in the feed. [How we know](docs/METHODS.md#what-a-block-brings)
- **A feed for every hosting provider:** which validators came and from where, which left and where to, outages that they shared, hours in which many left at once, announced work. For feed readers, Slack and Discord. `feeds/host/{provider}.xml`
- **What the figures were checked against,** in [one table](docs/METHODS.md#what-it-was-checked-against): the count of votes that the Solana Foundation makes itself, the scores of the Jito pool on the chain, places of servers, and more
- **Who finds BAM after 1 February 2027.** On that day its old addresses go away, and a validator needs jito-solana 4.5.1 or FireBAM 26.12 or later. How many have it is in `metrics.bam.registry`, the others find a line in `todo.json` and in their feed, and the day is in the calendar. SONDA itself takes the addresses of the BAM nodes from [the registry of Jito](https://bam.dev/validators/) now
- `first_seen` in `notices.json`: when SONDA read an announcement for the first time

Corrected:

- **What missing metrics can cost.** The stake of the validators that report too few of them to the Foundation counted also those that have just lost it for another reason. `stake_sol` in `metrics.sfdp.official.metrics` leaves them out now, and `with_stake` says how many it is about

## 27 December 2026 (3.30.0)

New:

- **Where the stake of the delegation program is right now,** from its accounts on the chain: how much stays, leaves and comes with the next epoch, from how many validators the Foundation took it back, when and why. `metrics.sfdp.stake`, `stake` in `sfdp` of a validator, a line in `todo.json` for whom it concerns, and a message in the public channel. `at_risk` in `metrics.sfdp.versions` and `will_fail_sol`: how much of it those have who still have to do something
- **A subsidy that nobody has claimed.** Jito pays about 350 validators for running BAM, and one JitoSOL of six is never claimed. SONDA reads from the chain until when it can be, and tells the operator five epochs before: `bam_subsidy` of a validator, `metrics.bam_subsidy`, a line of the kind `subsidy` in `todo.json` and in the feed
- **When the stake of a lost place in the Jito pool goes.** Not with the place: after a scoring, once in ten epochs, the program takes back at most 3.75% of the stake that it spreads itself, the lowest scores first. SONDA follows that queue scoring by scoring, so a validator without a place sees after which one its turn comes and how long it has to win the place back. The rule was compared with 92 decreases that the program made on 21 December 2026: the queue stopped at the same validator. `leaves` in the rows of `jito.json` and in `pool_ranks.jito.next.at_scoring`, `leaving` for all of them together
- **The rankings of xSHIN, SOL Strategies and JPool in small files,** one row for every validator that the pool ranks: `current/mainnet-beta/pools/xshin.json`, `pools/sol-strategies.json`, `pools/jpool.json`

Corrected:

- **A week that adds up.** `validators` in `week.json` counts who votes at one moment, with or without stake, so it did not agree with who came and who left. `numbers.there` does, for every week since April
- **Places in JPool.** A validator whose stake from JPool has other reasons than its rank was counted as one with a place: there are 23, not 31

## 27 December 2026 (3.29.0)

New:

- **What the operator of a validator should know today,** for all validators in one file, all day long: that it does not vote, money for the admission tickets that runs out, a rule that opens and that the software does not know, the program of the Foundation, votes that do not arrive, a place in a pool about to be lost, work of the provider. Until now this came into the feed of a validator once an epoch. `current/<cluster>/todo.json`
- **Five years of Solana in a notebook.** On which continent the stake stands, whom the servers are rented from, how many validators are left, how close together they are, on how many programs they run, when they went dark together: five pictures and a list from the public tables, to run in the browser and to change. [`examples/where_solana_stands.ipynb`](examples/where_solana_stands.ipynb)
- **How close a cluster has come to stopping.** The largest share of the stake that was offline at one moment, for every day since May 2026: 0.9% on an ordinary day of mainnet, and it takes 40% to end finality. `offline` in `epochs/<cluster>/halts.json`
- **What an update costs.** 9,247 updates of mainnet validators since May 2026: four of five go over a spare server, and 96 of 100 of these are not seen offline at all; a restart in place takes 4.4 minutes. And what a spare server is for: without one a validator is offline for more than an hour 2.4 times a year, with one every second year. With the last updates of every validator. `epochs/mainnet-beta/updates.json`
- **What the Solana Foundation has written down about every validator in its program.** Its own judgement of the last epoch: who got stake and why not, whose nodes report no metrics, in how many of the last ten epochs the node on testnet has passed. SONDA reads that from the pages of the Foundation, epoch by epoch, and says who would lose stake by the rules that begin on 4 January 2027. `official` and `will_fail` in `sfdp` of every validator in the program, `metrics.sfdp.official`, a line in `todo.json` and in the feed of everybody concerned, a message in the channel when a limit changes. [What the program asks for](docs/METHODS.md#the-program-of-the-foundation)
- **The notices of Vultr,** on whose network the servers of Edgevana stand: the sixth provider whose work and troubles SONDA reads every hour. `by` in `notices.json` says when the words are of another company
- **Since when two servers do not hear each other,** and how many such pairs there are in every epoch. That tells an operator what to look for: what was changed in that epoch. And on which side to look: in nine pairs of ten one of the two has the same trouble with three servers or more. `since_epoch` and `partners` in `votes` of every validator, `epochs/<cluster>/unheard.json`, [what helps](docs/METHODS.md#what-helps-when-two-servers-do-not-hear-each-other)

- **What every epoch has brought to a validator, source by source:** commission, fees, tips, what is paid next to the block, the subsidy of Jito for BAM, the ticket and what is left. Since May 2024, a file for each validator, `epochs/mainnet-beta/income/{vote account}.json`, and all of them together in `income.json`. The subsidy counts in `earnings` as well now (`bam_sol`)
- **The price of a SOL,** as Pyth writes it on the chain: `metrics.sol_usd`, on mainnet
- **Entrypoints that answer, for a cluster whose documentation names none:** three validators that are there the longest, asked every ten minutes. `more_entrypoints` in `current/alpenglow-community/snapshots.json`

Corrected:

- **The votes of a validator in the program of the Foundation are the votes that have arrived.** Since yesterday `votes_pct` in `sfdp` had come from the rewards, and half of these are for blocks and not for votes, so it showed only half of a loss: 95% was in truth 90%. Now it is counted from the votes themselves, and also for the epoch that runs. By the count of the Foundation, which SONDA now has as well, nobody was under 98.5% in epoch 1123
- **DB-IP is asked and heard about every address again.** Its answer about a single address has another form than the one about several, and SONDA had thrown it away. So for about half of the addresses the place came from IPInfo alone. Places proven by ping were right all the time.
- **The updates of a validator whose client has no name** are in its timeline and its feed now. They were left out because the client was unknown, while the release was not
- **More places are proven by their routers.** Seven probes follow the route to a node that ping cannot prove, not five. The name of a leased line is no longer taken for the place where it ends, and a probe that is recorded in a wrong place no longer stands against three others.

## 26 December 2026 (3.28.0)

New:

- **Whose votes do not reach which leader.** Under Alpenglow a vote is lost when it does not come to one certain leader. SONDA finds these pairs of servers from the credits on the chain, to the lamport, on every cluster, and says what they cost in an epoch. `unheard` and `leaves_out` in `votes` of every validator, `current/<cluster>/unheard.json`, a line in the feed of both. [How it is found](docs/METHODS.md#who-does-not-hear-whom)
- **The delegation program of the Solana Foundation: who meets its rules, and from which epoch on somebody will not.** The lowest release that the program takes is set by epoch, some days ahead. SONDA compares it with what the validators run, here and on testnet, and looks at commissions and votes. `sfdp` on every validator in the program, `current/mainnet-beta/sfdp.json`, a line in the feed of everybody concerned, an entry in the calendar, a message in the channel two days before. [What it asks for](docs/METHODS.md#the-program-of-the-foundation)
- **The history begins in May 2021.** The stake by provider, country and continent and the number of validators for five and a half years, put together from three public records of that time and checked against the reports of the Solana Foundation. `epochs/mainnet-beta/past_2021.json`, [how](docs/METHODS.md#since-2021)
- **The whole history as tables.** Eleven CSV files for spreadsheets and notebooks: the network, providers, countries, cities, clients, validators, their places and commissions, outages, halts, new rules. `datasets/`, [how to read them](docs/DATA.md#tables-for-spreadsheets-and-notebooks)
- **What hosting providers announce.** The status pages of five providers with almost two thirds of the stake, once an hour: work ahead, incidents, which places and how many validators. `notices.json`, a calendar for each provider, a line in the feed of every validator that stands there
- **When validators leave a provider in a hurry.** A rule that speaks up twice in seven months of records, on 12 August and on 7 December, and from now on in the public channel within a minute. `epochs/mainnet-beta/departures.json`
- **When mainnet is alive and yet skips its blocks.** What the last ten minutes were like, not the average of the epoch. `skipped` in `epochs/mainnet-beta/halts.json`
- **What the distance costs.** The length of a slot read from the clock of the chain, and how much longer a turn lasts when its leader is far from the stake: 2.7% of the time all together. `epochs/<cluster>/pace.json`
- **What a move costs.** The vote rewards of every validator before and after each of its moves since May 2024, next to those that stayed: no difference, also after leaving Europe. `epochs/mainnet-beta/after_move.json`
- **What followed.** The stake 30, 90 and 180 days after a move, a change of commission or a night offline, next to peers that did nothing. `epochs/mainnet-beta/what_followed.json`
- **Who is still there** after 90, 180 and 365 days, by stake and by place. `epochs/mainnet-beta/survival.json`
- **Does a validator pay for itself.** What an epoch brings to its operator, with the blocks, next to the price of the admission ticket. `earnings` on every validator, `epochs/mainnet-beta/earnings.json`
- **What a block brings** in different places, compared on the same software. `epochs/mainnet-beta/block_income.json`
- **A raise of the commission is shown before it counts.** Up to which epoch the old one is still paid (SIMD-0249). `commission_ahead`
- **On how few decisions the stake hangs.** How much of it comes from the Solana Foundation, from pools and from all others, for each validator and for the network since May 2024. `stake_sources`
- **Follow one validator.** Its history in one list since May 2024 and a feed, without an account: `epochs/mainnet-beta/timeline/{vote account}.json`, `feeds/{vote account}.xml`
- **The week of the network.** Who came, left, moved or changed the commission, for the last seven days and for every week since April. `epochs/mainnet-beta/week.json`, `weeks/`
- **What comes next, in your calendar.** Releases on every cluster, new rules, the scores of the Jito pool, the next epochs. `calendar.ics`
- **The events of the public channel as a feed.** `events.xml`, `events.json`
- Since when a validator has been in its place (`geolocation.since`); the share of every continent since May 2024; every node that gives a snapshot on mainnet, by name.
- **Tests that anybody can run,** and a run on every push. [`tests/`](tests)

Changed:

- **The number of validators in the past counts who voted.** Before, accounts with a forgotten stake went in and out. 1 January 2026: 789 instead of 808.
- 730 closed validators have been found on the chain, so the record since May 2024 is complete but for ten names in an epoch at most.
- Suburbs belong to their city in the past as well, and more networks have their usual names.
- One lost vote of 400,000 is no longer shown as none: `missed_own_pct` and `missed_votes_pct` have four digits.

## 25 December 2026 (3.18.1 to 3.25.0)

New:

- **Where every validator stood since May 2024,** two years before our first snapshot: read from the chain and from the routing tables of the time. `epochs/mainnet-beta/past.json`, `past_stays.json`
- **Every validator epoch by epoch:** stake, performance, commissions, places. `epochs/mainnet-beta/series/{vote account}.json`
- **Every hosting provider epoch by epoch:** stake, who came and left, time offline. `epochs/<cluster>/providers/{name}.json`
- **Common outages of places since December 2024,** next to what the providers wrote about them. `epochs/mainnet-beta/past_outages.json`, and the outage of 12 August counted from the chain: 88 validators with 28.9% of the stake
- **Availability of public endpoints by day** since May 2026, and **halts of every cluster** since April. `endpoints.json`, `halts.json`
- **Which new rules come next,** and how much of the stake has software for them; how fast mainnet took every release since May 2024. `metrics.upgrades`, `epochs/mainnet-beta/releases.json`
- **The Jito pool before it is cut to 250 places:** who keeps a place at the next scoring, and the smallest change that gives one to the others. `current/mainnet-beta/jito.json`
- **How to join a cluster today:** shred version, who gives a snapshot, which validators of the documentation are still there. `current/<cluster>/snapshots.json`
- **What of the inflation rewards reaches the stakers** of every validator, and what that gives in a year. `rewards`
- **Admission tickets of Alpenglow:** for how many epochs the SOL of a vote account will do. `ticket`
- More proofs of a place where ping does not reach: proven neighbours, the names of the last routers, the lists of the providers. `geolocation.basis`
- JagPool among the pool ranks, and its validators in a file of their own. A small file with every validator for previews and widgets. A picture for the link to every validator and provider.
- [The public channel](https://t.me/sonda_network_events) says when something begins and when it is over, and once an epoch how mainnet is doing. Before, it reported every crossing of a threshold.

Changed:

- The commission on MEV comes from the chain, a day or two earlier than before.
- SONDA works with RPC nodes of Agave 5.0, which have no account scans.
- The list of DoubleZero multicast groups is alive again: 57 groups instead of 33.

## 24 December 2026 (3.13 to 3.18)

New:

- **Voting under Alpenglow:** missed votes, outages and the share in finalization of every validator, and whose signatures finalize Solana, by country, provider and city. The lines at 20% and 40% of the stake.
- **The post-quantum community cluster:** how many transactions carry ML-DSA signatures, how large they are, who sends them.
- **Locations proven by ping** from independent networks. Dozens of servers stood in another city than all databases said, and are now in the right one.
- **What a validator does for the network:** how much of the stake goes dark together with it, time offline, the record of its commission, five checks. Facts, without weights.
- **Trends and moves for every epoch** since April 2026 and an archive of full snapshots. `epochs/`
- **When validators of one provider went dark together,** and how steady every place is.
- How fresh every outside source is; the figures of a source that has stopped are not published. `metrics.sources`
- Logos of validators from our own storage.

Changed:

- xSHIN by its new algorithm, IBRL by its current method, Jito from the chain.
- The server is updated with one command that rehearses on a copy first and goes back when something is wrong.

## October 2026 (3.13)

- Ranks and places of validators in the stake pools that choose by performance: Jito, xSHIN, SOL Strategies, JPool.
- DoubleZero on testnet and on the community cluster; its figures say where they come from when the API does not answer.
- The usual time of a slot, and the age of validators that have not voted yet.

## September 2026 (3.10 to 3.13)

- The age of a validator by JIP-25, from the chain.
- Vote credits against the best validator and the latency of votes, on all clusters.
- The state of a cluster judged by all RPC nodes, so that one stale node cannot report a halt.
- Names of validator clients from the shared registry; networks and providers told apart; 55 more networks checked by hand.
- BLS keys on all clusters.
- A chain of reserve RPC nodes.

## March to May 2026 (3.5 to 3.9)

- March: the first version. Every node of the network with its place from several databases, Nakamoto coefficients and concentration by country, network, city and validator.
- 24 April, epoch 961: the first of our own snapshots that the history is made of.
- April: past places of validators from the Jito and SFDP programs.
- May: testnet, devnet and the Alpenglow community cluster next to mainnet; a restart or a new genesis of a cluster is told apart from a normal epoch. The site [sonda.network](https://sonda.network).
