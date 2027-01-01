#!/usr/bin/env python3
"""
Solana Network Decentralization Analyzer v3.41
==============================================
Changes in v3.41.4 (2027-01-01):
- record.rewards: the last epoch counts when its figures are final, up to an hour
  after its end. Until now it counted at once with nine tenths of them, for six
  hours of every day (validator_series.py).

Changes in v3.41.3 (2027-01-01):
- record.rewards: an epoch in which the stake was active and the validator did
  not vote counts with nothing. It was left out, so a validator that was silent
  for five epochs of thirty paid as much as if it had never been. New:
  silent_epochs, how many of them there were.
- A co-hosted node says vote_account: null, like every record without a value.

Changes in v3.41.2 (2026-12-30):
- cards.json has ten more columns: whoever shows a list of validators does not
  need the seven times larger validators.json any more.
- metrics.validators.no_fees_steady: how many take nothing, have never raised a
  commission and were not offline in 90 days, see steady.py.

Changes in v3.41.1 (2026-12-30):
- metrics.upgrades: proposed, the day on which the proposal behind a gate was
  written.

Changes in v3.41.0 (2026-12-29):
- metrics.chain.finality_lag_slots_avg and finality_ms_avg: finality on average
  over the last hour. One moment says 0 or 1, and which of the two is chance.
- pool_ranks.solstrategies: score_30d, days_30d and rank_30d, the average of 30
  days by which that pool chooses.

Changes in v3.40.1 (2026-12-29):
- features.unknown: accounts of the feature program that no release knows, two on
  mainnet, one on testnet, five on devnet. They were in features.pending.
- record.bls_pubkey comes straight from the vote accounts, for all of them every
  hour, also for validators that do not vote. It was kept for a week as if it
  could not change; it does, together with the authorized voter.
- doublezero_pay.terms on a record and in metrics: DoubleZero is about to ask for
  a yes to terms of use before it pays. null as long as it does not.

Changes in v3.40.0 (2026-12-29):
- mainnet_pubkey on the records of testnet and in its cards.json: the identity of
  the same validator on mainnet, the way back from testnet_pubkey.
- record.ibrl goes on when the explorer of BAM stops, as after epoch 1124: the
  same score by the same formula from the slot times of Trillium. ibrl.source
  and metrics.sources.ibrl say which of the two it is.

Changes in v3.39.0 (2026-12-28):
- A second server has to be alive: kind is "maybe" after a month without a visit
  while no node waits there. if_it_goes_dark in metrics.second_servers and
  other_server in cards.json count it only while a node waits there. One that was
  left behind, as those at Latitude.sh after its break-in, is no place to go to.

Changes in v3.38.0 (2026-12-28):
- metrics.second_servers.if_it_goes_dark: of the stake at every large provider,
  and in every large country, how much has a second server somewhere else.
  cards.json: other_server, the place where a validator does not run now

Changes in v3.37.0 (2026-12-28):
- The second server of a validator, record.second_server: where its identity
  goes when the first one is updated or fails, how often it has done that, in
  which place it stands, whether the validator runs on it right now, and whether
  the one that waits is in gossip, with which release. From the addresses of the
  last seven months (automation/second_server.py); metrics.second_servers

Changes in v3.36.0 (2026-12-28):
- A validator that is changing its identity keeps its place, its client and its
  blocks. The operator writes the new identity into the vote account first, and
  the server goes on under the old one until the network wants its blocks from
  the new one. Until now it had neither a place nor a client in that time: on 28
  December 2% of the stake. identity_pubkey is now the identity under which the
  server runs, record.identity_next the one that the vote account names, and
  from which epoch on it counts.
- Whoever votes and is not in gossip for a moment keeps the last known place for
  ten epochs: geolocation.as_of_epoch says of when it is (automation/epochs.py,
  last_seen.json).

Changes in v3.35.0 (2026-12-28):
- jito.json: leaving.lose is null as long as the forecast is one of an older
  version, which did not look who is back in time (it said 0). And after an
  update the forecast is made again at once, not after up to six hours.

Changes in v3.34.0 (2026-12-28):
- jito.json: back, the last field of a row, is the scoring at which a validator
  has a place again before its stake was taken; the same in pool_ranks.jito.next
  .at_scoring.back. leaving.lose: how many of those that lose their place at the
  next scoring lose the stake too, how many win a place back in time, and how
  many have nothing that the program could take. Who has less than 100 SOL from
  the pool is not counted as somebody who loses stake.

Changes in v3.33.0 (2026-12-28):
- record.sfdp.official.skipped_pct and metrics.sfdp.rules.skipped_pct: who has
  skipped too many blocks in five epochs gets nothing for the stake of others.

Changes in v3.32.0 (2026-12-28):
- record.doublezero_pay and metrics.doublezero_pay, on mainnet: how many of its
  blocks have arrived at DoubleZero, what it was paid for them month by month,
  whether it has said where it wants to be paid, and in how many epochs nothing
  has arrived although it is set up to send (automation/doublezero_pay.py).

Changes in v3.31.0 (2026-12-27):
- record.tip_account and metrics.tip_accounts, on mainnet: does a validator that
  takes tips have an account for them in this epoch, and how many blocks has it
  made without one (automation/tip_watch.py).
- metrics.bam.registry: how many of those on BAM run software that finds it after
  1 February 2027, when its old addresses go away; the nodes themselves come from
  the registry of Jito (bam_registry.py).

Changes in v3.30.0 (2026-12-27):
- metrics.sfdp.stake and record.sfdp.stake: where the stake of the delegation
  program of the Solana Foundation is right now, from the chain, see
  automation/program_stake.py. metrics.sfdp.versions[].at_risk and
  metrics.sfdp.will_fail_sol: how much of it those have who still have to do
  something.
- record.bam_subsidy and metrics.bam_subsidy: what a validator got of the subsidy
  of Jito for BAM in the last epoch, what it has not claimed yet, and until when
  it can.
- jito.json: leaving and, in every row, leaves: after which scorings the program
  of the Jito pool takes back the stake of those without a place. The same in
  pool_ranks.jito.next.at_scoring.leaves.

Changes in v3.29.0 (2026-12-27):
- record.votes.unheard and leaves_out say since which epoch two servers do not hear
  each other (since_epoch, since_exact, from epochs/<cluster>/unheard.json);
  unheard.json has that and the cost of every pair, the most expensive first.
- record.sfdp and metrics.sfdp have what the Solana Foundation itself writes down
  about every epoch of its delegation program (official, from program_watch.py):
  who got stake and why not, whose nodes report no metrics, how often the node on
  testnet has passed. will_fail: rules that are announced for 4 January 2027.
  votes_pct is now a count of the votes that have arrived. Until now it came from
  the rewards, and half of these are for blocks, so it showed half of a loss.
- An answer of DB-IP about one address alone is no longer thrown away. Addresses
  that are in the cache without DB-IP are asked again, 25 in a cycle.
- metrics.sol_usd, on mainnet: the price of a SOL in US dollars, read from the
  account that Pyth keeps on the chain itself, so no exchange has to be asked.

Changes in v3.28.0 (2026-12-26):
- record.votes.unheard and leaves_out, metrics.votes.now.on_the_way and the file
  unheard.json, on every cluster: which leaders do not get the votes of a
  validator, so that these are not paid, and what that costs. Counted from the
  credits of the leaders, to the lamport (see unheard.py). votes.missed_sol: what a
  validator was not paid for all the votes that it has missed.
- record.sfdp and metrics.sfdp, on mainnet: which rules of the delegation program
  of the Solana Foundation a validator in it does not meet, and from which epoch
  on its release will be too old. The releases are set by epoch, some days ahead;
  upgrades.py reads them once an hour. The votes of the last ten epochs against
  the validator in the middle, for the rule that begins on 4 January 2027 (see
  delegation_program.py). split_snapshot.py makes sfdp.json of it.

Changes in v3.27.0 (2026-12-25):
- record.commission_ahead, on mainnet: {from_pct, to_pct, from_epoch, pays} of a
  validator that has changed its commission and is not paid by it yet. Since
  SIMD-0249 the rewards of an epoch are paid with the commission that stood on
  chain when the epoch before began, so whoever delegates can see a raise at
  least one full epoch before it costs anything. metrics.commission_ahead: how
  many raise and cut, and with how much stake.
- record.earnings and metrics.earnings, on mainnet: what an epoch brings to the
  operator (commission, blocks, other payments, tips) next to the price of the
  admission ticket, and how much stake it takes to pay for it
  (automation/earnings.py).

Changes in v3.26.0 (2026-12-25):
- record.stake_sources and metrics.stake_sources, on mainnet: how much of the
  stake comes from the Solana Foundation, from all stake pools together and from
  everybody else, for the last finished epoch, from the accounts that Trillium
  sorts by their authorities; how large the largest source of a validator is;
  what the stake of the Foundation does to the shared fate of the network (see
  stake_sources.py).
- geolocation.since and since_exact on every validator: the day on which it came
  to the place where it is now, on mainnet back to May 2024.

Changes in v3.25.0 (2026-12-25):
- Two more proofs for nodes that ping cannot reach. geolocation.basis "route":
  the last routers before the node name the city, and the node answers as fast
  as they do; geolocation.route says which router (automation/geo_route.py).
  And "only_site" also when the cloud itself says in which region it keeps the
  address, geolocation.cloud_region (Amazon and Google, see cloud_regions.py).

Changes in v3.24.0 (2026-12-25):
- metrics.chain.shred_version and shred_since: the shred version that most of the
  stake runs on, and when it changed last, that is when the cluster was restarted
  (automation/snapshot_watch.py; null while it is not running or saw no change).
- rpc_port was always null, because the CLI calls the field rpcHost. Now it is
  the port that the node announces in gossip.
- metrics.providers.<name>.in_registry: false for a network that nobody has added
  to dc_overrides.yaml yet. The debug bot tells about it once.

Changes in v3.23.0 (2026-12-25):
- A node that does not answer to ping takes the place that is proven for its
  neighbours in the same /24, or the only site that its provider has in the
  country (proven_places.py). geolocation.basis says what a location rests on:
  ping, neighbours, only_site or databases; geolocation.neighbours how many
  proven neighbours there are; metrics.validators.location_check.basis how many
  validators and how much stake stand on each.
- Ogden and Salt Lake City are one place: 52 km, ping cannot tell them apart.
- record.rewards {kept_pct, earned_pct, apy_pct, epochs} and metrics.rewards, on
  mainnet: what of the inflation rewards that a stake could have earned in the
  last 30 epochs has reached the stakers, and what that gives in a year.

Changes in v3.22.1 (2026-12-25):
- Client numbers 17 to 19 have names: FireYuca, AgaveYuca and MithrilYuca, asked
  for in the shared registry this month. The first one runs on mainnet already.

Changes in v3.22.0 (2026-12-25):
- Works with RPC nodes of Agave 5.0, which have no getProgramAccounts any more
  (testnet moves to it first, from the end of December). Feature gates are read
  by address then: all that the code of both clients knows and all that were seen
  on this chain. Validator-info as well: the known accounts by address, new ones
  from the latest transactions of the Config program.
- Names, sites and logos of validators no longer disappear when validator-info
  cannot be read for a quarter of an hour: the last copy stays. It is read from
  the accounts themselves now, without the CLI.

Changes in v3.21.0 (2026-12-25):
- metrics.upgrades on every cluster, from upgrades.json (upgrades.py, once an
  hour): the feature gates that are about to be opened, in the official order,
  each with the share of stake whose software is ready for it; the version floor
  of the cluster and who is below it; when the next release is due. Whether the
  software of a node knows a gate is told by its feature set, a number that every
  node announces and that we calculate from the source code of the releases.
- record.upgrades {ready, of, misses, below_floor}: the same for one validator.
- metrics.post_quantum.features.<name>.ready_stake_pct and ready_validators: how
  much of the stake runs software that knows the gate, 0 while no release has it.
  A third gate, finality: post-quantum votes in finalization (SIMD-0772).

Changes in v3.20.0 (2026-12-25):
- jito_pool, on mainnet, a file of its own (jito.json, split_snapshot.py): who
  keeps a place in the pool of Jito at the next scoring if everybody goes on as
  now, the last place over the past epochs and at the scorings to come, how much
  stake a place brings (place_sol), and for everybody without a place the
  smallest change that gives one, with its epoch.
- pool_ranks.jito.next.at_scoring {rank, place, failed} and
  metrics.pools.pools.jito.next.at_scoring {eligible, last_place}: the short form.
  next itself stays what a scoring today would say. The rules are applied every
  six hours now (pools_fetch.py v1.6), so MEV commissions are newer as well.

Changes in v3.19.0 (2026-12-25):
- DoubleZero: its data API has moved to data.doublezero.xyz and puts the list of
  multicast groups on pages. The old form was expected, so the last good answer
  was repeated with a new date every five minutes. Now an old answer keeps its
  age (metrics.doublezero.source_age_s), and metrics.sources.doublezero_multicast
  says since when nothing in the list has changed.
- Who publishes into a group: one such list takes the API ten seconds or more,
  and every third run waited more than a minute for all of them. Now groups with
  validators are asked every 15 minutes, the others once a day, at most eight at
  the same time. After a failed request nothing is asked for ten minutes.
- Tenants come with the rows of the API, the CLI is only a fallback; users of the
  kind ibrl_with_allocated_ip count as ibrl.
- record.mev_commission from the chain (commissions.json) or from Trillium,
  whichever knows the later epoch. Trillium is always an epoch or two behind.
- record.ticket {paid, balance_sol, epochs, income_sol, topped_up, of,
  topped_up_now} and metrics.tickets: for how many more epochs the
  vote account can pay the admission ticket (automation/ticket_watch.py).
- One name for every country: DB-IP writes "The Netherlands", the others do not.

Changes in v3.18.1 (2026-12-25):
- metrics.providers.<name>.logo only when the file is on R2, null otherwise,
  with ?v= and the start of its checksum like record.logo.
- pool_ranks.jagpool and metrics.pools.pools.jagpool.
- a halt of the cluster that is over is written down for halts.json.
- endpoint.shared: every region of the service leads to the same servers, so
  it is not a server per region. Since 2026-12-08 all ntp.<region>.jito.wtf
  names are time.google.com: 32 records for 4 servers became 8, without a
  location, because an anycast address has none.

Changes in v3.18.0 (2026-12-24):
- metrics.sources: how fresh every outside source is. Some of them stop without
  an error: IBRL repeated the scores of October for 59 epochs, and the events of
  the Jito steward were a cycle behind. A source that names the epoch of its
  figures is judged by it, the others by the last time that the value of any
  validator changed. Figures of a stale source are not published, unless the
  site shows their date (pools, DoubleZero).
- pool_ranks.jito from the chain (pools_fetch.py v1.4): in_set (has a share of
  the pool in this cycle); failed from our own repetition of the rules of the
  steward (automation/steward_rules.py), null when it did not come out the same
  as on chain. metrics.pools.pools.jito.places counts the validators with a
  share now, steward.next_places and steward.next_cycle_epoch say what is next.
- pool_ranks.jito.next {rank, place, failed, commission_max, mev_commission_avg,
  age, bam_epochs, votes_ratio_pct}: what the next scoring would say if it ran
  today, also for validators that are not in the pool yet (rank null).
  metrics.pools.pools.jito.next {scoring_epoch, as_of_epoch, places, eligible,
  last_place, rules, match_pct, compared}.
- metrics.post_quantum.features on every cluster: the state of the gates of
  SIMD-0759 and SIMD-0742. The rest of the block exists only where version 2
  transactions are counted.

Changes in v3.17.0 (2026-12-24):
- record.logo: path of our own copy of the picture behind icon_url, or null
  (automation/validator_logos.py). icon_url stays as the operator wrote it.

Changes in v3.16.0 (2026-12-24):
- What a validator does for the network, as facts without weights or points:
  record.shared_fate {pct, provider_pct, city_pct, country_pct}: the share of
  stake at the same provider or in the same country, everything that would go
  dark together with it. metrics.validators.decentralization.shared_fate: the
  average over stake. Stake given to a validator below the average lowers the
  number of the network, stake given to one above the average raises it.
- record.uptime (time offline in our own snapshots, 90 days) and
  record.commission_record (raises of the commission, on mainnet from the chain
  for up to 512 epochs), both prepared by automation/epochs.py v1.1.
- record.checks {votes, online, slots, fees, named, passed, failed}: true, false,
  or null when there is nothing to judge by (slots and fees exist on mainnet
  only); the limits are in metrics.validators.checks.

Changes in v3.15.0 (2026-12-24):
- geolocation.metro: the large city that a place belongs to (metros.yaml), or the
  city itself. Databases name one data center "Frankfurt am Main", "Offenbach" or
  "Eschborn"; everything that is counted by city now counts them as one place:
  city_distribution, stake_by_city, decentralization, votes, IBRL. The record keeps
  the city as the database has it.

Changes in v3.14.2 (2026-12-24):
- IBRL from /ibrl_slot_time of the BAM explorer. The per-block score that was
  published until now ended with TowerBFT at epoch 1063 (blocks of Alpenglow have
  no vote transactions), and the old address kept answering with October numbers.
  record.ibrl {epoch, ibrl_score, slot_time_score, avg_slot_time_ms,
  median_block_build_ms, raw_excess_ms, blocks, skipped_slots, windows,
  slow_windows, flagged, mean_flag, slow_flag, low_sample}; build_time_score,
  vote_packing_score and non_vote_packing_score are gone.
- metrics.bam.ibrl_aggregates on the new fields, metrics.bam.ibrl_summary {epoch,
  scored, ibrl_score, median_slot_time_ms, flagged, flagged_stake_pct,
  slow_windows_pct}.
- Scores more than 3 epochs old are not published: a source that stops must not
  look alive.

Changes in v3.14.1 (2026-12-24):
- geolocation.measured.from: the city of the closest probe, which may be a
  neighbour of the published one (a node of OVHcloud in Limburg an der Lahn is
  "Frankfurt am Main" in the databases).
- geolocation.measured.networks 1: the city has too few probes for two witnesses,
  see geo_watch.py. Such nodes are counted in location_check.one_network, not in
  location_check.proven.

Changes in v3.14.0 (2026-12-24):
- Locations of all validators are checked by ping (automation/geo_watch.py).
  geolocation.measured on every proven one; when the databases name another
  place, the proven one is published and theirs moves to discrepancy_alternatives.
- metrics.validators.location_check {online, proven, proven_stake_pct, corrected,
  corrected_stake_pct}.
- --rpc-reserve: public RPC nodes for a run in which no configured one answers.
- metrics.chain.status "degraded" from 20% of stake that does not vote, the line
  of Alpenglow, instead of 33.4%. One lost RPC answer no longer empties metrics.chain.
- metrics.post_quantum.senders, pq_senders, top10_senders_pct: how many wallets
  make the sampled traffic. On 2026-12-24 it was eight, each sending the same
  transaction again and again: a load test, not adoption.

Changes in v3.13.9 (2026-12-24):
- 13 RPC calls in a cycle instead of 25, so mainnet and devnet fit into the free
  plan of the RPC provider. Feature gates are read every 10 minutes and at the
  start of every epoch, their descriptions (`solana feature status`, 8 calls)
  once a day, the genesis hash of the public networks once an hour; the cluster
  status uses what the probe of the same run has asked already.
- features stay filled when the RPC refuses the list: the one read earlier in the
  same epoch is used. An empty list no longer counts as "no features".
- consensus.source "cache": when neither the gates nor the CLI answer, the last
  known mode of this chain is kept instead of falling back to "tower".
- API keys never reach the logs.

Changes in v3.13.8 (2026-12-24):
- Locations measured by ping (geo_measured.yaml) win over the databases:
  primary_source "ping", geolocation.measured {rtt_ms, networks, checked}; what
  the database said moves to discrepancy_alternatives.
- record.votes.possible stays 0 for a validator that votes and is paid nothing,
  because its stake is too small or too new (vote_watch.py v1.1). It used to be
  shown as one that missed every vote.

Changes in v3.13 step 7 (2026-12-24):
- Missed votes and share in finalization from automation/vote_watch.py, every
  cluster: record.votes {epoch, admitted, possible, missed, missed_own,
  missed_own_pct, finality_pct, outages, previous}; missed_own leaves out the
  votes that many validators missed together, because the leader wrote few votes
  into its block; admitted = the validator is in the set of this epoch at all.
  metrics.votes {now, previous}: the same for the cluster, and by continent,
  country, provider and city the share of stake against the share of signatures
  that finalize the chain. epoch_credits and vote_credits_ratio stay in the
  records, but under Alpenglow they only repeat the stake.
- metrics.post_quantum from automation/pq_watch.py: share of transactions with
  ML-DSA-44 signatures, their size, the feature gates behind them. Null on
  clusters without version 2 transactions.

Changes in v3.13 step 6 (2026-12-24):
- The run starts from the first configured RPC that answers a short probe. A
  dead primary used to cost the whole retry budget of the first critical call,
  one to two minutes in every cycle. metrics.chain.configured_rpcs and
  active_rpc (position in the chain, 1 = primary).
- metrics.chain.stale_rpcs lists RPC addresses without the query part.
- analyzer_version in the snapshot.
- xSHIN (Shinobi Frontier Pool, file version 3, pools_fetch.py v1.2):
  pool_ranks.shinobi.status (staked | joining | leaving | eligible |
  not_eligible), rank_eligible, target_sol; metrics.pools.shinobi
  total_eligible, joining, leaving, ranked_by.
- pool_ranks.<pool>.has_stake: more than POOL_DUST_SOL instead of any lamport.
- Decentralization metrics are counted over the stake with a known location:
  OFFLINE is no longer a country or a provider (located_stake_pct says how
  much is known). superminority_*_20 and superminority_*_40: under Alpenglow
  20% of stake offline ends one-round finality, 40% ends finality.
- Genesis hash falls back to JSON-RPC and then to the last known value
  (genesis_cached) instead of moving the run to the "nogenesis" cache keys.
- Client ids 14 = FrankenBAM, 15 = Mithril, 16 = MithrilHarmonic.

Changes in v3.13 step 5 follow-up (2026-10-09; patch marker SONDA_PATCH_v3_13e1):
- Malbec paginated lists are read up to 200 pages (20 000 items) instead of
  20 pages: the DZ mainnet user list passed 2000 users and the newest ones
  (the alpenglow-test tenant among them) were silently dropped. A warning is
  logged when the cap is hit.

Changes in v3.13 step 5 (2026-10-09; patch marker SONDA_PATCH_v3_13e):
- DoubleZero users are matched with a per-cluster policy: alpenglow-community
  by owner == identity (alpenglow nodes use their alpenglow identity as
  DoubleZero ID) or by the alpenglow-test tenant on the record's IP, never by
  a bare IP match against mainnet users; mainnet-beta ignores alpenglow-test
  users; multicast publishers on alpenglow only by node pubkey. Tenants come
  from the CLI rows or from a cached `doublezero user list --json` map.
  record.dz_tenant, metrics.doublezero.matching.
- Age: a vote account that exists but never earned credits is age 0
  (lower_bound), not "no data" (validator_age.py v1.2).
- metrics.chain.slot_time_ms_typical (24 h median of our own samples),
  slot_time_ms_typical_samples, slot_time_ms_typical_window_h.

Changes in v3.13 step 4 follow-up (2026-10-05; patch marker SONDA_PATCH_v3_13d1):
- Multicast publishers are mapped onto records even while Malbec is down (last
  good publisher lists plus the groups listed by the CLI); publishers cache
  keyed by DZ environment so alpenglow shares the mainnet lists.

Changes in v3.13 step 4 (2026-10-05; patch marker SONDA_PATCH_v3_13d):
- DoubleZero on testnet (Malbec env=testnet) and alpenglow-community (DZ
  mainnet environment); when Malbec fails the last good Malbec answer is used
  before the CLI, CLI answers are normalised (user_type, device_name,
  publishers) and never overwrite the Malbec cache; metrics.doublezero.source
  and source_age_s; DZ cache TTL 5 min.
- Age: "no data" markers are re-bootstrapped instead of advanced; age_epochs
  clamped to the epoch span; svt.one activity evidence and data-floor handling
  in validator_age.py v1.1; cross-check against Jito normalised by epoch gap.
- Pools: metrics.pools.<pool>.places, cutoff_score, steward parameters;
  jpool_perf.perf_stake_sol and has_perf_stake on the record.

Changes in v3.13 step 3 (2026-10-02; patch marker SONDA_PATCH_v3_13c):
- Pool ranks (item #45): record.pool_ranks on mainnet from <data-dir>/
  pools_cache.json (automation/pools_fetch.py, every 30 min from run_sonda):
  Jito steward (rank, score, eligible, failed components), xSHIN (rank, score,
  in_pool, pool_rank, noneligibility), SOL Strategies / Stakewiz (rank, score,
  location_penalty, four concentration components), JPool performance (rank);
  has_stake and stake_sol from the on-chain ValidatorList of each pool. Only
  pools where the validator is present, {} when in none, null off mainnet or
  without a cache. metrics.pools with totals and cache age. Age cross-check
  against Jito's validator_age in the log.

Changes in v3.13 step 2 follow-up (2026-09-27; patch marker SONDA_PATCH_v3_13b1):
- Age: first_seen_epoch of young mainnet validators is backfilled within the
  epoch (ring read stays capped per cycle but is retried every cycle); a vote
  account with no usable data is retried once per epoch, not every cycle.

Changes in v3.13 step 2 (2026-09-24; patch marker SONDA_PATCH_v3_13b):
- Validator age (item #44, Jito JIP-25): first_seen_epoch, age_epochs,
  age_as_of_epoch, age_method (jip25 | history | lower_bound), age_sources on
  every validator record; metrics.validators.age_summary. Mainnet reads the
  on-chain ValidatorHistory header (6-byte slice, 100 accounts per call),
  testnet bootstraps from svt.one, devnet and alpenglow from the vote state;
  every cluster then advances its own ledger from getVoteAccounts. Module
  validator_age.py, cache api_cache "age", oracle index under --data-dir.

Changes from v3.12 (2026-09-24, v3.13 step 1; patch marker SONDA_PATCH_v3_13a):
- Vote credits on every cluster: vote_credits_ratio (own credits this epoch /
  best validator this cycle), epoch_credits_prev and vote_credits_ratio_prev
  for the last completed epoch (one getVoteAccounts call per cycle), plus
  metrics.validators.vote_credits_max / vote_credits_max_prev.
- mean_vote_latency from Trillium next to median_vote_latency (mainnet).
- metrics.endpoints.<provider>.by_service: reachability and geo per service.
- provider_distribution (and stake_by_provider where stake is known) in every
  geo block: bam.node_geo, bam.validator_geo, doublezero.*_geo, rakurai.
- metrics.providers.<name>.logo is always the R2 path assets/dc/AS<n>.png of
  the provider's first ASN in dc_overrides; icon_url is no longer exported.
- features.pending[].description falls back to FEATURE_NAMES parsed from the
  agave master feature-set/src/lib.rs (raw GitHub, cached 7 days, stale copy
  on any error).

Changes from v3.11.1 (2026-09-13):
- Client id registry aligned with agave version/src/client_ids.rs: 7=Sig,
  9=HarmonicFiredancer, 12=FireBAM, 4=Paladin; the label HarmonicMajor is gone
  (it was code 9 = HarmonicFiredancer). HarmonicFiredancer is its own version
  family (Firedancer year.month numbering, 26.x).
- client_id_raw exported on every record (was set but never written).
- Entrypoint checks use the port from endpoints.yaml (8000 on Alpenglow).
- metrics.providers from dc_overrides (asns, tags, website, incidents, logo).
- metrics.chain: cluster status from every configured RPC (live / degraded /
  halted / unknown), halted_since, stake_in_gossip_pct, stale_rpcs.

Changes from v3.11 (2026-09-10, hotfix):
- version_status anchor rule: the top rank must hold >= 5% of the family,
  so a lone experimental build no longer demotes the official release.
- metrics.chain: finalized read before processed, lag floored at 0, delta
  fallback (api_cache) when performance samples are empty.
- client_id_raw also on hidden/inactive validators.

Changes from v3.10.1 (2026-09-10):
- ASN distributions keyed by ASN number + metrics.asn_names; canonical
  asn_name in records (raw in asn_name_raw); provider level from
  dc_overrides (provider_distribution, stake_by_provider, decentralization).
- bam_region = IATA code from the BAM node name.
- Client ids: 19785 = Mithril; other unknown codes = Unknown + client_id_raw
  + metrics.client_unknown_codes.
- version_status per client family, rank-based; small families -> null.
- metrics.chain (slot time, TPS, finality lag) from JSON-RPC, non-critical.

Changes from v3.10 (2026-09-04, hotfix):
- BLS fetch load control: 2 workers, per-cycle cap, wall-clock budget,
  early stop on rate limiting. Missing keys are fetched over several cycles.
- consensus derived from the CLI catalog when getProgramAccounts fails.
- SIMD-0326 matching prefers the consensus gate over the handover gate.

Changes from v3.9 (pipeline v6.10, 2026-09-04):
- BLS pubkeys fetched on every cluster, cached per vote account (7 days,
  jittered; negative results 1 day; genesis hash in the key).
- New top-level `consensus` object (positive evidence: SIMD-0326 ACTIVE).
- On-chain validator-info is the primary name/icon/website source on all
  clusters (15 min cache keyed by genesis); Trillium only fills gaps.
- Genesis hash is fetched right after validators (before validator-info).

Changes from v3.8 (pipeline v6.9, 2026-08-27):
- RPC fallback chain: --rpc-url may be repeated (primary first). Critical
  calls (gossip, validators, epoch-info) fail over to the next URL when the
  active one exhausts its retry budget. Failover is sticky for the run.
- The critical retry loop in run_solana_cmd has a wall-clock budget now.
  A dead RPC used to keep the analyzer retrying until the orchestrator
  killed it at 900s; it now gives up after the budget and exits cleanly.

Changes from v3.7:
- DB-IP geolocation fetch made resilient. Previously a single transient error
  (rate limit, network blip, errorCode in JSON) raised PrimarySourceError that
  propagated up to fetch_all_data() and crashed the entire analyzer with rc=1,
  losing the snapshot AND failing to save_batch the IPs that were already
  successfully fetched in earlier batches. This caused a ~10K daily quota
  burn on a stable set of ~400 expired IPs that kept being re-fetched without
  ever being cached.
  Now:
   * _q_dbip distinguishes quota errors (DBIPQuotaError, no retry) from
     transient errors (network/rate limits, retried in smaller batches).
   * _fetch_dbip wraps each batch in try/except so one failure does not abort
     the whole fetch. Returns (results_dict, failed_ips_set).
   * Phase 2 retry: failed IPs from Phase 1 get a second chance with batch
     size 20. If they fail again, they fall back to secondary sources.
   * process_ips never propagates DB-IP errors. save_batch is always called
     with whatever data was collected, ensuring IPs are cached even when
     DB-IP is unavailable.
   * fetch_all_data no longer returns False on PrimarySourceError. The
     analyzer always exits 0 on a complete snapshot, even if DB-IP was
     partially or fully unavailable.
- TTL jitter added to avoid thundering-herd expiration of large IP batches
  cached on the same day:
   * high confidence:   30 ± 3 days  (was fixed 30)
   * medium confidence: 15 ± 2 days  (was fixed 15)
   * low confidence:    7  ± 2 days  (was fixed 7)
   * DB-IP failed, secondary OK: 3 days fixed (retry sooner)
   * all sources failed: 1 day fixed (retry tomorrow)

Changes from v3.6:
- run_solana_cmd: added critical=True mode for unlimited retry with backoff.
  Now used for gossip, validators, and epoch fetches. When Solana RPC returns
  transient errors (e.g. "invalid type: integer `3`, expected a string"),
  the script retries indefinitely with progressive backoff (max 60s) until
  the cluster responds correctly. This prevents losing whole snapshots to
  temporary RPC issues common on all clusters (including paid RPCs).
  Non-critical calls (Trillium, validator-info, etc.) still use bounded retries.
- Malbec API: retry 3x with progressive backoff per request/page (was 1 attempt).
  Timeout increased 15s -> 20s. Multicast publishers fetch now recovers from
  previous cache if some groups fail mid-cycle (partial data merge), preventing
  "DZ publishers: 4 total" regressions when data.malbeclabs.com is flaky.
- BAM endpoints: dynamic creation from BAM API (mainnet). Previously endpoints.yaml
  held a hardcoded bam: section; Jito rotates BAM node names frequently
  (e.g. '-1-tee' becomes '-2-tee'), causing constant false "missing from API" and
  "new BAM node" warnings. Now each entry from /api/v1/nodes becomes an endpoint
  record with bam_node as primary ID. Reachability: connected_validators > 0
  -> reachable; 0 -> None (probe state, not a hard failure). Disappearance from
  API is detected by timeseries.py via missing_cycles logic. Testnet BAM still
  reads from endpoints.yaml (no public testnet BAM API).

Changes from v3.5.1:
- DoubleZero data migration: CLI -> Malbec HTTP API (data.malbeclabs.com)
  with CLI fallback for graceful degradation
- New: dz_connection_type (ibrl / multicast / ibrl+multicast) per validator
- New: dz_multicast_publisher flag + dz_multicast_groups list per validator
  (bebop, corvus, jito-shredstream publisher detection via node_pubkey + IP)
- New: DZ network health telemetry (device + link status, issues detection)
  via doublezero.xyz/api/network_health/v1
- New: DZ contributors list (infrastructure operator analysis)
- New: dz_metro_code, dz_contributor fields
- Multicast metrics: connection_types breakdown, publisher stake %
- DZ metrics: contributors summary, network_health block
Previous (v3.5.1): Geo override fix, Rakurai, DZ TTL 2min
"""

import json
import os
import sys
import time
import math
import sqlite3
import socket
import requests
import subprocess
import argparse
import re
import proven_places              # v3.23: neighbours of proven addresses, analyzer/proven_places.py
import stake_sources              # v3.26: on how few decisions the stake hangs, analyzer/stake_sources.py
from shared_fate import shared_fate  # v3.16, a file of its own since v3.26
try:
    import validator_age as vage  # v3.13: JIP-25 age helpers, analyzer/validator_age.py next to this script
except ImportError:
    vage = None
try:
    import upgrades               # v3.21: feature gates and who is ready for them, analyzer/upgrades.py
except ImportError:
    upgrades = None
import delegation_program         # v3.28: the rules of the Foundation's program, analyzer/delegation_program.py
import second_server              # v3.37: which server of a validator is its second one, analyzer/second_server.py
import unheard                    # v3.28: which leader leaves out whose votes, analyzer/unheard.py
import bam_registry               # v3.31: where the BAM nodes are and who finds them after 1 February 2027, analyzer/bam_registry.py
import steady                     # v3.41.2: who takes nothing, never took more and was not offline, analyzer/steady.py
import random
import signal
import logging
import base64
import struct
import hashlib
import statistics
import ipaddress
from datetime import datetime, timezone
from typing import Dict, List, Tuple, Optional, Any, Set
from dataclasses import dataclass, asdict, field
from pathlib import Path
from collections import defaultdict, Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    import yaml
    HAS_YAML = True
except ImportError:
    HAS_YAML = False

try:
    import ntplib
    HAS_NTPLIB = True
except ImportError:
    HAS_NTPLIB = False

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

LAMPORTS_PER_SOL = 1_000_000_000
DEFAULT_CACHE_DAYS = 15
CACHE_TTL_HIGH = 30
CACHE_TTL_LOW = 7
DBIP_FAILED_DAYS = 3
ASK_AGAIN = 25             # so many addresses in one cycle that are in the cache without DB-IP
DBIP_BATCH_SIZE = 100
CONCURRENT_WORKERS = 20
RPC_RETRIES = 3
RPC_TIMEOUT = 30
# Wall-clock budgets for critical CLI calls (gossip, validators, epoch-info).
# With a single RPC URL the analyzer keeps retrying up to RPC_CRITICAL_BUDGET
# seconds (covers real transient RPC lag). With a fallback chain each URL
# gets RPC_URL_BUDGET seconds before the analyzer moves to the next one.
# Keep len(chain) * RPC_URL_BUDGET well below the orchestrator's 900s.
RPC_CRITICAL_BUDGET = 300
RPC_URL_BUDGET = 120
RPC_PROBE_TIMEOUT_S = 4   # v3.13 step 6: one getSlot per URL before the run, see _pick_rpc

# v3.13.9: how long an answer that hardly ever changes is used again. A provider
# counts calls (the free Helius plan gives 1M a month, 33 thousand a day), and one
# call in every cycle of mainnet and devnet together is 1,600 a day.
FEATURE_TTL_S = 600             # on-chain feature gates; read anew at the start of every epoch
FEATURE_TEXT_TTL_S = 24 * 3600  # `solana feature status`: 8 RPC calls, needed for the descriptions only
GENESIS_TTL_S = 3600            # for the clusters below; the community cluster gets a new genesis now and then
GENESIS_FIXED = ("mainnet-beta", "testnet", "devnet")
FEATURE_PROGRAM = "Feature111111111111111111111111111111111111"
CONFIG_PROGRAM = "Config1111111111111111111111111111111111111"            # v3.22: holds validator-info
VALIDATOR_INFO_KEY = "Va1idator1nfo111111111111111111111111111111"
INFO_TX_PER_RUN = 20            # transactions of that program that are looked at in one run, without scans
EP_CHECK_TIMEOUT = 4
EP_CHECK_RETRIES = 2
EP_CHECK_COOLDOWN = 0.1  # seconds between batches of checks

BAM_API_BASE = "https://explorer.bam.dev/api/v1"
BAM_API_TIMEOUT = 10
BAM_API_RETRIES = 2

RAKURAI_API_BASE = "https://api.rakurai.io/api/v1"
RAKURAI_API_TIMEOUT = 10

MALBEC_API_BASE = "https://data.doublezero.xyz/api/dz"   # v3.19: data.malbeclabs.com only redirects there now
MALBEC_API_TIMEOUT = 20
MALBEC_API_RETRIES = 3
MALBEC_RETRY_DELAYS = [0, 1, 3]  # seconds between attempts
MALBEC_PAGE_SIZE = 1000  # the most that the API puts on one page (v3.19, was 100)
DZ_PAUSE_S = 600         # v3.19: after a failed request nothing is asked for this long, the last good answers stay
# v3.19: who publishes into a multicast group. One such request takes the API ten seconds or more, whatever the size of
# the group. Groups with validators are asked every DZ_LIST_S, all others once in DZ_OTHER_LIST_S; not more than
# DZ_LISTS_AT_ONCE in one run, all at the same time, one attempt each. Lists older than DZ_LIST_KEPT_S are not used.
DZ_LIST_S, DZ_OTHER_LIST_S, DZ_LIST_KEPT_S = 900, 86400, 3 * 86400
DZ_LISTS_AT_ONCE = 8
DZ_LIST_TIMEOUT = 25

DZ_HEALTH_API_BASE = "https://doublezero.xyz/api/network_health/v1"
DZ_HEALTH_API_TIMEOUT = 10

ANALYZER_VERSION = "3.41.4"   # published in every snapshot; raise it with every change of the data

# v3.29: the price of a SOL in US dollars, an account that Pyth keeps on mainnet (https://docs.pyth.network/price-feeds)
PRICE_ACCOUNT = "7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE"
PRICE_OWNER = "rec5EKMGg6MxZYaMdyBfgwp4d5rB9T1VQH5pJv5LtFJ"
PRICE_FEED = "ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d"      # SOL/USD
PRICE_OLD_S = 1800                # an older price is not shown

CLUSTER_URLS = {
    "mainnet-beta": "https://api.mainnet-beta.solana.com",
    "testnet": "https://api.testnet.solana.com",
    "devnet": "https://api.devnet.solana.com",
    # Alpenglow community cluster: runs protocol changes before the public
    # networks. Public RPC of Valid Blocks; override via --rpc-url or config.yaml.
    "alpenglow-community": "https://rpc.ag.validblocks.com",
}
CLUSTER_YAML_MAP = {
    "mainnet-beta": "mainnet",
    "testnet": "testnet",
    "devnet": "devnet",
    "alpenglow-community": "alpenglow-community",
}

EXIT_OK = 0
EXIT_CRITICAL = 1
EXIT_DBIP_FAIL = 2

# Endpoint service types and their verification methods
# "https" = HTTPS HEAD, "tcp" = TCP connect on port, "udp" = unverifiable (null)
EP_CHECK_METHOD = {
    "block-engine": "https",
    "bam": "api",              # BAM checked via explorer.bam.dev API, not TCP/HTTP
    "auction": "https",
    "tpu-relayer": "https",
    "bundles": "https",
    "rpc-official": "https",
    "shred-receiver": "udp",   # UDP protocol, can't verify via TCP/HTTP
    "ntp": "ntp",              # NTP query via ntplib (fallback to udp/null if not installed)
    "entrypoint": "tcp:8001",  # gossip port
}

METRIC_METHODOLOGY = {
    "nakamoto": {
        "name": "Nakamoto Coefficient",
        "description": (
            "Minimum number of entities (countries/providers/cities/validators) that together "
            "control ≥33.33% of active stake on Solana. This is the threshold at which these "
            "entities could theoretically halt the network (break liveness). Higher values indicate "
            "greater resilience against coordinated attacks or infrastructure failures. "
            "Measured across 4 dimensions: country, hosting provider (ASN), city, and individual validator. "
            "The 33.33% line is the TowerBFT halting threshold, kept for comparison over time; clusters "
            "running Alpenglow lose one-round finality at 20% of stake offline and finality at 40% "
            "(see superminority at 20 and 40)."
        ),
        "reference": "https://news.earn.com/quantifying-decentralization-e39db233c28e",
        "scale": "1+ (higher = more decentralized)",
        "ratings": {">=20": "Excellent", ">=15": "Good", ">=10": "Moderate", ">=5": "Poor", "<5": "Critical"},
    },
    "superminority": {
        "name": "Superminority",
        "description": (
            "The smallest set of entities whose combined stake exceeds a given threshold. "
            "In Solana, the superminority (33.33%) can halt block production, the majority (50%) "
            "can influence consensus, and the supermajority (66.67%) has full control over the network. "
            "Measured at 20%, 33.33%, 40%, 50% and 66.67%. On Alpenglow a block is final after one "
            "round of votes from 80% of stake or two rounds from 60%, so 20% offline is enough to lose "
            "the fast path and 40% to stop finality."
        ),
        "scale": "Count of entities at each threshold",
    },
    "hhi": {
        "name": "Herfindahl-Hirschman Index (HHI)",
        "description": (
            "Standard market concentration index used by antitrust authorities worldwide. "
            "Calculated as the sum of squared market shares (stake percentages). Applied to Solana "
            "to measure how concentrated stake is among countries, providers, and validators. "
            "A network dominated by one provider scores near 10000; perfectly distributed scores near 0."
        ),
        "reference": "https://en.wikipedia.org/wiki/Herfindahl%E2%80%93Hirschman_index",
        "scale": "0-10000",
        "ratings": {"<1500": "Competitive", "1500-2500": "Moderately concentrated", ">2500": "Highly concentrated"},
    },
    "gini": {
        "name": "Gini Coefficient",
        "description": (
            "Measures inequality in stake distribution among Solana validators. "
            "A Gini of 0 means every validator has equal stake; 1 means one validator holds everything. "
            "High Gini indicates a few large validators dominate, which increases centralization risk "
            "even if geographic distribution looks healthy."
        ),
        "reference": "https://en.wikipedia.org/wiki/Gini_coefficient",
        "scale": "0-1",
        "ratings": {"<0.3": "Low inequality", "0.3-0.5": "Moderate inequality", ">0.5": "High inequality"},
    },
    "shannon": {
        "name": "Shannon Entropy",
        "description": (
            "Information-theoretic measure of diversity in stake distribution. "
            "Normalized to 0-1 scale where 1 means perfectly uniform distribution across all entities "
            "and 0 means complete concentration in one entity. Applied to Solana stake distribution "
            "by country, provider, and validator to quantify how diverse the network truly is."
        ),
        "reference": "https://en.wikipedia.org/wiki/Entropy_(information_theory)",
        "scale": "0-1 (normalized)",
        "ratings": {">0.8": "High diversity", "0.5-0.8": "Moderate diversity", "<0.5": "Low diversity"},
    },
}


def signal_handler(sig, frame):
    logger.info("\n⚠️  Interrupted (Ctrl+C)")
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)


class PrimarySourceError(Exception):
    pass


class DBIPQuotaError(PrimarySourceError):
    """Raised when DB-IP daily quota or per-batch quota is exhausted.
    Subclass of PrimarySourceError so existing handlers still catch it,
    but allows specific handling (no retry possible until next reset)."""
    pass


# ========================================================================
# COUNTRY CODE → (NAME, CONTINENT CODE) MAPPING
# ========================================================================
# Used to fill country name + continent when a fallback geo source (e.g.
# IPInfo) returns only a 2-letter country code without full name/continent.
# DB-IP provides these directly; IPInfo and some others do not. Without this
# map, such records get country="Unknown" and empty continent_code, which
# breaks aggregation by country/continent. (v6.x bugfix)
#
# Continent codes: AF=Africa, AN=Antarctica, AS=Asia, EU=Europe,
#                  NA=North America, OC=Oceania, SA=South America
COUNTRY_INFO = {
    "AD": ("Andorra", "EU"), "AE": ("United Arab Emirates", "AS"),
    "AF": ("Afghanistan", "AS"), "AG": ("Antigua and Barbuda", "NA"),
    "AL": ("Albania", "EU"), "AM": ("Armenia", "AS"), "AO": ("Angola", "AF"),
    "AR": ("Argentina", "SA"), "AT": ("Austria", "EU"), "AU": ("Australia", "OC"),
    "AZ": ("Azerbaijan", "AS"), "BA": ("Bosnia and Herzegovina", "EU"),
    "BB": ("Barbados", "NA"), "BD": ("Bangladesh", "AS"), "BE": ("Belgium", "EU"),
    "BF": ("Burkina Faso", "AF"), "BG": ("Bulgaria", "EU"), "BH": ("Bahrain", "AS"),
    "BJ": ("Benin", "AF"), "BM": ("Bermuda", "NA"), "BN": ("Brunei", "AS"),
    "BO": ("Bolivia", "SA"), "BR": ("Brazil", "SA"), "BS": ("Bahamas", "NA"),
    "BT": ("Bhutan", "AS"), "BW": ("Botswana", "AF"), "BY": ("Belarus", "EU"),
    "BZ": ("Belize", "NA"), "CA": ("Canada", "NA"), "CD": ("DR Congo", "AF"),
    "CF": ("Central African Republic", "AF"), "CG": ("Congo", "AF"),
    "CH": ("Switzerland", "EU"), "CI": ("Côte d'Ivoire", "AF"), "CL": ("Chile", "SA"),
    "CM": ("Cameroon", "AF"), "CN": ("China", "AS"), "CO": ("Colombia", "SA"),
    "CR": ("Costa Rica", "NA"), "CU": ("Cuba", "NA"), "CV": ("Cape Verde", "AF"),
    "CY": ("Cyprus", "AS"), "CZ": ("Czechia", "EU"), "DE": ("Germany", "EU"),
    "DJ": ("Djibouti", "AF"), "DK": ("Denmark", "EU"), "DM": ("Dominica", "NA"),
    "DO": ("Dominican Republic", "NA"), "DZ": ("Algeria", "AF"),
    "EC": ("Ecuador", "SA"), "EE": ("Estonia", "EU"), "EG": ("Egypt", "AF"),
    "ER": ("Eritrea", "AF"), "ES": ("Spain", "EU"), "ET": ("Ethiopia", "AF"),
    "FI": ("Finland", "EU"), "FJ": ("Fiji", "OC"), "FK": ("Falkland Islands", "SA"),
    "FM": ("Micronesia", "OC"), "FO": ("Faroe Islands", "EU"), "FR": ("France", "EU"),
    "GA": ("Gabon", "AF"), "GB": ("United Kingdom", "EU"), "GD": ("Grenada", "NA"),
    "GE": ("Georgia", "AS"), "GF": ("French Guiana", "SA"), "GG": ("Guernsey", "EU"),
    "GH": ("Ghana", "AF"), "GI": ("Gibraltar", "EU"), "GL": ("Greenland", "NA"),
    "GM": ("Gambia", "AF"), "GN": ("Guinea", "AF"), "GP": ("Guadeloupe", "NA"),
    "GQ": ("Equatorial Guinea", "AF"), "GR": ("Greece", "EU"), "GT": ("Guatemala", "NA"),
    "GU": ("Guam", "OC"), "GW": ("Guinea-Bissau", "AF"), "GY": ("Guyana", "SA"),
    "HK": ("Hong Kong", "AS"), "HN": ("Honduras", "NA"), "HR": ("Croatia", "EU"),
    "HT": ("Haiti", "NA"), "HU": ("Hungary", "EU"), "ID": ("Indonesia", "AS"),
    "IE": ("Ireland", "EU"), "IL": ("Israel", "AS"), "IM": ("Isle of Man", "EU"),
    "IN": ("India", "AS"), "IQ": ("Iraq", "AS"), "IR": ("Iran", "AS"),
    "IS": ("Iceland", "EU"), "IT": ("Italy", "EU"), "JE": ("Jersey", "EU"),
    "JM": ("Jamaica", "NA"), "JO": ("Jordan", "AS"), "JP": ("Japan", "AS"),
    "KE": ("Kenya", "AF"), "KG": ("Kyrgyzstan", "AS"), "KH": ("Cambodia", "AS"),
    "KI": ("Kiribati", "OC"), "KM": ("Comoros", "AF"), "KN": ("Saint Kitts and Nevis", "NA"),
    "KP": ("North Korea", "AS"), "KR": ("South Korea", "AS"), "KW": ("Kuwait", "AS"),
    "KY": ("Cayman Islands", "NA"), "KZ": ("Kazakhstan", "AS"), "LA": ("Laos", "AS"),
    "LB": ("Lebanon", "AS"), "LC": ("Saint Lucia", "NA"), "LI": ("Liechtenstein", "EU"),
    "LK": ("Sri Lanka", "AS"), "LR": ("Liberia", "AF"), "LS": ("Lesotho", "AF"),
    "LT": ("Lithuania", "EU"), "LU": ("Luxembourg", "EU"), "LV": ("Latvia", "EU"),
    "LY": ("Libya", "AF"), "MA": ("Morocco", "AF"), "MC": ("Monaco", "EU"),
    "MD": ("Moldova", "EU"), "ME": ("Montenegro", "EU"), "MG": ("Madagascar", "AF"),
    "MH": ("Marshall Islands", "OC"), "MK": ("North Macedonia", "EU"),
    "ML": ("Mali", "AF"), "MM": ("Myanmar", "AS"), "MN": ("Mongolia", "AS"),
    "MO": ("Macao", "AS"), "MQ": ("Martinique", "NA"), "MR": ("Mauritania", "AF"),
    "MT": ("Malta", "EU"), "MU": ("Mauritius", "AF"), "MV": ("Maldives", "AS"),
    "MW": ("Malawi", "AF"), "MX": ("Mexico", "NA"), "MY": ("Malaysia", "AS"),
    "MZ": ("Mozambique", "AF"), "NA": ("Namibia", "AF"), "NC": ("New Caledonia", "OC"),
    "NE": ("Niger", "AF"), "NG": ("Nigeria", "AF"), "NI": ("Nicaragua", "NA"),
    "NL": ("Netherlands", "EU"), "NO": ("Norway", "EU"), "NP": ("Nepal", "AS"),
    "NZ": ("New Zealand", "OC"), "OM": ("Oman", "AS"), "PA": ("Panama", "NA"),
    "PE": ("Peru", "SA"), "PF": ("French Polynesia", "OC"), "PG": ("Papua New Guinea", "OC"),
    "PH": ("Philippines", "AS"), "PK": ("Pakistan", "AS"), "PL": ("Poland", "EU"),
    "PR": ("Puerto Rico", "NA"), "PS": ("Palestine", "AS"), "PT": ("Portugal", "EU"),
    "PW": ("Palau", "OC"), "PY": ("Paraguay", "SA"), "QA": ("Qatar", "AS"),
    "RE": ("Réunion", "AF"), "RO": ("Romania", "EU"), "RS": ("Serbia", "EU"),
    "RU": ("Russia", "EU"), "RW": ("Rwanda", "AF"), "SA": ("Saudi Arabia", "AS"),
    "SB": ("Solomon Islands", "OC"), "SC": ("Seychelles", "AF"), "SD": ("Sudan", "AF"),
    "SE": ("Sweden", "EU"), "SG": ("Singapore", "AS"), "SI": ("Slovenia", "EU"),
    "SK": ("Slovakia", "EU"), "SL": ("Sierra Leone", "AF"), "SM": ("San Marino", "EU"),
    "SN": ("Senegal", "AF"), "SO": ("Somalia", "AF"), "SR": ("Suriname", "SA"),
    "SS": ("South Sudan", "AF"), "SV": ("El Salvador", "NA"), "SY": ("Syria", "AS"),
    "SZ": ("Eswatini", "AF"), "TC": ("Turks and Caicos Islands", "NA"),
    "TD": ("Chad", "AF"), "TG": ("Togo", "AF"), "TH": ("Thailand", "AS"),
    "TJ": ("Tajikistan", "AS"), "TL": ("Timor-Leste", "AS"), "TM": ("Turkmenistan", "AS"),
    "TN": ("Tunisia", "AF"), "TO": ("Tonga", "OC"), "TR": ("Turkey", "AS"),
    "TT": ("Trinidad and Tobago", "NA"), "TW": ("Taiwan", "AS"), "TZ": ("Tanzania", "AF"),
    "UA": ("Ukraine", "EU"), "UG": ("Uganda", "AF"), "US": ("United States", "NA"),
    "UY": ("Uruguay", "SA"), "UZ": ("Uzbekistan", "AS"), "VA": ("Vatican City", "EU"),
    "VC": ("Saint Vincent and the Grenadines", "NA"), "VE": ("Venezuela", "SA"),
    "VG": ("British Virgin Islands", "NA"), "VI": ("U.S. Virgin Islands", "NA"),
    "VN": ("Vietnam", "AS"), "VU": ("Vanuatu", "OC"), "WS": ("Samoa", "OC"),
    "YE": ("Yemen", "AS"), "YT": ("Mayotte", "AF"), "ZA": ("South Africa", "AF"),
    "ZM": ("Zambia", "AF"), "ZW": ("Zimbabwe", "AF"),
    # small places that an address table can name as well
    "AI": ("Anguilla", "NA"), "AS": ("American Samoa", "OC"), "AW": ("Aruba", "NA"), "AX": ("Aland Islands", "EU"),
    "BI": ("Burundi", "AF"), "BL": ("Saint Barthelemy", "NA"), "BQ": ("Caribbean Netherlands", "NA"), "CK": ("Cook Islands", "OC"),
    "CW": ("Curacao", "NA"), "MF": ("Saint Martin", "NA"), "MP": ("Northern Mariana Islands", "OC"), "MS": ("Montserrat", "NA"),
    "NR": ("Nauru", "OC"), "PM": ("Saint Pierre and Miquelon", "NA"), "SH": ("Saint Helena", "AF"), "ST": ("Sao Tome and Principe", "AF"),
    "SX": ("Sint Maarten", "NA"), "TV": ("Tuvalu", "OC"), "WF": ("Wallis and Futuna", "OC"), "XK": ("Kosovo", "EU"),
}

def country_name_from_code(cc):
    """Return full country name for a 2-letter code, or the code itself if unknown."""
    if not cc or cc == "??":
        return "Unknown"
    info = COUNTRY_INFO.get(cc.upper())
    return info[0] if info else cc

def continent_from_code(cc):
    """Return continent code for a 2-letter country code, or '' if unknown."""
    if not cc or cc == "??":
        return ""
    info = COUNTRY_INFO.get(cc.upper())
    return info[1] if info else ""


# ========================================================================
# DATA CLASSES
# ========================================================================

@dataclass
class GeolocationData:
    ip: str
    country: str = "Unknown"
    country_code: str = "??"
    city: str = "Unknown"
    region: str = ""
    latitude: float = 0.0
    longitude: float = 0.0
    asn: str = "N/A"
    asn_name: str = "Unknown"
    asn_number: Optional[int] = None
    asn_name_raw: Optional[str] = None  # v3.11: source name before canonicalization
    metro: Optional[str] = None         # v3.15: the large city that this one belongs to, or the city itself; everything counted by city uses it
    provider: Optional[str] = None      # v3.11: company the node is rented from (dc_overrides), see _canonicalize_asn_names
    isp: str = ""
    continent_code: str = ""
    continent_name: str = ""
    # Internal: sources kept for cache, not exported
    sources: dict = field(default_factory=dict)
    discrepancy: bool = False
    discrepancy_details: str = ""
    discrepancy_alternatives: Optional[dict] = None

    @property
    def city_key(self):
        """v3.15: how this place is called in everything counted by city."""
        return f"{self.metro or normalize_city(self.city)}, {self.country_code}"
    confidence: str = "unknown"
    ttl_days: int = DEFAULT_CACHE_DAYS
    cached_at: Optional[int] = None
    primary_source: str = "dbip"


@dataclass
class NodeInfo:
    identity_pubkey: str
    ip_address: Optional[str] = None
    role: str = "unknown-node"
    name: Optional[str] = None
    gossip_port: Optional[int] = None
    tpu_port: Optional[int] = None
    tpu_quic_port: Optional[int] = None
    rpc_port: Optional[int] = None
    version: Optional[str] = None
    version_status: Optional[str] = None
    feature_set: Optional[int] = None
    # Validator
    vote_account: Optional[str] = None
    commission: Optional[float] = None
    epoch_credits: Optional[int] = None
    activated_stake_lamports: Optional[int] = None
    stake_percentage: Optional[float] = None
    cumulative_stake_percent: Optional[float] = None
    is_superminority: bool = False
    delinquent: bool = False
    skip_rate: Optional[float] = None
    client_type: Optional[str] = None
    client_id_raw: Optional[str] = None  # v3.11: raw CLI clientId, e.g. "Unknown(19785)" or "JitoLabs"
    mev_commission: Optional[float] = None
    is_sfdp: Optional[bool] = None
    sfdp_state: Optional[str] = None
    sfdp: Optional[Dict] = None                      # v3.28: which rules of the program it does not meet, and from when (delegation_program.py)
    slot_duration_median: Optional[float] = None
    median_vote_latency: Optional[float] = None
    mean_vote_latency: Optional[float] = None        # v3.13: Trillium mean latency in slots (finer than the integer median)
    epoch_credits_prev: Optional[int] = None         # v3.13: credits earned in the last completed epoch (getVoteAccounts)
    vote_credits_ratio: Optional[float] = None       # v3.13: epoch_credits / best validator this cycle (0..1)
    vote_credits_ratio_prev: Optional[float] = None  # v3.13: the same for the last completed epoch
    first_seen_epoch: Optional[int] = None           # v3.13: first epoch with vote credits (vote account)
    age_epochs: Optional[int] = None                 # v3.13: epochs with non-zero vote credits (JIP-25)
    age_as_of_epoch: Optional[int] = None            # v3.13: last completed epoch included in age_epochs
    age_method: Optional[str] = None                 # v3.13: jip25 | history | lower_bound
    age_sources: Optional[List[str]] = None          # v3.13: validator_history, oracle_csv, svt_one, vote_state
    pool_ranks: Optional[Dict] = None                # v3.13 step 3: {pool: {rank, score, has_stake, stake_sol, ...}} mainnet only
    votes: Optional[Dict] = None                     # v3.13 step 7: missed votes and share in finalization (vote_watch.py)
    shared_fate: Optional[Dict] = None               # v3.16: what goes dark together with this validator, % of stake
    uptime: Optional[Dict] = None                    # v3.16: time offline (epochs.py)
    commission_record: Optional[Dict] = None         # v3.16: when the commission was raised (epochs.py)
    ticket: Optional[Dict] = None                    # v3.19: what is left for admission tickets (ticket_watch.py)
    rewards: Optional[Dict] = None                   # v3.23: what of the inflation rewards reaches the stakers (validator_series.py)
    upgrades: Optional[Dict] = None                  # v3.21: for how many of the next activations its software is ready (upgrades.py)
    stake_sources: Optional[Dict] = None             # v3.26: on how few decisions its stake hangs (stake_sources.py), mainnet only
    commission_ahead: Optional[Dict] = None          # v3.27: a change of the commission that does not count yet, mainnet only
    earnings: Optional[Dict] = None                  # v3.27: does it pay for itself (earnings.py), mainnet only
    bam_subsidy: Optional[Dict] = None               # v3.30: the subsidy of Jito for BAM, and what of it has not been claimed (income.py)
    tip_account: Optional[Dict] = None               # v3.31: is there an account for the tips of this epoch (tip_watch.py)
    doublezero_pay: Optional[Dict] = None            # v3.32: do its blocks arrive at DoubleZero, and does the money reach it (doublezero_pay.py)
    checks: Optional[Dict] = None                    # v3.16: see CHECK_LIMITS
    testnet_pubkey: Optional[str] = None
    mainnet_pubkey: Optional[str] = None             # v3.40: the same the other way round, on testnet
    icon_url: Optional[str] = None
    logo: Optional[str] = None                       # v3.17: our copy of it, a path on data.sonda.network
    website: Optional[str] = None
    details: Optional[str] = None
    # BLS (Alpenglow consensus, SIMD-0387). Currently fetched only for
    # alpenglow-community cluster; null on other clusters until VAT
    # (SIMD-0357) activates there. See backlog #20.
    bls_pubkey: Optional[str] = None
    # DoubleZero
    dz_connected: bool = False
    dz_device_account: Optional[str] = None
    dz_device_name: Optional[str] = None
    dz_location: Optional[str] = None
    dz_exchange: Optional[str] = None
    dz_connection_type: Optional[str] = None        # "ibrl", "multicast", "ibrl+multicast"
    dz_multicast_publisher: Optional[bool] = None   # True if publishing shreds
    dz_multicast_groups: Optional[List[str]] = None  # ["bebop", "corvus"]
    dz_metro_code: Optional[str] = None             # "fra", "sao", "nyc"
    dz_tenant: Optional[str] = None                 # v3.13e: DZ tenant of the matched user ("solana", "alpenglow-test", ...)
    dz_contributor: Optional[str] = None            # device contributor (for dz-device role)
    # BAM (Jito Block Auction Marketplace)
    bam_node: Optional[str] = None
    bam_region: Optional[str] = None
    # IBRL scores
    ibrl: Optional[dict] = None             # v3.14.2: IBRL_FIELDS of the last finished epoch
    # Flags
    is_validator: bool = False
    is_rpc: bool = False
    is_multi_ip: bool = False
    is_dz_device: bool = False
    is_jito: bool = False
    is_rakurai: bool = False
    is_offline: bool = False
    identity_next: Optional[Dict] = None    # v3.36: the vote account names another identity than the one under which the server runs
    seen_epoch: Optional[int] = None        # v3.36: not in gossip, its place and its software are those of this epoch
    second_server: Optional[Dict] = None    # v3.37: where its identity goes when the first server is updated or fails
    is_co_hosted: bool = False
    co_hosted_with: Optional[List[str]] = None
    multi_ip_count: int = 1
    # Endpoint
    endpoint_provider: Optional[str] = None
    endpoint_service: Optional[str] = None
    endpoint_label: Optional[str] = None
    endpoint_port: Optional[int] = None
    endpoint_reachable: Optional[bool] = None
    endpoint_shared: bool = False          # v3.18.1: every region of the service leads to the same servers
    endpoint_bam_id: Optional[str] = None  # for BAM API mapping
    endpoint_check: Optional[str] = None   # v3.12: per-entry check method from endpoints.yaml, e.g. "tcp:50055"
    _ep_source: str = ""  # transient, not exported


# ========================================================================
# HELPERS
# ========================================================================

def run_solana_cmd(args, timeout=RPC_TIMEOUT, retries=RPC_RETRIES, desc="", critical=False, budget=None):
    """Execute solana CLI command with retries.

    critical=False (default): tries up to `retries` times, then returns None.
    critical=True: retries with progressive backoff capped at 60s until the
      wall-clock `budget` (seconds) is exhausted, then returns None.
      budget=None keeps the pre-v3.9 behaviour (retry forever); SONDA
      always passes a budget via SolanaNetworkAnalyzer._rpc_cli.
      Use for operations without which the snapshot is meaningless (gossip,
      validators, epoch). Handles transient Solana RPC issues gracefully —
      occasional "invalid type: integer `3`, expected a string" and similar
      are retried until the cluster responds correctly. May delay the run
      but ensures data integrity. Only returns None on fatal Python errors.
    """
    attempt = 0
    t0 = time.monotonic()
    while True:
        attempt += 1
        error_msg = None
        try:
            result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
            if result.returncode == 0:
                try:
                    return json.loads(result.stdout)
                except json.JSONDecodeError as e:
                    if critical:
                        error_msg = f"invalid JSON: {e}"
                    else:
                        logger.error(f"Invalid JSON from {desc}: {e}")
                        return None
            else:
                error_msg = no_key(result.stderr.strip())[:150] or f"exit code {result.returncode}"
        except subprocess.TimeoutExpired:
            error_msg = f"timeout after {timeout}s"
        except Exception as e:
            logger.error(f"{desc} error: {e}")
            return None

        # error_msg is set if we need to retry
        if critical:
            # Progressive backoff: 2, 4, 8, 16, 32, 60, 60, ... bounded by a
            # wall-clock budget (v3.9). Without the budget a dead RPC kept the
            # analyzer in this loop until the orchestrator killed it at 900s.
            wait = min(60, 2 ** attempt)
            elapsed = time.monotonic() - t0
            if budget is not None and elapsed + wait > budget:
                logger.error(f"❌ {desc}: retry budget {budget}s exhausted after "
                             f"{attempt} attempts ({elapsed:.0f}s): {error_msg}")
                return None
            # Log first 3 attempts, then every 10th to avoid spam
            if attempt <= 3 or attempt % 10 == 0:
                logger.warning(f"⚠️  {desc} fail (attempt {attempt}, retry in {wait}s): {error_msg}")
            time.sleep(wait)
            continue
        # Non-critical: bounded retries
        if attempt < retries:
            w = 2 ** (attempt - 1)
            logger.warning(f"{desc} fail ({attempt}/{retries}), retry {w}s: {error_msg}")
            time.sleep(w)
        else:
            logger.error(f"{desc} failed after {retries}: {error_msg[:200]}")
            return None


def no_key(text):
    """An RPC URL, or a message with one inside, without the API key: providers put it after the question mark."""
    return re.sub(r"\?[\w.-]+=[^\s\"')>]+", "", text)


def bls_of(data):
    """v3.40.1: the BLS key from the first bytes of a vote account, None = it has none, or the account is of a version that cannot have one."""
    version = int.from_bytes(data[:4], "little") if len(data) >= 4 else None
    at = BLS_AT.get(version)
    if at is None or len(data) < at + BLS_LENGTH or (version == 3 and data[at - 1] != 1):
        return None
    return vage.b58encode(data[at:at + BLS_LENGTH])


def price_of(data, now):
    """v3.29: {value, at, source} from the account of a price of Pyth, None if it is another price or an old one.
    The account: 8 bytes of a mark, 32 of who may write, 1 or 2 of how it was checked, 32 of the price's name,
    then the price, how sure it is, the power of ten for both, and when it was made."""
    at = 41 if data[40] == 1 else 42                               # 1: checked in full, else a second byte says by how many
    price, _, power, made = struct.unpack_from("<qQiq", data, at + 32)
    if data[at:at + 32].hex() != PRICE_FEED or price <= 0 or now - made > PRICE_OLD_S:
        return None
    return {"value": round(price * 10.0 ** power, 2), "at": datetime.fromtimestamp(made, timezone.utc).isoformat(), "source": "Pyth"}


def resolve_dns(domain):
    try:
        host = domain.split(":")[0]
        return list(set(r[4][0] for r in socket.getaddrinfo(host, None, socket.AF_INET)))
    except socket.gaierror:
        return []


def _format_bandwidth(val):
    """Format bandwidth: int (bps) → human string, pass through strings."""
    if val is None: return None
    if isinstance(val, str): return val  # Already formatted (CLI data)
    if isinstance(val, (int, float)):
        if val >= 1_000_000_000: return f"{val/1_000_000_000:.0f}Gbps"
        if val >= 1_000_000: return f"{val/1_000_000:.0f}Mbps"
        if val >= 1_000: return f"{val/1_000:.0f}Kbps"
        return f"{val:.0f}bps"
    return str(val)


def parse_ip_port(value):
    if ":" in value:
        parts = value.rsplit(":", 1)
        try: return parts[0], int(parts[1])
        except ValueError: pass
    return value, None


def _fetch_malbec_paginated(path, params=None, max_pages=200, timeout=MALBEC_API_TIMEOUT, delays=None):
    """Fetch all pages from the DoubleZero data API with per-page retries.
    Returns list of items or None on failure. v3.19: the next page starts
    after the items that have really come, so a lower cap on the side of the
    API cannot leave holes."""
    all_items = []
    offset = 0
    for page in range(max_pages):
        page_ok = False
        last_error = None
        for attempt, delay in enumerate(delays or MALBEC_RETRY_DELAYS):
            if delay:
                time.sleep(delay)
            try:
                p = {"limit": MALBEC_PAGE_SIZE, "offset": offset}
                if params:
                    p.update(params)
                r = requests.get(f"{MALBEC_API_BASE}/{path}", params=p, timeout=timeout)
                if r.status_code == 403:
                    logger.warning(f"  ⚠️  Malbec API blocked (403) for {path}")
                    return None
                if r.status_code == 200:
                    data = r.json()
                    if isinstance(data, list):       # some answers have no pages
                        return data
                    items = data.get("items") or []
                    all_items.extend(items)
                    offset += len(items)
                    if not items or offset >= (data.get("total") or 0):
                        return all_items
                    page_ok = True
                    break
                last_error = f"HTTP {r.status_code}"
            except requests.RequestException as e:
                last_error = str(e)[:150]
            except Exception as e:
                logger.warning(f"  ⚠️  Malbec API parse error for {path}: {e}")
                return None
        if not page_ok:
            logger.warning(f"  ⚠️  Malbec API error for {path} page {page}: {last_error}")
            return None
    logger.warning(f"  ⚠️  Malbec API: {path} has more than {max_pages * MALBEC_PAGE_SIZE} items, list truncated")  # v3.13e1
    return all_items


def _fetch_malbec_single(path, timeout=MALBEC_API_TIMEOUT):
    """Fetch single non-paginated endpoint from Malbec API with retries.
    Returns parsed JSON or None after all retries exhausted."""
    last_error = None
    for attempt, delay in enumerate(MALBEC_RETRY_DELAYS):
        if delay:
            time.sleep(delay)
        try:
            r = requests.get(f"{MALBEC_API_BASE}/{path}", timeout=timeout)
            if r.status_code == 403:
                logger.warning(f"  ⚠️  Malbec API blocked (403) for {path}")
                return None
            if r.status_code == 200:
                return r.json()
            last_error = f"HTTP {r.status_code}"
        except Exception as e:
            last_error = str(e)[:150]
    logger.warning(f"  ⚠️  Malbec API error for {path} (after {MALBEC_API_RETRIES} retries): {last_error}")
    return None


def _fetch_dz_health_api(endpoint, network="mainnet"):
    """Fetch DZ network health API. Returns data array or None."""
    try:
        r = requests.get(f"{DZ_HEALTH_API_BASE}/{endpoint}", params={"network": network},
                        timeout=DZ_HEALTH_API_TIMEOUT)
        if r.status_code != 200: return None
        data = r.json()
        if data.get("success"): return data.get("data", [])
        return None
    except Exception as e:
        logger.warning(f"  ⚠️  DZ health API error: {e}"); return None


def check_endpoint(ip, port, source, method):
    """Check endpoint reachability based on method type.
    Returns: True (reachable), False (unreachable), None (unverifiable/UDP)
    """
    if method == "udp":
        return None  # UDP services can't be reliably checked

    if method == "ntp":
        if not HAS_NTPLIB:
            return None  # ntplib not installed, can't verify
        # NTP query — use source (domain) if available, fall back to IP
        host = source if source and not source[0].isdigit() else ip
        for attempt in range(EP_CHECK_RETRIES):
            try:
                c = ntplib.NTPClient()
                c.request(host, version=3, timeout=EP_CHECK_TIMEOUT)
                return True
            except Exception:
                if attempt < EP_CHECK_RETRIES - 1:
                    time.sleep(0.5)
        return False

    for attempt in range(EP_CHECK_RETRIES):
        try:
            if method == "https":
                url = f"https://{source}" if not source.startswith("http") else source
                r = requests.head(url, timeout=EP_CHECK_TIMEOUT, allow_redirects=True)
                return r.status_code < 500
            elif method.startswith("tcp:"):
                check_port = int(method.split(":")[1])
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(EP_CHECK_TIMEOUT)
                result = sock.connect_ex((ip, check_port))
                sock.close()
                return result == 0
            elif method == "tcp" and port:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(EP_CHECK_TIMEOUT)
                result = sock.connect_ex((ip, port))
                sock.close()
                return result == 0
        except Exception:
            if attempt < EP_CHECK_RETRIES - 1:
                time.sleep(0.5)
    return False


def version_family(ver):
    if not ver or ver in ("unknown", "-"): return None
    parts = ver.split(".")
    if parts[0] == "0" and len(parts) >= 2: return f"{parts[0]}.{parts[1]}"
    return parts[0]


def version_tuple(ver):
    if not ver or ver in ("unknown", "-"): return (0,)
    try: return tuple(int(p) for p in ver.split("."))
    except ValueError: return (0,)


def truncate_id(s, n=13):
    return s if len(s) <= n else f"{s[:5]}...{s[-5:]}"

# ========================================================================
# CLIENT ID MAPPING
# ========================================================================
# Validator clients announce a numeric ID in gossip. Different sources name
# the same code differently:
#
#   - Helius RPC (mainnet, modern): readable names like "JitoLabs",
#     "AgaveBam", "HarmonicAgave" — most informative, distinguishes base
#     client + active patches.
#   - Official Solana RPC + CLI 4.1.0: only knows a few codes by name
#     (JitoLabs, AgaveBam, Frankendancer, Agave, Firedancer); the rest are
#     reported as "Unknown(N)".
#   - Trillium API: "Name (N)" format like "Harmonic (10)", "Jito_BAM (6)".
#
# SONDA picks its own canonical set of names — readable, consistent, no
# underscores, with brand short forms (Jito instead of JitoLabs) and
# semantically accurate ("JitoBAM" not "AgaveBam" because that client is
# the Jito client running with --bam-url, not Agave + BAM as the name suggests).
#
# All three sources (Helius, RPC/CLI, Trillium) are normalized via
# normalize_client_id() to the SONDA canonical set. Frontend can rely on a
# stable, consistent client_type regardless of which source provided the data.
#
# Codes verified by cross-referencing Helius clientId counts with Solana RPC
# Unknown(N) counts and Trillium "Name (N)" counts on mainnet (2026-05) —
# all three sources matched per code.
CLIENT_ID_BY_CODE = {
    # v3.12: aligned with agave version/src/client_ids.rs (primary source).
    # CLI 4.2.x knows names for 0..7 only; 8..13 arrive as Unknown(N) and are mapped here.
    0:  "Agave",                     # SolanaLabs (legacy client, Agave lineage)
    1:  "Jito",                      # JitoLabs
    2:  "Frankendancer",
    3:  "Agave",
    4:  "Paladin",                   # AgavePaladin
    5:  "Firedancer",
    6:  "JitoBAM",                   # AgaveBam: Jito client running with --bam-url; Trillium: "Jito_BAM"
    7:  "Sig",                       # Syndica's Zig client
    8:  "Rakurai",
    9:  "HarmonicFiredancer",        # Harmonic's Firedancer build (26.x); Trillium: "Harmonic_Major"; SONDA called it HarmonicMajor before v3.12
    10: "HarmonicAgave",             # Trillium: "Harmonic"
    11: "HarmonicFrankendancer",     # Trillium: "FD_Harmonic"
    12: "FireBAM",                   # Jito's Firedancer+BAM client; SONDA called it HarmonicFiredancer before v3.12
    13: "Raiku",
    14: "FrankenBAM",                # v3.13 step 6: 14..16 from the shared registry
    15: "Mithril",                   #   github.com/solana-foundation/solana-validator-client-ids
    16: "MithrilHarmonic",
    17: "FireYuca",                  # v3.22.1: asked for in the registry (its pull request 13, December 2026),
    18: "AgaveYuca",                 #   17 is in use on mainnet already
    19: "MithrilYuca",
    19785: "Mithril",               # Overclock's client (Discord: Drt8...WskU runs mithril, version 0.0.0); 0x4D49 = ASCII "MI"
}

# v3.11: getRecentPerformanceSamples window for metrics.chain (1 sample = 60 s)
CHAIN_PERF_SAMPLES = 1
# v3.12: cluster status thresholds (metrics.chain.status)
# share of stake that does not vote. Alpenglow: from 20% on blocks need two rounds to be final, from 40% they
# are not finalized at all (v3.14, was 33.4 everywhere). TowerBFT: a third, no supermajority for finality
CHAIN_DEGRADED_DELINQUENT_PCT = {"alpenglow": 20.0, "tower": 33.4}
HALT_MIN_SECONDS = 600                 # v3.18.1: a shorter stop is not written down
CHAIN_DEGRADED_LAG_SLOTS = 1000        # processed minus finalized; ~32 on Tower, ~1 on Alpenglow

# v3.13: agave master feature catalog (pubkey -> description) for gates the
# local CLI catalog does not know yet. Cached in api_cache (source
# "feature_names"); on any fetch or parse error the stale copy is used.
AGAVE_FEATURE_SET_URL = "https://raw.githubusercontent.com/anza-xyz/agave/master/feature-set/src/lib.rs"
AGAVE_FEATURE_NAMES_TTL_S = 7 * 86400
AGAVE_FEATURE_NAMES_MIN = 100          # fewer parsed entries than this = broken parse, keep the old copy

# v3.13 step 2: validator age (validator_age.py). Per-cycle load control; the
# cached ledger (api_cache "age") means these limits only bite during warm-up
# and in the first cycle after an epoch change.
AGE_HEADER_BATCH = 100              # ValidatorHistory 6-byte header slices per getMultipleAccounts
AGE_HEADER_CALLS_PER_CYCLE = 12     # mainnet: ~700 validators refresh in one cycle
AGE_FULL_BATCH = 10                 # full 65 KB ValidatorHistory accounts per call (once per young validator)
AGE_FULL_CALLS_PER_CYCLE = 5
AGE_VOTE_STATE_BATCH = 100          # jsonParsed vote accounts per call (devnet, alpenglow, no-history fallback)
AGE_VOTE_STATE_CALLS_PER_CYCLE = 3
AGE_SVT_PER_CYCLE = 30              # svt.one history calls per cycle (testnet bootstrap, one per validator)
AGE_FETCH_BUDGET_S = 90
AGE_ORACLE_INDEX_FILE = "validator_age_oracle_index.json"  # under --data-dir; validator_age.py --build-oracle-index

# v3.13 step 3: performance stake pools (pools_fetch.py -> <data-dir>/pools_cache.json)
POOLS_CACHE_FILE = "pools_cache.json"
POOLS_CACHE_MAX_AGE_S = 4 * 3600         # older than this = reported as stale in metrics.pools
POOL_KEYS = ("jito", "shinobi", "solstrategies", "jpool_perf", "jagpool")
# v3.20: one row of jito.json, see _jito_pool()
JITO_FIELDS = ("vote", "name", "logo_v", "stake_sol", "pool_sol", "has_share", "commission_pct", "mev_commission_pct", "rank_today", "place_today",
               "rank", "place", "failed", "commission_max", "mev_commission_avg", "age", "bam_epochs", "way", "leaves", "back")
POOL_STAKE_KEY = {"jito": "jito", "shinobi": "shinobi", "solstrategies": "solstrategies", "jpool_perf": "jpool"}   # jagpool says it itself
POOL_DUST_SOL = 1.5                      # v3.13 step 6: up to this much a pool only keeps the stake account open

# v3.13 step 7: files of automation/vote_watch.py and automation/pq_watch.py
WATCH_DIR = "watch"
WATCH_MAX_AGE_S = 1800                   # older than this: the watch is not running, publish nothing
TICKETS_LOW = 2                          # v3.19: so many tickets left, or fewer, and nobody adds money: running out
REWARDS_MAX_EPOCHS = 4                   # v3.23: rewards.json that ends longer ago than this says nothing about now
SUBSIDY_OLD_S = 2 * 86400         # v3.30: who has claimed what of the subsidy for BAM
DOUBLEZERO_OLD_S = 2 * 86400      # v3.32: who can be paid by DoubleZero
LAST_SEEN_EPOCHS = 10             # v3.36: so long a validator that votes and is not in gossip keeps its last known place
NEXT_AGAIN_S = 600                # v3.36: nobody said from which epoch on a new identity leads: when to ask again
PROGRAM_STAKE_OLD_S = 7200        # v3.30: metrics.sfdp.stake, seconds without an answer
PROGRAM_MAX_EPOCHS = 5                   # v3.29: the same for what the Foundation has said about the epochs of its program
TOP_UP = 50_000_000                      # lamports; smaller sums that come to a vote account are not a top-up
VOTES_MIN_POSSIBLE = 500                 # no percentage of missed votes over fewer votes than this
FINALITY_MIN_SAMPLES = 100               # no share in finalization over fewer samples than this
FINALITY_RARE_PCT = 20.0                 # "rarely in the final certificate"
CONTINENTS = {"EU": "Europe", "NA": "North America", "AS": "Asia", "SA": "South America", "OC": "Oceania", "AF": "Africa"}

GEO_MEASURED_FILE = "geo_measured.yaml"  # v3.13.8: next to this file
GEO_WATCH_FILE = "geo.json"              # v3.14: automation/geo_watch.py, in WATCH_DIR, one file for all clusters
IBRL_FIELDS = ("epoch", "ibrl_score", "slot_time_score", "avg_slot_time_ms", "median_block_build_ms", "raw_excess_ms",
               "blocks", "skipped_slots", "windows", "slow_windows", "flagged", "mean_flag", "slow_flag", "low_sample", "source")
IBRL_MAX_AGE = 3                         # epochs; older scores are not published
# v3.40: the score halves with every 20 ms that a slot lasts longer than 203.5 ms, times the part of its slots that the
# validator has filled. That gives all 616 scores of epoch 1124 to four digits. Trillium measures the same slots; its figure
# without the first slot of a turn, which waits for the leader before, is 16.45 ms shorter (epochs 1122 to 1124, 1,743 pairs):
# half of the scores counted from it are the same, nine of ten within 4 points
IBRL_FREE_MS, IBRL_HALF_MS, TRILLIUM_SHORTER_MS = 203.5, 20.0, 16.45
IBRL_MISSED = 2                          # epochs that the explorer of BAM is behind: from then on we count it ourselves
IBRL_LEAST_SLOTS = 40                    # fewer are no sample

# v3.18: the age at which figures of an outside source are too old. In epochs where the source names its
# epoch, in days without a single changed value where it does not.
SOURCE_MAX_EPOCHS = {"ibrl": IBRL_MAX_AGE, "trillium": 3, "shinobi": 2, "solstrategies": 2, "jpool_perf": 2}
SOURCE_MAX_DAYS = {"trillium": 3, "bam": 3, "rakurai": 14, "doublezero": 3, "doublezero_multicast": 3, "jagpool": 7}
# What disappears from the records with it. The pools and DoubleZero show their own date, and the list
# of Rakurai may well stand still for weeks, so these are only marked.
SOURCE_FIELDS = {
    "ibrl": ("ibrl",),
    "trillium": ("slot_duration_median", "mean_vote_latency", "median_vote_latency", "is_sfdp", "sfdp_state", "stake_sources"),
    "bam": ("bam_node", "bam_region"),
}

# v3.18: gates of post-quantum signatures, found in the agave catalog by the SIMD number in their text. The
# community cluster runs development ids of its own, the same as in FEATURES of automation/pq_watch.py.
PQ_GATES = {"tx_v2": "simd0759", "tx_8192_bytes": "simd0742", "finality": "simd0772"}
PQ_GATE_IDS = {"alpenglow-community": {"tx_v2": "TxV2Dev111111111111111111111111111111111111",
                                       "tx_8192_bytes": "8KTXNkRZFexjDHadwxurDbhuchNWptwkzPxVTgVDCMy9"}}
METRO_KM = 40                            # v3.15: how far a metro reaches, metros.yaml
# v3.16: record.checks. A validator passes with less than votes_missed_pct of its votes missed, online_90d_pct or
# more online, ibrl_score or more for its slots, commission_pct or less for itself and of MEV
CHECK_LIMITS = {"votes_missed_pct": 1.0, "online_90d_pct": 99.9, "ibrl_score": 90.0, "commission_pct": 10.0}
SAME_PLACE_KM = 60                       # a city with its suburbs, NEAR_KM in geo_watch.py

# v3.13 step 4: which DoubleZero environment serves which Solana cluster.
# Alpenglow validators join the DZ mainnet environment with their alpenglow
# identity (DZ team in #ag-community-cluster, 2026-10-04); devnet DZ is a lab.
DZ_CLUSTER_ENV = {"mainnet-beta": "mainnet-beta", "testnet": "testnet", "alpenglow-community": "mainnet-beta"}
# v3.13e: alpenglow nodes get their DZ access pass from the DZ Foundation under
# this tenant; a user of this tenant never belongs to a mainnet validator.
DZ_ALPENGLOW_TENANT = "alpenglow-test"
NO_ACCOUNT = "1" * 32                 # the address of nobody: "no tenant" in the rows of the API
DZ_TENANT_MAP_TTL_S = 3600          # `doublezero user list --json` map (tenant, owner per user account)
# v3.13e: typical slot time = median of our own slot_time_ms samples
CHAIN_TYPICAL_WINDOW_S = 24 * 3600
CHAIN_TYPICAL_MIN_SAMPLES = 10
CHAIN_FINALITY_WINDOW_S = 3600        # v3.41: finality on average over so long
CHAIN_FINALITY_MIN_SAMPLES = 10

# Trillium "Name (N)" → SONDA canonical mapping. When Trillium is used as a
# fallback (e.g. if RPC didn't provide clientId for a validator), strip the
# "(N)" suffix and translate Trillium-specific naming to our canonical form.
TRILLIUM_TO_CANONICAL = {
    "Agave":            "Agave",
    "Jito_Labs":        "Jito",
    "Frankendancer":    "Frankendancer",
    "Firedancer":       "Firedancer",
    "Jito_BAM":         "JitoBAM",
    "Rakurai":          "Rakurai",
    "Harmonic_Major":   "HarmonicFiredancer",  # v3.12: registry code 9
    "Harmonic":         "HarmonicAgave",
    "FD_Harmonic":      "HarmonicFrankendancer",
    "Raiku":            "Raiku",
}

# Helius/CLI clientId → SONDA canonical mapping. Helius and CLI already give
# readable names but with different conventions than ours (e.g. capitalization,
# brand fullness). Normalize them to one consistent set.
HELIUS_TO_CANONICAL = {
    "Agave":                  "Agave",
    "JitoLabs":               "Jito",                   # brand short form
    "Frankendancer":          "Frankendancer",
    "Firedancer":             "Firedancer",
    "AgaveBam":               "JitoBAM",                # Jito client w/ BAM, not "Agave + BAM"
    "FireBAM":                "FireBAM",
    "Rakurai":                "Rakurai",
    "Raiku":                  "Raiku",
    "HarmonicAgave":          "HarmonicAgave",
    "HarmonicFrankendancer":  "HarmonicFrankendancer",
    "HarmonicFiredancer":     "HarmonicFiredancer",
    "HarmonicMajor":          "HarmonicFiredancer",     # v3.12: legacy SONDA label, registry code 9
    "Sig":                    "Sig",                    # v3.12: registry code 7 (Syndica)
    "AgavePaladin":           "Paladin",                # v3.12: registry code 4
    "SolanaLabs":             "Agave",                  # v3.12: registry code 0
}

def normalize_client_id(client_id):
    """Normalize any client identifier to SONDA canonical form.

    SONDA canonical names (single source of truth, used in snapshots & frontend):
      Agave, Jito, Frankendancer, Firedancer, JitoBAM, FireBAM, Rakurai, Raiku,
      HarmonicAgave, HarmonicFrankendancer, HarmonicFiredancer, Paladin, Sig, Mithril,
      MithrilHarmonic, FrankenBAM, FireYuca, AgaveYuca, MithrilYuca,
      Unknown (+ Unknown(N) for codes we don't know yet).

    Source-specific behaviour:
      - Helius RPC: clientId like "JitoLabs", "AgaveBam" → mapped via HELIUS_TO_CANONICAL.
        E.g. "JitoLabs" → "Jito" (short brand form); "AgaveBam" → "JitoBAM"
        (because this is the Jito client running with --bam-url, not Agave+BAM).
      - Official Solana RPC + CLI: "Unknown(10)" → mapped via CLIENT_ID_BY_CODE
        to the same canonical, so the result matches what Helius would give.
      - Trillium: "Harmonic (10)" → mapped via TRILLIUM_TO_CANONICAL.

    If the value matches no known pattern (e.g. a brand-new client we haven't
    seen) we keep it as-is. Same for plain "Unknown" without a code.

    Examples:
      "JitoLabs"          → "Jito"               (Helius — normalized)
      "AgaveBam"          → "JitoBAM"            (Helius — Jito w/ BAM)
      "HarmonicAgave"     → "HarmonicAgave"      (Helius — kept)
      "Unknown(10)"       → "HarmonicAgave"      (RPC/CLI — via code map)
      "Unknown(6)"        → "JitoBAM"            (RPC/CLI — via code map)
      "Harmonic (10)"     → "HarmonicAgave"      (Trillium — translated)
      "Jito_BAM (6)"      → "JitoBAM"            (Trillium — translated)
      "Unknown(99)"       → "Unknown(99)"        (unknown code, kept)
      "Unknown"           → "Unknown"
      None                → None
    """
    if not client_id or not isinstance(client_id, str):
        return client_id
    # Solana official RPC / CLI: "Unknown(10)" → canonical via code
    m = re.match(r"^Unknown\((\d+)\)$", client_id)
    if m:
        code = int(m.group(1))
        # v3.11: unregistered codes are experimental/rotating builds; the raw
        # code is kept on the record (client_id_raw), the canonical is Unknown
        return CLIENT_ID_BY_CODE.get(code, "Unknown")
    # Trillium: "Harmonic (10)" → translate base name to canonical
    m = re.match(r"^(.+?)\s*\(\d+\)$", client_id)
    if m:
        base = m.group(1).strip()
        return TRILLIUM_TO_CANONICAL.get(base, base)
    # Helius/CLI: "JitoLabs" / "AgaveBam" / "HarmonicAgave" → canonical
    if client_id in HELIUS_TO_CANONICAL:
        return HELIUS_TO_CANONICAL[client_id]
    # Plain "Unknown" or anything else we haven't seen — kept as-is
    return client_id

def port_of(address):
    """8899 for "1.2.3.4:8899", None for anything else."""
    port = str(address or "").rpartition(":")[2]
    return int(port) if port.isdigit() else None


def _parse_commission(val):
    """Extract commission as a percentage, supporting both CLI formats.

    CLI 4.1.0-beta.1 renamed the field: `commission` (integer percent) became
    `commissionBps` (basis points, 500 = 5%). We try the new field first, then
    fall back to the old one — so if Anza reverts the name, we keep working
    either way. (v6.x bugfix)

    Returns a float percentage (e.g. 5.0) or None if neither field present.
    """
    bps = val.get("commissionBps")
    if bps is not None:
        try:
            return float(bps) / 100.0
        except (ValueError, TypeError):
            return None
    old = val.get("commission")
    if old is not None:
        try:
            return float(old)
        except (ValueError, TypeError):
            return None
    return None

def is_truncated_pubkey(name, vote_account=None, identity=None):
    """Detect Trillium placeholder names that are just a truncated pubkey.

    When a validator has no real name, Trillium's API returns a truncated
    pubkey like 'HZKop...BSpEc' (format: 5 chars + '...' + 5 chars) as a
    placeholder. We must reject these — a missing name should stay null so
    the frontend can decide how to display it, not show a useless truncated
    key as if it were a chosen name. See backlog / v6.x bugfix.

    Returns True if `name` looks like a truncated pubkey. If vote_account or
    identity is provided, we additionally confirm the truncation matches
    (prefix+suffix), which avoids false positives on real short names that
    happen to contain '...'.
    """
    if not name or not isinstance(name, str):
        return False
    m = re.match(r"^([A-Za-z0-9]{4,6})\.\.\.([A-Za-z0-9]{4,6})$", name)
    if not m:
        return False
    prefix, suffix = m.group(1), m.group(2)
    # If we have the source keys, confirm match for certainty
    for key in (vote_account, identity):
        if key and key.startswith(prefix) and key.endswith(suffix):
            return True
    # No source keys to confirm against — but the pattern alone is a strong
    # signal (real validator names virtually never look like 'Xxxxx...Yyyyy').
    # If neither key was provided, treat the pattern match as sufficient.
    if vote_account is None and identity is None:
        return True
    # Keys were provided but didn't match — keep the name (rare real name)
    return False

def normalize_city(city):
    """Strip district/neighborhood in parentheses for metric aggregation.
    'Frankfurt am Main (Rödelheim)' → 'Frankfurt am Main'
    'Amsterdam (Amsterdam-Zuidoost)' → 'Amsterdam'
    Raw geo data keeps full detail; only metrics use normalized form.
    """
    if not city: return city
    return city.split('(')[0].strip()


class Metros:
    """v3.15: metros.yaml. A large city with its districts, suburbs and data center towns is one place."""

    def __init__(self, path=None):
        self.names, self.centers = {}, defaultdict(list)
        path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), "metros.yaml")
        try:
            with open(path, encoding="utf-8") as f:
                rows = yaml.safe_load(f)["metros"]
        except Exception as e:
            logger.warning(f"⚠️  metros: {type(e).__name__}: {e}"); rows = []
        for m in rows:
            self.centers[m["country"]].append((m["name"], tuple(m["at"]), m.get("radius", METRO_KM)))
            for name in (m["name"], *m.get("also", ())):
                self.names[(m["country"], name)] = m["name"]

    def of(self, city, country, lat=None, lon=None):
        """The metro of a city, or the city itself (without the district) when it belongs to none."""
        base = normalize_city(city)
        if (country, base) in self.names:
            return self.names[(country, base)]
        if lat is not None and lon is not None:
            near = [(distance_km((lat, lon), at), name) for name, at, radius in self.centers.get(country, ()) if distance_km((lat, lon), at) <= radius]
            if near:
                return min(near)[1]
        return base


# ========================================================================
# METRIC FUNCTIONS
# ========================================================================

def calc_nakamoto(shares, threshold=33.33):
    s = sorted(shares, reverse=True); cum = 0
    for i, v in enumerate(s, 1):
        cum += v
        if cum >= threshold: return i
    return len(s)

def calc_hhi(shares): return sum(s**2 for s in shares)

def middle_of(weights):
    """v3.23: [(latitude, longitude, weight)] -> (latitude, longitude) of the middle: the sum of the vectors from the center
    of the globe, back on its surface. None when they cancel each other out."""
    x = y = z = 0.0
    for lat, lon, w in weights:
        lat, lon = math.radians(lat), math.radians(lon)
        x += w * math.cos(lat) * math.cos(lon); y += w * math.cos(lat) * math.sin(lon); z += w * math.sin(lat)
    return (math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x))) if max(map(abs, (x, y, z))) > 1e-9 else None

def calc_gini(values):
    if not values: return 0.0
    sv = sorted(values); n = len(sv); total = sum(sv)
    if total == 0: return 0.0
    return sum((2*(i+1)-n-1)*v for i, v in enumerate(sv)) / (n * total)

def calc_shannon(shares):
    total = sum(shares)
    if total == 0: return 0.0, 0.0
    probs = [s/total for s in shares if s > 0]; n = len(probs)
    if n <= 1: return 0.0, 0.0
    h = -sum(p * math.log2(p) for p in probs); hm = math.log2(n)
    return h, (h/hm if hm > 0 else 0.0)

def rate_nakamoto(n): return "Excellent" if n>=20 else "Good" if n>=15 else "Moderate" if n>=10 else "Poor" if n>=5 else "Critical"
def rate_hhi(h): return "Competitive" if h<1500 else "Moderately concentrated" if h<2500 else "Highly concentrated"
def rate_gini(g): return "Low inequality" if g<0.3 else "Moderate inequality" if g<0.5 else "High inequality"
def rate_shannon(h): return "High diversity" if h>0.8 else "Moderate diversity" if h>0.5 else "Low diversity"


def read_validator_info(address, raw):
    """v3.22: one entry in the form of `solana validator-info get --output json`, from the data of a Config account; None when it
    holds something else. The account: how many keys, each with a mark whether it has signed, the length of a JSON text, the text."""
    try:
        keys = {vage.b58encode(raw[1 + 33 * i:33 + 33 * i]): raw[33 + 33 * i] for i in range(raw[0])}
        at = 1 + 33 * raw[0]
        size, = struct.unpack_from("<Q", raw, at)
        identity = next(k for k, signed in keys.items() if signed and k != VALIDATOR_INFO_KEY)
        return {"identityPubkey": identity, "infoPubkey": address, "info": json.loads(raw[at + 8:at + 8 + size])} if VALIDATOR_INFO_KEY in keys else None
    except Exception:
        return None


def parse_agave_feature_names(text):
    """v3.13: {feature pubkey: description} from agave feature-set/src/lib.rs.

    Two passes. First the module tree: `pub mod name { declare_id!("...") }`
    gives path -> pubkey (nested modules such as full_inflation::mainnet keep
    their full path). Then the FEATURE_NAMES table: `(path::id(), "text")`
    entries, spread over several lines by rustfmt, give path -> text. The
    description strings are the ones `solana feature status` prints, so
    newer gates carry their SIMD number already.
    """
    ids = {}
    stack = []  # module names; None for braces that are not a module
    mod_re = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{")
    id_re = re.compile(r"declare_id!\s*\(\s*\"([1-9A-HJ-NP-Za-km-z]{32,44})\"\s*\)")
    for line in text.splitlines():
        s = line.split("//")[0]
        m = mod_re.match(s)
        if m:
            stack.append(m.group(1))
            rest = s[m.end():]
        else:
            rest = s
            mi = id_re.search(s)
            if mi:
                path = "::".join(x for x in stack if x)
                if path:
                    ids[path] = mi.group(1)
        for ch in rest:
            if ch == "{":
                stack.append(None)
            elif ch == "}" and stack:
                stack.pop()
    names = {}
    flat = re.sub(r"\s+", " ", text)
    for m in re.finditer(r"\(\s*([A-Za-z0-9_:]+)::id\(\)\s*,\s*\"((?:[^\"\\]|\\.)*)\"\s*,?\s*\)", flat):
        path, desc = m.group(1), m.group(2)
        pk = ids.get(path)
        if not pk:
            cands = sorted({v for k, v in ids.items() if k == path or k.endswith("::" + path)})
            pk = cands[0] if len(cands) == 1 else None
        if pk:
            names[pk] = desc.replace('\\"', '"')
    return names


def _dz_is_cli_format(items):
    """True when a cached DZ list came from the doublezero CLI (v3.13 step 4)."""
    for it in items or []:
        if isinstance(it, dict):
            return "user_type" in it or ("account" in it and "pk" not in it)
    return False


def tip_account_of(vote, doc):
    """record.tip_account (v3.31) from watch/mainnet-beta_tips.json (tip_watch.py): does a validator that takes tips have an account for them in
    this epoch? open: None = it has not made enough blocks yet to say so. blocks: made in this epoch without one. last_epoch_blocks: the same in
    the epoch before, when it had none until its end. None for whoever had no such account in the last epoch either."""
    gone, before = doc["missing"].get(vote), ((doc.get("last") or {}).get("missing") or {}).get(vote)
    if vote not in doc["had"] and not before:
        return None
    return {"epoch": doc["epoch"], "open": True if vote in doc["has"] else False if gone else None, "blocks": gone[0] if gone else None,
            "since": datetime.fromtimestamp(gone[1], timezone.utc).isoformat(timespec="minutes") if gone else None, "last_epoch_blocks": before}


def doublezero_of(row, epoch, set_up, terms=None):
    """record.doublezero_pay (v3.32) from a row of doublezero/now.json (doublezero_pay.py). epoch: the last one of the export, set_up: is it seen as set up
    to send its blocks right now? terms (v3.40.1): the terms of use that DoubleZero asks for, if any. None for a validator that never sent anything there."""
    silent = row["silent"] if set_up else None
    if not row["months"] and not row["last"] and not silent:
        return None
    return {"epoch": epoch, "slots": row["slots"], "led": row["led"], "last_epoch": row["last"], "silent_epochs": silent, "address": row["address"], "months": row["months"],
            "waits": row["waits"], "waits_usdc": round(sum(x for _, x in row["waits"]), 2), "former": row["former"] or None,
            "terms": {"agreed": bool(row.get("agreed")), "hold": terms["hold"]} if terms else None}


def slot_score(row, epoch):
    """v3.40: record.ibrl from the row of a validator at Trillium; None when it had no slot in that epoch. See IBRL_FREE_MS."""
    led, made, lasts = row.get("leader_slots") or 0, row.get("blocks_produced"), row.get("slot_duration_ex_handoff_mean_ms")
    if not led or made is None:
        return None
    lasts = float(lasts) + TRILLIUM_SHORTER_MS if lasts is not None else None
    in_time = 100 * 0.5 ** (max(0.0, lasts - IBRL_FREE_MS) / IBRL_HALF_MS) if lasts is not None else None
    known = {"epoch": epoch, "ibrl_score": round(in_time * made / led, 2) if in_time is not None else None, "slot_time_score": round(in_time, 2) if in_time is not None else None,
             "avg_slot_time_ms": round(lasts, 2) if lasts is not None else None, "blocks": made, "skipped_slots": led - made, "low_sample": led < IBRL_LEAST_SLOTS, "source": "trillium"}
    return {k: known.get(k) for k in IBRL_FIELDS}


def ticket_of(vote, doc):
    """record.ticket (v3.19): can this vote account pay for the next epochs? doc: watch/<cluster>_tickets.json, in lamports.
    The ticket is taken in the first block of an epoch, the commission on inflation comes right after it, and the rent
    reserve has to stay. epochs = how many more tickets that pays for when nobody adds money, None = the commission alone
    covers them. topped_up = in how many of the last `of` finished epochs money came from outside."""
    price, reserve = doc["price"], doc["reserve"]
    epochs = sorted(int(e) for e in doc["epochs"])
    rows = [doc["epochs"][str(e)]["accounts"].get(vote) for e in epochs]
    paid, seen = rows[-1], doc["balances"]
    balance = seen["lamports"].get(vote) if seen["ts"] > doc["epochs"][str(epochs[-1])]["ts"] else None
    if balance is None:
        if not paid:
            return None
        balance = sum(paid)
    income = paid[1] if paid else 0
    left = 0 if balance < price + reserve else None if income >= price else 1 + (balance - price - reserve) // (price - income)
    added = [b[0] + price - sum(a) for e, f, a, b in zip(epochs, epochs[1:], rows, rows[1:]) if f == e + 1 and a and b]
    return {"paid": bool(paid), "balance_sol": round(balance / 1e9, 3), "epochs": left, "income_sol": round(income / 1e9, 3),
            "topped_up": sum(x >= TOP_UP for x in added), "of": len(added), "topped_up_now": bool(paid) and balance - sum(paid) >= TOP_UP}


def mev_commission_now(value, epoch, rows, current):
    """MEV commission in basis points (v3.19). value and epoch: what Trillium says and for which epoch, always a finished
    one, so a change showed up a day or two late. rows: validator_age.commission_rows() from the chain, which knows the
    running epoch as well. The later one counts; None when both are too old."""
    spans = vage.stretches([(e, mev) for e, _, mev in rows or []])
    if spans and (value is None or epoch is None or spans[-1][1] >= epoch):
        _, epoch, value = spans[-1]
    return value if epoch is not None and current - epoch <= SOURCE_MAX_EPOCHS["trillium"] else None


def _dz_normalize_users(users):
    """v3.13 step 4: give CLI user rows the keys the Malbec rows have.
    CLI: user_type IBRL|Multicast, device_name, location_code/name, client_ip,
    publishers/subscribers as comma separated group codes. Malbec rows pass
    through untouched."""
    out = []
    for u in users or []:
        if not isinstance(u, dict):
            continue
        if "kind" in u or "user_type" not in u:
            # v3.13e: Malbec row; expose tenant and owner under one name when present
            v = dict(u)
            t = u.get("tenant") or u.get("tenant_code") or u.get("tenant_name")
            if t:
                v["tenant"] = t
            elif u.get("tenant_pk") == NO_ACCOUNT:   # v3.19: the row says that there is none
                v["tenant"] = None
            elif "tenant" in v and not v["tenant"]:
                del v["tenant"]  # empty = unknown, the CLI map may fill it
            own = u.get("owner_pubkey") or u.get("owner")
            if own:
                v["owner_pubkey"] = own
            out.append(v); continue
        v = dict(u)
        v["kind"] = str(u.get("user_type") or "").lower()
        v.setdefault("device_code", u.get("device_name", ""))
        v.setdefault("metro_code", u.get("location_code", ""))
        v.setdefault("metro_name", u.get("location_name", ""))
        v["tenant"] = (u.get("tenant") or "").strip() or None   # v3.13e: known, possibly empty
        own = u.get("owner") or u.get("owner_pubkey") or u.get("owner_pk") or u.get("user_payer")
        if own:
            v["owner_pubkey"] = own
        pubs = u.get("publishers") or ""
        if isinstance(pubs, str):
            pubs = [p.strip() for p in pubs.split(",") if p.strip()]
        v["_cli_publishers"] = list(pubs)
        out.append(v)
    return out


# ========================================================================
# CACHE
# ========================================================================

class GeoCache:
    def __init__(self, cache_dir=None):
        if cache_dir is None: cache_dir = os.path.expanduser("~/.solana_network_cache")
        os.makedirs(cache_dir, exist_ok=True)
        self.cache_dir = Path(cache_dir)
        self.db_path = self.cache_dir / "geolocation_v3.db"
        with sqlite3.connect(self.db_path) as c:
            c.execute("""CREATE TABLE IF NOT EXISTS geolocation (
                ip TEXT PRIMARY KEY, data TEXT NOT NULL, ttl_days INTEGER DEFAULT 15, cached_at INTEGER NOT NULL)""")
            c.execute("CREATE INDEX IF NOT EXISTS idx_cached ON geolocation(cached_at)")

    def get_batch(self, ips):
        result = {}
        if not ips: return result
        try:
            from dataclasses import fields as dc_fields
            valid_fields = {f.name for f in dc_fields(GeolocationData)}
            now, again = time.time(), 0
            with sqlite3.connect(self.db_path) as c:
                for i in range(0, len(ips), 500):
                    chunk = ips[i:i+500]; ph = ",".join("?"*len(chunk))
                    for ip, ds, ttl, cat in c.execute(f"SELECT ip,data,ttl_days,cached_at FROM geolocation WHERE ip IN ({ph})", chunk):
                        if (now-cat)/86400 <= ttl:
                            try:
                                d = json.loads(ds)
                                if ttl > DBIP_FAILED_DAYS and d.get("primary_source") != "dbip" and again < ASK_AGAIN:
                                    again += 1    # v3.29: before, an answer of DB-IP about one address alone was thrown away
                                    continue
                                # Migrate old field names (v3.2 → v3.3)
                                if 'org' in d and 'asn_name' not in d:
                                    d['asn_name'] = d.pop('org')
                                if 'asn_number' not in d:
                                    d['asn_number'] = None
                                if 'discrepancy_alternatives' not in d:
                                    d['discrepancy_alternatives'] = None
                                # Remove any unexpected fields from older cache versions
                                d = {k: v for k, v in d.items() if k in valid_fields}
                                geo_obj = GeolocationData(**d)
                                geo_obj.cached_at = cat
                                # Backfill country name + continent for cached entries
                                # that predate the country mapping fix. Cache may hold
                                # country="Unknown"/empty + empty continent_code while
                                # having a valid country_code (common when the cached
                                # result came from IPInfo). Fill from COUNTRY_INFO so
                                # old cache rows don't keep showing Unknown. (v6.x)
                                cc = geo_obj.country_code
                                if cc and cc != "??":
                                    if not geo_obj.country or geo_obj.country == "Unknown":
                                        geo_obj.country = country_name_from_code(cc)
                                    if not geo_obj.continent_code:
                                        geo_obj.continent_code = continent_from_code(cc)
                                result[ip] = geo_obj
                            except Exception:
                                pass  # Skip corrupted entries, will re-fetch
        except Exception as e: logger.warning(f"⚠️  Geo cache read failed: {e}")
        return result

    def save_batch(self, geos):
        if not geos: return
        try:
            now = int(time.time()); entries = []
            for g in geos:
                d = asdict(g); d.pop('cached_at', None); d.pop('sources', None)
                entries.append((g.ip, json.dumps(d), g.ttl_days, now))
            with sqlite3.connect(self.db_path) as c:
                c.executemany("INSERT OR REPLACE INTO geolocation (ip,data,ttl_days,cached_at) VALUES (?,?,?,?)", entries)
        except Exception as e: logger.error(f"❌ Geo cache WRITE FAILED — entries lost: {e}")

    def stats(self):
        try:
            with sqlite3.connect(self.db_path) as c:
                t = c.execute("SELECT COUNT(*) FROM geolocation").fetchone()[0]
                e = c.execute("SELECT COUNT(*) FROM geolocation WHERE (?-cached_at)/86400.0>ttl_days", (time.time(),)).fetchone()[0]
                return {"total": t, "expired": e, "valid": t-e}
        except: return {"total": 0, "expired": 0, "valid": 0}


class APICache:
    """TTL-based cache for external API responses (SQLite)."""
    def __init__(self, cache_dir=None):
        if cache_dir is None: cache_dir = os.path.expanduser("~/.solana_network_cache")
        os.makedirs(cache_dir, exist_ok=True)
        self.db_path = Path(cache_dir) / "api_cache.db"
        with sqlite3.connect(self.db_path) as c:
            c.execute("""CREATE TABLE IF NOT EXISTS api_cache (
                source TEXT, key TEXT, data TEXT NOT NULL, fetched_at REAL NOT NULL,
                PRIMARY KEY (source, key))""")

    def get(self, source, key="default", ttl_seconds=300):
        try:
            with sqlite3.connect(self.db_path) as c:
                row = c.execute("SELECT data, fetched_at FROM api_cache WHERE source=? AND key=?",
                                (source, key)).fetchone()
                if row and (time.time() - row[1]) < ttl_seconds:
                    age = int(time.time() - row[1])
                    logger.debug(f"  📦 Cache hit: {source}/{key} (age={age}s)")
                    return json.loads(row[0])
        except Exception as e: logger.warning(f"⚠️  API cache read failed: {e}")
        return None

    def set(self, source, key="default", data=None):
        try:
            with sqlite3.connect(self.db_path) as c:
                c.execute("INSERT OR REPLACE INTO api_cache (source, key, data, fetched_at) VALUES (?,?,?,?)",
                          (source, key, json.dumps(data, ensure_ascii=False), time.time()))
        except Exception as e: logger.error(f"❌ API cache WRITE FAILED — entries lost: {e}")

    def fetched_at(self, source, key="default"):
        """v3.13 step 4: unix time of the cached entry, or None."""
        try:
            with sqlite3.connect(self.db_path) as c:
                row = c.execute("SELECT fetched_at FROM api_cache WHERE source=? AND key=?", (source, key)).fetchone()
            return float(row[0]) if row else None
        except Exception:
            return None

    def invalidate(self, source, key=None):
        try:
            with sqlite3.connect(self.db_path) as c:
                if key: c.execute("DELETE FROM api_cache WHERE source=? AND key=?", (source, key))
                else: c.execute("DELETE FROM api_cache WHERE source=?", (source,))
        except: pass

# API cache TTL in seconds
API_TTL = {
    "trillium": 1800,          # 30 min
    "dz_devices": 300,         # 5 min (v3.13 step 4: three clusters share Malbec now)
    "dz_users": 300,           # 5 min
    "dz_metros": 3600,         # 1 hour (v3.19, was asked in every run)
    "dz_groups": 300,          # 5 min; the lists of publishers have limits of their own, DZ_LIST_S
    "dz_health_devices": 300,  # 5 min — matches DZ update frequency
    "dz_health_links": 300,    # 5 min — matches DZ update frequency
    "dz_contributors": 3600,   # 1 hour — infrastructure changes slowly
    "bam_validators": 120,     # 2 min
    "bam_nodes": 120,          # 2 min
    "bam_ibrl": 3600,          # 1 hour
    "bam_stake": 3600,         # 1 hour
    "validator_info": 900,     # 15 min (v3.10): one getProgramAccounts on the Config program per refresh
    "rakurai": 3600,           # 1 hour — validator list changes slowly
}

# v3.40.1: where the 48 bytes of the BLS key begin in a vote account of version 4 (SIMD-0185, the byte before them says whether there is
# one) and of version 5 (SIMD-0701, still a proposal, there everybody has one). The account begins with its version, counted from zero.
BLS_AT, BLS_LENGTH = {3: 145, 4: 152}, 48
BLS_KEYS_S = 3600         # so often the keys are read again: whoever changes the authorized voter changes this key too

# v3.10: per-cluster fallback ids of the SIMD-0326 (Alpenglow consensus)
# feature gate, used only when the CLI catalog has no description for it.
# Feature ids differ between the public clusters and the community fork.
# Fill from: solana --url <rpc> feature status --display-all | grep -i 0326
# A1peng... is the SIMD-0326 consensus gate id in the CLI 4.2.1 catalog
# (seen on the alpenglow-community cluster on 2026-09-04).
CONSENSUS_FEATURE_IDS = {
    "mainnet-beta": ("A1pengvuM6JEcyNuTnMqepBKhwHE3N6PmUrdATGawhJS",),
    "testnet": ("A1pengvuM6JEcyNuTnMqepBKhwHE3N6PmUrdATGawhJS",),
    "devnet": ("A1pengvuM6JEcyNuTnMqepBKhwHE3N6PmUrdATGawhJS",),
    "alpenglow-community": ("A1pengvuM6JEcyNuTnMqepBKhwHE3N6PmUrdATGawhJS",),
}


# ========================================================================
# GEOLOCATION
# ========================================================================

def _q_dbip(ips, key):
    if not key or not ips: return {}
    try:
        r = requests.get(f"https://api.db-ip.com/v2/{key}/{','.join(ips)}", timeout=15)
        if r.status_code == 429: raise PrimarySourceError("DB-IP rate limit (429)")
        if r.status_code != 200: raise PrimarySourceError(f"DB-IP HTTP {r.status_code}")
        data = r.json()
        if isinstance(data, dict) and "errorCode" in data:
            err_msg = str(data.get("error", "")).lower()
            # Quota errors should not be retried (would only waste more API budget)
            if "queries left" in err_msg or "exceeded" in err_msg or "quota" in err_msg:
                raise DBIPQuotaError(f"DB-IP quota: {data.get('error')}")
            raise PrimarySourceError(f"DB-IP: {data.get('error')}")
        if len(ips) == 1 and isinstance(data, dict) and "countryCode" in data:
            data = {ips[0]: data}                 # v3.29: about one address the answer comes as it is, not under that address
        return {ip: data[ip] for ip in ips if ip in data and isinstance(data.get(ip), dict) and "errorCode" not in data[ip]}
    except DBIPQuotaError: raise
    except PrimarySourceError: raise
    except requests.exceptions.RequestException as e: raise PrimarySourceError(f"DB-IP net: {e}")
    except Exception as e: raise PrimarySourceError(f"DB-IP: {e}")

def _q_ipinfo(ip, token):
    if not token: return None
    try: r = requests.get(f"https://ipinfo.io/{ip}?token={token}", timeout=5); return r.json() if r.status_code==200 else None
    except: return None

def _q_geojs(ip):
    try: r = requests.get(f"https://get.geojs.io/v1/ip/geo/{ip}.json", timeout=5); return r.json() if r.status_code==200 else None
    except: return None

def _q_ipapi(ip):
    try:
        r = requests.get(f"http://ip-api.com/json/{ip}", timeout=5)
        if r.status_code==200: d = r.json(); return d if d.get("status")=="success" else None
    except: pass
    return None


class GeolocationService:
    def __init__(self, dbip_key="", ipinfo_token=""):
        self.dbip_key = dbip_key; self.ipinfo_token = ipinfo_token
        self.cache = GeoCache(); self.stats = defaultdict(int)

    def process_ips(self, ips):
        all_ips = list(set(ips)); results = {}
        cached = self.cache.get_batch(all_ips)
        self.stats["cache_hits"] = len(cached); results.update(cached)
        uncached = [ip for ip in all_ips if ip not in cached]
        logger.info(f"📍 Cache: {len(cached)} hits, {len(uncached)} to fetch")
        if not uncached: return results

        # Try DB-IP, fall back gracefully on full failure
        try:
            dbip, failed_dbip = self._fetch_dbip(uncached)
        except Exception as e:
            logger.warning(f"  ⚠️  DB-IP fetch fully failed: {e}, using secondary sources only")
            dbip, failed_dbip = {}, set(uncached)

        ipinfo, geojs = self._fetch_secondary(uncached)
        disc_ips = [ip for ip in uncached if dbip.get(ip,{}).get("countryCode") and ipinfo.get(ip,{}).get("country") and dbip[ip]["countryCode"]!=ipinfo[ip]["country"]]
        ipapi = self._fetch_ipapi(disc_ips) if disc_ips else {}

        to_cache = []
        for ip in uncached:
            geo = self._build(ip, dbip.get(ip), ipinfo.get(ip), geojs.get(ip), ipapi.get(ip),
                              dbip_failed=(ip in failed_dbip))
            results[ip] = geo; to_cache.append(geo)
        self.cache.save_batch(to_cache)
        logger.info(f"💾 Cached {len(to_cache)} entries")
        if failed_dbip:
            logger.warning(f"  ⚠️  {len(failed_dbip)} IPs cached without DB-IP (short TTL=3d, will retry)")
        logger.info(f"📊 Geo: DB-IP={self.stats['dbip']}, IPInfo={self.stats['ipinfo']}, GeoJS={self.stats['geojs']}, ip-api={self.stats['ipapi']}, disc={self.stats['discrepancies']}")
        return results

    def _fetch_dbip(self, ips):
        """Fetch geolocation data from DB-IP. Returns (results_dict, failed_ips_set).

        Resilient: individual batch failures don't kill the whole fetch.
        On quota exhaustion: stops cleanly, returns what was collected.
        On transient failures (rate limits, network blips): collects failed IPs,
        retries once with smaller batches (size 20) before giving up.
        """
        if not self.dbip_key:
            logger.warning("⚠️  No DB-IP key")
            return {}, set(ips)

        batches = [ips[i:i+DBIP_BATCH_SIZE] for i in range(0, len(ips), DBIP_BATCH_SIZE)]
        logger.info(f"  📡 DB-IP: {len(ips)} IPs, {len(batches)} batches...")
        all_r = {}
        transient_failed = []  # IPs from batches that failed with non-quota errors
        quota_hit = False

        # Phase 1: regular batches of DBIP_BATCH_SIZE (100)
        for i, batch in enumerate(batches):
            if i > 0 and i % 10 == 0:
                logger.info(f"    DB-IP batch {i}/{len(batches)}...")
            if quota_hit:
                transient_failed.extend(batch)
                continue
            try:
                result = _q_dbip(batch, self.dbip_key)
                all_r.update(result)
                self.stats["dbip"] += len(batch)
                transient_failed.extend(ip for ip in batch if ip not in result)
            except DBIPQuotaError as e:
                logger.warning(f"  ⚠️  DB-IP quota exhausted, stopping further fetches: {e}")
                quota_hit = True
                transient_failed.extend(batch)
            except PrimarySourceError as e:
                logger.warning(f"  ⚠️  DB-IP batch {i+1}/{len(batches)} failed: {e}")
                transient_failed.extend(batch)
            if i < len(batches) - 1:
                time.sleep(0.2)

        # Phase 2: retry transient failures in smaller batches (only if quota not hit)
        failed_dbip = set()
        retry_ips = [ip for ip in transient_failed if ip not in all_r]
        if retry_ips and not quota_hit:
            retry_batches = [retry_ips[i:i+20] for i in range(0, len(retry_ips), 20)]
            logger.info(f"  🔁 DB-IP retry: {len(retry_ips)} IPs in {len(retry_batches)} batches (size 20)")
            recovered = 0
            for batch in retry_batches:
                if quota_hit:
                    failed_dbip.update(batch)
                    continue
                try:
                    result = _q_dbip(batch, self.dbip_key)
                    all_r.update(result)
                    self.stats["dbip"] += len(batch)
                    recovered += len(result)
                    # IPs in batch not returned by API are per-IP errors → fallback
                    missing = [ip for ip in batch if ip not in result]
                    failed_dbip.update(missing)
                except DBIPQuotaError as e:
                    logger.warning(f"  ⚠️  DB-IP quota hit during retry: {e}")
                    quota_hit = True
                    failed_dbip.update(batch)
                except PrimarySourceError as e:
                    logger.debug(f"  Retry batch failed: {e}")
                    failed_dbip.update(batch)
                time.sleep(0.3)
            if recovered:
                logger.info(f"  ✅ Retry recovered {recovered}/{len(retry_ips)} IPs")
            if failed_dbip:
                logger.warning(f"  ⚠️  {len(failed_dbip)} IPs failed DB-IP after retry, using secondary sources")
        elif quota_hit:
            # Quota hit during Phase 1: all unrecovered transient_failed go to fallback
            failed_dbip.update(retry_ips)

        logger.info(f"  ✅ DB-IP: {len(all_r)}/{len(ips)} fetched, {len(failed_dbip)} fallback to secondary")
        return all_r, failed_dbip

    def _fetch_secondary(self, ips):
        ir, gr = {}, {}
        logger.info(f"  📡 IPInfo+GeoJS: {len(ips)} IPs, {CONCURRENT_WORKERS} workers...")
        with ThreadPoolExecutor(max_workers=CONCURRENT_WORKERS) as ex:
            iff = {ex.submit(_q_ipinfo, ip, self.ipinfo_token): ip for ip in ips} if self.ipinfo_token else {}
            gf = {ex.submit(_q_geojs, ip): ip for ip in ips}
            for f in as_completed(iff):
                r = f.result()
                if r: ir[iff[f]] = r; self.stats["ipinfo"] += 1
            for f in as_completed(gf):
                r = f.result()
                if r: gr[gf[f]] = r; self.stats["geojs"] += 1
        logger.info(f"  ✅ IPInfo: {len(ir)}, GeoJS: {len(gr)}"); return ir, gr

    def _fetch_ipapi(self, ips):
        logger.info(f"  🔍 ip-api: {len(ips)} discrepancies...")
        results = {}
        for i, ip in enumerate(ips):
            if i>0 and i%40==0: logger.info(f"    ip-api pause ({i}/{len(ips)})..."); time.sleep(60)
            r = _q_ipapi(ip)
            if r: results[ip] = r; self.stats["ipapi"] += 1
        return results

    def _build(self, ip, dbip, ipinfo, geojs, ipapi, dbip_failed=False):
        geo = GeolocationData(ip=ip)
        if dbip: geo.sources["dbip"] = dbip
        if ipinfo: geo.sources["ipinfo"] = ipinfo
        if geojs: geo.sources["geojs"] = geojs
        if ipapi: geo.sources["ipapi"] = ipapi

        # Primary: DB-IP
        if dbip:
            geo.primary_source = "dbip"
            geo.country_code = dbip.get("countryCode", "??")
            geo.country = dbip.get("countryName", geo.country_code)
            geo.city = dbip.get("city", "Unknown"); geo.region = dbip.get("stateProv", "")
            geo.latitude = float(dbip.get("latitude",0) or 0)
            geo.longitude = float(dbip.get("longitude",0) or 0)
            geo.continent_code = dbip.get("continentCode", "")
            geo.continent_name = dbip.get("continentName", "")
            geo.isp = dbip.get("isp", "")
            asn_num = dbip.get("asNumber")
            geo.asn = f"AS{asn_num}" if asn_num else "N/A"
            geo.asn_number = int(asn_num) if asn_num else None
            geo.asn_name = dbip.get("asName", dbip.get("organization", dbip.get("isp", "Unknown")))
        elif ipinfo:
            geo.primary_source = "ipinfo"
            geo.country_code = ipinfo.get("country", "??")
            # IPInfo returns only a 2-letter country code (no full name/continent).
            # Fill them from our mapping so aggregation by country/continent works.
            geo.country = country_name_from_code(geo.country_code)
            geo.continent_code = continent_from_code(geo.country_code)
            geo.city = ipinfo.get("city", "Unknown"); geo.region = ipinfo.get("region", "")
            loc = ipinfo.get("loc", "").split(",")
            geo.latitude = float(loc[0]) if len(loc)>0 and loc[0] else 0.0
            geo.longitude = float(loc[1]) if len(loc)>1 and loc[1] else 0.0
            org_info = ipinfo.get("org", "")
            if org_info.startswith("AS"):
                parts = org_info.split(None, 1)
                geo.asn = parts[0] if parts else "N/A"
                geo.asn_name = parts[1] if len(parts)>1 else org_info
                try: geo.asn_number = int(parts[0].replace("AS",""))
                except: pass
            else:
                geo.asn_name = org_info or "Unknown"

        # Discrepancy
        countries = {}
        if dbip: countries["dbip"] = dbip.get("countryCode", "")
        if ipinfo: countries["ipinfo"] = ipinfo.get("country", "")
        if geojs: countries["geojs"] = geojs.get("country_code", "")
        if ipapi: countries["ipapi"] = ipapi.get("countryCode", "")
        countries = {k: v for k, v in countries.items() if v}

        if len(set(countries.values())) > 1:
            geo.discrepancy = True
            geo.discrepancy_details = ", ".join(f"{s}={c}" for s, c in countries.items())
            self.stats["discrepancies"] += 1
            # Build compact alternatives (only non-primary sources)
            alts = {}
            if ipinfo and geo.primary_source != "ipinfo":
                org = ipinfo.get("org", "")
                asn_alt = ""
                if org.startswith("AS"):
                    parts = org.split(None, 1)
                    asn_alt = parts[0] if parts else ""
                loc = ipinfo.get("loc", "").split(",")
                alts["ipinfo"] = {"country": ipinfo.get("country",""), "city": ipinfo.get("city",""),
                                   "region": ipinfo.get("region",""),
                                   "latitude": float(loc[0]) if len(loc)>0 and loc[0] else None,
                                   "longitude": float(loc[1]) if len(loc)>1 and loc[1] else None,
                                   "org": org, "asn": asn_alt}
            if geojs:
                alts["geojs"] = {"country": geojs.get("country_code",""), "city": geojs.get("city",""),
                                  "region": geojs.get("region",""),
                                  "latitude": float(geojs.get("latitude",0) or 0) or None,
                                  "longitude": float(geojs.get("longitude",0) or 0) or None,
                                  "org": geojs.get("organization_name",""), "asn": geojs.get("asn","")}
            if ipapi:
                alts["ipapi"] = {"country": ipapi.get("countryCode",""), "city": ipapi.get("city",""),
                                  "region": ipapi.get("regionName",""),
                                  "latitude": ipapi.get("lat"), "longitude": ipapi.get("lon"),
                                  "org": ipapi.get("org",""), "asn": ipapi.get("as","")}
            geo.discrepancy_alternatives = alts

        # Confidence + dynamic TTL
        uniq = len(set(countries.values())); nsrc = len(countries)
        if uniq <= 1 and nsrc >= 2:
            geo.confidence, base_ttl = "high", CACHE_TTL_HIGH; self.stats["high"] += 1
        elif uniq >= 3 or nsrc < 2:
            geo.confidence, base_ttl = "low", CACHE_TTL_LOW; self.stats["low"] += 1
        else:
            geo.confidence, base_ttl = "medium", DEFAULT_CACHE_DAYS; self.stats["medium"] += 1

        # TTL strategy:
        #  - all sources failed → 1 day (retry tomorrow)
        #  - DB-IP attempted but failed, secondary OK → 3 days (retry sooner, recover when API stable)
        #  - normal case → base_ttl ± jitter (avoid synchronized expiration of large batches)
        if not (dbip or ipinfo or geojs):
            geo.ttl_days = 1
        elif dbip_failed and not dbip:
            geo.ttl_days = DBIP_FAILED_DAYS
        else:
            jitter = random.randint(-3, 3) if base_ttl >= CACHE_TTL_HIGH else random.randint(-2, 2)
            geo.ttl_days = max(1, base_ttl + jitter)

        return geo


# ========================================================================
# GEO OVERRIDES
# ========================================================================

def load_dc_overrides(path):
    """v3.11: dc_overrides.yaml -> {"AS20326": {...}, "AS29802_Haarlem": {...}}.
    Default path is the file next to this script. Missing file = empty dict."""
    p = Path(path) if path else Path(__file__).resolve().parent / "dc_overrides.yaml"
    if not p.exists():
        logger.info(f"  dc_overrides: {p} not found, canonical ASN names from raw data only")
        return {}
    try:
        with open(p) as f:
            data = yaml.safe_load(f) or {}
        data = {k: v for k, v in data.items() if isinstance(k, str) and k.startswith("AS")}
        logger.info(f"  dc_overrides: {len(data)} entries from {p}")
        return data
    except Exception as e:
        logger.warning(f"⚠️  dc_overrides load failed ({e}); continuing without")
        return {}


def load_geo_overrides(path):
    """Load geo overrides from YAML. Returns dict {ip: override_entry}."""
    if not path or not os.path.exists(path): return {}
    if not HAS_YAML: return {}
    try:
        with open(path) as f:
            data = yaml.safe_load(f) or {}
        return {e["ip"]: e for e in data.get("overrides", []) if e.get("ip")}
    except Exception as e:
        logger.warning(f"⚠️  geo_overrides load: {e}"); return {}

def save_geo_overrides(path, overrides_dict):
    """Save geo overrides to YAML. Merges DZ auto + admin entries."""
    if not path or not HAS_YAML: return
    entries = sorted(overrides_dict.values(), key=lambda e: (e.get("source",""), e.get("ip","")))
    try:
        with open(path, 'w') as f:
            yaml.dump({"overrides": entries}, f, default_flow_style=False, allow_unicode=True, sort_keys=False)
        logger.info(f"  💾 Saved {len(entries)} geo overrides to {path}")
    except Exception as e:
        logger.warning(f"⚠️  geo_overrides save: {e}")

def distance_km(a, b):
    """Between two (latitude, longitude) points, along the surface."""
    (la1, lo1), (la2, lo2) = (map(math.radians, a), map(math.radians, b))
    x = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 12742 * math.asin(min(1.0, math.sqrt(x)))

LOCATION_BASIS = ("ping", "neighbours", "route", "only_site", "databases")      # the strongest first


def basis_of(geo):
    """v3.23: what a location rests on, one of LOCATION_BASIS."""
    return "ping" if geo.sources.get("_measured") else geo.sources.get("_basis", "databases")


def load_measured_locations(path):
    """v3.13.8: geo_measured.yaml -> [(network, entry)], the most specific network first."""
    try:
        with open(path) as f:
            rows = (yaml.safe_load(f) or {}).get("locations") or []
        return sorted(((ipaddress.ip_network(e["ip"]), e) for e in rows), key=lambda x: -x[0].prefixlen)
    except Exception as e:
        logger.warning(f"⚠️  measured locations: {e}"); return []

def generate_dz_overrides(dz_device_records):
    """Generate geo overrides from DZ device locations (protocol-verified)."""
    overrides = {}
    for rec in dz_device_records:
        if rec.ip_address and rec.dz_location:
            overrides[rec.ip_address] = {
                "ip": rec.ip_address,
                "city": rec.dz_location,
                "source": "doublezero-verified",
                "dz_device_name": rec.dz_device_name,
            }
    return overrides


# ========================================================================
# ENDPOINT LOADER
# ========================================================================

def load_endpoints(config_path, cluster, registry=None):
    """registry (v3.31): bam_registry.nodes(), for the entries that say with `registry` how the name of their node begins there."""
    if not os.path.exists(config_path):
        logger.warning(f"⚠️  Config not found: {config_path}"); return []
    if not HAS_YAML:
        logger.error("❌ PyYAML required"); return []
    with open(config_path) as f: config = yaml.safe_load(f)
    if not config: return []
    cluster_key = CLUSTER_YAML_MAP.get(cluster, cluster); eps = []
    for provider, cd in config.items():
        if not isinstance(cd, dict): continue
        cdata = cd.get(cluster_key, {})
        if not cdata: continue
        for service, locations in cdata.items():
            if not isinstance(locations, dict): continue
            for label, value in locations.items():
                # Support both simple "ip:port" and dict {ip: ..., bam_id: ...}
                bam_id = None; check = None; listed = None
                if isinstance(value, dict):
                    bam_id = value.get("bam_id")
                    check = value.get("check")  # v3.12: e.g. "tcp:50055" for BAM nodes without an API
                    listed = bam_registry.at(registry or {}, value["registry"]) if value.get("registry") else None
                    value = str(value.get("ip", ""))
                else:
                    value = str(value)
                if not value: continue
                if listed:
                    eps.append({"provider": provider, "service": service, "label": label, "ip": listed[0], "port": None, "source": value, "resolved_via": "registry",
                                "bam_id": bam_id, "check": f"tcp:{listed[1]}" if listed[1] else check})
                elif re.match(r'^\d+\.\d+\.\d+\.\d+', value):
                    ip, port = parse_ip_port(value)
                    eps.append({"provider": provider, "service": service, "label": label,
                                "ip": ip, "port": port, "source": value, "resolved_via": "direct",
                                "bam_id": bam_id, "check": check})
                else:
                    for rip in resolve_dns(value):
                        eps.append({"provider": provider, "service": service, "label": label,
                                    "ip": rip, "port": None, "source": value, "resolved_via": "dns",
                                    "bam_id": bam_id, "check": check})
    return _mark_shared(eps)


def _mark_shared(eps):
    """v3.18.1: names of several regions that all lead to the same addresses are one service behind them.
    Every region keeps one record, marked as shared."""
    names = defaultdict(lambda: defaultdict(set))
    for ep in eps:
        if ep["resolved_via"] == "dns":
            names[ep["provider"], ep["service"]][ep["label"]].add(ep["ip"])
    shared = {k for k, regions in names.items() if len(regions) > 1 and len({frozenset(ips) for ips in regions.values()}) == 1}
    out = []
    for ep in eps:
        k = (ep["provider"], ep["service"])
        ep["shared"] = k in shared
        if not ep["shared"] or ep["ip"] == min(names[k][ep["label"]]):
            out.append(ep)
    return out


# ========================================================================
# ANALYZER
# ========================================================================

class SolanaNetworkAnalyzer:
    def __init__(self, dbip_key="", ipinfo_token="", cluster="mainnet-beta", endpoints_config="endpoints.yaml",
                 rpc_url=None, geo_overrides_path=None, dc_overrides_path=None, data_dir=None, rpc_reserve=None):
        self.cluster = cluster
        self.data_dir = data_dir                 # v3.13: sonda_data dir (oracle index, pools cache)
        # v3.9: rpc_url is a single URL or an ordered list (primary first).
        # self.cluster_url is the ACTIVE URL and is updated on failover, so
        # every CLI call and JSON-RPC request in this run follows it.
        urls = rpc_url if isinstance(rpc_url, (list, tuple)) else ([rpc_url] if rpc_url else [])
        self.rpc_urls = [u for u in urls if u] or [CLUSTER_URLS.get(cluster, CLUSTER_URLS["mainnet-beta"])]
        self.cluster_url = self.rpc_urls[0]
        self.rpc_reserve = [u for u in rpc_reserve or [] if u not in self.rpc_urls]  # v3.14: see _pick_rpc
        self._rpc_dead = set()  # URLs that exhausted their budget in this run
        self._probe_slot = None  # v3.13.9: (url, slot) that answered the probe of this run
        self.geo_service = GeolocationService(dbip_key, ipinfo_token)
        self.api_cache = APICache()
        self.endpoints_config = endpoints_config
        self.geo_overrides_path = geo_overrides_path
        self.geo_overrides = {}
        self.dc_overrides = load_dc_overrides(dc_overrides_path)  # v3.11
        self.asn_names = {}                      # v3.11: {"AS20326": "TeraSwitch"}
        self.chain = None                        # v3.11: metrics.chain
        self.sol_usd = None                      # v3.29: metrics.sol_usd, mainnet
        self.client_unknown_codes = defaultdict(list)  # v3.11: {19785: [identity, ...]}
        self.vote_credits_max = None             # v3.13: best epoch_credits this cycle (ratio denominator)
        self.vote_credits_max_prev = None        # v3.13: best credits in the last completed epoch
        self._vote_epoch_credits = {}            # v3.13: {vote: [(epoch, earned), ...]} from getVoteAccounts
        self._oracle_index_cache = None          # v3.13: loaded once per run by _oracle_index
        self.pools_meta = None                   # v3.13 step 3: metrics.pools (mainnet, when the cache exists)
        self.sources = None                      # v3.18: metrics.sources
        self.pq_gates = {}                       # v3.18: gates of post-quantum signatures, see PQ_GATES
        self.pq_ready = {}                       # v3.21: the same names: how much stake has software for them
        self.upgrades = self.upgrades_doc = None  # v3.21: what is about to be switched on, and upgrades.json
        self.sfdp = None                         # v3.28: the delegation program of the Foundation, mainnet
        self.on_the_way = {}                     # v3.28: {"now" or "previous": (metrics, pairs)}, who leaves out whose votes
        self.gate_epochs = None                  # v3.21: {gate: the epoch in which it was opened, None = it waits}
        self.votes_doc = None                    # v3.13 step 7: vote_watch.py file of this cluster
        self.tickets_doc = None                  # v3.19: ticket_watch.py file of this cluster
        self.rewards_doc = None                  # v3.23: series/rewards.json, mainnet
        self.stake_sources = self.stake_sources_file = None   # v3.26: metrics.stake_sources and stake_sources.json, mainnet
        self.since = {}                          # v3.26: {vote account: (date, exact)}, geolocation.since
        self.commission_ahead = None             # v3.27: metrics.commission_ahead, mainnet
        self.earnings = None                     # v3.27: metrics.earnings, mainnet
        self.bam_subsidy = None                  # v3.30: metrics.bam_subsidy, mainnet
        self.tip_accounts = None                 # v3.31: metrics.tip_accounts, mainnet
        self.doublezero_pay = None               # v3.32: metrics.doublezero_pay, mainnet
        self.second, self.second_written = {}, None                 # v3.37: second_server.json
        self.second_servers = None               # v3.37: metrics.second_servers
        self.jito_check = None                   # v3.20: the rules of the Jito steward applied by us (mainnet)
        self.records: List[NodeInfo] = []
        self.all_ips: Set[str] = set()
        self.ip_to_records: Dict[str, List[NodeInfo]] = defaultdict(list)
        self.geo_data: Dict[str, GeolocationData] = {}
        self.geo_discrepancies = []
        self.validator_data = {}; self.trillium_data = {}; self.cluster_health = {}
        self.bam_nodes_api = []; self.bam_validators_api = {}; self.bam_ibrl_api = {}; self.ibrl_epoch = self.ibrl_behind = None
        self.bam_stake_api = {}; self.bam_api_available = False
        self.dz_multicast_groups = []
        self.dz_publishers_by_ip = {}     # client_ip -> [group_codes]
        self.dz_publishers_by_pubkey = {} # node_pubkey -> [group_codes]
        self.dz_network_health = {}       # device + link telemetry
        self.dz_contributors_data = []    # contributor list
        self.dz_malbec_available = False   # True if Malbec API responded
        self.dz_device_details = {}       # device_code -> {max_users, current_users, ...}
        self.rakurai_data = {}
        self.endpoint_records: List[NodeInfo] = []
        self.current_epoch = None; self.current_slot = None; self.epoch_completed_percent = None
        self.slots_in_epoch = None  # v6.3 — populated by _fetch_epoch, used by _fetch_features
        # v6.1: cluster identity and feature status (used for rollback detection
        # in timeseries and for frontend "pending features" display).
        self.genesis_hash = None
        self.genesis_cached = False  # v3.13 step 6: True = nobody answered, this is the last known hash
        self.features = None  # {total_count, active_count, pending_count, pending: [...]}
        self.consensus = None  # v3.10: {mode, simd_0326, feature_id, activation_slot, activation_epoch}
        self.slot_index = None  # v3.10: populated by _fetch_epoch, used for activation_epoch
        self.run_timestamp = datetime.now(timezone.utc).isoformat()
        self._check_config()

    def _check_config(self):
        try:
            r = subprocess.run(["solana","config","get"], capture_output=True, text=True, timeout=5)
            if r.returncode == 0:
                o = r.stdout
                cur = "testnet" if "testnet" in o else "devnet" if "devnet" in o else "mainnet-beta" if "mainnet" in o else "unknown"
                # Note: this used to be WARNING, but in our setup --rpc-url is always
                # passed explicitly (3 clusters analyzed from one host with testnet validator),
                # so CLI cluster mismatch is the normal case, not an issue. Demoted to debug
                # on 2026-04-30 to reduce noise.
                if cur != self.cluster: logger.debug(f"CLI cluster ({cur}) differs from --cluster ({self.cluster.upper()}); using --rpc-url override")
        except: pass
        rpc_note = f" (custom RPC)" if self.cluster_url not in CLUSTER_URLS.values() else ""
        chain = ""
        if len(self.rpc_urls) > 1:
            chain = f" (1/{len(self.rpc_urls)}, fallbacks: {', '.join(no_key(u) for u in self.rpc_urls[1:])})"
        logger.info(f"💡 Cluster: {self.cluster} | RPC: {no_key(self.cluster_url)}{rpc_note}{chain} | Run: {self.run_timestamp}")

    def fetch_all_data(self):
        logger.info("="*60); logger.info(f"🚀 Solana {self.cluster.upper()} Network Analysis"); logger.info("="*60)
        self._pick_rpc()  # v3.13 step 6
        if not self._fetch_gossip(): return False
        if not self._fetch_validators(): return False
        # v3.10: genesis hash first (it keys the validator-info cache per
        # chain), then on-chain validator-info on EVERY cluster as the primary
        # source of name/website/details/icon. Trillium (mainnet) runs after
        # it and only fills gaps.
        self._fetch_genesis_hash()
        self._find_hidden()          # v3.36: epochs/<cluster>/last_seen.json, non-critical
        self._fetch_validator_info()
        if self.cluster == "mainnet-beta": self._fetch_trillium()
        if self.cluster in DZ_CLUSTER_ENV: self._fetch_doublezero()  # v3.13 step 4: mainnet, testnet, alpenglow
        if self.cluster in DZ_CLUSTER_ENV: self._fetch_dz_multicast()  # v3.13 step 4
        if self.cluster == "mainnet-beta": self._fetch_bam()
        if self.cluster == "mainnet-beta": self._score_slots()    # v3.40
        if self.cluster == "mainnet-beta": self._fetch_rakurai()
        if self.cluster == "mainnet-beta": self._fetch_dz_health()
        if self.cluster == "mainnet-beta": self._fetch_dz_contributors()
        self._fetch_endpoints_from_config()
        if self.cluster == "mainnet-beta": self._create_bam_endpoints_from_api()
        self._check_endpoints_reachability()
        self._fetch_epoch()
        self._when_it_leads()       # v3.36: identity_next.from_epoch, non-critical
        self._fetch_vote_credits()  # v3.13: last completed epoch credits + ratios, non-critical
        self._fetch_validator_age()  # v3.13 step 2: JIP-25 age, non-critical
        self._attach_pool_ranks()    # v3.13 step 3: pools_cache.json, non-critical
        self._attach_votes()         # v3.13 step 7: watch/<cluster>_votes.json, non-critical
        self._attach_tickets()       # v3.19: watch/<cluster>_tickets.json, non-critical
        self._attach_tips()          # v3.31: watch/mainnet-beta_tips.json, non-critical
        self._attach_rewards()       # v3.23: series/rewards.json, non-critical
        self._attach_earnings()      # v3.27: epochs/mainnet-beta/earnings.json, non-critical
        self._attach_record()        # v3.16: epochs/<cluster>/record.json, non-critical
        self._settle_mev_commission()  # v3.19: epochs/mainnet-beta/commissions.json, non-critical
        self._attach_logos()         # v3.17: validator_logos/index.json, non-critical
        self._judge_sources()        # v3.18
        self._fetch_features()
        self._attach_upgrades()      # v3.21: upgrades.json, non-critical
        self._fetch_chain_vitals()  # v3.11, non-critical
        self._fetch_sol_usd()       # v3.29, non-critical
        # v3.10: BLS pubkeys on every cluster (VAT is active on mainnet and
        # testnet as well). Cached per vote account, see _fetch_bls_pubkeys.
        self._fetch_bls_pubkeys()
        self._read_second_servers()  # v3.37: epochs/<cluster>/second_server.json, non-critical
        try: self._process_geolocation()
        except DBIPQuotaError as e:
            logger.warning(f"⚠️  DB-IP quota exhausted: {e}, secondary sources used for new IPs")
        except PrimarySourceError as e:
            logger.warning(f"⚠️  DB-IP failed: {e}, secondary sources used")
        self._apply_geo_overrides()
        self._apply_measured_locations()  # v3.13.8
        self._canonicalize_asn_names()  # v3.11: one name per ASN, provider level
        self._attach_second_servers()  # v3.37
        self._pair_with_mainnet()      # v3.40, testnet only
        self._detect_co_hosted(); self._determine_version_status(); self._calculate_superminority()
        self._judge_validators()     # v3.16
        self._attach_stake_sources()  # v3.26, needs the places; non-critical
        self._attach_subsidy()       # v3.30: income/waiting.json, non-critical
        self._attach_doublezero_pay()  # v3.32: doublezero/now.json, non-critical
        self._attach_program()       # v3.28: the delegation program of the Foundation, needs the places too; non-critical
        self._attach_since()         # v3.26: epochs/<cluster>/since.json, non-critical
        self._attach_commission_ahead()  # v3.27: epochs/<cluster>/rates.json, non-critical
        return True

    def _pick_rpc(self):
        """v3.13 step 6: start from the first configured RPC that answers.

        The chain used to find out that its primary is dead only when the first
        critical call had spent its whole retry budget. One getSlot per URL costs
        a few seconds at most. URLs that did not answer are left out of failover
        for this run; the next cycle probes them again. When nobody answers the
        order stays as configured and the critical calls fail over as before.

        v3.14: the reserve (--rpc-reserve) comes after all configured URLs. A node
        from it joins the chain only for a run in which none of them answered, so
        it has no say in the cluster status as long as they work.
        """
        silent, chain = [], self.rpc_urls + self.rpc_reserve
        for url in chain if len(chain) > 1 else []:
            try:
                slot = self._rpc_json_url(url, "getSlot", [{"commitment": "processed"}], timeout=RPC_PROBE_TIMEOUT_S)
            except Exception:
                slot = None
            if not isinstance(slot, int) or slot <= 0:
                silent.append(url)
                continue
            self._probe_slot = (url, slot)
            if url not in self.rpc_urls:
                self.rpc_urls.append(url)
            if silent:
                self._rpc_dead.update(silent)
                self.cluster_url = url
                logger.warning(f"⚠️  RPC: {len(silent)} of {len(self.rpc_urls)} did not answer the probe "
                               f"({', '.join(no_key(u) for u in silent)}); this run uses {no_key(url)}")
            return

    def _rpc_cli(self, tail, desc, critical=False, timeout=RPC_TIMEOUT):
        """Run `solana --url <active RPC> <tail>` (v3.9).

        Non-critical calls behave exactly as before: bounded retries on the
        active URL, None on failure. Critical calls get a wall-clock budget
        per URL; when the active URL exhausts it, the next configured URL
        that has not failed yet becomes the active one for the REST OF THIS
        RUN (sticky failover), so validators, epoch, features and BLS all
        come from the same node as gossip. When every URL is burned we
        return None and the existing fetch_all_data() chain exits with
        EXIT_CRITICAL; the next scheduled cycle starts again from primary.
        """
        if not critical:
            return run_solana_cmd(["solana", "--url", self.cluster_url] + list(tail),
                                  timeout=timeout, desc=desc)
        budget = RPC_CRITICAL_BUDGET if len(self.rpc_urls) == 1 else RPC_URL_BUDGET
        while True:
            data = run_solana_cmd(["solana", "--url", self.cluster_url] + list(tail),
                                  timeout=timeout, desc=desc, critical=True, budget=budget)
            if data is not None:
                return data
            self._rpc_dead.add(self.cluster_url)
            alive = [u for u in self.rpc_urls if u not in self._rpc_dead]
            if not alive:
                logger.error(f"❌ {desc}: all {len(self.rpc_urls)} RPC URLs failed in this run")
                return None
            logger.warning(f"🔁 RPC failover ({desc}): {no_key(self.cluster_url)} -> {no_key(alive[0])}")
            self.cluster_url = alive[0]

    def _fetch_gossip(self):
        logger.info("📡 Fetching gossip...")
        data = self._rpc_cli(["gossip","--output","json"], desc="gossip", critical=True)
        if data is None: logger.error("❌ Gossip unavailable"); return False
        for e in data:
            ip = e.get("ipAddress")
            if ip:
                node = NodeInfo(identity_pubkey=e["identityPubkey"], ip_address=ip,
                    gossip_port=e.get("gossipPort"), tpu_port=e.get("tpuPort"),
                    tpu_quic_port=e.get("tpuQuicPort"), rpc_port=port_of(e.get("rpcHost")),
                    version=e.get("version"), feature_set=e.get("featureSet"),
                    is_rpc=e.get("rpcHost") is not None)
                if node.is_rpc: node.role = "rpc"
                self.records.append(node); self.all_ips.add(ip); self.ip_to_records[ip].append(node)
        logger.info(f"✅ {len(self.records)} gossip nodes")
        multi = 0
        for ip, nodes in self.ip_to_records.items():
            if len(nodes)>1:
                for n in nodes: n.is_multi_ip=True; n.multi_ip_count=len(nodes); multi+=1
        if multi: logger.info(f"⚠️  {multi} sharing IPs")
        return True

    def _fetch_validators(self):
        logger.info("🔍 Fetching validators...")
        data = self._rpc_cli(["validators","--output","json"], desc="validators", critical=True)
        if data is None: logger.error("❌ Validators unavailable"); return False
        ts = data.get("totalActiveStake", 0)
        self.cluster_health = {
            "total_active_stake": ts, "total_current_stake": data.get("totalCurrentStake",0),
            "total_delinquent_stake": data.get("totalDelinquentStake",0),
            "delinquent_stake_percent": round(data.get("totalDelinquentStake",0)/ts*100, 2) if ts else 0,
            "average_skip_rate": data.get("averageSkipRate"),
            "average_stake_weighted_skip_rate": data.get("averageStakeWeightedSkipRate"),
            "stake_by_version": data.get("stakeByVersion", {}),
        }
        validators = data.get("validators", []); logger.info(f"✅ {len(validators)} validators")
        for val in validators:
            pk = val["identityPubkey"]; self.validator_data[pk] = val
            commission = _parse_commission(val)
            client_id = normalize_client_id(val.get("clientId"))  # v6.x: CLI 4.1.0+ clientId, Unknown(N) codes mapped to names
            raw_cid = val.get("clientId")
            um = re.match(r"^Unknown\((\d+)\)$", str(raw_cid or ""))
            if um and int(um.group(1)) not in CLIENT_ID_BY_CODE:
                self.client_unknown_codes[int(um.group(1))].append(pk)
            found = False
            for rec in self.records:
                if rec.identity_pubkey == pk:
                    found = True; rec.role = "validator"; rec.is_validator = True
                    rec.vote_account = val.get("voteAccountPubkey"); rec.commission = commission
                    rec.epoch_credits = val.get("epochCredits")
                    if client_id: rec.client_type = client_id
                    rec.client_id_raw = raw_cid  # v3.11
                    rec.activated_stake_lamports = val.get("activatedStake",0)
                    rec.delinquent = val.get("delinquent", False); rec.skip_rate = val.get("skipRate",0)
                    rec.version = val.get("version", rec.version)
                    if ts>0: rec.stake_percentage = rec.activated_stake_lamports/ts*100
                    break
            if not found:
                dl = val.get("delinquent", False)
                off = NodeInfo(identity_pubkey=pk, role="validator-inactive" if dl else "validator-hidden",
                    is_validator=True, is_offline=True, delinquent=dl,
                    vote_account=val.get("voteAccountPubkey"), commission=commission,
                    epoch_credits=val.get("epochCredits"), activated_stake_lamports=val.get("activatedStake",0),
                    skip_rate=val.get("skipRate",0), version=val.get("version"),
                    client_type=client_id, client_id_raw=raw_cid)  # v3.11.1: raw code on offline validators too
                if ts>0: off.stake_percentage = off.activated_stake_lamports/ts*100
                self.records.append(off)
        return True

    def _find_hidden(self):
        """v3.36: whoever votes, or has a vote account, without being in gossip, from last_seen.json (epochs.py, at the start of every epoch).
        An operator who changes the identity writes the new one into the vote account first, and the server goes on under the old one until the
        network wants its blocks from the new one, one or two epochs later. So if the identity of before is in gossip and nobody else has it,
        then this is the server. Who votes and is not in gossip at all, for a minute or for a day, keeps the last known place."""
        hidden = [r for r in self.records if r.is_validator and r.is_offline and r.vote_account]
        if not hidden or not self.data_dir:
            return
        try:
            with open(os.path.join(self.data_dir, "epochs", self.cluster, "last_seen.json")) as f:
                doc = json.load(f)
            if self.genesis_hash and doc["meta"]["genesis"] != self.genesis_hash:
                return
            try:
                with open(os.path.join(self.data_dir, "epochs", self.cluster, "moved.json")) as f:
                    moved = json.load(f)                                  # who has moved in this epoch, see _attach_since()
            except (OSError, ValueError):
                moved = {}
            nodes, found, kept = {r.identity_pubkey: r for r in self.records if not r.is_validator}, 0, 0
            for r in hidden:
                identity, address, client, version, epoch = doc["validators"].get(r.vote_account) or [None] * 5
                if epoch is None or doc["meta"]["to_epoch"] - epoch > LAST_SEEN_EPOCHS:
                    continue
                if r.vote_account in moved:
                    address, epoch = moved[r.vote_account][0], doc["meta"]["to_epoch"]
                node = nodes.pop(identity, None)
                if node:
                    r.identity_next = {"identity": r.identity_pubkey, "from_epoch": None}
                    for k in ("identity_pubkey", "ip_address", "gossip_port", "tpu_port", "tpu_quic_port", "rpc_port", "version", "feature_set", "is_rpc", "is_multi_ip", "multi_ip_count"):
                        setattr(r, k, getattr(node, k))
                    r.role, r.is_offline, found = "validator", False, found + 1
                    self.records = [x for x in self.records if x is not node]
                    self.ip_to_records[r.ip_address] = [r if x is node else x for x in self.ip_to_records[r.ip_address]]
                elif address and not r.delinquent:
                    r.ip_address, r.seen_epoch, kept = address, epoch, kept + 1
                    r.version = version or r.version
                    self.all_ips.add(address); self.ip_to_records[address].append(r)
                else:
                    continue
                if client and r.client_type in (None, "Unknown"):
                    r.client_type = client
            if found or kept:
                logger.info(f"🔎 Not in gossip: {found} still run under the identity of before, {kept} keep their last known place")
        except FileNotFoundError:
            return
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Not in gossip: {type(e).__name__}: {e}")

    def _leads(self, slot, identity):
        """Does this identity lead in the epoch of this slot?"""
        try:
            found = self._rpc_json("getLeaderSchedule", [slot, {"identity": identity}])
        except RuntimeError as e:
            if "not in the leader schedule" in str(e):
                return False
            raise
        if found is None:
            raise RuntimeError("getLeaderSchedule: this epoch is not known")
        return bool(found)

    def _when_it_leads(self):
        """v3.36: identity_next.from_epoch, the first epoch in which the network wants the blocks from the identity that the vote account names. Who
        leads in an epoch is fixed when the one before it begins, so this one and the next say it; None for a validator that leads in neither."""
        changing = [r for r in self.records if r.identity_next]
        if not changing or None in (self.current_epoch, self.current_slot, self.slot_index, self.slots_in_epoch):
            return
        now, start = self.current_epoch, self.current_slot - self.slot_index
        for r in changing:
            new, key = r.identity_next["identity"], f"{self.cluster}:{r.vote_account}"
            known = self.api_cache.get("identity_next", key, 10**9) or {}
            if known.get("identity") != new or known.get("epoch") != now or known.get("from") is None and time.time() - known["at"] > NEXT_AGAIN_S:
                known = {"identity": new, "epoch": now, "from": None, "at": time.time()}
                try:
                    known["from"] = now if self._leads(start, new) else now + 1 if self._leads(start + self.slots_in_epoch, new) else now + 2 if self._leads(start + self.slots_in_epoch, r.identity_pubkey) else None
                except Exception as e:
                    logger.info(f"  🔎 leaders: {str(e)[:120]}")
                self.api_cache.set("identity_next", key, known)
            r.identity_next["from_epoch"] = known["from"]

    def _accounts(self, addresses, size=100):
        """v3.22: {address: (owner, data)} of the accounts that exist. size: how many at a time, public nodes give only ten."""
        out = {}
        for i in range(0, len(addresses), size):
            part = addresses[i:i + size]
            for x, acc in zip(part, self._rpc_json("getMultipleAccounts", [part, {"encoding": "base64"}], timeout=30)["value"]):
                if acc:
                    out[x] = acc["owner"], base64.b64decode(acc["data"][0])
        return out

    def _validator_infos(self, key):
        """v3.22: the list of read_validator_info() of this chain. One scan of the Config program gives everything, but Agave
        5.0 has no scans. Then the accounts that we know are read by address, for the validators of this run, and new ones are
        looked for in the latest transactions of the program: there are a few of them in a week. What cannot be read stays."""
        old = self.api_cache.get("validator_info", key, 10**9) or []
        try:
            rows = self._rpc_json("getProgramAccounts", [CONFIG_PROGRAM, {"encoding": "base64"}], timeout=30)
            infos = [x for x in (read_validator_info(r["pubkey"], base64.b64decode(r["account"]["data"][0])) for r in rows) if x]
            if not infos:
                raise RuntimeError("no validator-info in the answer")
            return infos
        except Exception as e:
            logger.info(f"  📝 validator-info by address: {str(e)[:120]}")
        here, known = {r.identity_pubkey for r in self.records}, {e["infoPubkey"]: e for e in old if e.get("infoPubkey")}

        def refresh(addresses, size):
            got = self._accounts(addresses, size)
            for a in addresses:
                info = read_validator_info(a, got[a][1]) if a in got and got[a][0] == CONFIG_PROGRAM else None
                if info:
                    known[a] = info
                elif a not in got:
                    known.pop(a, None)                              # closed
        try:
            last, new = (self.api_cache.get("validator_info_tx", key, 10**9) or {}).get("last"), []
            seen = self._rpc_json("getSignaturesForAddress", [CONFIG_PROGRAM, {"limit": 100, **({"until": last} if last else {})}])
            for s in seen[::-1][:INFO_TX_PER_RUN]:                  # the oldest one first, the rest in the next run
                tx = None if s.get("err") else self._rpc_json("getTransaction", [s["signature"], {"encoding": "json", "maxSupportedTransactionVersion": 2}])
                new += [a for a in tx["transaction"]["message"]["accountKeys"] if a not in new] if tx else []
                last = s["signature"]
            refresh(new, 10)
            if last:
                self.api_cache.set("validator_info_tx", key, {"last": last})
        except Exception as e:
            logger.info(f"  📝 no news about validator-info: {str(e)[:120]}")
        try:
            refresh([a for a, e in known.items() if e.get("identityPubkey") in here], 100)     # not worth 65 calls to a node that gives ten
        except Exception as e:
            logger.info(f"  📝 validator-info: {str(e)[:120]}; the last copy is used")
        return list(known.values())

    def _fetch_validator_info(self):
        logger.info("📝 Fetching validator-info...")
        # v3.10: the cache key carries the genesis hash so a regenesis (new
        # validator-info accounts on a new chain) refreshes immediately.
        vi_key = f"{self.cluster}:{(self.genesis_hash or 'nogenesis')[:8]}"
        data = self.api_cache.get("validator_info", vi_key, API_TTL["validator_info"])
        if data is None:
            data = self._validator_infos(vi_key)
            if not data: logger.warning("⚠️  validator-info unavailable"); return
            self.api_cache.set("validator_info", vi_key, data)     # also when it is the last copy: the next try in a quarter of an hour
        else:
            logger.info("  📦 validator-info from cache")
        c = 0
        for entry in data:
            pk = entry.get("identityPubkey"); info = entry.get("info",{})
            if pk and info:
                for rec in self.records:
                    if rec.identity_pubkey == pk or (rec.identity_next or {}).get("identity") == pk:
                        # v6.3: use defensive 'if not X' for all fields to
                        # avoid overwriting with None when a later source
                        # would have provided a real value, and to be
                        # consistent across all fields (previously details
                        # and icon_url overwrote unconditionally).
                        if not rec.name: rec.name = info.get("name")
                        if not rec.website: rec.website = info.get("website")
                        if not rec.details: rec.details = info.get("details")
                        if not rec.icon_url: rec.icon_url = info.get("iconUrl")
                        c += 1; break
        logger.info(f"✅ {c} validator-info applied")

    def _fetch_trillium(self):
        logger.info("📈 Fetching Trillium...")
        try:
            raw = self.api_cache.get("trillium", "validators", API_TTL["trillium"])
            if raw is None:
                r = requests.get("https://api.trillium.so/validator_rewards", timeout=10)
                if r.status_code != 200: logger.warning(f"⚠️  Trillium HTTP {r.status_code}"); return
                raw = r.json()
                self.api_cache.set("trillium", "validators", raw)
            else:
                logger.info("  📦 Trillium from cache")
            for v in raw:
                pk = v.get("identity_pubkey")
                if pk: self.trillium_data[pk] = v
            upd = 0; gap_name = 0; gap_icon = 0
            for rec in self.records:
                td = self.trillium_data.get(rec.identity_pubkey)
                if td:
                    # Trillium returns a truncated vote_account (e.g. 'HZKop...BSpEc')
                    # as a placeholder when a validator has no real name. Reject
                    # those — keep name null so frontend handles it, rather than
                    # showing a useless truncated key. (v6.x bugfix)
                    # v3.10: on-chain validator-info (applied before this) is the
                    # primary source. Trillium only fills gaps, i.e. validators
                    # that never published validator-info, and we count those.
                    td_name = td.get("name")
                    if not rec.name and td_name and not is_truncated_pubkey(td_name, rec.vote_account, rec.identity_pubkey):
                        rec.name = td_name; gap_name += 1
                    # client_type comes from RPC clientId (Helius gives canonical
                    # names like "HarmonicAgave"; official RPC gives "Unknown(N)"
                    # which our normalizer maps to the same canonical). Only fall
                    # back to Trillium if RPC didn't provide one — and normalize
                    # Trillium's "Name (N)" format too, so client_type stays
                    # canonical regardless of source.
                    if not rec.client_type:
                        rec.client_type = normalize_client_id(td.get("client_type"))
                    rec.mev_commission = td.get("mev_commission")
                    rec.is_sfdp = td.get("is_sfdp")
                    rec.sfdp_state = td.get("sfdp_state")
                    if not rec.icon_url and td.get("icon_url"):
                        rec.icon_url = td.get("icon_url"); gap_icon += 1
                    if not rec.website and td.get("website"): rec.website = td.get("website")
                    rec.testnet_pubkey = td.get("testnet_pubkey")
                    try:
                        if td.get("median_vote_latency") is not None: rec.median_vote_latency = float(td["median_vote_latency"])
                    except (ValueError,TypeError): pass
                    try:
                        if td.get("mean_vote_latency") is not None: rec.mean_vote_latency = round(float(td["mean_vote_latency"]), 3)  # v3.13
                    except (ValueError,TypeError): pass
                    try:
                        if td.get("slot_duration_median") is not None: rec.slot_duration_median = float(td["slot_duration_median"])
                    except (ValueError,TypeError): pass
                    upd += 1
            logger.info(f"✅ Trillium: {upd} updated (gap-filled name: {gap_name}, icon: {gap_icon})")
        except Exception as e: logger.warning(f"⚠️  Trillium: {e}")

    def _dz_source_mark(self, kind, fetched_at=None):
        """v3.13 step 4: remember the weakest DZ data source used this run."""
        order = {"malbec": 0, "malbec-stale": 1, "cli": 2}
        cur = getattr(self, "dz_source", None)
        if cur is None or order.get(kind, 3) > order.get(cur, 0):
            self.dz_source = kind
        if fetched_at:
            age = int(time.time() - fetched_at)
            self.dz_source_age_s = max(getattr(self, "dz_source_age_s", 0) or 0, age)

    def _dz_ask(self, path, dz_env, params=None):
        """v3.19: a request to the DoubleZero API, None when it has failed. After a failure nothing is asked for
        DZ_PAUSE_S: an API that hangs would cost every run a minute or more for every list."""
        if self.api_cache.get("dz_pause", dz_env, DZ_PAUSE_S) is not None:
            return None
        data = _fetch_malbec_paginated(path, params)
        if data is None:
            self.api_cache.set("dz_pause", dz_env, path)
        else:
            self.dz_malbec_available = True
        return data

    def _dz_cached_or_fetch(self, slot, dz_env, path, params, cli_args, label):
        """v3.13 step 4: Malbec first (fresh cache, then API), then the last good
        Malbec answer of any age, then the CLI. CLI answers never land in the
        Malbec cache slot. Returns the list (possibly empty)."""
        data = self.api_cache.get(slot, dz_env, API_TTL[slot])
        if data is not None:
            logger.info(f"  📦 DZ {label} from cache")
            self.dz_malbec_available = True      # only answers of the API get into this cache
            self._dz_source_mark("malbec")
            return data
        data = self._dz_ask(path, dz_env, params)
        if data:
            self.api_cache.set(slot, dz_env, data)
            self._dz_source_mark("malbec")
            return data
        stale = self.api_cache.get(slot, dz_env, 10**9)
        if stale is not None and not _dz_is_cli_format(stale):
            logger.warning(f"  ♻️  Malbec down, using the last good {label} answer")
            self._dz_source_mark("malbec-stale", self.api_cache.fetched_at(slot, dz_env))
            return stale
        try:
            r = subprocess.run(["doublezero", "--env", dz_env] + cli_args + ["--json"],
                               capture_output=True, text=True, timeout=30)
            if r.returncode == 0:
                try: data = json.loads(r.stdout)
                except Exception: data = []
                self.api_cache.set(slot + "_cli", dz_env, data)
                self._dz_source_mark("cli")
                return data
            logger.warning(f"  ⚠️  DZ {label} CLI rc={r.returncode}")
        except FileNotFoundError:
            logger.warning("  ⚠️  doublezero CLI not found")
        except Exception as e:
            logger.warning(f"  ⚠️  DZ {label} CLI: {e}")
        self._dz_source_mark("cli")
        return []

    def _fetch_doublezero(self):
        logger.info("🔌 Fetching DoubleZero...")
        dz_env = DZ_CLUSTER_ENV.get(self.cluster, "mainnet-beta")
        malbec_params = {"env": dz_env} if dz_env != "mainnet-beta" else None
        self.dz_source = None; self.dz_source_age_s = None
        self.dz_match_stats = None  # v3.13e: metrics.doublezero.matching

        # === METROS (map metro_code → metro_name, needed for devices API) ===
        metros = self.api_cache.get("dz_metros", dz_env, API_TTL["dz_metros"])
        if metros is None:
            metros = self._dz_ask("metros", dz_env, malbec_params)
            if metros:
                self.api_cache.set("dz_metros", dz_env, metros)
        metros = metros or self.api_cache.get("dz_metros", dz_env, 10**9) or []
        metro_names = {m.get("code", ""): m.get("name", "") for m in metros}

        # === DEVICES (Malbec API primary, CLI fallback) ===
        devices = self._dz_cached_or_fetch("dz_devices", dz_env, "devices", malbec_params,
                                           ["device", "list"], "devices")  # v3.13 step 4

        if devices:
            logger.info(f"✅ {len(devices)} DZ devices")
            for d in devices:
                ip = d.get("public_ip")
                if not ip: continue
                self.all_ips.add(ip)
                mc = d.get("metro_code", "")
                loc = d.get("metro_name") or metro_names.get(mc, "") or d.get("location_name", "")
                code = d.get("code", "")
                self.records.append(NodeInfo(
                    identity_pubkey=d.get("pk", d.get("account", "")), ip_address=ip, role="dz-device",
                    is_dz_device=True, dz_connected=True,
                    dz_device_account=d.get("pk", d.get("account")),
                    dz_device_name=code,
                    dz_location=loc,
                    dz_exchange=d.get("exchange_name"),
                    dz_metro_code=mc,
                    dz_contributor=d.get("contributor_code"),
                ))
                # Store device capacity/traffic details for export
                if code:
                    self.dz_device_details[code] = {
                        "device_type": d.get("device_type"),
                        "max_users": d.get("max_users"),
                        "current_users": d.get("current_users"),
                        "in_bps": d.get("in_bps"),
                        "out_bps": d.get("out_bps"),
                        "validator_count": d.get("validator_count"),
                        "stake_sol": d.get("stake_sol"),
                    }

        # === USERS (Malbec API primary, CLI fallback) ===
        users = self._dz_cached_or_fetch("dz_users", dz_env, "users", malbec_params,
                                         ["user", "list"], "users")  # v3.13 step 4
        users = _dz_normalize_users(users)

        if users:
            logger.info(f"✅ {len(users)} DZ users")
            self._dz_match_users(users, metro_names, dz_env)  # v3.13e: per-cluster policy

        # === Auto-generate geo overrides from DZ devices ===
        # v3.13 step 4: only the mainnet run writes them (testnet devices are a
        # different set, alpenglow sees the same devices as mainnet)
        if self.geo_overrides_path and self.cluster == "mainnet-beta":
            dz_devices = [r for r in self.records if r.is_dz_device]
            existing = load_geo_overrides(self.geo_overrides_path)
            admin_entries = {ip: e for ip, e in existing.items() if e.get("source") != "doublezero-verified"}
            # v3.40.1: when nobody has answered, the places of the devices stay as they are, the file was emptied before
            dz_overrides = generate_dz_overrides(dz_devices) if dz_devices else {ip: e for ip, e in existing.items() if ip not in admin_entries}
            merged = {**dz_overrides, **admin_entries}
            if merged != existing:
                save_geo_overrides(self.geo_overrides_path, merged)
            self.geo_overrides = merged
            logger.info(f"  🗺️  Geo overrides: {len(dz_overrides)} DZ + {len(admin_entries)} admin")

    def _dz_tenant_map(self, dz_env):
        """v3.13e: {user account: {tenant, owner, client_ip, kind}} from
        `doublezero user list --json`, cached for DZ_TENANT_MAP_TTL_S per DZ
        environment. Used when the Malbec rows carry no tenant. {} when the
        CLI is unavailable (then tenants stay unknown)."""
        cached = self.api_cache.get("dz_tenants", dz_env, DZ_TENANT_MAP_TTL_S)
        if cached is not None:
            return cached
        tmap = {}
        try:
            r = subprocess.run(["doublezero", "--env", dz_env, "user", "list", "--json"],
                               capture_output=True, text=True, timeout=60)
            if r.returncode == 0:
                for u in json.loads(r.stdout) or []:
                    if not isinstance(u, dict):
                        continue
                    acc = u.get("account") or u.get("pk")
                    if acc:
                        tmap[acc] = {"tenant": (u.get("tenant") or "").strip() or None,
                                     "owner": u.get("owner") or u.get("owner_pubkey") or u.get("owner_pk") or u.get("user_payer") or None,
                                     "client_ip": u.get("client_ip"),
                                     "kind": str(u.get("user_type") or "").lower()}
                self.api_cache.set("dz_tenants", dz_env, tmap)
                logger.info(f"  🏷  DZ tenant map from CLI: {len(tmap)} users")
            else:
                logger.warning(f"  ⚠️  DZ tenant map: CLI rc={r.returncode}")
        except FileNotFoundError:
            logger.warning("  ⚠️  DZ tenant map: doublezero CLI not found")
        except Exception as e:
            logger.warning(f"  ⚠️  DZ tenant map: {e}")
        return tmap

    def _dz_match_users(self, users, metro_names, dz_env):
        """v3.13e: map DZ users onto records with a per-cluster policy.

        mainnet-beta and testnet match by client_ip as before; mainnet ignores
        users of the alpenglow-test tenant (an alpenglow node on the same
        machine is not this validator's connection).
        alpenglow-community: alpenglow nodes join DZ mainnet with their
        alpenglow identity as DoubleZero ID, so a user counts only when its
        owner is the record's identity, or when it belongs to the
        alpenglow-test tenant and sits on the record's IP. Users of other
        tenants on the same IP (a mainnet validator's connection) are ignored.
        Tenants come from the rows (CLI) or from the cached CLI map.
        """
        policy = "owner" if self.cluster == "alpenglow-community" else "ip"
        stats = {"policy": policy, "users": len(users), "tenant_source": None,
                 "by_ip": 0, "by_owner": 0, "excluded_tenant": 0, "tenant_unknown": 0}
        if self.cluster in ("mainnet-beta", "alpenglow-community"):
            missing = [u for u in users if "tenant" not in u]
            if not missing:
                stats["tenant_source"] = "rows"
            else:
                tmap = self._dz_tenant_map(dz_env)
                if tmap:
                    by_ipkind = {(t.get("client_ip"), t.get("kind")): t for t in tmap.values() if t.get("client_ip")}
                    hit = 0
                    for u in missing:
                        t = tmap.get(u.get("pk") or u.get("account") or "")
                        if t is None:
                            t = by_ipkind.get((u.get("client_ip"), str(u.get("kind") or "").lower()))
                        if t:
                            u["tenant"] = t.get("tenant")
                            if not u.get("owner_pubkey") and t.get("owner"):
                                u["owner_pubkey"] = t["owner"]
                            hit += 1
                    stats["tenant_source"] = "cli" if hit else None
                    stats["tenant_map_hits"] = hit
        by_ip = defaultdict(list)
        by_owner = defaultdict(list)
        for u in users:
            tenant = u.get("tenant") or None
            if self.cluster == "mainnet-beta" and tenant == DZ_ALPENGLOW_TENANT:
                stats["excluded_tenant"] += 1; continue
            if "tenant" not in u:                # v3.19: a row that says "none" is not unknown
                stats["tenant_unknown"] += 1
            cip = u.get("client_ip")
            if cip:
                by_ip[cip].append(u)
            owner = u.get("owner_pubkey")
            if owner:
                by_owner[owner].append(u)
            # Old-style CLI fallback (no user_type column): accesspass regex
            if not u.get("kind") and u.get("accesspass"):
                m = re.search(r'SolanaValidator: \(([^)]+)\)', u.get("accesspass", ""))
                if m:
                    for rec in self.records:
                        if rec.identity_pubkey == m.group(1):
                            rec.dz_connected = True
                            rec.dz_device_name = rec.dz_device_name or u.get("device_name", "")
                            rec.dz_location = rec.dz_location or u.get("location_name", "")

        # v3.13 step 4: when Malbec is down the CLI rows carry the groups a user
        # publishes to; keep them so dz_multicast_publisher survives. v3.13e:
        # same tenant policy; on alpenglow keyed by owner (node pubkey), not IP.
        if not self.dz_malbec_available:
            for u in users:
                codes = u.get("_cli_publishers") or []
                if not codes:
                    continue
                if self.cluster == "mainnet-beta" and (u.get("tenant") or None) == DZ_ALPENGLOW_TENANT:
                    continue
                if policy == "owner":
                    key, store = u.get("owner_pubkey"), self.dz_publishers_by_pubkey
                else:
                    key, store = u.get("client_ip"), self.dz_publishers_by_ip
                if not key:
                    continue
                store.setdefault(key, [])
                for code in codes:
                    if code not in store[key]:
                        store[key].append(code)

        for rec in self.records:
            if rec.is_dz_device:
                continue
            if policy == "owner":
                cands = list(by_owner.get(rec.identity_pubkey, []))
                matched_by = "owner" if cands else None
                if rec.ip_address:
                    for u in by_ip.get(rec.ip_address, []):
                        if (u.get("tenant") or None) == DZ_ALPENGLOW_TENANT and u not in cands:
                            cands.append(u); matched_by = matched_by or "ip"
            else:
                if not rec.ip_address:
                    continue
                cands = by_ip.get(rec.ip_address, [])
                matched_by = "ip" if cands else None
            if not cands:
                continue
            rec.dz_connected = True
            kinds = {"ibrl" if u["kind"].startswith("ibrl") else u["kind"] for u in cands if u.get("kind")}   # v3.19: ibrl_with_allocated_ip
            if "ibrl" in kinds and "multicast" in kinds:
                rec.dz_connection_type = "ibrl+multicast"
            elif "multicast" in kinds:
                rec.dz_connection_type = "multicast"
            elif "ibrl" in kinds:
                rec.dz_connection_type = "ibrl"
            first = cands[0]
            if not rec.dz_device_name:
                rec.dz_device_name = first.get("device_code") or first.get("device_name") or ""
            mc = first.get("metro_code", "") or ""
            mn = first.get("metro_name") or metro_names.get(mc, "") or first.get("location_name", "") or ""
            if not rec.dz_location: rec.dz_location = mn
            if not rec.dz_metro_code: rec.dz_metro_code = mc
            tenants = sorted({u.get("tenant") for u in cands if u.get("tenant")})
            rec.dz_tenant = tenants[0] if tenants else None
            stats["by_" + matched_by] += 1
        self.dz_match_stats = stats
        logger.info(f"  🔗 DZ users matched: {stats['by_ip']} by ip, {stats['by_owner']} by owner "
                    f"(policy {policy}, tenants from {stats['tenant_source'] or 'nowhere'}, "
                    f"{stats['excluded_tenant']} excluded as {DZ_ALPENGLOW_TENANT}, {stats['tenant_unknown']} unknown)")

    def _fetch_dz_multicast(self):
        """Multicast groups of DoubleZero and the validators that publish into them."""
        logger.info("📡 Fetching DZ multicast...")
        if self.cluster not in DZ_CLUSTER_ENV:
            logger.info("  ⏭️  DZ multicast skipped (no DZ environment for this cluster)")
            return
        dz_env = DZ_CLUSTER_ENV[self.cluster]
        params = {"env": dz_env} if dz_env != "mainnet-beta" else None
        try:
            groups = self.api_cache.get("dz_groups", dz_env, API_TTL["dz_groups"])
            if groups is not None:
                logger.info("  📦 DZ multicast from cache")
            else:
                groups = self._dz_ask("multicast-groups", dz_env, params)
                if groups:
                    self.api_cache.set("dz_groups", dz_env, groups)
                else:                            # the last good answer keeps its own time (until v3.19 it got a new one with every failure)
                    groups = self.api_cache.get("dz_groups", dz_env, 10**9)
                    if groups:
                        logger.warning("  ♻️  Malbec down, using the last good multicast groups answer")
                        self._dz_source_mark("malbec-stale", self.api_cache.fetched_at("dz_groups", dz_env))
                    else:
                        groups = self._dz_groups_from_cli(dz_env)
            self.dz_multicast_groups = sorted(groups or [], key=lambda g: g.get("code") or "")
            logger.info(f"✅ {len(self.dz_multicast_groups)} DZ multicast groups")
            self._map_dz_publishers(self._dz_publisher_lists(dz_env, params))
        except Exception as e:
            logger.warning(f"⚠️  DZ multicast: {e}"); self.dz_multicast_groups = []

    def _dz_groups_from_cli(self, dz_env):
        """The groups when the API has never answered."""
        try:
            r = subprocess.run(["doublezero", "--env", dz_env, "multicast", "group", "list", "--json"],
                               capture_output=True, text=True, timeout=30)
            if r.returncode == 0:
                try: return json.loads(r.stdout)
                except Exception: return self._parse_dz_multicast_table(r.stdout)
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"  ⚠️  DZ multicast CLI: {e}")
        return []

    def _dz_publisher_lists(self, dz_env, params):
        """v3.19: {group: [{client_ip, node_pubkey}]}, from the cache and a few requests, see DZ_LIST_S. Clusters that share
        an environment share the lists; the one with the name of the environment asks."""
        now = time.time()
        lists = self.api_cache.get("dz_lists", dz_env, 10**9) or {}
        size = {g["code"]: (g.get("publisher_count") or 0) for g in self.dz_multicast_groups if g.get("code") and g.get("pk")}
        pks = {g["code"]: g["pk"] for g in self.dz_multicast_groups if g.get("code") and g.get("pk")}
        if self.cluster == dz_env and self.api_cache.get("dz_pause", dz_env, DZ_PAUSE_S) is None:
            due = []
            for code in (c for c, n in size.items() if n):
                known = lists.get(code) or {}
                wait = DZ_OTHER_LIST_S if known.get("at") and not known.get("validators") else DZ_LIST_S
                if now - max(known.get("at", 0), known.get("tried", 0)) >= wait:
                    due.append((-known.get("validators", 0), "at" in known, -size[code], code))
            due = [d[-1] for d in sorted(due)[:DZ_LISTS_AT_ONCE]]      # with validators first, then never seen, then the larger ones

            def ask(code):
                return _fetch_malbec_paginated(f"multicast-groups/{pks[code]}/members", {"tab": "publishers", **(params or {})},
                                               timeout=DZ_LIST_TIMEOUT, delays=(0,))

            if due:
                with ThreadPoolExecutor(len(due)) as pool:
                    answers = dict(zip(due, pool.map(ask, due)))
                for code, members in answers.items():
                    if members is None:
                        lists.setdefault(code, {})["tried"] = now
                    else:
                        lists[code] = {"at": now, "validators": sum(bool(m.get("node_pubkey")) for m in members),
                                       "members": [{"client_ip": m.get("client_ip") or "", "node_pubkey": m.get("node_pubkey") or ""} for m in members]}
                lists = {code: known for code, known in lists.items() if code in size}
                self.api_cache.set("dz_lists", dz_env, lists)
                failed = [code for code, members in answers.items() if members is None]
                logger.info(f"    📡 publishers of {len(due) - len(failed)} groups in {time.time() - now:.0f}s" + (f", no answer for {', '.join(failed)}" if failed else ""))
        return {code: known["members"] for code, known in lists.items() if known.get("members") and size.get(code) and now - known["at"] < DZ_LIST_KEPT_S}

    def _map_dz_publishers(self, publishers_data):
        """Marks the validators that publish into a group."""
        # Build lookup maps: IP -> groups, pubkey -> groups
        for code, pubs in publishers_data.items():
            for p in pubs:
                cip = p.get("client_ip", "")
                npk = p.get("node_pubkey", "")
                if cip:
                    if cip not in self.dz_publishers_by_ip: self.dz_publishers_by_ip[cip] = []
                    if code not in self.dz_publishers_by_ip[cip]: self.dz_publishers_by_ip[cip].append(code)
                if npk:
                    if npk not in self.dz_publishers_by_pubkey: self.dz_publishers_by_pubkey[npk] = []
                    if code not in self.dz_publishers_by_pubkey[npk]: self.dz_publishers_by_pubkey[npk].append(code)

        # Map publishers to validator records
        pub_matched = 0
        for rec in self.records:
            if not rec.is_validator: continue
            groups = set()
            # Match by identity pubkey (node_pubkey in publisher data)
            if rec.identity_pubkey in self.dz_publishers_by_pubkey:
                groups.update(self.dz_publishers_by_pubkey[rec.identity_pubkey])
            # Match by IP as fallback; not on alpenglow (v3.13e): the IP's
            # publisher is usually a mainnet validator on the same machine
            if self.cluster != "alpenglow-community" and rec.ip_address and rec.ip_address in self.dz_publishers_by_ip:
                groups.update(self.dz_publishers_by_ip[rec.ip_address])
            if groups:
                rec.dz_multicast_publisher = True
                rec.dz_multicast_groups = sorted(groups)
                pub_matched += 1
                # Ensure connection type reflects multicast
                if rec.dz_connection_type == "ibrl":
                    rec.dz_connection_type = "ibrl+multicast"
                elif not rec.dz_connection_type:
                    rec.dz_connection_type = "multicast"

        total_pubs = sum(len(v) for v in publishers_data.values())
        logger.info(f"  ✅ DZ publishers: {total_pubs} total, {pub_matched} validators matched")

    @staticmethod
    def _parse_dz_multicast_table(text):
        """Parse table output from doublezero multicast group list."""
        groups = []; lines = text.strip().split('\n')
        for line in lines[1:]:  # Skip header
            parts = [p.strip() for p in line.split('|')]
            if len(parts) >= 7:
                try:
                    groups.append({
                        "account": parts[0], "code": parts[1], "multicast_ip": parts[2],
                        "max_bandwidth": parts[3], "publishers": int(parts[4]),
                        "subscribers": int(parts[5]), "status": parts[6],
                        "owner": parts[7] if len(parts) > 7 else "",
                    })
                except (ValueError, IndexError): continue
        return groups

    def _fetch_bam(self):
        """Fetch BAM data from explorer.bam.dev API (4 endpoints)."""
        logger.info("🎯 Fetching BAM...")

        def _bam_get(path, desc):
            for attempt in range(BAM_API_RETRIES):
                try:
                    r = requests.get(f"{BAM_API_BASE}{path}", timeout=BAM_API_TIMEOUT)
                    if r.status_code == 200:
                        return r.json()
                    logger.warning(f"  ⚠️  BAM {desc} HTTP {r.status_code}")
                except requests.exceptions.RequestException as e:
                    if attempt < BAM_API_RETRIES - 1:
                        logger.warning(f"  ⚠️  BAM {desc} retry ({attempt+1}): {e}")
                        time.sleep(1)
                    else:
                        logger.warning(f"  ⚠️  BAM {desc} failed: {e}")
                except Exception as e:
                    logger.warning(f"  ⚠️  BAM {desc} error: {e}")
            return None

        # 1. /nodes — list of BAM nodes with stats
        nodes = self.api_cache.get("bam_nodes", "default", API_TTL["bam_nodes"])
        if nodes is None:
            nodes = _bam_get("/nodes", "nodes")
            if nodes is not None: self.api_cache.set("bam_nodes", "default", nodes)
        else: logger.info("  📦 BAM nodes from cache")
        if nodes is not None:
            self.bam_nodes_api = nodes
            self.bam_api_available = True
            logger.info(f"  ✅ BAM nodes: {len(nodes)}")
        else:
            logger.warning("  ⚠️  BAM API unavailable, skipping BAM data")
            return

        # 2. /validators — validator→bam_node mapping
        validators = self.api_cache.get("bam_validators", "default", API_TTL["bam_validators"])
        if validators is None:
            validators = _bam_get("/validators", "validators")
            if validators: self.api_cache.set("bam_validators", "default", validators)
        else: logger.info("  📦 BAM validators from cache")
        if validators:
            for v in validators:
                pk = v.get("validator_pubkey")
                if pk:
                    self.bam_validators_api[pk] = v
            logger.info(f"  ✅ BAM validators: {len(self.bam_validators_api)}")

        # 3. /ibrl_slot_time: how long validators hold their leader slots (v3.14.2).
        # The per-block score of /ibrl_validators ended with TowerBFT at epoch 1063.
        def _scores(d):
            rows = d.get("data") if isinstance(d, dict) else None
            return isinstance(rows, list) and bool(rows) and isinstance(d.get("epoch"), int)
        ibrl_data = self.api_cache.get("bam_ibrl_slot_time", "default", API_TTL["bam_ibrl"])
        if ibrl_data is None:
            ibrl_data = _bam_get("/ibrl_slot_time", "IBRL")
            if _scores(ibrl_data):
                self.api_cache.set("bam_ibrl_slot_time", "default", ibrl_data)
            else:                             # the last good answer; how old it may be is decided by its epoch
                ibrl_data = self.api_cache.get("bam_ibrl_slot_time", "default", 10 ** 9)
        if _scores(ibrl_data):
            self.ibrl_epoch = ibrl_data["epoch"]
            self.bam_ibrl_api = {v["identity"]: v for v in ibrl_data["data"] if v.get("identity")}
            logger.info(f"  ✅ IBRL scores: {len(self.bam_ibrl_api)} of epoch {self.ibrl_epoch}")

        # 4. /bam_stake — total BAM stake
        stake_data = self.api_cache.get("bam_stake", "default", API_TTL["bam_stake"])
        if stake_data is None:
            stake_data = _bam_get("/bam_stake", "stake")
            if stake_data: self.api_cache.set("bam_stake", "default", stake_data)
        else: logger.info("  📦 BAM stake from cache")
        if stake_data:
            self.bam_stake_api = stake_data
            pct = stake_data.get("bam_stake_percentage", 0)
            logger.info(f"  ✅ BAM stake: {pct:.1f}%")

        # Apply BAM data to validator records
        bam_applied = 0
        for rec in self.records:
            if not rec.is_validator:
                continue
            # BAM node connection
            bam_v = self.bam_validators_api.get(rec.identity_pubkey)
            if bam_v:
                rec.bam_node = bam_v.get("bam_node_connection")
                # Find region from nodes API
                for n in self.bam_nodes_api:
                    if n.get("bam_node") == rec.bam_node:
                        # v3.11: the API's region now equals the node name;
                        # derive the IATA code the same way endpoints do
                        reg = str(n.get("region") or "")
                        node = str(rec.bam_node or "")
                        src = node if "-mainnet-" in node else reg
                        rec.bam_region = src.split("-mainnet-")[0] if "-mainnet-" in src else (reg or None)
                        break
                bam_applied += 1
            # IBRL scores (independent of BAM connection)
            ibrl_v = self.bam_ibrl_api.get(rec.identity_pubkey)
            if ibrl_v:
                rec.ibrl = {**{k: round(v, 2) if isinstance(v, float) else v for k, v in ((k, ibrl_v.get(k)) for k in IBRL_FIELDS)}, "source": "bam"}

        logger.info(f"  ✅ BAM applied: {bam_applied} validators, IBRL: {len(self.bam_ibrl_api)}")

    def _fetch_rakurai(self):
        """Fetch Rakurai validator data from API."""
        logger.info("⚡ Fetching Rakurai...")
        try:
            data = self.api_cache.get("rakurai", "overview", API_TTL["rakurai"])
            if data is None:
                r = requests.get(f"{RAKURAI_API_BASE}/validators/overview", timeout=RAKURAI_API_TIMEOUT)
                if r.status_code != 200:
                    logger.warning(f"  ⚠️  Rakurai HTTP {r.status_code}"); return
                data = r.json()
                self.api_cache.set("rakurai", "overview", data)
            else:
                logger.info("  📦 Rakurai from cache")

            validators = data.get("validators", [])
            rak_applied = 0
            for v in validators:
                pk = v.get("identity")
                if pk:
                    self.rakurai_data[pk] = v
                    for rec in self.records:
                        if rec.identity_pubkey == pk:
                            rec.is_rakurai = True; rak_applied += 1; break
            logger.info(f"  ✅ Rakurai: {len(validators)} validators, {rak_applied} matched")
        except Exception as e:
            logger.warning(f"  ⚠️  Rakurai: {e}")

    def _fetch_dz_health(self):
        """Fetch DZ network health: device telemetry + link telemetry."""
        logger.info("🏥 Fetching DZ network health...")
        health = {}
        try:
            # Device telemetry
            dev_telem = self.api_cache.get("dz_health_devices", "mainnet", API_TTL["dz_health_devices"])
            if dev_telem is not None:
                logger.info("  📦 DZ device health from cache")
            else:
                dev_telem = _fetch_dz_health_api("current-device-telemetry", "mainnet")
                if dev_telem is not None:
                    self.api_cache.set("dz_health_devices", "mainnet", dev_telem)

            if dev_telem:
                reporting = [d for d in dev_telem if d.get("status") == "reporting"]
                no_telem = [d for d in dev_telem if d.get("status") != "reporting"]
                health["devices_total"] = len(dev_telem)
                health["devices_reporting"] = len(reporting)
                health["devices_no_telemetry"] = len(no_telem)
                if no_telem:
                    health["devices_issues"] = [
                        {"device_id": d.get("device_id"), "location": d.get("location"), "status": d.get("status")}
                        for d in no_telem
                    ]

            # Link telemetry
            link_telem = self.api_cache.get("dz_health_links", "mainnet", API_TTL["dz_health_links"])
            if link_telem is not None:
                logger.info("  📦 DZ link health from cache")
            else:
                link_telem = _fetch_dz_health_api("current-link-telemetry", "mainnet")
                if link_telem is not None:
                    self.api_cache.set("dz_health_links", "mainnet", link_telem)

            if link_telem:
                healthy = [l for l in link_telem if l.get("quality_status") == "healthy"]
                degraded = [l for l in link_telem if l.get("quality_status") not in ("healthy", "unavailable") and l.get("quality_status")]
                unavail = [l for l in link_telem if l.get("quality_status") == "unavailable"]
                health["links_total"] = len(link_telem)
                health["links_healthy"] = len(healthy)
                health["links_degraded"] = len(degraded)
                health["links_unavailable"] = len(unavail)
                issues = [l for l in link_telem if l.get("quality_status") in ("unavailable",) or (l.get("packet_loss") or 0) > 0]
                if issues:
                    health["link_issues"] = [
                        {"link": l.get("link_name"), "source_target": l.get("source_target"),
                         "contributor": l.get("contributor_name"), "quality": l.get("quality_status"),
                         "rtt_ms": round(l.get("rtt_ms", 0), 2), "packet_loss": l.get("packet_loss", 0)}
                        for l in issues[:20]  # cap at 20 issues
                    ]

            if health:
                self.dz_network_health = health
                dev_info = f"devices: {health.get('devices_reporting', '?')}/{health.get('devices_total', '?')}" if "devices_total" in health else ""
                link_info = f"links: {health.get('links_healthy', '?')}/{health.get('links_total', '?')} healthy" if "links_total" in health else ""
                parts = [p for p in [dev_info, link_info] if p]
                logger.info(f"  ✅ DZ health: {', '.join(parts)}")
            else:
                logger.info("  ℹ️  DZ health: no telemetry data available")

        except Exception as e:
            logger.warning(f"  ⚠️  DZ health: {e}")

    def _fetch_dz_contributors(self):
        """Fetch DZ infrastructure contributors with bandwidth details."""
        try:
            contribs = self.api_cache.get("dz_contributors", "mainnet", API_TTL["dz_contributors"])
            if contribs is not None:
                logger.info("  📦 DZ contributors from cache")
            else:
                contribs = self._dz_ask("contributors", "mainnet-beta")
                if not contribs:
                    contribs = self.api_cache.get("dz_contributors", "mainnet", 10**9)
                else:
                    # Enrich with detail data (bandwidth) — parallel fetch
                    def _fetch_detail(c):
                        pk = c.get("pk", "")
                        if not pk: return c
                        detail = _fetch_malbec_single(f"contributors/{pk}")
                        if detail:
                            c["in_bps"] = detail.get("in_bps")
                            c["out_bps"] = detail.get("out_bps")
                            c["user_count"] = detail.get("user_count")
                        return c
                    with ThreadPoolExecutor(max_workers=min(len(contribs), 7)) as ex:
                        list(ex.map(_fetch_detail, contribs))
                    self.api_cache.set("dz_contributors", "mainnet", contribs)
            if contribs:
                self.dz_contributors_data = contribs
                logger.info(f"  ✅ DZ contributors: {len(contribs)}")
        except Exception as e:
            logger.warning(f"  ⚠️  DZ contributors: {e}")

    def _fetch_endpoints_from_config(self):
        logger.info(f"🔗 Loading endpoints from {self.endpoints_config}...")
        eps = load_endpoints(self.endpoints_config, self.cluster, bam_registry.nodes(self.cluster, self.api_cache) if self.cluster == "testnet" else None)
        if not eps: logger.info("  No endpoints"); return
        c = 0
        for ep in eps:
            role = f"{ep['provider']}-{ep['service']}"
            name = f"{ep['provider']}-{ep['service']}-{ep['label']}"
            node = NodeInfo(identity_pubkey=ep['ip'], ip_address=ep['ip'], role=role, name=name,
                endpoint_provider=ep['provider'], endpoint_service=ep['service'],
                endpoint_label=ep['label'], endpoint_port=ep.get('port'),
                endpoint_bam_id=ep.get('bam_id'), endpoint_check=ep.get('check'),
                endpoint_shared=ep['shared'], is_jito=(ep['provider']=='jito'), _ep_source=ep.get('source',''))
            if not ep['shared']: self.all_ips.add(ep['ip'])
            self.records.append(node); self.endpoint_records.append(node); c+=1
        logger.info(f"✅ {c} endpoints loaded")

    def _create_bam_endpoints_from_api(self):
        """Create BAM endpoint records dynamically from BAM API data.

        BAM nodes auto-rotate names frequently (e.g. '-1-tee' becomes '-2-tee',
        new regions appear, old ones disappear). Hardcoding them in
        endpoints.yaml led to constant false 'missing from API' and 'new BAM
        node' warnings.

        Instead we treat /api/v1/nodes as the source of truth: every entry
        becomes an endpoint record with role 'jito-bam' and reachability
        derived directly from connected_validators count. The bam_node field
        is the unique ID (region is unstable — Jito sometimes sets it to a
        short alias, sometimes to the bam_node name itself).

        Applies to mainnet only. Testnet BAM stays in endpoints.yaml as
        there is no public BAM API for testnet.
        """
        if not self.bam_api_available or not self.bam_nodes_api:
            logger.info("🎯 BAM endpoints: API unavailable, skipping")
            return

        logger.info(f"🎯 Creating BAM endpoints from API ({len(self.bam_nodes_api)} nodes)...")
        created, registry = 0, bam_registry.nodes(self.cluster, self.api_cache)
        for n in self.bam_nodes_api:
            bam_id = n.get("bam_node", "")
            region = n.get("region", "")
            connected = n.get("connected_validators", 0)
            if not bam_id:
                continue

            # Derive region_short from bam_node name for DNS resolution.
            # Pattern: "{region_short}-mainnet-bam-{N}-tee" → region_short
            # Examples seen: amsterdam, dublin, dallas, frankfurt, london, lax,
            # ny, pittsburgh, slc, singapore, tokyo.
            # DNS endpoint: {region_short}.mainnet.bam.jito.wtf
            region_short = bam_id.split("-mainnet-")[0] if "-mainnet-" in bam_id else (region or bam_id)
            dns_host = f"{region_short}.mainnet.bam.jito.wtf"
            # v3.31: the registry knows the address; a node that it does not list (the test nodes of Jito) stands where its region does
            ips = [registry[bam_id][0]] if bam_id in registry else resolve_dns(dns_host) or [w[0] for w in [bam_registry.at(registry, region_short)] if w]
            ip = ips[0] if ips else dns_host

            # Reachability: connected_validators > 0 → True, 0 → None (probe
            # state, node might be warming up). Disappearance from API is
            # detected separately by timeseries.py (missing_cycles logic).
            if connected > 0:
                reachable = True
            else:
                reachable = None
                logger.info(f"  ⚠️  BAM {bam_id}: 0 connected validators (probe state)")

            node = NodeInfo(
                identity_pubkey=bam_id,  # use bam_node as unique identity
                ip_address=ip,
                role="jito-bam",
                name=f"jito-bam-{bam_id}",  # unique across tee rotations (bam_id includes -N-tee suffix)
                endpoint_provider="jito",
                endpoint_service="bam",
                endpoint_label=region_short,  # short label (e.g. "amsterdam") for UI
                endpoint_port=None,
                endpoint_bam_id=bam_id,
                endpoint_reachable=reachable,
                is_jito=True,
                _ep_source="bam-api",
            )
            if ips:
                self.all_ips.add(ip)
            self.records.append(node)
            self.endpoint_records.append(node)
            created += 1
        logger.info(f"  ✅ BAM endpoints: {created} created from API")

    def _check_endpoints_reachability(self):
        if not self.endpoint_records: return
        logger.info(f"🔍 Checking reachability for {len(self.endpoint_records)} endpoints...")

        # BAM endpoints from mainnet BAM API are created by
        # _create_bam_endpoints_from_api() with reachability already set.
        # We skip them here; everything else (including testnet BAM from
        # endpoints.yaml) goes through TCP/HTTPS check below.
        already_checked = [n for n in self.endpoint_records if n._ep_source == "bam-api"]
        other_eps = [n for n in self.endpoint_records if n._ep_source != "bam-api"]

        # Non-BAM endpoints: TCP/HTTP check
        with ThreadPoolExecutor(max_workers=min(CONCURRENT_WORKERS, 10)) as ex:
            futures = {}
            for node in other_eps:
                method = EP_CHECK_METHOD.get(node.endpoint_service, "https")
                if node.endpoint_service == "entrypoint" and node.endpoint_port:
                    method = f"tcp:{node.endpoint_port}"  # v3.12: gossip port from endpoints.yaml (Alpenglow uses 8000)
                if node.endpoint_check:
                    method = node.endpoint_check  # v3.12: explicit check from endpoints.yaml wins (testnet/alpenglow BAM: tcp:50055)
                f = ex.submit(check_endpoint, node.ip_address, node.endpoint_port, node._ep_source, method)
                futures[f] = node
                time.sleep(EP_CHECK_COOLDOWN)

            for f in as_completed(futures):
                node = futures[f]
                try: node.endpoint_reachable = f.result()
                except Exception as e:
                    logger.warning(f"  Check error {node.ip_address}: {e}"); node.endpoint_reachable = False

        reach = sum(1 for n in self.endpoint_records if n.endpoint_reachable is True)
        unreach = sum(1 for n in self.endpoint_records if n.endpoint_reachable is False)
        unverif = sum(1 for n in self.endpoint_records if n.endpoint_reachable is None)
        logger.info(f"✅ Endpoints: {reach} reachable, {unreach} unreachable, {unverif} unverifiable")

        for n in self.endpoint_records:
            if n.endpoint_reachable is False:
                logger.warning(f"  ❌ Unreachable: {n.name} ({n.ip_address}:{n.endpoint_port or 'https'})")

    def _fetch_epoch(self):
        logger.info("📅 Fetching epoch...")
        data = self._rpc_cli(["epoch-info","--output","json"], desc="epoch", critical=True)
        if data:
            self.current_epoch = data.get("epoch"); self.current_slot = data.get("absoluteSlot")
            si, se = data.get("slotIndex",0), data.get("slotsInEpoch",432000)
            self.slot_index = si  # v3.10 — for activation_epoch in _derive_consensus
            self.slots_in_epoch = se  # v6.3 — for activation_slot → epoch conversion in _fetch_features
            self.epoch_completed_percent = (si/se*100) if se else 0
            logger.info(f"✅ Epoch: {self.current_epoch}, Slot: {self.current_slot}, {self.epoch_completed_percent:.1f}%")

    def _fetch_vote_credits(self):
        """v3.13: vote credit ratios on every cluster (non-critical).

        vote_credits_ratio = the validator's credits in the current epoch
        divided by the best validator's credits this cycle. It is noisy in the
        first hour of an epoch and converges after; the *_prev pair is the
        same number for the last completed epoch and is stable for a whole
        epoch. Same definition as the Jito steward's vote_credits_ratio.

        Credits per epoch come from one getVoteAccounts call: epochCredits is
        [[epoch, credits, previous_credits], ...] for the last five epochs.
        The current-epoch value from that call is preferred over the CLI's
        epochCredits, which repeats the last voted epoch for a validator that
        has not voted yet in this one. On any RPC error the ratios of the
        current epoch fall back to epoch_credits and the *_prev fields stay
        null for this cycle.
        """
        vals = [r for r in self.records if r.is_validator and r.vote_account]
        if not vals or self.current_epoch is None:
            return
        cur_epoch = self.current_epoch
        prev_epoch = cur_epoch - 1
        cur, prev = {}, {}
        try:
            res = self._rpc_json("getVoteAccounts", [], timeout=60) or {}
            for lst in (res.get("current") or [], res.get("delinquent") or []):
                for va in lst:
                    vote = va.get("votePubkey")
                    hist = va.get("epochCredits") or []
                    if not vote or not hist:
                        continue
                    c = p = 0
                    per_epoch = []
                    for entry in hist:
                        if len(entry) < 3:
                            continue
                        earned = max(0, int(entry[1]) - int(entry[2]))
                        per_epoch.append((int(entry[0]), earned))
                        if entry[0] == cur_epoch:
                            c = earned
                        elif entry[0] == prev_epoch:
                            p = earned
                    cur[vote] = c; prev[vote] = p
                    self._vote_epoch_credits[vote] = sorted(per_epoch)  # v3.13 step 2: age ledger input
        except Exception as e:
            logger.warning(f"⚠️  getVoteAccounts (vote credits): {e}; prev-epoch ratios null this cycle")
        for r in vals:
            if r.vote_account in prev:
                r.epoch_credits_prev = prev[r.vote_account]
        cur_credits = {r.vote_account: (cur.get(r.vote_account) if r.vote_account in cur else r.epoch_credits) for r in vals}
        cur_max = max((v or 0) for v in cur_credits.values())
        prev_max = max((r.epoch_credits_prev or 0) for r in vals)
        self.vote_credits_max = cur_max or None
        self.vote_credits_max_prev = prev_max or None
        for r in vals:
            cc = cur_credits.get(r.vote_account)
            if cur_max and cc is not None:
                r.vote_credits_ratio = round(cc / cur_max, 4)
            if prev_max and r.epoch_credits_prev is not None:
                r.vote_credits_ratio_prev = round(r.epoch_credits_prev / prev_max, 4)
        logger.info(f"🗳  Vote credits: max {cur_max} in epoch {cur_epoch}, {prev_max} in epoch {prev_epoch}; "
                    f"{len(cur)} vote accounts from RPC, {sum(1 for r in vals if r.epoch_credits_prev is not None)}/{len(vals)} matched")

    def _oracle_index(self):
        """v3.13: Jito age oracle index (mainnet), loaded once per run; {} when absent."""
        if self._oracle_index_cache is not None:
            return self._oracle_index_cache
        self._oracle_index_cache = {}
        if self.cluster == "mainnet-beta" and self.data_dir:
            path = os.path.join(self.data_dir, AGE_ORACLE_INDEX_FILE)
            try:
                self._oracle_index_cache = vage.load_oracle_index(path)
                logger.info(f"  📖 age oracle index: {len(self._oracle_index_cache)} vote accounts")
            except FileNotFoundError:
                logger.warning(f"⚠️  age oracle index missing ({path}); first_seen_epoch of old validators "
                               f"stays null until it is built (validator_age.py --build-oracle-index)")
            except Exception as e:
                logger.warning(f"⚠️  age oracle index unreadable: {e}")
        return self._oracle_index_cache

    def _age_key(self, chain, vote):
        return f"{self.cluster}:{chain}:{vote}"

    def _fetch_validator_age(self):
        """v3.13 step 2: validator age = epochs with non-zero vote credits (JIP-25).

        Cached per (cluster, genesis, vote account) in api_cache source "age":
        {first, count, as_of, method, sources}. Each cycle a cached number is
        first advanced with this cycle's getVoteAccounts credits (free); a
        source is asked only when nothing is cached yet or the gap cannot be
        covered, within a per-cycle budget:
          mainnet    ValidatorHistory header slice (6 bytes, 100 accounts per
                     call, at most once per validator per epoch); full account
                     once for validators the oracle does not know (first
                     epoch) or whose header is not initialised (Jito recipe);
                     vote state floor when there is no history account
          testnet    svt.one per-epoch history, once per validator
          devnet, alpenglow  jsonParsed vote state (up to 64 epochs) as a floor
        Validators not reached this cycle keep their stale value or stay null.
        """
        if vage is None:
            logger.warning("⚠️  validator_age.py not found next to the analyzer; age fields stay null")
            return
        vals = [r for r in self.records if r.is_validator and r.vote_account]
        if not vals or self.current_epoch is None:
            return
        cur = self.current_epoch; done = cur - 1
        chain = (self.genesis_hash or "nogenesis")[:8]
        t0 = time.monotonic()
        rpc_ok = bool(self._vote_epoch_credits)
        by_vote = {r.vote_account: r for r in vals}
        entries = {}
        pending = []
        cached = advanced = 0
        for r in vals:
            vote = r.vote_account
            e = self.api_cache.get("age", self._age_key(chain, vote), 10**9)
            if e is not None and e.get("as_of", -1) >= done:
                entries[vote] = e; cached += 1
                # v3.13b1: mainnet record with age but no first epoch yet (young
                # validator, ring read deferred by the per-cycle cap): keep it
                # pending for the ring read, once per epoch
                if (self.cluster == "mainnet-beta" and e.get("count") is not None and e.get("first") is None
                        and e.get("method") == "jip25" and e.get("first_checked_epoch") != cur):
                    pending.append(vote)
                continue
            if e is not None and e.get("count") is None and e.get("hdr_epoch") == cur:
                entries[vote] = e; cached += 1  # v3.13 step 4: "no data" marker, retry next epoch
                continue
            if e is not None and e.get("count") is not None and self.cluster != "mainnet-beta":
                if not rpc_ok:
                    entries[vote] = e; cached += 1  # keep the stale value, no vote data this cycle
                    continue
                e2 = vage.advance_ledger(e, self._vote_epoch_credits.get(vote), done)
                if e2 is not None:
                    entries[vote] = e2; advanced += 1
                    self.api_cache.set("age", self._age_key(chain, vote), e2)
                    continue
            entries[vote] = e
            pending.append(vote)

        def budget_left():
            return time.monotonic() - t0 < AGE_FETCH_BUDGET_S

        fetched = errors = deferred = 0
        if pending:
            if self.cluster == "mainnet-beta":
                fetched, errors, deferred = self._age_mainnet(pending, entries, done, cur, chain, budget_left)
            elif self.cluster == "testnet":
                fetched, errors, deferred = self._age_testnet(pending, entries, by_vote, done, cur, chain, budget_left)
            else:
                fetched, errors, deferred = self._age_vote_state(pending, entries, done, cur, chain, budget_left)
        have = 0
        for vote, e in entries.items():
            if not e or e.get("count") is None:
                continue  # nothing known, or a v3.13b1 "no data this epoch" marker
            r = by_vote[vote]
            count = e.get("count")
            # v3.13 step 4: a count above the epoch span is a data duplicate; clamp
            if count is not None and e.get("first") is not None and e.get("as_of") is not None:
                span = int(e["as_of"]) - int(e["first"]) + 1
                if count > span:
                    clamped = getattr(self, "_age_clamped", 0) + 1; self._age_clamped = clamped
                    count = span
            r.first_seen_epoch = e.get("first"); r.age_epochs = count
            r.age_as_of_epoch = e.get("as_of"); r.age_method = e.get("method")
            r.age_sources = list(e.get("sources") or []); have += 1
        logger.info(f"🎂 Validator age: {have}/{len(vals)} known ({cached} current, {advanced} advanced, "
                    f"{fetched} fetched, {errors} errors, {deferred} deferred, "
                    f"{getattr(self, '_age_clamped', 0)} clamped, {time.monotonic() - t0:.1f}s)")

    def _age_store(self, entries, chain, vote, e):
        entries[vote] = e
        self.api_cache.set("age", self._age_key(chain, vote), e)

    def _age_mainnet(self, pending, entries, done, cur, chain, budget_left):
        """Mainnet: on-chain ValidatorHistory. Returns (fetched, errors, deferred)."""
        oracle = self._oracle_index()
        fetched = errors = deferred = 0
        # 1. header slices, at most once per validator per epoch
        todo = [v for v in pending if (entries.get(v) or {}).get("hdr_epoch") != cur]
        headers = {}
        # v3.13b1: records already current this epoch that still lack a first
        # epoch go straight to the ring read
        need_full_seed = [v for v in pending if v not in todo and (entries.get(v) or {}).get("first") is None
                          and (entries.get(v) or {}).get("count") is not None]
        calls = 0
        for i in range(0, len(todo), AGE_HEADER_BATCH):
            if calls >= AGE_HEADER_CALLS_PER_CYCLE or not budget_left():
                deferred += len(todo) - i; break
            batch = todo[i:i + AGE_HEADER_BATCH]
            try:
                headers.update(vage.fetch_vh_headers(self.cluster_url, batch)); calls += 1
            except Exception as e:
                logger.warning(f"⚠️  age: ValidatorHistory headers: {e}"); errors += len(batch); break
        need_full = list(need_full_seed); need_vote_state = []
        for vote, header in headers.items():
            old = entries.get(vote) or {}
            if header is None:
                need_vote_state.append(vote); continue
            if header[0] == 0 and header[1] == 0:
                need_full.append(vote); continue  # not initialised: the recipe needs the ring
            first = old.get("first")
            o = oracle.get(vote)
            if first is None:
                if o:
                    first = o["first"]
                else:
                    need_full.append(vote)  # young validator: first epoch from the ring, once
            e = {"first": first, "count": header[0], "as_of": header[1], "method": "jip25",
                 "sources": ["validator_history"] + (["oracle_csv"] if o else []), "hdr_epoch": cur}
            if e["as_of"] < done:
                e2 = vage.advance_ledger(e, self._vote_epoch_credits.get(vote), done)
                if e2 is not None:
                    e = e2
            self._age_store(entries, chain, vote, e); fetched += 1
        # 2. full accounts (ring buffer)
        calls = 0
        for i in range(0, len(need_full), AGE_FULL_BATCH):
            if calls >= AGE_FULL_CALLS_PER_CYCLE or not budget_left():
                deferred += len(need_full) - i; break
            batch = need_full[i:i + AGE_FULL_BATCH]
            try:
                accounts = vage.fetch_vh_accounts(self.cluster_url, batch); calls += 1
            except Exception as e:
                logger.warning(f"⚠️  age: ValidatorHistory accounts: {e}"); errors += len(batch); break
            for vote, raw in accounts.items():
                header = vage.parse_vh_header(raw) if raw else None
                rows = vage.parse_vh_ring(raw) if raw else []
                res = vage.jip25_age(header, rows, oracle.get(vote), cur)
                if res is None:
                    need_vote_state.append(vote); continue
                res["hdr_epoch"] = cur
                res["first_checked_epoch"] = cur  # v3.13b1: no second ring read this epoch
                if res["as_of"] < done:
                    res2 = vage.advance_ledger(res, self._vote_epoch_credits.get(vote), done)
                    if res2 is not None:
                        res = res2
                self._age_store(entries, chain, vote, res); fetched += 1
        # 3. no history account: vote state floor
        if need_vote_state:
            f, er, d = self._age_vote_state(need_vote_state, entries, done, cur, chain, budget_left)
            fetched += f; errors += er; deferred += d
        return fetched, errors, deferred

    def _age_testnet(self, pending, entries, by_vote, done, cur, chain, budget_left):
        """Testnet: svt.one per-epoch history once per validator. Returns (fetched, errors, deferred)."""
        fetched = errors = deferred = 0
        need_vote_state = []
        for i, vote in enumerate(pending):
            if i >= AGE_SVT_PER_CYCLE or not budget_left():
                deferred += len(pending) - i; break
            rows = vage.fetch_svt_history(by_vote[vote].identity_pubkey, "testnet")
            if rows is None:
                errors += 1; continue
            res = vage.history_age(rows, cur)
            if res is None:
                need_vote_state.append(vote); continue
            if res.get("count") == 0 and res.get("first") is None:
                need_vote_state.append(vote); continue  # v3.13 step 4: svt.one knows nothing useful
            self._age_store(entries, chain, vote, res); fetched += 1
        if need_vote_state:
            f, er, d = self._age_vote_state(need_vote_state, entries, done, cur, chain, budget_left)
            fetched += f; errors += er; deferred += d
        return fetched, errors, deferred

    def _age_vote_state(self, pending, entries, done, cur, chain, budget_left):
        """Floor from jsonParsed vote state (up to 64 epochs), merged with any
        older cached value (max count, min first). Returns (fetched, errors, deferred)."""
        fetched = errors = deferred = 0
        calls = 0
        for i in range(0, len(pending), AGE_VOTE_STATE_BATCH):
            if calls >= AGE_VOTE_STATE_CALLS_PER_CYCLE or not budget_left():
                deferred += len(pending) - i; break
            batch = pending[i:i + AGE_VOTE_STATE_BATCH]
            try:
                states = vage.fetch_vote_states(self.cluster_url, batch); calls += 1
            except Exception as e:
                logger.warning(f"⚠️  age: vote states: {e}"); errors += len(batch); break
            for vote, ents in states.items():
                # v3.13e: an empty list = the account exists and never earned credits = age 0
                res = vage.lower_bound_age(ents, cur) if ents is not None else None
                if res is None:
                    # v3.13b1: remember the miss for this epoch instead of asking again every cycle
                    old = entries.get(vote) or {}
                    if old.get("count") is None:
                        self._age_store(entries, chain, vote, {"count": None, "as_of": done, "first": None,
                                                                "method": None, "sources": [], "hdr_epoch": cur})
                    errors += 1; continue
                old = entries.get(vote) or {}
                if old.get("count") is not None:
                    res["count"] = max(int(old["count"]), res["count"])
                    firsts = [x for x in (old.get("first"), res.get("first")) if x is not None]
                    res["first"] = min(firsts) if firsts else None
                    for s in old.get("sources") or []:
                        if s not in res["sources"]:
                            res["sources"].append(s)
                self._age_store(entries, chain, vote, res); fetched += 1
        return fetched, errors, deferred

    def _load_watch(self, name):
        """v3.13 step 7: a file written by vote_watch.py or pq_watch.py. None when it is missing, old or of another chain."""
        if not self.data_dir:
            return None
        path = os.path.join(self.data_dir, WATCH_DIR, f"{self.cluster}_{name}.json")
        try:
            with open(path) as f:
                doc = json.load(f)
            age_s = (datetime.now(timezone.utc) - datetime.fromisoformat(doc["updated"])).total_seconds()
        except FileNotFoundError:
            return None
        except Exception as e:
            logger.warning(f"⚠️  {name} watch: {path} is unreadable ({e})")
            return None
        if age_s > WATCH_MAX_AGE_S:
            logger.warning(f"⚠️  {name} watch: the file is {age_s / 60:.0f} minutes old, not published")
            return None
        if self.genesis_hash and doc.get("genesis") != self.genesis_hash:
            logger.warning(f"⚠️  {name} watch: the file is of another chain, not published")
            return None
        return doc

    def _attach_votes(self):
        """v3.13 step 7: record.votes = the epoch so far, record.votes.previous = the last finished one."""
        self.votes_doc = self._load_watch("votes")
        if not self.votes_doc:
            return

        def numbers(ep, vote):
            row = ((ep or {}).get("validators") or {}).get(vote)
            if not row:
                return None
            own, size = row["missed"] - row["shared"], (self.votes_doc.get("lamports_per_vote") or {}).get(vote)
            return {
                "epoch": ep["epoch"], "admitted": row["admitted"], "possible": row["seen"], "missed": row["missed"], "missed_own": own,
                "missed_own_pct": round(100.0 * own / row["seen"], 4) if row["seen"] >= VOTES_MIN_POSSIBLE else None,       # one of 432,000 is not none
                # v3.28: what it was not paid for all votes that it has missed, by the lamports per vote of this epoch
                "missed_sol": round(row["missed"] / row["seen"] * ep["possible"] * size / 1e9, 4) if row["seen"] >= VOTES_MIN_POSSIBLE and size else None,
                "finality_pct": round(100.0 * row["fin"] / row["n"], 1) if row["n"] >= FINALITY_MIN_SAMPLES else None,
                "outages": row["gaps"][-5:],   # [from, to, missed votes], unix time
            }
        n, lost = 0, {k: self._votes_on_the_way(k) for k in ("now", "previous")}
        for r in self.records:
            if not r.is_validator or not r.vote_account:
                continue
            now, prev = ({**row, "unheard": None, "leaves_out": None, **lost[k].get(r.vote_account, {})} if row else None
                         for k, row in ((k, numbers(self.votes_doc.get(k), r.vote_account)) for k in ("now", "previous")))
            if now or prev:
                r.votes = {**(now or {}), "previous": prev}; n += 1
        logger.info(f"✅ Votes: {n} validators, epoch {(self.votes_doc.get('now') or {}).get('epoch')}")

    def _votes_on_the_way(self, which):
        """v3.28: {vote account: {"unheard", "leaves_out"}} of one epoch, see unheard.py."""
        ep = self.votes_doc.get(which) or {}
        try:
            leads = {r.vote_account: r.stake_percentage / 100 for r in self.records if r.is_validator and r.vote_account and r.stake_percentage}
            sizes, begun = self.votes_doc.get("lamports_per_vote") or {}, unheard.since(self._pairs_of_epochs(), ep.get("epoch") or 0)
            rows, figures, pairs = unheard.of_epoch(ep, sizes, leads, begun)
            if figures:
                self.on_the_way[which] = figures, sorted(([*p, *begun(*p[:2]), unheard.price(p, sizes, leads)] for p in pairs), key=lambda p: -(p[-1] or 0))
            return rows
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Votes on the way, {which}: {type(e).__name__}: {e}")
            return {}

    def _pairs_of_epochs(self):
        """epochs/<cluster>/unheard.json of epochs.py: the pairs of the epochs that are over, {} before the first one"""
        try:
            with open(os.path.join(self.data_dir or "", "epochs", self.cluster, "unheard.json")) as f:
                doc = json.load(f)
            return doc if doc["meta"]["genesis"] == self.genesis_hash else {}
        except (OSError, ValueError, KeyError):
            return {}

    def _attach_tickets(self):
        """v3.19: record.ticket from watch/<cluster>_tickets.json (ticket_watch.py)."""
        doc = self._load_watch("tickets")
        if not doc:
            return
        self.tickets_doc, n = doc, 0
        for r in self.records:
            if r.is_validator and r.vote_account:
                r.ticket = ticket_of(r.vote_account, doc)
                n += r.ticket is not None
        logger.info(f"✅ Tickets: {n} validators, {doc['price'] / 1e9:g} SOL in epoch {max(map(int, doc['epochs']))}")

    def _attach_tips(self):
        """v3.31: record.tip_account and metrics.tip_accounts from watch/mainnet-beta_tips.json (tip_watch.py)."""
        self.tip_accounts = None
        doc = self._load_watch("tips") if self.cluster == "mainnet-beta" else None
        if not doc or doc["epoch"] != self.current_epoch:
            return
        doc = {**doc, "had": set(doc["had"]), "has": set(doc["has"])}
        for r in self.records:
            if r.is_validator and r.vote_account:
                r.tip_account = tip_account_of(r.vote_account, doc)
        self.tip_accounts = {"epoch": doc["epoch"], "had_in_last_epoch": len(doc["had"]), "open": len(doc["has"]), "missing": len(doc["missing"]), "missing_blocks": sum(row[0] for row in doc["missing"].values())}
        logger.info(f"✅ Accounts for tips: {len(doc['has'])} of {len(doc['had'])}, {len(doc['missing'])} validators make blocks without one")

    def _epoch_begins(self, epoch):
        """When an epoch begins, as text, by the pace of the last day; None when that is not known."""
        pace, done = (self.chain or {}).get("slot_time_ms_typical"), self.epoch_completed_percent
        if not pace or done is None or self.current_epoch is None:
            return None
        slots = ((100 - done) / 100 + epoch - self.current_epoch - 1) * 432000
        return datetime.fromtimestamp(round((time.time() + slots * pace / 1000) / 300) * 300, timezone.utc).isoformat(timespec="minutes")

    def _attach_doublezero_pay(self):
        """v3.32: record.doublezero_pay and metrics.doublezero_pay from doublezero/now.json, which source_watch.py writes with doublezero_pay.py."""
        self.doublezero_pay = None
        if self.cluster != "mainnet-beta" or not self.data_dir:
            return
        try:
            with open(os.path.join(self.data_dir, "doublezero", "now.json")) as f:
                doc = json.load(f)
            if time.time() - doc["at"] > DOUBLEZERO_OLD_S:
                return
            rows = []
            for r in self.records:
                row = (doc.get("votes") or {}).get(r.vote_account) if r.is_validator and r.vote_account else None
                r.doublezero_pay = doublezero_of(row, doc["epoch"], bool(r.dz_multicast_publisher), doc.get("terms")) if row else None
                if r.doublezero_pay:
                    rows.append(r.doublezero_pay)
            without, silent = [x for x in rows if x["waits"]], [x for x in rows if x["silent_epochs"]]
            self.doublezero_pay = {"epoch": doc["epoch"], "slots_pct": doc["all"]["slots_pct"], "validators": doc["all"]["validators"], "no_address": len(without),
                                   "waits_usdc": round(sum(x["waits_usdc"] for x in without)), "silent": len(silent), "months": doc["all"]["months"], "terms": doc.get("terms")}
        except FileNotFoundError:
            pass
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  DoubleZero: {type(e).__name__}: {e}")

    def _attach_subsidy(self):
        """v3.30: record.bam_subsidy and metrics.bam_subsidy from income/waiting.json, which source_watch.py writes with income.py."""
        self.bam_subsidy = None
        if self.cluster != "mainnet-beta" or not self.data_dir or self.current_epoch is None:
            return
        try:
            with open(os.path.join(self.data_dir, "income", "waiting.json")) as f:
                doc = json.load(f)
            if time.time() - doc["at"] > SUBSIDY_OLD_S:
                return
            rows, last = [], max((row["epoch"] for row in doc["votes"].values()), default=None)
            for r in self.records:
                row = doc["votes"].get(r.vote_account) if r.is_validator and r.vote_account else None
                if not row:
                    continue
                waits = [x for x in row["waits"] if x[2] >= self.current_epoch]
                until = min((x[2] for x in waits), default=None)
                r.bam_subsidy = {"epoch": row["epoch"], "jitosol": row["jitosol"], "claimed": row["claimed"], "unclaimed": waits, "unclaimed_jitosol": round(sum(x[1] for x in waits), 4),
                                 "claim_until_epoch": until, "claim_until": self._epoch_begins(until + 1) if until else None, "epochs_left": until - self.current_epoch if until else None,
                                 "former": row.get("former") or None if waits else None}
                rows.append(r.bam_subsidy)
            first = min((x["claim_until_epoch"] for x in rows if x["claim_until_epoch"]), default=None)
            ends = [w[1] for x in rows for w in x["unclaimed"] if w[2] == first]
            self.bam_subsidy = {"epoch": last, "validators": sum(x["epoch"] == last for x in rows), "jitosol": round(sum(x["jitosol"] for x in rows if x["epoch"] == last), 2),
                                "unclaimed_jitosol": round(sum(x["unclaimed_jitosol"] for x in rows), 2), "unclaimed_validators": sum(bool(x["unclaimed"]) for x in rows),
                                "next": {"until_epoch": first, "until": self._epoch_begins(first + 1), "validators": len(ends), "jitosol": round(sum(ends), 2)} if first else None} if rows else None
        except FileNotFoundError:
            pass
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Subsidy for BAM: {type(e).__name__}: {e}")

    def _attach_earnings(self):
        """v3.27: record.earnings, averages of an epoch in SOL, and metrics.earnings from earnings.json (source_watch.py)."""
        if self.cluster != "mainnet-beta" or not self.data_dir or not self.current_epoch:
            return
        path = os.path.join(self.data_dir, "epochs", self.cluster, "earnings.json")
        try:
            with open(path) as f:
                doc = json.load(f)
            if self.current_epoch - doc["meta"]["to_epoch"] > REWARDS_MAX_EPOCHS:
                logger.warning(f"⚠️  Earnings: {path} ends in epoch {doc['meta']['to_epoch']}, not published"); return
            rows = {row[0]: dict(zip(doc["fields"], row)) for row in doc["rows"]}
            for r in self.records:
                row = rows.get(r.vote_account) if r.is_validator else None
                r.earnings = {k: row.get(k) for k in ("epochs", "slots", "commission_sol", "blocks_sol", "others_sol", "tips_sol", "net_sol", "without_foundation_sol", "bam_sol")} if row else None
            self.earnings = {**{k: doc["meta"][k] for k in ("from_epoch", "to_epoch", "epochs", "ticket_sol")}, **{k: x for k, x in doc.items() if k not in ("meta", "fields", "rows")}}
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Earnings: {path} is unreadable ({type(e).__name__})")

    def _attach_rewards(self):
        """v3.23: record.rewards {kept_pct, earned_pct, apy_pct, epochs, silent_epochs} from series/rewards.json, see staker_rewards() in
        validator_series.py: what of all the inflation rewards that this stake could have earned has reached the stakers."""
        if self.cluster != "mainnet-beta" or not self.data_dir or not self.current_epoch:
            return
        path = os.path.join(self.data_dir, "series", "rewards.json")
        try:
            with open(path) as f:
                doc = json.load(f)
            if self.current_epoch - doc["to_epoch"] > REWARDS_MAX_EPOCHS:
                logger.warning(f"⚠️  Rewards: {path} ends in epoch {doc['to_epoch']}, not published"); return
            for r in self.records:
                row = doc["validators"].get(r.vote_account) if r.is_validator else None
                r.rewards = dict(zip(("kept_pct", "earned_pct", "apy_pct", "epochs", "silent_epochs"), row)) if row else None
            self.rewards_doc = doc
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Rewards: {path} is unreadable ({type(e).__name__})")

    def _rewards_metrics(self, records):
        """v3.23: metrics.rewards. Who keeps a commission of 100% is private or pays its customers itself, so it is counted apart."""
        doc, rows = self.rewards_doc, [r for r in records if r.rewards and r.stake_percentage]
        if not doc or not rows:
            return None
        keeps_all = lambda r: r.rewards["kept_pct"] == 0 and r.rewards["earned_pct"] > 0
        private, public = [r for r in rows if keeps_all(r)], [r for r in rows if not keeps_all(r)]
        if not public:
            return None
        stake = sum(r.stake_percentage for r in public)
        return {**{k: doc[k] for k in ("from_epoch", "to_epoch", "epochs", "epoch_days", "possible_apy_pct")},
                "validators": len(public), "median_kept_pct": round(statistics.median(r.rewards["kept_pct"] for r in public), 2),
                "median_apy_pct": round(statistics.median(r.rewards["apy_pct"] for r in public), 2),
                "stake_kept_pct": round(sum(r.rewards["kept_pct"] * r.stake_percentage for r in public) / stake, 2),
                "keep_everything": {"validators": len(private), "stake_pct": round(sum(r.stake_percentage for r in private), 2)}}

    def _tickets_metrics(self, records):
        """v3.19: metrics.tickets."""
        doc, rows = self.tickets_doc, [r for r in records if r.ticket]
        if not doc or not rows:
            return None
        share = lambda rs: {"validators": len(rs), "stake_pct": round(sum(r.stake_percentage or 0 for r in rs), 2)}
        known = max(r.ticket["of"] for r in rows)
        epoch = max(map(int, doc["epochs"]))
        return {
            "epoch": epoch, "price_sol": doc["price"] / 1e9, "reserve_sol": round(doc["reserve"] / 1e9, 4), "epochs_known": known + 1,
            "balances_as_of": datetime.fromtimestamp(max(doc["balances"]["ts"], doc["epochs"][str(epoch)]["ts"]), timezone.utc).isoformat(timespec="seconds"),
            "paid": share([r for r in rows if r.ticket["paid"]]),
            # the commission on inflation brings a ticket or more every epoch
            "pays_for_itself": share([r for r in rows if r.ticket["paid"] and r.ticket["epochs"] is None]),
            # two tickets or fewer are left and nobody has added money as far back as we know
            "running_out": share([r for r in rows if r.ticket["paid"] and r.ticket["epochs"] is not None and r.ticket["epochs"] <= TICKETS_LOW
                                  and not r.ticket["topped_up"] and not r.ticket["topped_up_now"]]) if known >= 2 else None,
        }

    def _attach_record(self):
        """v3.16: record.uptime and record.commission_record, written by epochs.py at the start of every epoch."""
        if not self.data_dir:
            return
        path = os.path.join(self.data_dir, "epochs", self.cluster, "record.json")
        try:
            with open(path) as f:
                doc = json.load(f)
            if self.genesis_hash and doc["meta"]["genesis"] != self.genesis_hash:
                logger.warning("⚠️  Record: the file is of another chain, not published")
                return
            for r in self.records:
                row = doc["validators"].get(r.vote_account) if r.is_validator else None
                if row:
                    r.uptime, r.commission_record = row["uptime"], row["commission_record"]
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Record: {path} is unreadable ({type(e).__name__}: {e})")

    def _settle_mev_commission(self):
        """v3.19: record.mev_commission from the chain (commissions.json, read once an epoch) or from Trillium,
        whichever knows the later epoch, see mev_commission_now()."""
        if self.cluster != "mainnet-beta" or not self.data_dir or not self.current_epoch or vage is None:
            return
        path = os.path.join(self.data_dir, "epochs", self.cluster, "commissions.json")
        try:
            with open(path) as f:
                chain = json.load(f)
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  MEV commission: {path} is unreadable ({type(e).__name__})")
            return
        changed = 0
        for r in self.records:
            if not r.is_validator or not r.vote_account:
                continue
            row = self.trillium_data.get(r.identity_pubkey) or {}
            epoch = int(row["epoch"]) if str(row.get("epoch") or "").isdigit() else None
            now = mev_commission_now(r.mev_commission, epoch, chain.get(r.vote_account), self.current_epoch)
            changed += now != r.mev_commission
            r.mev_commission = now
        logger.info(f"✅ MEV commission: {changed} validators differ from the last epoch of Trillium")

    def _attach_logos(self):
        """v3.17: record.logo, as long as the copy is of the address that the operator publishes now."""
        if not self.data_dir:
            return
        path = os.path.join(self.data_dir, "validator_logos", "index.json")
        try:
            with open(path) as f:
                votes = json.load(f)["votes"]
            for r in self.records:
                row = votes.get(r.vote_account) if r.is_validator and r.icon_url else None
                if row and row["url"] == r.icon_url.strip():
                    r.logo = f"assets/validators/{r.vote_account}.png?v={row['sha256'][:8]}"
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Logos: {path} is unreadable ({type(e).__name__}: {e})")

    def _judge_validators(self):
        """v3.16: record.shared_fate and record.checks for everybody with stake."""
        rows, places = [], []
        for r in self.records:
            g = self.geo_data.get(r.ip_address) if r.is_validator and r.ip_address and r.stake_percentage else None
            if g and g.country_code and g.country_code != "??":
                rows.append(r); places.append((r.stake_percentage, g.provider or g.asn_name, g.country_code, g.city_key))
        each, self.net_fate = shared_fate([x[:3] for x in places])
        total = sum(x[0] for x in places)
        groups = [Counter() for _ in range(3)]
        for x in places:
            for group, name in zip(groups, x[1:]):
                group[name] += x[0]
        for r, x, pct in zip(rows, places, each):
            provider, country, city = (round(100 * group[name] / total, 2) for group, name in zip(groups, x[1:]))
            r.shared_fate = {"pct": round(100 * pct, 2), "provider_pct": provider, "city_pct": city, "country_pct": country}
        self.spreading = [(r.stake_percentage, pct < self.net_fate) for r, pct in zip(rows, each)]

        for r in self.records:
            if not (r.is_validator and r.stake_percentage):
                continue
            now, limit = r.votes or {}, CHECK_LIMITS
            full = now.get("previous") or {}
            missed = full.get("missed_own_pct") if full.get("missed_own_pct") is not None else now.get("missed_own_pct")
            online, score = (r.uptime or {}).get("online_90d_pct"), (r.ibrl or {}).get("ibrl_score")
            checks = {
                "votes": False if now.get("admitted") is False else None if missed is None else missed < limit["votes_missed_pct"],
                "online": False if r.delinquent else None if online is None else online >= limit["online_90d_pct"],
                "slots": None if score is None else score >= limit["ibrl_score"],
                "fees": None if r.commission is None or self.cluster != "mainnet-beta" else   # nobody pays for test tokens
                        r.commission <= limit["commission_pct"] and (r.mev_commission or 0) <= 100 * limit["commission_pct"],
                "named": bool((r.name or "").strip()),
            }
            r.checks = {**checks, "passed": sum(v is True for v in checks.values()), "failed": sum(v is False for v in checks.values())}

    def _attach_stake_sources(self):
        """v3.26: record.stake_sources, metrics.stake_sources and the file stake_sources.json, see stake_sources.py."""
        self.stake_sources = self.stake_sources_file = None
        if self.cluster != "mainnet-beta" or ((self.sources or {}).get("trillium") or {}).get("stale"):
            return
        try:
            table = {v.get("vote_account_pubkey"): v for v in self.trillium_data.values()}
            if self.data_dir and len({v.get("epoch") for v in table.values()}) == 1:         # for source_watch.py
                stake_sources.save(os.path.join(self.data_dir, "stake_sources"), next(iter(table.values()))["epoch"], table.values())
            rows, epochs = [], set()
            for r in self.records:
                if not (r.is_validator and r.vote_account and r.stake_percentage):
                    continue
                row = table.get(r.vote_account) or {}
                known, g = stake_sources.of_row(row), self.geo_data.get(r.ip_address) if r.ip_address else None
                if known:
                    r.stake_sources = stake_sources.short(int(row["epoch"]), *known)
                    epochs.add(int(row["epoch"]))
                rows.append({"stake": (r.activated_stake_lamports or 0) / LAMPORTS_PER_SOL, "parts": known[1] if known else {},
                             "participant": r.sfdp_state == "Approved", "top": r.is_superminority,
                             "place": (g.provider or g.asn_name, g.country_code, g.city_key, g.continent_code or continent_from_code(g.country_code))
                             if g and g.country_code and g.country_code != "??" else None})
            if not epochs:
                return
            summary, doc = stake_sources.network(rows)
            self.stake_sources, self.stake_sources_file = {"epoch": max(epochs), **summary}, {"epoch": max(epochs), **summary, **doc}
            logger.info(f"✅ Stake sources: epoch {max(epochs)}, the Foundation {summary['foundation']['stake_pct']}%, pools {summary['pools']['stake_pct']}%")
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Stake sources: {type(e).__name__}: {e}")

    def _attach_commission_ahead(self):
        """v3.27: record.commission_ahead for those who have changed their commission in this epoch or in the one before. pays: the
        commission on the rewards of this epoch, of the next one and of the one after it, by the rule of SIMD-0249: that of the vote
        account when the epoch before began. rates.json (epochs.py) has both of these, the last one is what stands there now."""
        if not self.data_dir or self.current_epoch is None:
            return
        try:
            with open(os.path.join(self.data_dir, "epochs", self.cluster, "rates.json")) as f:
                doc = json.load(f)
            if doc["epoch"] != self.current_epoch or self.genesis_hash and doc["meta"]["genesis"] != self.genesis_hash:
                return                            # an epoch has just begun, epochs.py is not ready yet
            whole, share = lambda x: int(x) if x == int(x) else round(x, 2), {"raises": [], "cuts": []}
            for r in self.records:
                before, start = doc["commission"].get(r.vote_account) or (None, None)
                if not r.is_validator or start is None or r.commission is None:
                    continue
                pays = [whole(start if before is None else before), whole(start), whole(r.commission)]
                if len(set(pays)) > 1:
                    first = next(i for i in range(3) if len(set(pays[i:])) == 1)
                    r.commission_ahead = {"from_pct": pays[0], "to_pct": pays[2], "from_epoch": self.current_epoch + first, "pays": pays}
                    if r.stake_percentage and pays[0] != pays[2]:
                        share["raises" if pays[2] > pays[0] else "cuts"].append(r)
            self.commission_ahead = {"epoch": self.current_epoch, **{k: {"validators": len(rs), "stake_pct": round(sum(r.stake_percentage for r in rs), 3)} for k, rs in share.items()}}
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Commission ahead: {type(e).__name__}: {e}")

    def _attach_since(self):
        """v3.26: geolocation.since, the day on which a validator came to the place where it is, from since.json (epochs.py, at the
        start of every epoch). Who has moved after that is remembered in moved.json until the next epoch. A place counts as a new
        one only with another address: the same address in another city is a database that has corrected itself."""
        if not self.data_dir:
            return
        folder = os.path.join(self.data_dir, "epochs", self.cluster)
        try:
            with open(os.path.join(folder, "since.json")) as f:
                doc = json.load(f)
            if self.genesis_hash and doc["meta"]["genesis"] != self.genesis_hash:
                return
            path, first, moved = os.path.join(folder, "moved.json"), False, {}
            try:
                with open(path) as f:
                    moved = json.load(f)
            except FileNotFoundError:
                first = True                  # who had moved before anybody looked: the day is not known
            today, now = datetime.now(timezone.utc).strftime("%Y-%m-%d"), {}
            for r in self.records:
                g, row = self.geo_data.get(r.ip_address) if r.is_validator and r.ip_address else None, doc["validators"].get(r.vote_account)
                if not g or not row or not g.country_code or g.country_code == "??":
                    continue
                here = [g.provider or g.asn_name, g.country_code, g.metro or g.city]
                if r.ip_address == row[0] or here == row[1:4]:
                    self.since[r.vote_account] = (row[4], row[5])
                    continue
                old = moved.get(r.vote_account)
                now[r.vote_account] = old if old and (old[0] == r.ip_address or old[1:4] == here) else [r.ip_address, *here, None if first else today]
                if now[r.vote_account][4]:
                    self.since[r.vote_account] = (now[r.vote_account][4], True)
            if first or now != moved:
                with open(path + ".tmp", "w") as f:
                    json.dump(now, f, separators=(",", ":"))
                os.replace(path + ".tmp", path)
        except FileNotFoundError:
            return
        except Exception as e:
            logger.warning(f"⚠️  Since: {type(e).__name__}: {e}")

    def _vote_metrics(self, all_val):
        """v3.13 step 7: metrics.votes. Who misses votes, and whose signatures finalize the chain."""
        if not self.votes_doc:
            return None

        def epoch(ep):
            known = [(r, r.stake_percentage or 0, ep["validators"][r.vote_account]) for r in all_val
                     if r.vote_account in ep["validators"]]
            rows = [x for x in known if x[2]["admitted"]]   # the others cannot vote, whatever their servers do
            misses = [(sp, 100.0 * (x["missed"] - x["shared"]) / x["seen"]) for _, sp, x in rows if x["seen"] >= VOTES_MIN_POSSIBLE]
            out = {k: ep[k] for k in ("epoch", "since", "since_slot", "last_slot", "possible", "samples")}
            # how much of the epoch the watch has seen: less than 100 after a pause of the service
            passed = self.slots_in_epoch if ep is not self.votes_doc.get("now") else ep["last_slot"] - (self.current_slot or 0) + (self.slot_index or 0)
            out["watched_pct"] = round(min(100.0, 100.0 * ep["possible"] / passed), 1) if passed and passed > 0 else None
            out["not_admitted"] = {"validators": len(known) - len(rows), "stake_pct": round(sum(sp for _, sp, x in known if not x["admitted"]), 2)}
            out["measured"] = len(misses)
            out["missed_nothing"] = sum(1 for _, x in misses if x == 0)
            out["missed_everything"] = sum(1 for _, x in misses if x == 100)
            out["missed_own_pct_by_stake"] = round(sum(sp * x for sp, x in misses) / max(sum(sp for sp, _ in misses), 1e-9), 3) if misses else None
            if ep["samples"] < FINALITY_MIN_SAMPLES:
                return {**out, "finality": None}
            # a certificate signed by 80% of stake closes a block in one round, a smaller one took two
            signers = [(r, sp, x["fin"] / x["n"]) for r, sp, x in rows if x["n"] >= FINALITY_MIN_SAMPLES and sp > 0]
            stake, signed = sum(sp for _, sp, _ in signers) or 1e-9, sum(sp * p for _, sp, p in signers) or 1e-9
            rare = [sp for _, sp, p in signers if 100 * p < FINALITY_RARE_PCT]
            places = {"by_continent": defaultdict(list), "by_country": defaultdict(list), "by_provider": defaultdict(list), "by_city": defaultdict(list)}
            for r, sp, p in signers:
                g = self.geo_data.get(r.ip_address) if r.ip_address else None
                if not g:
                    continue
                places["by_continent"][CONTINENTS.get(g.continent_code or continent_from_code(g.country_code), "Unknown")].append((sp, p))
                places["by_country"][g.country_code].append((sp, p))
                places["by_provider"][g.provider or g.asn_name].append((sp, p))
                places["by_city"][g.city_key].append((sp, p))
            out["finality"] = {
                "one_round_pct": round(100.0 * ep["fast"] / ep["samples"], 1),
                "signed_stake_pct": round(100.0 * ep["signed_sum"] / ep["samples"], 1),
                "rare": {"below_pct": FINALITY_RARE_PCT, "validators": len(rare), "stake_pct": round(100.0 * sum(rare) / stake, 1)},
            }
            for key, groups in places.items():
                biggest = sorted(groups.items(), key=lambda kv: -sum(sp for sp, _ in kv[1]))[:40]
                out["finality"][key] = {name: {
                    "validators": len(v),
                    "stake_pct": round(100.0 * sum(sp for sp, _ in v) / stake, 2),
                    "signed_pct": round(100.0 * sum(sp * p for sp, p in v) / signed, 2),          # of all signatures
                    "finality_pct": round(100.0 * sum(sp * p for sp, p in v) / sum(sp for sp, _ in v), 1),  # how often its stake is in
                } for name, v in biggest}
            return out
        return {"updated": self.votes_doc["updated"], **{k: {**epoch(self.votes_doc[k]), "on_the_way": self.on_the_way.get(k, (None,))[0]} if self.votes_doc.get(k) else None
                                                         for k in ("now", "previous")}}

    def _pq_metrics(self):
        """v3.13 step 7: metrics.post_quantum, the last 24 hours of pq_watch.py."""
        doc = self._load_watch("pq")
        hours = (doc or {}).get("hours", [])[-24:]
        if not hours:
            return {"features": {k: {**g, **self.pq_ready.get(k, {})} for k, g in self.pq_gates.items()}} if self.pq_gates else None    # v3.18: nothing to count, only the gates
        total = {k: sum(h[k] for h in hours) for k in ("blocks", "txs", "bytes", "pq_txs", "pq_bytes", "unreadable")}
        merged = {k: dict(sum((Counter(h[k]) for h in hours), Counter())) for k in ("versions", "signatures")}
        classic = total["txs"] - total["pq_txs"]
        wallets, pq_wallets = Counter(), set()      # v3.14: a few scripts can make all the traffic of a test cluster
        for h in hours:
            for w, (n, pq) in (h.get("senders") or {}).items():
                wallets[w] += n
                if pq:
                    pq_wallets.add(w)
        seen = sum(wallets.values())
        return {
            "since": hours[0]["hour"], "updated": doc["updated"],
            "features": {**self.pq_gates, **doc["features"], **{k: {**(doc["features"].get(k) or self.pq_gates.get(k) or {}), **x} for k, x in self.pq_ready.items()}},
            "blocks": total["blocks"], "txs": total["txs"], "pq_txs": total["pq_txs"], "unreadable": total["unreadable"],
            "pq_share_pct": round(100.0 * total["pq_txs"] / total["txs"], 1) if total["txs"] else None,
            "avg_bytes_pq": round(total["pq_bytes"] / total["pq_txs"]) if total["pq_txs"] else None,
            "avg_bytes_classic": round((total["bytes"] - total["pq_bytes"]) / classic) if classic else None,
            "senders": len(wallets) if seen else None, "pq_senders": len(pq_wallets) if seen else None,
            "top10_senders_pct": round(100.0 * sum(n for _, n in wallets.most_common(10)) / seen, 1) if seen else None,
            **merged, "by_hour": [[h["hour"], h["txs"], h["pq_txs"]] for h in hours],
        }

    def _attach_pool_ranks(self):
        """v3.13 step 3: pool ranks and pool stake from pools_cache.json (mainnet).

        The cache is written by automation/pools_fetch.py every 30 minutes.
        A validator gets an entry for a pool only when it is ranked there or
        the pool's on-chain ValidatorList holds stake for it; pool_ranks is {}
        when it is in no pool, and stays null when the cache is missing or
        unreadable (then metrics.pools is null too). Non-critical.
        """
        self.pools_meta = self.jito_check = None
        if self.cluster != "mainnet-beta":
            return
        if not self.data_dir:
            logger.warning("⚠️  pools: no --data-dir, pool_ranks stay null")
            return
        path = os.path.join(self.data_dir, POOLS_CACHE_FILE)
        try:
            with open(path) as f:
                cache = json.load(f)
        except FileNotFoundError:
            logger.warning(f"⚠️  pools: {path} missing (pools_fetch.py has not run yet); pool_ranks stay null")
            return
        except Exception as e:
            logger.warning(f"⚠️  pools: cache unreadable ({e}); pool_ranks stay null")
            return
        pools = cache.get("pools") or {}
        stake = cache.get("stake") or {}
        gen = cache.get("generated")
        age_s = None
        try:
            age_s = int((datetime.now(timezone.utc) - datetime.fromisoformat(gen)).total_seconds())
        except Exception:
            pass
        stale = age_s is None or age_s > POOLS_CACHE_MAX_AGE_S
        counts = Counter()
        age_diff = []
        # v3.18: our own repetition of the rules of the Jito steward: once an epoch, so two epochs old is too old
        check = (pools.get("jito") or {}).get("check") or {}
        outlook = check.get("next") if self.current_epoch is not None and self.current_epoch - check.get("epoch", -9) <= 1 else None
        for r in self.records:
            if not (r.is_validator and r.vote_account):
                continue
            out = {}
            for pool in POOL_KEYS:
                p = pools.get(pool) or {}
                e = (p.get("ranked") or {}).get(r.vote_account)
                s = ((stake.get(POOL_STAKE_KEY.get(pool)) or {}).get("entries") or {}).get(r.vote_account)
                if pool == "jagpool" and e:
                    s = {"active_sol": e["stake_sol"]}
                has_stake = bool(s and (float(s.get("active_sol") or 0) + float(s.get("transient_sol") or 0)) > POOL_DUST_SOL)
                then = ((outlook or {}).get("validators") or {}).get(r.vote_account) if pool == "jito" else None
                if not e and not has_stake and not then:
                    continue
                d = {"rank": e.get("rank") if e else None,
                     "score": e.get("score") if e else None,
                     "has_stake": has_stake,
                     "stake_sol": round(float(s.get("active_sol") or 0), 2) if s else 0,
                     "source_epoch": p.get("source_epoch"),
                     "updated": p.get("updated")}
                if pool == "jito" and e:
                    d["eligible"], d["in_set"], d["validator_age"] = e.get("eligible"), e.get("in_set"), e.get("validator_age")
                    if e.get("components") is not None:                 # the cache of pools_fetch 1.2
                        d["failed"] = [k[:-6] for k, v in e["components"].items() if v == 0]
                    else:
                        d["failed"] = [] if e.get("eligible") else \
                            (check.get("failed") or {}).get(r.vote_account) if check.get("cycle") == p.get("source_epoch") else None
                if then:                                                # v3.20: all of the forecast is in jito.json
                    d["next"] = {k: v for k, v in then.items() if k not in ("at_scoring", "way")}
                    if then.get("at_scoring"):
                        d["next"]["at_scoring"] = {k: then["at_scoring"][k] for k in ("rank", "place", "failed", "leaves", "back") if k in then["at_scoring"]}
                if pool == "shinobi" and e:
                    d["in_pool"] = e.get("in_pool"); d["pool_rank"] = e.get("pool_rank")
                    d["noneligibility"] = e.get("noneligibility") or []
                    # v3.13 step 6: what the pool is doing with this validator, and its place among those that qualify
                    d["status"] = e.get("status"); d["rank_eligible"] = e.get("rank_eligible")
                    d["target_sol"] = round(float(e.get("target_pool_stake_sol") or 0), 2)
                elif pool == "solstrategies" and e:
                    d["location_penalty"] = e.get("location_penalty"); d["components"] = e.get("components")
                    d.update({k: e.get(k) for k in ("rank_30d", "score_30d", "days_30d")})          # v3.41: what the pool goes by
                elif pool == "jpool_perf" and e:
                    d["has_perf_stake"] = bool(e.get("has_perf_stake")); d["perf_stake_sol"] = e.get("perf_stake_sol") or 0  # v3.13 step 4
                elif pool == "jagpool" and e:                           # v3.18.1: the rank is a rank in the region
                    d["region"], d["region_validators"] = e["region"], p["regions"][e["region"]]
                    d["target_sol"], d["parts"] = e["target_sol"], e["parts"]
                out[pool] = d
                counts[pool] += bool(e or has_stake)
            r.pool_ranks = out
            ja = (out.get("jito") or {}).get("validator_age")
            if ja is not None and r.age_epochs is not None and r.age_as_of_epoch is not None:
                # v3.13 step 4: Jito's number is complete to source_epoch - 1; a
                # validator that voted every epoch since then is ahead by that gap
                jito_as_of = (pools.get("jito") or {}).get("source_epoch")
                gap = (int(r.age_as_of_epoch) - (int(jito_as_of) - 1)) if jito_as_of else 0
                age_diff.append((r.age_epochs - ja) - gap)
        meta = {}
        for pool in POOL_KEYS:
            p = pools.get(pool) or {}
            sm = (stake.get(POOL_STAKE_KEY.get(pool)) or {}).get("meta") or {}
            if pool == "jagpool" and p.get("ranked"):
                amounts = [e["stake_sol"] for e in p["ranked"].values()]
                sm = {"total_active_sol": round(sum(amounts), 2), "with_stake": sum(a > POOL_DUST_SOL for a in amounts)}
            meta[pool] = {"total_ranked": p.get("total_ranked"), "eligible": p.get("eligible"),
                          "places": p.get("places"),                    # v3.13 step 4: how many the pool funds now
                          "cutoff_score": p.get("cutoff_score"),        # v3.13 step 4: xSHIN lowest score in the pool
                          "source_epoch": p.get("source_epoch"), "updated": p.get("updated"),
                          "error": p.get("error"), "pool_stake_sol": sm.get("total_active_sol"),
                          "validators_with_stake": sm.get("with_stake"), "matched": counts[pool]}
            if pool == "jito" and p.get("steward"):
                meta[pool]["steward"] = {k: v for k, v in p["steward"].items() if k != "updated"}
            if pool == "jito":                                          # v3.18
                meta[pool]["next"] = {**{k: v for k, v in outlook.items() if k not in ("validators", "at_scoring")}, "as_of_epoch": check["epoch"],
                                      "match_pct": check["match_pct"], "compared": check["compared"]} if outlook else None
                if (outlook or {}).get("at_scoring"):                   # v3.20
                    meta[pool]["next"]["at_scoring"] = {k: outlook["at_scoring"][k] for k in ("eligible", "last_place")}
                self.jito_check = {**check, "next": outlook, "pool": meta[pool], "since": p.get("source_epoch")}
            if pool == "shinobi":                                       # v3.13 step 6
                meta[pool].update({k: p.get(k) for k in ("total_eligible", "joining", "leaving", "ranked_by")})
            if pool == "jagpool":
                meta[pool]["regions"] = p.get("regions")
        self.pools_meta = {"cache_generated": gen, "cache_age_s": age_s, "stale": stale, "pools": meta}
        far = sum(1 for d in age_diff if abs(d) > 3)
        logger.info("🏊 Pool ranks: " + ", ".join(f"{k} {counts[k]}" for k in POOL_KEYS)
                    + f"; cache {age_s}s old{' (STALE)' if stale else ''}; age vs Jito: {len(age_diff)} compared, "
                    f"{far} differ by more than 3 epochs")

    def _canonicalize_asn_names(self):
        """v3.11: one display name per ASN for the whole run, plus provider.

        Priority for the canonical name: dc_overrides.yaml display_name, else
        the most frequent raw asn_name among this run's geo records for that
        ASN (ties: DB-IP over the other sources). geo.asn_name is rewritten in
        place (raw kept in geo.asn_name_raw) so distributions, decentralization,
        IBRL by_asn, record export and the timeseries all see the same name.
        geo.provider is the company the node is rented from, which can differ
        from the network owner: dc_overrides "AS<n>_<city>" display_name, else
        "AS<n>" display_name, else the canonical ASN name.
        """
        counts = defaultdict(Counter)
        for g in self.geo_data.values():
            if g.asn and g.asn != "N/A":
                weight = 1.001 if (g.primary_source or "").lower().startswith("dbip") else 1.0
                counts[g.asn][g.asn_name or "Unknown"] += weight
        self.asn_names = {}
        for asn, c in counts.items():
            override = (self.dc_overrides.get(asn) or {}).get("display_name")
            self.asn_names[asn] = override or c.most_common(1)[0][0]
        overridden, metros = 0, Metros()
        for g in self.geo_data.values():
            if (g.country_code or "").upper() in COUNTRY_INFO:     # v3.19: one name per country, DB-IP says "The Netherlands"
                g.country = country_name_from_code(g.country_code)
            g.metro = metros.of(g.city, g.country_code, g.latitude, g.longitude)
            if g.asn_name_raw is None:
                g.asn_name_raw = g.asn_name
            if g.asn and g.asn != "N/A":
                g.asn_name = self.asn_names[g.asn]
                city_ov = None
                for city_key in (f"{g.asn}_{g.city}", f"{g.asn}_{normalize_city(g.city)}"):
                    city_ov = (self.dc_overrides.get(city_key) or {}).get("display_name")
                    if city_ov:
                        break
                g.provider = city_ov or g.asn_name
                if city_ov:
                    overridden += 1
            else:
                g.provider = g.asn_name or "Unknown"
        from_dc = sum(1 for a in self.asn_names if (self.dc_overrides.get(a) or {}).get("display_name"))
        logger.info(f"🏷️  ASN names: {len(self.asn_names)} ASNs, {from_dc} from dc_overrides, "
                    f"{overridden} records with city-level provider override")

    def _rpc_json(self, method, params=None, timeout=15):
        """Single JSON-RPC call against the active RPC URL (v3.11)."""
        return self._rpc_json_url(self.cluster_url, method, params, timeout)

    def _rpc_json_url(self, url, method, params=None, timeout=5):
        """JSON-RPC call against a specific URL (v3.12, cluster status). The text of
        an error goes to the logs, so it never carries the URL with its API key."""
        try:
            r = requests.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []},
                              timeout=timeout)
        except requests.RequestException as e:
            raise RuntimeError(f"{method}: {type(e).__name__}") from None
        if r.status_code >= 400:
            raise RuntimeError(f"{method}: HTTP {r.status_code}")
        j = r.json()
        if "error" in j:
            raise RuntimeError(f"{method}: {j['error']}")
        return j.get("result")

    def _fetch_sol_usd(self):
        """v3.29: metrics.sol_usd. Pyth writes the price to an account on mainnet about once a minute."""
        self.sol_usd = None
        if self.cluster != "mainnet-beta":
            return
        try:
            account = (self._rpc_json("getAccountInfo", [PRICE_ACCOUNT, {"encoding": "base64", "commitment": "confirmed"}]) or {}).get("value") or {}
            if account.get("owner") == PRICE_OWNER:
                self.sol_usd = price_of(base64.b64decode(account["data"][0]), time.time())
        except Exception as e:
            logger.warning(f"⚠️  price of SOL: {e}")

    def _chain_status(self):
        """v3.12: cluster status from every configured RPC URL, not just the
        active one. Rules:
          - any responding URL whose processed slot advanced since the previous
            cycle -> the cluster is live (a stalled RPC cannot fake progress);
          - every responding URL stands still (and we have a previous slot for
            at least one) -> halted;
          - URLs disagree on the genesis hash -> unknown (regenesis in flight,
            stale fallback on the old chain);
          - no previous slots yet (first cycle) or nobody answered -> unknown.
        degraded = live, but delinquent stake >= CHAIN_DEGRADED_DELINQUENT_PCT
        of the consensus or finality lag above CHAIN_DEGRADED_LAG_SLOTS.
        """
        results = {}
        probed, probe_slot = self._probe_slot or (None, None)
        for url in self.rpc_urls:
            if url == probed == self.cluster_url and self.genesis_hash and not self.genesis_cached:
                results[url] = (self.genesis_hash, probe_slot)   # v3.13.9: both were asked at the start of this run
                continue
            try:
                g = self._rpc_json_url(url, "getGenesisHash")
                s = self._rpc_json_url(url, "getSlot", [{"commitment": "processed"}])
                results[url] = (g, s)
            except Exception as e:
                logger.debug(f"  chain status: {no_key(url)} did not answer: {type(e).__name__}")
        checked = len(results)
        genesis_set = {g for g, _ in results.values() if g}
        disagreement = "genesis" if len(genesis_set) > 1 else None
        moving, stale, no_prev = [], [], []
        now = time.time()
        for url, (g, s) in results.items():
            key = f"{self.cluster}:{no_key(url)}"
            prev = self.api_cache.get("chain_slot", key, 6 * 3600)
            self.api_cache.set("chain_slot", key, {"slot": s, "ts": now})
            if s is None or not prev or prev.get("slot") is None:
                no_prev.append(url)
            elif s > prev["slot"]:
                moving.append(url)
            else:
                stale.append(url)

        validators = [r for r in self.records if r.is_validator]
        total = sum((r.stake_percentage or 0) for r in validators)
        in_gossip = sum((r.stake_percentage or 0) for r in validators if r.ip_address and r.seen_epoch is None)
        delinquent = sum((r.stake_percentage or 0) for r in validators if r.delinquent)
        stake_in_gossip = round(in_gossip * 100.0 / total, 2) if total else None
        delinquent_pct = round(delinquent * 100.0 / total, 2) if total else None

        if checked == 0 or disagreement:
            status = "unknown"
        elif moving:
            lag = (self.chain or {}).get("finality_lag_slots")
            limit = CHAIN_DEGRADED_DELINQUENT_PCT[(self.consensus or {}).get("mode") or "alpenglow"]
            degraded = (delinquent_pct is not None and delinquent_pct >= limit) or \
                       (lag is not None and lag > CHAIN_DEGRADED_LAG_SLOTS)
            status = "degraded" if degraded else "live"
        elif stale:
            status = "halted"
        else:
            status = "unknown"

        halt = self.api_cache.get("chain_halt", self.cluster, 30 * 86400) or {}
        if status == "halted":
            halt = {"since": halt.get("since") or datetime.now(timezone.utc).isoformat(), "epoch": halt.get("epoch") or self.current_epoch,
                    "offline_max_pct": max(halt.get("offline_max_pct") or 0, delinquent_pct or 0)}
            self.api_cache.set("chain_halt", self.cluster, halt)
        elif moving and halt.get("since"):       # v3.18.1: "unknown" does not end a halt, only blocks do
            self._remember_halt(halt)
            self.api_cache.set("chain_halt", self.cluster, {"since": None})
        halted_since = halt["since"] if status == "halted" else None

        logger.info(f"🚦 Cluster status: {status} (rpcs checked {checked}, moving {len(moving)}, stale {len(stale)}; "
                    f"stake in gossip {stake_in_gossip}%, delinquent {delinquent_pct}%)")
        return {
            "status": status,
            "halted_since": halted_since,
            "stake_in_gossip_pct": stake_in_gossip,
            "delinquent_stake_pct": delinquent_pct,
            "configured_rpcs": len(self.rpc_urls),                    # v3.13 step 6
            "active_rpc": self.rpc_urls.index(self.cluster_url) + 1,  # 1 = primary, higher = a fallback is in use
            "checked_rpcs": checked,
            "stale_rpcs": [no_key(u) for u in stale],
            "rpc_disagreement": disagreement,
            "snapshot_rpc_stale": bool(moving) and self.cluster_url in stale,
        }

    def _remember_halt(self, halt):
        """v3.18.1: a halt that is over goes to <data_dir>/halts/<cluster>.json, epochs.py publishes the list."""
        start, end = datetime.fromisoformat(halt["since"]).timestamp(), time.time()
        if end - start < HALT_MIN_SECONDS:
            return
        path = os.path.join(self.data_dir, "halts", f"{self.cluster}.json")
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            rows = []
            if os.path.exists(path):
                with open(path) as f:
                    rows = json.load(f)
            rows.append({"start": round(start), "end": round(end), "minutes": round((end - start) / 60), "epoch": halt.get("epoch"),
                         "offline_max_pct": halt.get("offline_max_pct"), "seen_by": "blocks"})
            with open(path + ".tmp", "w") as f:
                json.dump(rows, f)
            os.replace(path + ".tmp", path)
        except Exception as e:
            logger.warning(f"The halt since {halt['since']} was not written down: {type(e).__name__}: {e}")

    def _providers_map(self):
        """v3.12: {provider: {asns, tags, website, incidents, logo}} for every
        ASN seen in this run, merged with dc_overrides.yaml."""
        out, logos = {}, self._dc_logos()
        for asn, name in sorted(self.asn_names.items()):
            dc = self.dc_overrides.get(asn) or {}
            p = out.setdefault(name, {"asns": [], "tags": [], "website": None, "incidents": None, "logo": None, "in_registry": True})
            p["asns"].append(asn)
            p["in_registry"] = p["in_registry"] and bool(dc)              # v3.24
            for t in (dc.get("tags") or []):
                if t not in p["tags"]:
                    p["tags"].append(t)
            p["website"] = p["website"] or dc.get("website")
            p["incidents"] = p["incidents"] or dc.get("incidents")
            # v3.13: the logo is always the R2 file the logos job writes,
            # named after the provider's first ASN in dc_overrides, so it is
            # the same file on every cluster whatever ASN the provider uses
            # there. icon_url is an input of that job, not a frontend asset.
            p["logo"] = p["logo"] or logos.get(self._registry_asn(name)) or logos.get(asn)
        return out

    def _dc_logos(self):
        """v3.18.1: {asn: path} of the logos that are really on R2, from the index of automation/dc_logos.py."""
        if not self.data_dir:                     # one scan by hand
            return {}
        try:
            with open(os.path.join(self.data_dir, "dc_logos", "index.json")) as f:
                rows = json.load(f)["logos"]
            return {asn: f"{r['logo']}?v={r['sha256'][:8]}" for asn, r in rows.items() if r.get("sha256")}
        except Exception as e:
            logger.warning(f"No index of provider logos ({type(e).__name__})")
            return {}

    def _registry_asn(self, display_name):
        """v3.13: first plain ASN key in dc_overrides with this display_name."""
        for key, entry in self.dc_overrides.items():
            if "_" not in str(key) and isinstance(entry, dict) and entry.get("display_name") == display_name:
                return key
        return None

    def _chain_typical(self, slot_ms):
        """v3.13e: typical slot time of this cluster = median of our own
        slot_time_ms samples over the last CHAIN_TYPICAL_WINDOW_S (api_cache
        "chain_slot_hist", one entry per cycle). Null until
        CHAIN_TYPICAL_MIN_SAMPLES samples exist. Samples outside 50..5000 ms
        (halted cluster or broken RPC) are not stored. Non-critical."""
        out = {"slot_time_ms_typical": None, "slot_time_ms_typical_samples": 0,
               "slot_time_ms_typical_window_h": CHAIN_TYPICAL_WINDOW_S // 3600}
        try:
            now = time.time()
            hist = self.api_cache.get("chain_slot_hist", self.cluster, 10**9) or []
            ok = slot_ms is not None and 50 <= float(slot_ms) <= 5000
            if ok:
                hist.append([int(now), round(float(slot_ms), 1)])
            cutoff = now - CHAIN_TYPICAL_WINDOW_S
            hist = [h for h in hist if len(h) == 2 and h[0] >= cutoff][-5000:]
            if ok:
                self.api_cache.set("chain_slot_hist", self.cluster, hist)
            vals = sorted(h[1] for h in hist)
            out["slot_time_ms_typical_samples"] = len(vals)
            if len(vals) >= CHAIN_TYPICAL_MIN_SAMPLES:
                mid = len(vals) // 2
                out["slot_time_ms_typical"] = vals[mid] if len(vals) % 2 else round((vals[mid - 1] + vals[mid]) / 2, 1)
        except Exception as e:
            logger.warning(f"⚠️  typical slot time: {e}")
        return out

    def _chain_finality(self, lag, passed_s, slot_ms):
        """v3.41: finality_lag_slots is one moment, 0 or 1 under Alpenglow, and which of the two is chance. This is the average of the last hour,
        without the tenth at either end. passed_s: the time between the two answers, in which the chain has moved on. None until there are ten
        scans. Non-critical."""
        out = {"finality_lag_slots_avg": None, "finality_ms_avg": None}
        try:
            now, hist = time.time(), self.api_cache.get("chain_lag_hist", self.cluster, 10**9) or []
            hist = [h for h in hist if len(h) == 3 and h[0] >= now - CHAIN_FINALITY_WINDOW_S]
            if lag is not None and slot_ms:
                hist.append([int(now), round(lag - passed_s * 1000 / slot_ms, 3), round(slot_ms, 1)])
                self.api_cache.set("chain_lag_hist", self.cluster, hist)
            if len(hist) >= CHAIN_FINALITY_MIN_SAMPLES:
                cut = len(hist) // 10
                average = lambda values: max(0, statistics.mean(sorted(values)[cut:len(hist) - cut]))
                out = {"finality_lag_slots_avg": round(average(h[1] for h in hist), 1), "finality_ms_avg": round(average(h[1] * h[2] for h in hist))}
        except Exception as e:
            logger.warning(f"finality on average: {e}")
        return out

    def _fetch_chain_vitals(self):
        """v3.11: metrics.chain for the homepage top cards (frontend note
        2026-09-07b). Non-critical: any failure leaves self.chain = None and
        the frontend shows "no data". finality_lag_slots is processed minus
        finalized slot in the same cycle: ~32 on Tower BFT, ~1 on Alpenglow.
        cu_per_block_avg stays null (would need getBlock per block, too heavy).
        """
        logger.info("⛓️  Fetching chain vitals...")
        try:
            # v3.11.1: finalized first, processed right after it. The chain moves
            # between the two calls, so this order keeps the lag >= 0.
            def ask(method, param):   # v3.14: one lost answer used to leave the whole block empty
                try:
                    return self._rpc_json(method, [param])
                except Exception:
                    time.sleep(1)
                    return self._rpc_json(method, [param])
            slot_f = ask("getSlot", {"commitment": "finalized"}); answered = time.time()
            slot_p = ask("getSlot", {"commitment": "processed"}); passed = time.time() - answered
            slot_c = ask("getSlot", {"commitment": "confirmed"})
            height = ask("getBlockHeight", {"commitment": "confirmed"})
            samples = ask("getRecentPerformanceSamples", CHAIN_PERF_SAMPLES) or []
            n_slots = sum(int(s.get("numSlots") or 0) for s in samples)
            secs = sum(int(s.get("samplePeriodSecs") or 0) for s in samples)
            n_tx = sum(int(s.get("numTransactions") or 0) for s in samples)
            nonvote_vals = [s.get("numNonVoteTransactions") for s in samples if s.get("numNonVoteTransactions") is not None]
            slot_ms = (secs * 1000.0 / n_slots) if n_slots else None
            lag = max(0, slot_p - slot_f) if (slot_p is not None and slot_f is not None) else None
            source = "rpc"
            tps = round(n_tx / secs, 1) if secs else None
            if not secs:
                # v3.11.1: no performance samples on this RPC (alpenglow node):
                # derive slot time and total tps from deltas against the previous
                # cycle (api_cache), tps_non_vote and tx_per_slot stay null.
                tx_count = self._rpc_json("getTransactionCount", [{"commitment": "confirmed"}])
                now = time.time()
                prev = self.api_cache.get("chain_prev", self.cluster, 6 * 3600)
                self.api_cache.set("chain_prev", self.cluster, {"ts": now, "slot": slot_c, "tx": tx_count})
                secs = None; source = "delta"  # mode marker even on the first cycle (values null until next cycle)
                if prev and slot_c and prev.get("slot") and slot_c > prev["slot"] and now > prev["ts"]:
                    dt = now - prev["ts"]; dslot = slot_c - prev["slot"]
                    slot_ms = dt * 1000.0 / dslot
                    if tx_count is not None and prev.get("tx") is not None and tx_count >= prev["tx"]:
                        tps = round((tx_count - prev["tx"]) / dt, 1)
            self.chain = {
                "slot": slot_c,
                "block_height": height,
                "window_s": secs or None,
                "slot_time_ms": round(slot_ms, 1) if slot_ms else None,
                "tps": tps,
                "tps_non_vote": round(sum(int(v) for v in nonvote_vals) / secs, 1) if (secs and nonvote_vals) else None,
                "tx_per_slot": round(n_tx / n_slots, 1) if n_slots else None,
                "finality_lag_slots": lag,
                "finality_ms": round(lag * slot_ms) if (lag is not None and slot_ms) else None,
                "cu_per_block_avg": None,
                "source": source,
            }
            self.chain.update(self._chain_typical(self.chain["slot_time_ms"]))  # v3.13e
            self.chain.update(self._chain_finality(lag, passed, slot_ms))       # v3.41
            logger.info(f"✅ Chain: slot {slot_c}, {self.chain['slot_time_ms']} ms/slot, "
                        f"tps {self.chain['tps']}, finality lag {lag} slots")
        except Exception as e:
            logger.warning(f"⚠️  Chain vitals unavailable this cycle: {e}")
            self.chain = {k: None for k in ("slot", "block_height", "window_s", "slot_time_ms", "tps",
                                            "tps_non_vote", "tx_per_slot", "finality_lag_slots", "finality_ms",
                                            "cu_per_block_avg", "source")}
            self.chain.update(self._chain_typical(None))  # v3.13e: the typical value survives a bad cycle
            self.chain.update(self._chain_finality(None, 0, None))
        shred = (self._load_watch("snapshots") or {}).get("shred") or {}      # v3.24
        since = shred.get("since")
        self.chain.update(shred_version=shred.get("version"),
                          shred_since=datetime.fromtimestamp(since, timezone.utc).isoformat(timespec="seconds") if since else None)
        # v3.12: cluster status from all RPC URLs, always present
        try:
            self.chain.update(self._chain_status())
        except Exception as e:
            logger.warning(f"⚠️  Cluster status unavailable this cycle: {e}")
            self.chain.update({"status": "unknown", "halted_since": None, "stake_in_gossip_pct": None,
                               "delinquent_stake_pct": None, "checked_rpcs": 0, "stale_rpcs": [],
                               "rpc_disagreement": None, "snapshot_rpc_stale": False})

    def _fetch_genesis_hash(self):
        """Fetch cluster genesis hash. Critical for rollback detection in timeseries.
        Different genesis = different chain (regenesis). Same genesis with lower
        epoch = cluster restart from snapshot, see automation/timeseries.py.
        """
        if self.cluster in GENESIS_FIXED:
            known = (self.api_cache.get("genesis", self.cluster, GENESIS_TTL_S) or {}).get("hash")
            if known:
                self.genesis_hash = known
                return
        logger.info("🔗 Fetching genesis hash...")
        try:
            # genesis-hash doesn't support --output json (returns plain string)
            r = subprocess.run(
                ["solana","--url",self.cluster_url,"genesis-hash"],
                capture_output=True, text=True, timeout=15
            )
            if r.returncode == 0:
                h = r.stdout.strip()
                if h and len(h) >= 32:  # Solana hashes are base58, ~43-44 chars
                    self.genesis_hash = h
                    logger.info(f"✅ Genesis hash: {h[:8]}...{h[-4:]}")
                else:
                    logger.warning(f"⚠️  Genesis hash response unexpected: {r.stdout[:100]!r}")
            else:
                logger.warning(f"⚠️  Genesis hash fetch failed: {no_key(r.stderr.strip())[:150]}")
        except subprocess.TimeoutExpired:
            logger.warning("⚠️  Genesis hash timeout after 15s")
        except Exception as e:
            logger.warning(f"⚠️  Genesis hash error: {e}")
        # v3.13 step 6: the hash is a part of the per-chain cache keys (age, BLS
        # keys, validator-info), so one failed call must not cost a whole cycle
        for url in ([] if self.genesis_hash else self.rpc_urls):
            try:
                h = self._rpc_json_url(url, "getGenesisHash", timeout=8)
            except Exception as e:
                logger.debug(f"  getGenesisHash: {type(e).__name__}")   # no text: it may carry the RPC key
                continue
            if isinstance(h, str) and len(h) >= 32:
                self.genesis_hash = h
                logger.info(f"✅ Genesis hash over JSON-RPC: {h[:8]}...{h[-4:]}")
                break
        if self.genesis_hash:
            self.api_cache.set("genesis", self.cluster, {"hash": self.genesis_hash})
            return
        last = (self.api_cache.get("genesis", self.cluster, 10**9) or {}).get("hash")
        if last:
            self.genesis_hash = last; self.genesis_cached = True
            logger.warning(f"⚠️  Genesis hash: nobody answered, using the last known {last[:8]}...{last[-4:]}")

    def _fetch_features(self):
        """Fetch feature status from cluster via JSON RPC getProgramAccounts.

        IMPORTANT — why JSON RPC and not `solana feature status`:
        The CLI binary has a BUILT-IN feature catalog that reflects the
        version it was compiled against. On the SONDA server we run CLI 4.0.0;
        when pointing at clusters with different feature sets (especially
        alpenglow-community), the CLI:
          - Shows 7-12 catalog ghosts as "inactive" (features that exist in
            CLI binary but NOT on the cluster) — these are pure CLI artifacts
          - HIDES features that exist on the cluster but are unknown to the CLI

        This produced ~12 incorrect entries on Alpenglow and a few on
        mainnet/testnet/devnet (found in May 2026).

        New approach (v6.3+):
          1. JSON RPC getProgramAccounts with owner = Feature1111...111
             returns the actual on-chain feature accounts from the cluster.
             This is the source of truth (active/pending) and accurate count.
          2. Then call `solana feature status --display-all` (with --display-all
             flag!) for descriptions — best-effort, may not cover all features
             but works for most.
          3. Compute activation_epoch from activation_slot using
             self.slots_in_epoch.

        Output structure (v6.3 — removed `inactive` field):
          self.features = {total_count, active_count, pending_count,
                           pending: [{id, description, activation_epoch}, ...],
                           unknown: [id, ...]}   # v3.40.1
        """
        # Steps 1 and 2: the gates themselves. Step 3: descriptions, from the
        # CLI. Without the gates its status column tells the consensus mode, so
        # then it has to be a fresh one (v3.10.1); features stay null.
        self.upgrades_doc = upgrades.load(self.data_dir) if self.data_dir and upgrades else None      # v3.21
        features_raw = self._feature_gates()
        cli = self._cli_feature_table(FEATURE_TEXT_TTL_S if features_raw is not None else 0)
        descriptions = {pk: row[2] for pk, row in cli.items() if row[2]}
        if features_raw is None:
            logger.warning("  ⚠️  feature accounts unavailable this cycle; consensus will come from CLI catalog status")

        # v3.13: gates the local CLI catalog does not know yet (the CLI is
        # older than the cluster) get their description from the agave master
        # catalog. Only fetched when something is actually missing.
        missing = [f["id"] for f in features_raw or [] if f["id"] not in descriptions]
        if missing:
            agave = self._agave_feature_names()
            filled = 0
            for pk in missing:
                if pk in agave:
                    descriptions[pk] = agave[pk]; filled += 1
            logger.info(f"  📚 agave catalog: {filled}/{len(missing)} missing descriptions filled")

        chain_key = self._chain_key()
        self._find_pq_gates(features_raw)
        if features_raw is None:
            self.features = None
            if not cli:   # nobody answered at all; within one chain the mode never goes back
                last = self.api_cache.get("consensus", chain_key, 10**9)
                self.consensus = {**last, "source": "cache"} if last else self._derive_consensus([], {}, source="cli")
                logger.warning(f"⚠️  Consensus: nobody answered, using {'the last known mode ' + last['mode'] if last else 'the default'}")
                return
            cli_raw = []
            for pk, (st, sl, _) in cli.items():
                m = re.search(r"active since epoch (\d+)", st)
                cli_raw.append({
                    "id": pk,
                    "status": "active" if st.lower().startswith("active") else "inactive",
                    "activation_slot": int(sl) if sl.isdigit() else None,
                    "activation_epoch": int(m.group(1)) if m else None,
                })
            self.consensus = self._derive_consensus(cli_raw, descriptions, source="cli")
            logger.info(f"🏔  Consensus (from CLI): {self.consensus['mode']} (SIMD-0326 {self.consensus['simd_0326']}, id {self.consensus['feature_id']})")
            return

        self.gate_epochs = {f["id"]: self._epoch_of_slot(f["activation_slot"]) if f["status"] == "active" else None for f in features_raw}
        # Step 4 — categorize and enrich
        # v3.40.1: anybody can make an account of the feature program with a key of his own. No software knows it, so it waits forever and nothing
        # depends on it. Until now every one of them was counted as pending. The fork of the community cluster has gates that are in no catalog.
        texts = (self.upgrades_doc or {}).get("texts") or {}                      # of every release and of the development branches
        judge = self.cluster in GENESIS_FIXED and len(descriptions) + len(texts) >= AGAVE_FEATURE_NAMES_MIN
        active_count = 0
        pending, unknown = [], []
        for f in features_raw:
            f["description"] = descriptions.get(f["id"]) or texts.get(f["id"])    # may be None
            if f["status"] == "active":
                active_count += 1
            elif judge and not f["description"]:
                unknown.append(f["id"])
            else:  # pending
                # Compute activation_epoch placeholder — pending features have
                # no activation slot yet, so we don't know when they'll activate
                pending.append({
                    "id": f["id"],
                    "description": f["description"],
                    "activation_epoch": None,
                })

        # NOTE on semantics (v6.3):
        # "pending" = feature accounts exist on the cluster (returned by
        # getProgramAccounts) but their bincode discriminator is 0, meaning
        # the activation_slot is None. These are features ready to activate
        # at the next epoch boundary if validators agree.
        #
        # Pre-v6.3 the output also contained "inactive" (and inactive_count)
        # which under the CLI-based implementation meant "features in CLI
        # binary's hardcoded catalog that aren't active on the cluster".
        # That field is removed in v6.3 because it conflated two things:
        #   (a) real pending features on the cluster (now in `pending`)
        #   (b) CLI catalog ghosts — features in the CLI binary that don't
        #       exist on the cluster at all (these were always noise)
        # Frontend integrations should use `pending` and `pending_count`.

        total = active_count + len(pending)
        self.features = {
            "total_count": total,
            "active_count": active_count,
            "pending_count": len(pending),
            "pending": pending,
            "unknown": unknown,
        }
        logger.info(f"✅ Features: {active_count} active, {len(pending)} pending (total {total}), {len(unknown)} accounts that no release knows")
        self.consensus = self._derive_consensus(features_raw, descriptions)
        self.api_cache.set("consensus", chain_key, self.consensus)
        logger.info(f"🏔  Consensus: {self.consensus['mode']} (SIMD-0326 {self.consensus['simd_0326']}, id {self.consensus['feature_id']})")
        if pending:
            for p in pending[:5]:
                desc = p.get("description") or "(no description in CLI catalog)"
                logger.info(f"  ⏳ Pending: {p['id'][:12]}... {desc[:70]}")

    def _chain_key(self):
        """Cache key of this chain: a regenesis starts everything anew."""
        return f"{self.cluster}:{(self.genesis_hash or 'nogenesis')[:8]}"

    def _feature_gates(self):
        """v3.13.9: on-chain feature gates [{id, status, activation_slot}], None when they cannot be read.

        A gate changes its state only when an epoch begins, so the list is read
        once in FEATURE_TTL_S and at the start of every epoch. When the RPC refuses
        (429, no account index), the list read earlier in the same epoch still
        holds; only a gate created since then is missing from it.
        """
        def known(ttl):
            doc = self.api_cache.get("feature_gates", self._chain_key(), ttl) or {}
            return doc.get("gates") if doc.get("epoch") == self.current_epoch else None

        gates = known(FEATURE_TTL_S)
        if gates:
            logger.info(f"🎛️  Features: {len(gates)} gates from cache")
            return gates
        logger.info("🎛️  Fetching features (JSON RPC)...")
        try:
            try:
                accounts = self._rpc_json("getProgramAccounts", [FEATURE_PROGRAM, {"encoding": "base64"}], timeout=30)
                if not isinstance(accounts, list) or not accounts:   # an empty list: this node does not index the program
                    raise RuntimeError("no feature accounts in the answer")
            except Exception as e:
                logger.info(f"  📡 Feature gates by address: {str(e)[:120]}")
                accounts = self._gates_by_address()
        except Exception as e:
            gates = known(10**9)
            logger.warning(f"⚠️  Feature RPC: {e}" + ("; using the list read earlier in this epoch" if gates else ""))
            return gates
        logger.info(f"  📡 Got {len(accounts)} feature accounts from cluster")

        # Step 2: parse activation state from each account's bincode data.
        # Feature account data layout (bincode Option<u64>):
        #   - 0x00 is None (pending, not yet activated)
        #   - 0x01 + 8 bytes LE u64 is Some(activation_slot), so the feature is active
        gates = []
        for entry in accounts:
            pubkey = entry.get("pubkey")
            account = entry.get("account") or {}
            data_field = account.get("data")
            # Solana returns data as [base64_str, "base64"] tuple
            if isinstance(data_field, list) and len(data_field) >= 1:
                data_b64 = data_field[0]
            elif isinstance(data_field, str):
                data_b64 = data_field
            else:
                data_b64 = ""
            try:
                raw_bytes = base64.b64decode(data_b64) if data_b64 else b""
            except Exception:
                raw_bytes = b""

            if not raw_bytes:
                # Empty or malformed account data
                continue

            discriminator = raw_bytes[0]
            if discriminator == 0:
                # Pending: the feature exists on chain but is not activated yet
                gates.append({
                    "id": pubkey,
                    "status": "pending",
                    "activation_slot": None,
                })
            elif discriminator == 1 and len(raw_bytes) >= 9:
                # Active: activation_slot is bytes 1..9 as little-endian u64
                slot = struct.unpack("<Q", raw_bytes[1:9])[0]
                gates.append({
                    "id": pubkey,
                    "status": "active",
                    "activation_slot": slot,
                })
            # Otherwise an unknown format, skipped silently
        self.api_cache.set("feature_gates", self._chain_key(), {"epoch": self.current_epoch, "gates": gates})
        return gates

    def _gates_by_address(self):
        """v3.22: the answer of getProgramAccounts for the gates that anybody has told us about: the code of the clients
        (upgrades.json), this chain when it was read before, and the gates of the test clusters. Agave 5.0 has no scans."""
        doc, old = self.upgrades_doc or {}, (self.api_cache.get("feature_gates", self._chain_key(), 10**9) or {}).get("gates", [])
        ids = set(doc.get("texts", {})) | {g for x in doc.get("sets", {}).values() for g in x["gates"]} | {g["id"] for g in old}
        ids |= set((PQ_GATE_IDS.get(self.cluster) or {}).values()) | set(CONSENSUS_FEATURE_IDS.get(self.cluster, ())) | set(self._agave_feature_names())
        opened = {g["id"]: (FEATURE_PROGRAM, struct.pack("<BQ", 1, g["activation_slot"])) for g in old if g["status"] == "active"}
        try:
            got = self._accounts(sorted(ids))
        except RuntimeError as e:
            if "429" in str(e) or not opened:
                raise
            got = {**opened, **self._accounts(sorted(ids - set(opened)), 10)}       # a public node: an open gate stays open, so a few calls are enough
        found = [{"pubkey": a, "account": {"data": [base64.b64encode(raw).decode(), "base64"]}} for a, (owner, raw) in got.items() if owner == FEATURE_PROGRAM]
        if len(found) < 100:                                        # every chain has more, so this is not the whole answer
            raise RuntimeError(f"only {len(found)} feature accounts by address")
        return found

    def _cli_feature_table(self, max_age_s):
        """v3.13.9: {feature id: [status, activation slot, description]} from
        `solana feature status --display-all`, {} when it fails.

        --display-all is critical: without it the CLI hides "old" active features.
        The command makes 8 RPC calls, a third of all that a cycle used to make, and
        its descriptions stay the same for months, so an answer not older than
        max_age_s is used again. When the command fails, an older one is better
        than none, but only for the descriptions (max_age_s > 0).
        """
        key = self._chain_key()
        table = self.api_cache.get("feature_cli", key, max_age_s)
        if table:
            return table
        table = {}
        try:
            r = subprocess.run(["solana", "--url", self.cluster_url, "feature", "status", "--display-all"],
                               capture_output=True, text=True, timeout=30)
            if r.returncode == 0:
                for line in r.stdout.splitlines():
                    line = line.rstrip()
                    if not line or line.startswith(("Feature ", "Software ", "Tool ", "---", "To ")):
                        continue
                    parts = [p.strip() for p in line.split("|")]
                    if len(parts) >= 4 and len(parts[0]) >= 32:
                        table[parts[0]] = [parts[1], parts[2], "|".join(parts[3:]).strip()]
            else:
                logger.warning(f"⚠️  CLI feature status returned {r.returncode}")
        except subprocess.TimeoutExpired:
            logger.warning("⚠️  CLI feature status timeout")
        except Exception as e:
            logger.warning(f"⚠️  CLI feature status: {type(e).__name__}")
        if table:
            self.api_cache.set("feature_cli", key, table)
            logger.info(f"  📝 Got {len(table)} feature descriptions from CLI")
        elif max_age_s:
            table = self.api_cache.get("feature_cli", key, 10**9) or {}
        return table

    def _find_pq_gates(self, gates):
        """v3.18: {name: {"id", "active", "since_slot", "epoch"}} of PQ_GATES. id is null while agave has no such
        gate, active is null when the gates of the cluster could not be read. epoch: when it became active,
        or, for a gate that waits on chain, when it will: the next one."""
        try:
            names, state = {**self._agave_feature_names(), **(self.upgrades_doc or {}).get("texts", {})}, {g["id"]: g for g in gates or []}
            for name, simd in PQ_GATES.items():
                known = [pk for pk, text in names.items() if re.sub(r"[^a-z0-9]", "", text.lower()).startswith(simd)]
                known.sort(key=lambda pk: "finali" not in names[pk].lower())     # SIMD-0772 has three gates, the last one starts the votes
                known += [pk for pk in (PQ_GATE_IDS.get(self.cluster) or {}).get(name, "").split()]
                pk = next((pk for pk in known if pk in state), known[0] if known else None)
                g = state.get(pk)
                slot, epoch = (g or {}).get("activation_slot"), None
                if g and g["status"] == "active" and slot is not None:
                    epoch = self._epoch_of_slot(slot)
                elif g and self.current_epoch is not None:
                    epoch = self.current_epoch + 1
                self.pq_gates[name] = {"id": pk, "active": None if gates is None else bool(g and g["status"] == "active"),
                                       "since_slot": slot, "epoch": epoch}
        except Exception as e:
            self.pq_gates = {}
            logger.warning(f"⚠️  Post-quantum gates: {type(e).__name__}: {e}")

    def _attach_upgrades(self):
        """v3.21: metrics.upgrades, record.upgrades and the readiness for post-quantum signatures, see upgrades.py."""
        if not self.upgrades_doc or self.gate_epochs is None:
            return
        try:
            recs = {r.vote_account: r for r in self.records if r.is_validator and r.vote_account and r.activated_stake_lamports}
            nodes = [(v, r.activated_stake_lamports, r.client_type, r.version, r.feature_set) for v, r in recs.items()]
            self.upgrades, mine = upgrades.report(self.upgrades_doc, nodes, self.gate_epochs, self.cluster)
            for vote, row in mine.items():
                recs[vote].upgrades = row
            for name, gate in self.pq_gates.items():
                pct, n = upgrades.gate_support(self.upgrades_doc, nodes, gate["id"])
                self.pq_ready[name] = {"ready_stake_pct": pct, "ready_validators": n}
            q = self.upgrades["queue"]
            logger.info(f"⏫ Upgrades: {len(q)} gates in the queue, {min((g['ready_stake_pct'] for g in q), default=100)}% of stake ready for all of them, software of {self.upgrades['identified_stake_pct']}% identified")
        except Exception as e:
            logger.warning(f"⚠️  Upgrades: {type(e).__name__}: {e}")

    def _pair_with_mainnet(self):
        """On testnet: which identity of mainnet a node belongs to, from the last snapshot of mainnet, where testnet_pubkey names it."""
        if self.cluster != "testnet":
            return
        try:
            with open(os.path.join(self.data_dir, "current", "mainnet-beta", "validators.json")) as f:
                pairs = [(r.get("activated_stake_lamports") or 0, r["testnet_pubkey"], r["identity_pubkey"]) for r in json.load(f)["records"] if r.get("testnet_pubkey")]
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            logger.debug(f"nodes of mainnet and of testnet: {type(e).__name__}")
            return
        owner = {node: identity for _, node, identity in sorted(pairs)}      # two that name the same one: the larger of them
        for r in self.records:
            r.mainnet_pubkey = owner.get(r.identity_pubkey)

    def _testnet_nodes(self, now):
        """The validators of testnet from the last snapshot of it, for the delegation program; None when it is missing or older than two hours."""
        try:
            with open(os.path.join(self.data_dir, "current", "testnet", "validators.json")) as f:
                doc = json.load(f)
            if (now - datetime.fromisoformat(doc["meta"]["timestamp"])).total_seconds() > 7200:
                return None
            return {"epoch": doc["meta"]["epoch"], "versions": self.upgrades_doc["program"].get("testnet"),
                    "nodes": {r["identity_pubkey"]: (r.get("client_type"), r.get("version"), bool(r.get("delinquent"))) for r in doc["records"]},
                    "places": {r["identity_pubkey"]: {"provider": g.get("provider"), "country_code": g["country_code"], "city": g.get("metro") or g.get("city")}
                               for r in doc["records"] for g in [r.get("geolocation") or {}] if g.get("country_code") not in (None, "", "??")}}        # v3.37
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            logger.debug(f"testnet nodes of the program: {type(e).__name__}")
            return None

    def _program_official(self):
        """v3.29: what the Foundation has written down about its program, program/official.json of program_watch.py; None when it is missing or too old."""
        try:
            with open(os.path.join(self.data_dir, "program", "official.json")) as f:
                doc = json.load(f)
            return doc if self.current_epoch - doc["mainnet-beta"]["epoch"] <= PROGRAM_MAX_EPOCHS else None
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError) as e:
            logger.warning(f"⚠️  Delegation program: official.json is unreadable ({type(e).__name__})")
            return None

    def _program_stake(self):
        """v3.30: where the stake of the program is right now, program/stake.json of program_stake.py; None when it is missing or nobody has looked for hours."""
        try:
            with open(os.path.join(self.data_dir, "program", "stake.json")) as f:
                doc = json.load(f)
            return doc if (datetime.now(timezone.utc) - datetime.fromisoformat(doc["at"])).total_seconds() <= PROGRAM_STAKE_OLD_S else None
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError) as e:
            logger.warning(f"⚠️  Delegation program: stake.json is unreadable ({type(e).__name__})")
            return None

    def _attach_program(self):
        """v3.28: record.sfdp and metrics.sfdp, who in the delegation program of the Foundation meets its rules, see delegation_program.py.
        Who is in it comes from Trillium (sfdp_state), the releases from upgrades.json, the votes from record.votes, what only the
        Foundation knows from its own pages (_program_official)."""
        if self.cluster != "mainnet-beta" or self.current_epoch is None:
            return
        try:
            versions = ((self.upgrades_doc or {}).get("program") or {}).get(self.cluster) or {}
            recs = {r.vote_account: r for r in self.records if r.is_validator and r.vote_account and r.sfdp_state == "Approved"}
            if not recs or not versions:
                return
            def place(r):
                g = self.geo_data.get(r.ip_address) if r.ip_address else None
                return (g.provider or g.asn_name, g.country_code, g.metro or g.city) if g and g.country_code and g.country_code != "??" and (g.provider or g.asn_name) else None

            votes = {r.vote_account: r.votes for r in self.records if r.is_validator and r.vote_account and r.votes}
            enough = lambda ep: ep and ep.get("admitted") and (ep.get("possible") or 0) >= VOTES_MIN_POSSIBLE
            then, so_far = (delegation_program.arrived({v: (ep["possible"], ep["missed"]) for v, ep in rows if enough(ep)}) for rows in
                            ([(v, x.get("previous")) for v, x in votes.items() if (x.get("previous") or {}).get("epoch") == self.current_epoch - 1], votes.items()))
            sol = lambda r: (r.activated_stake_lamports or 0) / LAMPORTS_PER_SOL
            people = [{"vote": v, "identity": r.identity_pubkey, "client": r.client_type, "version": r.version, "commission": r.commission,
                       "mev": r.mev_commission / 100 if r.mev_commission is not None else None, "votes": (then.get(v), so_far.get(v)),
                       "others_sol": sol(r) * (1 - r.stake_sources["foundation_pct"] / 100) if r.stake_sources else None,
                       "stake_sol": sol(r), "stake_pct": r.stake_percentage, "testnet": r.testnet_pubkey, "place": place(r)} for v, r in recs.items()]
            now, begins = datetime.now(timezone.utc), self._epoch_begins
            self.sfdp, mine = delegation_program.report(versions, self.current_epoch, people, now.date().isoformat(), begins, self._testnet_nodes(now),
                                                             [(place(r), r.stake_percentage) for r in self.records if r.is_validator and r.stake_percentage], self._program_official(), self._program_stake(), self.chain.get("slot_time_ms_typical"))
            if self.sfdp:
                self.sfdp["updated"] = self.upgrades_doc.get("generated")
            for vote, row in mine.items():
                recs[vote].sfdp = row
            if self.sfdp:
                logger.info(f"✅ Delegation program: {self.sfdp['validators']} validators, {self.sfdp['fail_any']} miss a rule now, "
                            + ", ".join([f"{v['not_ready']} from epoch {v['epoch']}" for v in self.sfdp["versions"][1:]] + [f"{n} by {k}, announced" for k, n in self.sfdp["will_fail"].items() if n])
                            + (f", the Foundation has judged epoch {self.sfdp['official']['epoch']}" if self.sfdp["official"] else ""))
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Delegation program: {type(e).__name__}: {e}")

    def _agave_feature_names(self):
        """v3.13: {feature pubkey: description} from the agave master feature
        catalog, cached in api_cache for AGAVE_FEATURE_NAMES_TTL_S. On any
        fetch or parse error the last cached copy of any age is returned;
        {} when nothing is known."""
        cached = self.api_cache.get("feature_names", "agave-master", AGAVE_FEATURE_NAMES_TTL_S)
        if cached:
            return cached
        try:
            r = requests.get(AGAVE_FEATURE_SET_URL, timeout=20)
            r.raise_for_status()
            names = parse_agave_feature_names(r.text)
            if len(names) < AGAVE_FEATURE_NAMES_MIN:
                raise ValueError(f"only {len(names)} entries parsed")
            self.api_cache.set("feature_names", "agave-master", names)
            logger.info(f"  📚 agave feature catalog refreshed: {len(names)} gates")
            return names
        except Exception as e:
            logger.warning(f"⚠️  agave feature catalog: {e}; using the stale copy if any")
            return self.api_cache.get("feature_names", "agave-master", 10**9) or {}

    def _epoch_of_slot(self, slot):
        """The epoch of a slot of this chain, counted back from now in epochs of the present length."""
        if slot is None or not self.slots_in_epoch or None in (self.current_slot, self.current_epoch, self.slot_index):
            return None
        start = self.current_slot - self.slot_index
        return self.current_epoch if slot >= start else self.current_epoch - (start - slot + self.slots_in_epoch - 1) // self.slots_in_epoch

    def _derive_consensus(self, features_raw, descriptions, source="rpc"):
        """Explicit consensus state of the cluster (v3.10).

        Positive evidence only: the cluster runs Alpenglow when the SIMD-0326
        feature account is ACTIVE on this chain. Pending or absent both mean
        Tower BFT (absent is the normal state right after a regenesis, before
        the gate is created). The feature is found by its CLI catalog
        description (stable across clusters) with a per-cluster id fallback,
        and the matched id is recorded so nobody downstream has to guess.
        activation_epoch assumes a constant epoch length between activation
        and now (exact on the community cluster, fine for recent slots on the
        public clusters); activation_slot is the exact on-chain value.
        """
        def norm(s):
            return "".join(ch for ch in (s or "").lower() if ch.isalnum())
        # v3.10.1: the catalog has two SIMD-0326 gates (consensus itself and
        # "fast leader handover"); prefer the consensus one, never the handover.
        cands = [f for f in features_raw if "simd0326" in norm(descriptions.get(f["id"]))]
        hit = next((f for f in cands if "consensus" in norm(descriptions.get(f["id"]))), None)
        if hit is None:
            hit = next((f for f in cands if "handover" not in norm(descriptions.get(f["id"]))), None)
        if hit is None:
            fallback = CONSENSUS_FEATURE_IDS.get(self.cluster, ())
            for f in features_raw:
                if f["id"] in fallback:
                    hit = f; break
        if hit is None:
            return {"mode": "tower", "simd_0326": "absent", "feature_id": None,
                    "activation_slot": None, "activation_epoch": None, "source": source}
        act_slot = hit.get("activation_slot")
        act_epoch = hit.get("activation_epoch")  # set on the CLI path only
        if act_epoch is None:
            act_epoch = self._epoch_of_slot(act_slot)
        return {
            "mode": "alpenglow" if hit["status"] == "active" else "tower",
            "simd_0326": hit["status"],
            "feature_id": hit["id"],
            "activation_slot": act_slot,
            "activation_epoch": act_epoch,
            "source": source,
        }

    def _fetch_bls_pubkeys(self):
        """v3.10: the key with which every validator signs its votes under Alpenglow (SIMD-0387), on every cluster.
        v3.40.1: straight from the vote accounts, a hundred in one call and only the bytes that say it. Before that every account took a call
        of the CLI and its answer was kept for a week, as if the key could not change. It does, together with the authorized voter."""
        rows = [r for r in self.records if r.is_validator and r.vote_account]
        key, now = f"{self.cluster}:{(self.genesis_hash or 'nogenesis')[:8]}", int(time.time())
        known = self.api_cache.get("bls_keys", key, 10**9) or {}                    # {vote account: [key or null, when it was read]}
        read_at = lambda v: known.get(v, (None, 0))[1]
        votes = {r.vote_account for r in rows}
        due = sorted((v for v in votes if now - read_at(v) >= BLS_KEYS_S), key=lambda v: (read_at(v), v))
        got, said = {}, None
        for size, calls in ((100, 100), (10, 10)):                                  # a public node gives only ten at a time: a few calls, the rest next time
            left = [v for v in due if v not in got][:size * calls]
            try:
                for i in range(0, len(left), size):
                    part = left[i:i + size]
                    answer = self._rpc_json("getMultipleAccounts", [part, {"encoding": "base64", "dataSlice": {"offset": 0, "length": max(BLS_AT.values()) + BLS_LENGTH}}], timeout=30)
                    got.update({v: bls_of(base64.b64decode(x["data"][0])) if x else None for v, x in zip(part, answer["value"])})
                break
            except Exception as e:                                                  # the last known keys stay
                said = no_key(str(e))
        if got:
            known.update({v: [k, now] for v, k in got.items()})
            self.api_cache.set("bls_keys", key, {v: x for v, x in known.items() if v in votes or now - x[1] < 86400})
        for r in rows:
            r.bls_pubkey = known.get(r.vote_account, (None,))[0]
        logger.info(f"🔑 BLS pubkeys: {len(got)} of {len(due)} read, {sum(bool(r.bls_pubkey) for r in rows)}/{len(rows)} validators have one" + (f" ({said})" if said else ""))

    def _process_geolocation(self):
        logger.info(f"🌍 Geolocation for {len(self.all_ips)} IPs...")
        self.geo_data = self.geo_service.process_ips(list(self.all_ips))
        self.geo_discrepancies = [g for g in self.geo_data.values() if g.discrepancy]
        if self.geo_discrepancies:
            logger.warning(f"⚠️  {len(self.geo_discrepancies)} discrepancies")
            for d in self.geo_discrepancies[:5]: logger.warning(f"  {d.ip}: {d.discrepancy_details}")

    def _apply_geo_overrides(self):
        """Apply geo overrides from DZ devices and admin entries.
        DZ auto: only applies when there's a discrepancy (city-level diff with same country = OK).
        Admin: always tries to apply (has explicit country_code).
        When switching primary: updates ALL geo fields from expanded alternatives.
        """
        if not self.geo_overrides: return
        applied = 0; skipped_no_disc = 0; unresolved = 0
        for ip, override in self.geo_overrides.items():
            geo = self.geo_data.get(ip)
            if not geo: continue
            override_city = override.get("city", "")
            override_cc = override.get("country_code")  # None/missing for DZ, set for admin
            is_dz_auto = override.get("source") == "doublezero-verified"

            # DZ auto without discrepancy → geo is probably fine, skip
            if is_dz_auto and not override_cc and not geo.discrepancy:
                skipped_no_disc += 1; continue

            # Check if current primary already matches
            if override_cc and geo.country_code == override_cc: continue
            if not override_cc and override_city and normalize_city(geo.city).lower() == override_city.lower(): continue

            # Find best matching source in alternatives
            best_source = None
            if geo.discrepancy_alternatives:
                # Pass 1: exact city match
                for src_name, alt in geo.discrepancy_alternatives.items():
                    alt_city = alt.get("city", "")
                    if override_cc and alt.get("country") == override_cc:
                        best_source = src_name; break
                    elif override_city and alt_city:
                        if override_city.lower() in alt_city.lower() or alt_city.lower() in override_city.lower():
                            best_source = src_name; break
                # Pass 2: if DZ auto, try any source with different country (carrier IP)
                if not best_source and is_dz_auto and not override_cc:
                    for src_name, alt in geo.discrepancy_alternatives.items():
                        if alt.get("country") and alt["country"] != geo.country_code:
                            best_source = src_name; break

            if best_source and geo.discrepancy_alternatives:
                alt = geo.discrepancy_alternatives[best_source]
                original_cc = geo.country_code; original_primary = geo.primary_source

                # Update ALL geo fields from expanded alternative
                geo.country_code = alt.get("country", geo.country_code)
                geo.city = alt.get("city") or override_city or geo.city
                geo.region = alt.get("region", "")
                if alt.get("latitude") is not None: geo.latitude = alt["latitude"]
                if alt.get("longitude") is not None: geo.longitude = alt["longitude"]
                # Country name + continent: derive from our mapping (works for
                # all sources, since ipinfo/ipapi only give a 2-letter code and
                # geojs gives a name we can ignore in favor of canonical mapping).
                # (v6.x bugfix — previously ipinfo path stored the code as the name)
                geo.country = country_name_from_code(geo.country_code)
                geo.continent_code = continent_from_code(geo.country_code)
                geo.primary_source = best_source
                geo.confidence = "high"

                # Parse ASN from alternative
                alt_org = alt.get("org", "")
                alt_asn = alt.get("asn", "")
                if alt_asn and isinstance(alt_asn, str) and alt_asn.startswith("AS"):
                    geo.asn = alt_asn.split()[0]
                    try: geo.asn_number = int(geo.asn.replace("AS",""))
                    except: pass
                if alt_org:
                    geo.asn_name = alt_org.split(None,1)[-1] if alt_org.startswith("AS") else alt_org

                geo.sources["_geo_override"] = {
                    "source": override.get("source", "unknown"),
                    "original_primary": original_primary,
                    "original_country": original_cc,
                    "matched_via": best_source,
                }
                applied += 1
            else:
                # No matching source — annotate only if admin override
                if not is_dz_auto:
                    geo.sources["_geo_override"] = {
                        "source": override.get("source", "unknown"),
                        "original_primary": geo.primary_source,
                        "original_country": geo.country_code,
                        "matched_via": None,
                        "suggested_city": override_city,
                    }
                    unresolved += 1
                # DZ auto with discrepancy but no matching source — skip silently

        parts = [f"{applied} applied"]
        if skipped_no_disc: parts.append(f"{skipped_no_disc} skipped (no discrepancy)")
        if unresolved: parts.append(f"{unresolved} unresolved")
        if applied or unresolved:
            logger.info(f"🗺️  Geo overrides: {', '.join(parts)}")

    def _watched_locations(self):
        """v3.14: {ip: result} of geo_watch.py, {} without the file. A proof stays good for weeks, so its age does not matter.
        A result has "place" when ping proved it, since v3.25 otherwise "route" or "region" when they are known."""
        try:
            with open(os.path.join(self.data_dir or "", WATCH_DIR, GEO_WATCH_FILE)) as f:
                return {ip: a for ip, a in json.load(f)["addresses"].items() if a.get("place") or a.get("route") or a.get("region")}
        except FileNotFoundError:
            return {}
        except Exception as e:
            logger.warning(f"⚠️  locations by ping: {type(e).__name__}: {e}"); return {}

    def _apply_measured_locations(self):
        """v3.13.8: a location measured by ping wins over what the databases say about the address.

        geo_measured.yaml holds what was checked by hand. Since v3.14 geo_watch.py goes over
        all addresses by itself; of the two the newer measurement counts. It proves a city, not
        a district, so a suburb in the database is not a mistake.
        """
        by_hand = load_measured_locations(os.path.join(os.path.dirname(os.path.abspath(__file__)), GEO_MEASURED_FILE))
        seen = self._watched_locations()
        watched = {ip: a for ip, a in seen.items() if a.get("place")}
        moved = 0

        def correct(geo, source, **to):
            """The databases are wrong: their answer goes to the alternatives."""
            before = {"country": geo.country_code, "city": geo.city, "region": geo.region, "latitude": geo.latitude,
                      "longitude": geo.longitude, "org": geo.asn_name, "asn": geo.asn}
            geo.discrepancy_alternatives = {**(geo.discrepancy_alternatives or {}), geo.primary_source: before}
            geo.discrepancy_details = f"{source}={to['city']}, {to['country_code']}; {geo.primary_source}={geo.city}, {geo.country_code}"
            geo.discrepancy = True
            for k in ("city", "region", "country_code", "latitude", "longitude"):
                setattr(geo, k, to[k])
            geo.country, geo.continent_code = country_name_from_code(geo.country_code), continent_from_code(geo.country_code)
            geo.primary_source = source

        for ip, geo in self.geo_data.items() if by_hand or watched else ():
            addr = ipaddress.ip_address(ip)
            e, w = next((e for net, e in by_hand if addr in net), None), watched.get(ip)
            if w and (not e or w["checked"] >= str(e["checked"])):
                e = {"region": "", **w["place"], **{k: w.get(k) for k in ("rtt_ms", "from", "networks", "checked")}}
                same = geo.latitude is not None and geo.longitude is not None and \
                    distance_km((geo.latitude, geo.longitude), (e["latitude"], e["longitude"])) <= SAME_PLACE_KM
            elif e:
                same = (geo.country_code, normalize_city(geo.city)) == (e["country_code"], e["city"])
            else:
                continue
            geo.sources["_measured"] = {"rtt_ms": e["rtt_ms"], "from": e.get("from", e["city"]),        # the city of the closest probe
                                        "networks": e["networks"], "checked": str(e["checked"])}
            if not same:
                correct(geo, "ping", **{k: e[k] for k in ("city", "region", "country_code", "latitude", "longitude")})
                moved += 1
            geo.confidence = "high"

        # v3.23: those that do not answer, see proven_places.py
        places = proven_places.Places(Metros(), self.dc_overrides)
        for ip, w in watched.items():
            places.add(ip, *(w["place"].get(k) for k in ("country_code", "city", "latitude", "longitude")))
        for ip, geo in self.geo_data.items():
            if geo.sources.get("_measured"):
                places.add(ip, geo.country_code, geo.city, geo.latitude, geo.longitude)
        basis = Counter()
        for ip, geo in self.geo_data.items():
            if geo.sources.get("_measured") or (geo.sources.get("_geo_override") or {}).get("matched_via"):
                continue
            now = geo.country_code, places.metros.of(geo.city, geo.country_code, geo.latitude, geo.longitude)
            near, only = places.neighbours(ip), places.only.get(((self.dc_overrides.get(geo.asn) or {}).get("display_name"), geo.country_code))
            route, region = ((seen.get(ip) or {}).get(k) for k in ("route", "region"))          # v3.25: geo_route.py, cloud_regions.py
            there = lambda x: (x["place"]["country_code"], places.metros.of(x["place"]["city"], x["place"]["country_code"], x["place"]["latitude"], x["place"]["longitude"]))
            at = None
            if near:
                to, geo.sources["_basis"], geo.sources["_neighbours"] = near[:2], "neighbours", near[2]
            elif route and (route["heard"] or there(route) == now):     # a node that never answers is not moved
                to, geo.sources["_basis"] = there(route), "route"
                geo.sources["_route"], at = {k: route[k] for k in ("router", "rtt_ms", "networks", "checked")}, (route["place"]["latitude"], route["place"]["longitude"])
            elif region:
                to, geo.sources["_basis"], geo.sources["_region"] = there(region), "only_site", f"{region['cloud']} {region['name']}"
                at = region["place"]["latitude"], region["place"]["longitude"]
            elif only:
                to, geo.sources["_basis"] = (geo.country_code, only), "only_site"
            else:
                continue
            at = places.spot(*to) or at
            if to != now and at:
                correct(geo, geo.sources["_basis"], city=to[1], region="", country_code=to[0], latitude=at[0], longitude=at[1])
                basis[geo.sources["_basis"]] += 1
        if moved or basis:
            logger.info(f"Locations corrected: {moved} by ping, " + ", ".join(f"{n} by {k}" for k, n in basis.items()))

    def _read_second_servers(self):
        """v3.37: the two servers of every validator that has been seen at two, from second_server.json (second_server.py, once an epoch). It has
        their addresses, which are looked up together with all others."""
        self.second, self.second_written = {}, None
        try:
            with open(os.path.join(self.data_dir or "", "epochs", self.cluster, "second_server.json")) as f:
                doc = json.load(f)
            if not self.genesis_hash or doc["meta"]["genesis"] == self.genesis_hash:
                self.second, self.second_written = doc["validators"], doc["written"]
                self.all_ips.update(x[k] for x in self.second.values() for k in ("main", "second"))
        except FileNotFoundError:
            return
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Second servers: {type(e).__name__}: {e}")

    def _attach_second_servers(self):
        """v3.37: record.second_server and metrics.second_servers. switched.json remembers where everybody was a minute ago, and second_nodes.json
        tells geo_watch.py which addresses to ping. Both have addresses and stay here."""
        self.second_servers = None
        if not self.second:
            return
        try:
            folder, now, before = os.path.join(self.data_dir, "epochs", self.cluster), time.time(), {}
            path = os.path.join(folder, "switched.json")
            if os.path.exists(path):
                with open(path) as f:
                    doc = json.load(f)
                before = doc["votes"] if doc["written"] == self.second_written else {}
            def place(ip):
                g = self.geo_data.get(ip)
                known = g and g.country_code and g.country_code != "??"
                return {"provider": g.provider, "country_code": g.country_code, "city": g.metro or normalize_city(g.city), "basis": basis_of(g)} if known else None
            state, nodes, rows, everybody = {}, [], [], []
            for r in self.records:
                if not r.is_validator or not r.vote_account:
                    continue
                x = self.second.get(r.vote_account)
                if not x:
                    if not r.delinquent:
                        everybody.append((place(r.ip_address), r.stake_percentage or 0, None))
                    continue
                here = r.ip_address if r.seen_epoch is None else None
                state[r.vote_account] = row = second_server.follow(x, before.get(r.vote_account), here, now)
                on = {x["main"]: "main", x["second"]: "second"}.get(here, "another") if here else None
                waits = next((n for n in self.ip_to_records.get(x["main"] if on == "second" else x["second"], ()) if not n.is_validator), None)
                kind, times, last = second_server.told(x, row, waits is not None, now)
                main, second = place(x["main"]), place(x["second"])
                r.second_server = {"kind": kind, "times": times, "last": last, "second": second, "main": main, "apart": second_server.apart(main, second),
                                   "runs_on": on, "since": row[1] if here else None, "waits": {"in_gossip": waits is not None, "version": waits.version if waits else None}}
                if not r.delinquent:
                    rows.append((r.second_server, r.stake_percentage or 0))
                    everybody.append((place(r.ip_address), r.stake_percentage or 0, second_server.other(r.second_server)))
                if waits is not None and self.geo_data.get(waits.ip_address):
                    nodes.append({"ip_address": waits.ip_address, "identity_pubkey": waits.identity_pubkey, "name": r.name, "gossip_port": waits.gossip_port,
                                  "activated_stake_lamports": r.activated_stake_lamports, "geolocation": self._build_record(waits)["geolocation"]})
            self.second_servers = second_server.summary(rows, everybody)
            for name, doc in (("switched.json", {"written": self.second_written, "votes": state}), ("second_nodes.json", {"records": nodes})):
                with open(os.path.join(folder, name + ".tmp"), "w") as f:
                    json.dump(doc, f, separators=(",", ":"))
                os.replace(os.path.join(folder, name + ".tmp"), os.path.join(folder, name))
        except Exception as e:                    # the snapshot does not wait for it
            logger.warning(f"⚠️  Second servers: {type(e).__name__}: {e}")

    def _detect_co_hosted(self):
        c = 0
        for ip, nodes in self.ip_to_records.items():
            if len(nodes)<=1: continue
            vals = [n for n in nodes if n.is_validator]; others = [n for n in nodes if n.role=="unknown-node"]
            if vals and others:
                vpks = [v.identity_pubkey for v in vals]
                for o in others: o.role="co-hosted"; o.is_co_hosted=True; o.co_hosted_with=vpks; c+=1
        if c: logger.info(f"🔗 {c} co-hosted nodes")

    # v3.11: version status is computed INSIDE a client family and by rank,
    # never by arithmetic on version numbers, so a renumbering (Firedancer
    # 0.6xx -> 1.1.3, FireBAM 0.1xx -> 26.08.2) simply becomes the top rank.
    # Agave forks share Agave's numbering and form one family; every other
    # canonical client is its own family.
    VERSION_FAMILY_OF = {
        "Agave": "agave-line", "Jito": "agave-line", "JitoBAM": "agave-line",
        "HarmonicAgave": "agave-line", "Paladin": "agave-line",
        "Rakurai": "agave-line", "Raiku": "agave-line", "AgaveYuca": "agave-line",
        "Frankendancer": "frankendancer", "HarmonicFrankendancer": "frankendancer", "FrankenBAM": "frankendancer",
        "Firedancer": "firedancer",  # HarmonicFiredancer deliberately absent: own family (Firedancer 26.x numbering while Firedancer is on 1.1.x)
        "FireBAM": "firebam",
    }
    VERSION_FAMILY_MIN = 5        # smaller families get version_status null
    VERSION_ROLLOUT_SHARE = 0.30  # next-lower (major, minor) is still "current" above this share
    VERSION_ANCHOR_SHARE = 0.05   # v3.11.1: the top rank must hold at least this share of the family

    @staticmethod
    def _version_mm(ver):
        """(major, minor) of a version string, or None when unparseable."""
        if not ver or ver in ("unknown", "-"):
            return None
        parts = str(ver).lstrip("vV").split(".")
        nums = []
        for part in parts[:2]:
            m = re.match(r"\d+", part)  # tolerate "3-beta", "0-rc1", "1xx" style parts
            if not m:
                return None
            nums.append(int(m.group(0)))
        return (nums[0], nums[1] if len(nums) > 1 else 0)

    def _determine_version_status(self):
        by_family = defaultdict(list)
        for r in self.records:
            if not r.is_validator:
                continue
            fam = self.VERSION_FAMILY_OF.get(r.client_type or "", r.client_type or "Unknown")
            by_family[fam].append(r)
        for fam, recs in by_family.items():
            parsed = [(self._version_mm(r.version), r) for r in recs]
            counts = Counter(mm for mm, _ in parsed if mm is not None)
            population = sum(counts.values())
            if fam == "Unknown" or population < self.VERSION_FAMILY_MIN:
                for _, r in parsed:
                    r.version_status = None
                continue
            ranked = sorted(counts.keys(), reverse=True)  # highest (major, minor) first
            # v3.11.1: anchor = highest version with a real share; builds above
            # it (MUC volunteers, experiments) are "current" too, never a yardstick
            anchor = next((mm for mm in ranked if counts[mm] / population >= self.VERSION_ANCHOR_SHARE), ranked[0])
            current = {mm for mm in ranked if mm >= anchor}
            below = [mm for mm in ranked if mm < anchor]
            if below and counts[below[0]] / population >= self.VERSION_ROLLOUT_SHARE:
                current.add(below[0])
            rest = [mm for mm in ranked if mm not in current]
            outdated = {rest[0]} if rest else set()
            for mm, r in parsed:
                if mm is None:
                    r.version_status = None
                elif mm in current:
                    r.version_status = "current"
                elif mm in outdated:
                    r.version_status = "outdated"
                else:
                    r.version_status = "ancient"
    def _calculate_superminority(self):
        vals = sorted([r for r in self.records if r.is_validator and r.stake_percentage is not None],
                      key=lambda r: r.stake_percentage, reverse=True)
        cum = 0
        for r in vals:
            prev = cum; cum += r.stake_percentage
            r.cumulative_stake_percent = round(cum, 6)
            r.is_superminority = prev < 33.33

    # ----------------------------------------------------------------
    # METRICS
    # ----------------------------------------------------------------

    def calculate_metrics(self):
        online = [r for r in self.records if r.ip_address]
        all_val = [r for r in self.records if r.is_validator]
        online_val = [r for r in all_val if r.ip_address]
        rpc = [r for r in online if r.is_rpc]

        # Endpoint metrics with reachability included
        ep_metrics = {}
        for prov in set(r.endpoint_provider for r in self.endpoint_records if r.endpoint_provider):
            peps = [r for r in self.endpoint_records if r.endpoint_provider == prov]
            m = self._cat_metrics(peps)
            m["reachable"] = sum(1 for r in peps if r.endpoint_reachable is True)
            m["unreachable"] = sum(1 for r in peps if r.endpoint_reachable is False)
            m["unverifiable"] = sum(1 for r in peps if r.endpoint_reachable is None)
            # v3.13: the same numbers per service (bam, block-engine, ...) so
            # the frontend can show e.g. "BAM nodes reachable / total".
            by_service = {}
            for svc in sorted(set(r.endpoint_service for r in peps if r.endpoint_service)):
                seps = [r for r in peps if r.endpoint_service == svc]
                sm = self._cat_metrics(seps)
                sm["reachable"] = sum(1 for r in seps if r.endpoint_reachable is True)
                sm["unreachable"] = sum(1 for r in seps if r.endpoint_reachable is False)
                sm["unverifiable"] = sum(1 for r in seps if r.endpoint_reachable is None)
                by_service[svc] = sm
            m["by_service"] = by_service
            ep_metrics[prov] = m

        # DZ
        dz_all = [r for r in self.records if r.dz_connected or r.is_dz_device]
        dz_v = [r for r in dz_all if r.is_validator]
        tv = len(all_val)
        dvs = sum(r.stake_percentage or 0 for r in dz_v)

        # Connection type breakdown
        dz_ibrl = len([r for r in dz_v if r.dz_connection_type == "ibrl"])
        dz_mc = len([r for r in dz_v if r.dz_connection_type == "multicast"])
        dz_both = len([r for r in dz_v if r.dz_connection_type == "ibrl+multicast"])
        dz_unknown = len([r for r in dz_v if r.dz_connected and not r.dz_connection_type])

        # Multicast publisher stats
        mc_pubs = [r for r in all_val if r.dz_multicast_publisher]
        mc_pub_stake = sum(r.stake_percentage or 0 for r in mc_pubs)

        # Multicast groups — normalize field names from API vs CLI
        mc_groups = []
        for g in self.dz_multicast_groups:
            pubs = g.get("publisher_count", g.get("publishers", 0)) or 0
            subs = g.get("subscriber_count", g.get("subscribers", 0)) or 0
            mc_groups.append({
                "code": g.get("code"), "multicast_ip": g.get("multicast_ip"),
                "max_bandwidth": _format_bandwidth(g.get("max_bandwidth")),
                "publishers": pubs,
                "subscribers": subs, "status": str(g.get("status") or "").capitalize() or None,
            })

        # Contributors summary
        dz_contribs = None
        if self.dz_contributors_data:
            dz_contribs = []
            for c in sorted(self.dz_contributors_data, key=lambda x: x.get("device_count", 0), reverse=True):
                entry = {"code": c.get("code"), "name": c.get("name"), "devices": c.get("device_count", 0),
                         "links": c.get("link_count", 0)}
                in_bps = c.get("in_bps"); out_bps = c.get("out_bps")
                if in_bps is not None: entry["in_bandwidth"] = _format_bandwidth(in_bps)
                if out_bps is not None: entry["out_bandwidth"] = _format_bandwidth(out_bps)
                dz_contribs.append(entry)

        dz_metrics = {
            "total": len(dz_all),
            "validators": len(dz_v), "validators_percent": round(len(dz_v)/tv*100,1) if tv else 0,
            "validators_stake_percent": round(dvs, 2),
            "connection_types": {
                "ibrl_only": dz_ibrl, "multicast_only": dz_mc,
                "ibrl_and_multicast": dz_both, "unknown": dz_unknown,
            },
            "multicast_publishers": {
                "total": len(mc_pubs), "stake_percent": round(mc_pub_stake, 2),
            },
            "rpc": len([r for r in dz_all if r.is_rpc]),
            "devices": len([r for r in dz_all if r.is_dz_device]),
            "other": dict(Counter(r.role for r in dz_all
                if not r.is_validator and not r.is_rpc and not r.is_dz_device).most_common()),
            "multicast_groups": mc_groups if mc_groups else [],
            "source": getattr(self, "dz_source", None),          # v3.13 step 4: malbec | malbec-stale | cli
            "source_age_s": getattr(self, "dz_source_age_s", None),
            "matching": getattr(self, "dz_match_stats", None),   # v3.13e: policy and counts
        }
        if dz_contribs: dz_metrics["contributors"] = dz_contribs
        if self.dz_network_health: dz_metrics["network_health"] = self.dz_network_health

        # DZ geo distributions
        dz_devs = [r for r in dz_all if r.is_dz_device and r.ip_address]
        if dz_devs:
            dz_metrics["device_geo"] = self._geo_distributions(dz_devs)
        if dz_v:
            dz_metrics["validator_geo"] = self._geo_distributions(dz_v, include_stake=True)

        return {
            "overall": self._cat_metrics(online),
            "validators": self._val_metrics(online_val, all_val),
            "rpc": self._cat_metrics(rpc),
            "endpoints": ep_metrics,
            "pools": self.pools_meta,  # v3.13 step 3 (mainnet; null without a cache)
            "sources": self.sources,   # v3.18 (null on clusters without outside sources of their own)
            "votes": self._vote_metrics(all_val),  # v3.13 step 7 (every cluster; null while vote_watch.py is not running)
            "tickets": self._tickets_metrics(all_val),  # v3.19 (every cluster; null while ticket_watch.py is not running)
            "rewards": self._rewards_metrics(all_val),  # v3.23 (mainnet, null elsewhere)
            "stake_sources": self.stake_sources,   # v3.26 (mainnet, null elsewhere)
            "commission_ahead": self.commission_ahead,  # v3.27 (mainnet, null elsewhere)
            "earnings": self.earnings,             # v3.27 (mainnet, null elsewhere)
            "bam_subsidy": self.bam_subsidy,       # v3.30 (mainnet, null elsewhere)
            "tip_accounts": self.tip_accounts,     # v3.31 (mainnet, null elsewhere and while tip_watch.py is not running)
            "doublezero_pay": self.doublezero_pay,  # v3.32 (mainnet, null elsewhere)
            "second_servers": self.second_servers,  # v3.37 (every cluster; null while epochs.py has not run)
            "upgrades": self.upgrades,             # v3.21 (every cluster; null while upgrades.py has not run)
            "sfdp": self.sfdp,                     # v3.28 (mainnet, null elsewhere)
            "post_quantum": self._pq_metrics(),    # v3.13 step 7 (null without version 2 transactions)
            "doublezero": dz_metrics,
            "bam": self._bam_metrics(all_val),
            "rakurai": self._rakurai_metrics(all_val),
            "cluster_health": self.cluster_health,
            # v3.11
            "asn_names": self.asn_names,
            "chain": self.chain,
            "sol_usd": self.sol_usd,               # v3.29 (mainnet, null elsewhere)
            "client_unknown_codes": {str(k): v for k, v in sorted(self.client_unknown_codes.items())},
            "providers": self._providers_map(),  # v3.12
        }

    def _bam_metrics(self, all_val):
        """BAM metrics: nodes, stake, IBRL aggregates by geography."""
        if not self.bam_api_available:
            return None

        # Node list with stake in lamports
        nodes = []
        for n in self.bam_nodes_api:
            stake_sol = n.get("node_stake", 0)
            nodes.append({
                "node": n.get("bam_node"),
                "region": n.get("region"),
                "connected_validators": n.get("connected_validators", 0),
                "node_stake_lamports": int(stake_sol * LAMPORTS_PER_SOL),
            })

        # Total BAM stake in lamports
        total_stake_sol = self.bam_stake_api.get("bam_stake", 0)
        bam_connected = [r for r in all_val if r.bam_node]

        m = {
            "total_stake_lamports": int(total_stake_sol * LAMPORTS_PER_SOL),
            "stake_percentage": self.bam_stake_api.get("bam_stake_percentage", 0),
            "node_count": len(self.bam_nodes_api),
            "total_connected_validators": len(bam_connected),
            "nodes": nodes,
            "registry": bam_registry.readiness([(r.client_type, r.version, r.stake_percentage) for r in bam_connected], datetime.now(timezone.utc).date().isoformat()),   # v3.31
        }

        # IBRL aggregates by country/asn/city
        ibrl_vals = [r for r in all_val if (r.ibrl or {}).get("ibrl_score") is not None and r.ip_address]
        if ibrl_vals:
            m["ibrl_aggregates"] = self._ibrl_aggregates(ibrl_vals)
            m["ibrl_total_validators"] = len(ibrl_vals)
            m["ibrl_summary"] = self._ibrl_summary(ibrl_vals)

        # BAM geo distributions
        if bam_connected:
            m["validator_geo"] = self._geo_distributions(bam_connected, include_stake=True)
        # BAM nodes geo (from endpoints with role jito-bam)
        bam_node_records = [r for r in self.records if r.endpoint_service == "bam" and r.ip_address]
        if bam_node_records:
            m["node_geo"] = self._geo_distributions(bam_node_records)

        return m

    def _rakurai_metrics(self, all_val):
        """Rakurai metrics: validator list, stake analysis, geo distribution."""
        if not self.rakurai_data:
            return None

        rak_vals = [r for r in all_val if r.is_rakurai]
        tv = len(all_val) or 1
        total_stake = sum(r.activated_stake_lamports or 0 for r in rak_vals)
        network_stake = sum(r.activated_stake_lamports or 0 for r in all_val)

        m = {
            "total_validators": len(self.rakurai_data),
            "matched_validators": len(rak_vals),
            "validators_percent": round(len(rak_vals) / tv * 100, 2),
            "total_stake_lamports": total_stake,
            "stake_percent": round(total_stake / network_stake * 100, 2) if network_stake else 0,
        }

        # Geo distribution of Rakurai validators
        if rak_vals:
            m.update(self._geo_distributions(rak_vals, include_stake=True))

        return m

    def _geo_distributions(self, records, include_stake=False):
        """Compute country/asn/city distributions for a set of records."""
        cc, ac, cic, pc = Counter(), Counter(), Counter(), Counter()
        for r in records:
            g = self.geo_data.get(r.ip_address)
            if g:
                cc[g.country_code] += 1; ac[g.asn] += 1  # v3.11: keyed by ASN number, names in metrics.asn_names
                cic[g.city_key] += 1
                pc[g.provider or g.asn_name] += 1  # v3.13: provider level in every geo block
        result = {
            "country_distribution": dict(cc.most_common()),
            "asn_distribution": dict(ac.most_common()),
            "city_distribution": dict(cic.most_common()),
            "provider_distribution": dict(pc.most_common()),
        }
        if include_stake:
            scc, spc = Counter(), Counter()
            for r in records:
                g = self.geo_data.get(r.ip_address)
                if g:
                    scc[g.country_code] += r.stake_percentage or 0
                    spc[g.provider or g.asn_name] += r.stake_percentage or 0
            result["stake_by_country"] = {k: round(v, 4) for k, v in scc.most_common()}
            result["stake_by_provider"] = {k: round(v, 4) for k, v in spc.most_common()}  # v3.13
        return result

    def _ibrl_aggregates(self, ibrl_vals):
        """Calculate average IBRL metrics by country, ASN, city."""
        fields = {"ibrl_score": "avg_ibrl_score", "slot_time_score": "avg_slot_time_score",
                  "avg_slot_time_ms": "avg_slot_time_ms", "median_block_build_ms": "avg_median_block_build_ms"}

        def _avg_group(group_fn):
            groups = defaultdict(list)
            for r in ibrl_vals:
                key = group_fn(r)
                if key:
                    groups[key].append(r)
            result = {}
            for key, recs in sorted(groups.items(), key=lambda x: len(x[1]), reverse=True):
                agg = {"count": len(recs), "flagged": sum(bool(r.ibrl["flagged"]) for r in recs) if recs[0].ibrl["source"] == "bam" else None}
                for f, name in fields.items():
                    vals = [r.ibrl[f] for r in recs if r.ibrl[f] is not None]
                    if vals:
                        agg[name] = round(sum(vals) / len(vals), 2)
                result[key] = agg
            return result

        return {
            "by_country": _avg_group(lambda r: self.geo_data.get(r.ip_address, GeolocationData(ip="")).country_code),
            "by_asn": _avg_group(lambda r: self.geo_data.get(r.ip_address, GeolocationData(ip="")).asn),  # v3.11: ASN number keys
            "by_city": _avg_group(lambda r: self.geo_data.get(r.ip_address, GeolocationData(ip="")).city_key),
        }

    def _ibrl_summary(self, vals):
        """v3.14.2: the cluster as ibrl.wtf sums it up: the score weighted by leader slots, flagged leaders, slow windows."""
        n = lambda r, k: r.ibrl[k] or 0
        slots = lambda r: n(r, "blocks") + n(r, "skipped_slots")
        stake = sum(r.stake_percentage or 0 for r in vals)
        times = sorted(n(r, "avg_slot_time_ms") for r in vals)
        flagged, theirs = [r for r in vals if r.ibrl["flagged"]], vals[0].ibrl["source"] == "bam"      # the flags are tests of the explorer, Trillium has none
        return {
            "epoch": self.ibrl_epoch, "source": vals[0].ibrl["source"], "scored": len(vals),
            "ibrl_score": round(sum(r.ibrl["ibrl_score"] * slots(r) for r in vals) / max(1, sum(map(slots, vals))), 2),
            "median_slot_time_ms": times[len(times) // 2],
            "flagged": len(flagged) if theirs else None,
            "flagged_stake_pct": round(100 * sum(r.stake_percentage or 0 for r in flagged) / stake, 2) if stake and theirs else None,
            "slow_windows_pct": round(100 * sum(n(r, "slow_windows") for r in vals) / max(1, sum(n(r, "windows") for r in vals)), 2) if theirs else None,
        }

    def _judge_sources(self):
        """v3.18: metrics.sources, and no figures of a source that has stopped (see SOURCE_MAX_EPOCHS)."""
        now, out = datetime.now(timezone.utc), {}
        path = os.path.join(self.data_dir, "sources", f"{self.cluster}.json") if self.data_dir else None
        seen, news = {}, False
        try:
            if path:
                with open(path) as f:
                    seen = json.load(f)
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.warning(f"⚠️  Sources: {path} is unreadable ({type(e).__name__}), starting over")

        def by_epoch(name, epoch, limit=None):
            nonlocal news
            limit, last = limit or SOURCE_MAX_EPOCHS[name], seen.get(name) or {}
            # no answer this time: one failed request does not make a source old, the clock goes on
            if epoch is not None and epoch != last.get("epoch") or "epoch" not in last:
                seen[name], news = {"epoch": epoch, "asked": self.current_epoch}, True
                last = seen[name]
            epoch = last["epoch"]
            start = epoch if epoch is not None else last["asked"]
            old = None not in (start, self.current_epoch) and self.current_epoch - start > limit
            out[name] = {"epoch": epoch, "changed": None, "max_epochs": limit, "max_days": None, "stale": old}

        def by_values(name, values):
            nonlocal news
            last, limit = seen.get(name) or {}, SOURCE_MAX_DAYS[name]
            known = last.get("values")
            if known is None or values and (not known or any(known.get(k, v) != v for k, v in values.items())):
                seen[name], news = {"changed": now.isoformat(timespec="seconds"), "values": values}, True
                last = seen[name]
            days = (now - datetime.fromisoformat(last["changed"])).total_seconds() / 86400
            out[name] = {"epoch": None, "changed": last["changed"], "max_epochs": None, "max_days": limit, "stale": days > limit}

        if self.cluster == "mainnet-beta":
            by_epoch("ibrl", self.ibrl_epoch)
            if self.ibrl_behind is not None:
                out["ibrl"].update(instead="trillium", explorer_epoch=self.ibrl_behind)      # v3.40
            rows = self.trillium_data
            epochs = [int(v["epoch"]) for v in rows.values() if str(v.get("epoch") or "").isdigit()]
            if epochs or "epoch" in (seen.get("trillium") or {}):
                by_epoch("trillium", max(epochs, default=None))
            else:
                by_values("trillium", {pk: v.get("slot_duration_median") for pk, v in rows.items()})
            by_values("bam", {pk: v.get("bam_node_connection") for pk, v in self.bam_validators_api.items()})
            if self.rakurai_data:        # all rows as one value: who joins and who leaves is news too
                rows = json.dumps(sorted(self.rakurai_data.items()), sort_keys=True)
                by_values("rakurai", {"all": hashlib.sha256(rows.encode()).hexdigest()[:16]})
            else:
                by_values("rakurai", {})
            by_values("doublezero", {r.identity_pubkey: f"{r.dz_device_name} {r.dz_connection_type}" for r in self.records if r.dz_connected})
            by_values("doublezero_multicast", {g.get("code"): f"{g.get('publisher_count')} {g.get('subscriber_count')}" for g in self.dz_multicast_groups})
            by_values("jagpool", {r.vote_account: r.pool_ranks["jagpool"]["stake_sol"] for r in self.records if (r.pool_ranks or {}).get("jagpool")})
            for name, p in ((self.pools_meta or {}).get("pools") or {}).items():
                if name == "jagpool":            # it does not name an epoch
                    continue
                cycle = (p.get("steward") or {}).get("num_epochs_between_scoring")
                by_epoch(name, p.get("source_epoch"), cycle + 1 if cycle else 11 if name == "jito" else None)
        for name, d in out.items():
            d["hidden"] = list(SOURCE_FIELDS.get(name, ())) if d["stale"] else []
            if not d["hidden"]:
                continue
            logger.warning(f"  ⚠️  Source {name} is too old (epoch {d['epoch']}, last change {d['changed']}): not published")
            for r in self.records:
                for k in d["hidden"]:
                    setattr(r, k, None)
            if name == "bam":
                self.bam_api_available = False
        self.sources = out or None
        if news and path:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path + ".tmp", "w") as f:
                json.dump(seen, f, separators=(",", ":"))
            os.replace(path + ".tmp", path)

    def _score_slots(self):
        """v3.40: record.ibrl when the explorer of BAM has stopped, as after epoch 1124 in December 2026: the same score from the slot times of Trillium."""
        rows = {v.get("vote_account_pubkey"): v for v in self.trillium_data.values()}
        epoch = max((int(v["epoch"]) for v in rows.values() if str(v.get("epoch") or "").isdigit()), default=None)
        if epoch is None or self.ibrl_epoch is not None and epoch - self.ibrl_epoch < IBRL_MISSED:
            return
        found = {}
        for r in self.records:
            r.ibrl = slot_score(rows.get(r.vote_account) or {}, epoch) if r.vote_account else None
            if r.ibrl:
                found[r.vote_account] = r.ibrl
        if found:
            logger.info(f"  ✅ IBRL scores: the explorer of BAM stands at epoch {self.ibrl_epoch}, {len(found)} of epoch {epoch} from Trillium")
            self.ibrl_behind, self.ibrl_epoch = self.ibrl_epoch, epoch

    def _cat_metrics(self, records):
        m = {"total": len(records), "unique_ips": len(set(r.ip_address for r in records if r.ip_address))}
        if not records: return m
        cc, ac, cic, pc = Counter(), Counter(), Counter(), Counter()
        for r in records:
            if r.ip_address:
                g = self.geo_data.get(r.ip_address)
                if g:
                    cc[g.country_code] += 1; ac[g.asn] += 1  # v3.11: ASN number keys
                    cic[g.city_key] += 1
                    pc[g.provider or g.asn_name] += 1
        m["country_distribution"] = dict(cc.most_common())
        m["asn_distribution"] = dict(ac.most_common())
        m["city_distribution"] = dict(cic.most_common())
        m["provider_distribution"] = dict(pc.most_common())  # v3.11
        return m

    def _val_metrics(self, online, all_val):
        m = self._cat_metrics(online)
        m["total_all"] = len(all_val); m["offline"] = len(all_val)-len(online)
        m["hidden"] = len([r for r in all_val if r.role=="validator-hidden"])
        m["inactive"] = len([r for r in all_val if r.role=="validator-inactive"])
        m["vote_credits_max"] = self.vote_credits_max            # v3.13: denominator of vote_credits_ratio
        m["vote_credits_max_prev"] = self.vote_credits_max_prev  # v3.13: last completed epoch
        ages = sorted(r.age_epochs for r in all_val if r.age_epochs is not None)
        m["age_summary"] = {  # v3.13 step 2
            "known": len(ages), "total": len(all_val),
            "methods": dict(Counter(r.age_method for r in all_val if r.age_method)),
            "median_age_epochs": ages[len(ages) // 2] if ages else None,
        }
        # v3.14: how many locations are proven by ping, and how many of these the databases had wrong
        def networks(r):
            geo = self.geo_data.get(r.ip_address)
            return (geo.sources.get("_measured") or {}).get("networks", 0) if geo else 0
        proven = [r for r in online if networks(r) >= 2]
        fixed = [r for r in proven if self.geo_data[r.ip_address].primary_source == "ping"]
        share = lambda rs: round(sum(r.stake_percentage or 0 for r in rs), 2)
        m["location_check"] = {"online": len(online), "proven": len(proven), "proven_stake_pct": share(proven),
                               "corrected": len(fixed), "corrected_stake_pct": share(fixed), "one_network": sum(networks(r) == 1 for r in online)}
        # v3.23: what the location of every node rests on, see proven_places.py
        rests = defaultdict(list)
        for r in online:
            if self.geo_data.get(r.ip_address):
                rests[basis_of(self.geo_data[r.ip_address])].append(r)
        m["location_check"]["basis"] = {k: {"validators": len(rests[k]), "stake_pct": share(rests[k])} for k in LOCATION_BASIS}

        # v3.16
        judged = [r for r in all_val if r.checks]
        clean = [r for r in judged if not r.checks["failed"]]
        names = [k for k in (judged[0].checks if judged else {}) if k not in ("passed", "failed")]
        m["checks"] = {"limits": CHECK_LIMITS, **{word: {k: sum(r.checks[k] is value for r in judged) for k in names} for word, value in (("passed", True), ("failed", False))},
                       "validators": len(judged), "all": len(clean), "all_stake_pct": share(clean)} if judged else None

        # v3.41.2: the validators that vote, take nothing, have never raised a commission and had no outage in 90 days
        m["no_fees_steady"] = sum(r.vote_account is not None and not r.delinquent and steady.no_fees_steady(r.commission, r.mev_commission, r.commission_record, r.uptime)
                                  for r in all_val) if self.cluster == "mainnet-beta" and any(r.commission_record for r in all_val) else None

        sc, sa, sci, spv = defaultdict(float), defaultdict(float), defaultdict(float), defaultdict(float)
        vs = []
        for r in all_val:
            sp = r.stake_percentage or 0; vs.append(sp)
            if r.ip_address:
                g = self.geo_data.get(r.ip_address)
                if g:
                    # v3.11: stake_by_asn keyed by ASN number; provider = who the node is rented from
                    sc[g.country_code]+=sp; sa[g.asn]+=sp; sci[g.city_key]+=sp
                    spv[g.provider or g.asn_name]+=sp
            else: sc["OFFLINE"]+=sp; sa["OFFLINE"]+=sp; sci["OFFLINE"]+=sp; spv["OFFLINE"]+=sp

        m["stake_by_country"] = dict(sorted(sc.items(), key=lambda x:x[1], reverse=True))
        m["stake_by_asn"] = dict(sorted(sa.items(), key=lambda x:x[1], reverse=True))
        m["stake_by_city"] = dict(sorted(sci.items(), key=lambda x:x[1], reverse=True))
        m["stake_by_provider"] = dict(sorted(spv.items(), key=lambda x:x[1], reverse=True))  # v3.11

        # v3.13 step 6: a validator that is down has no location, and "OFFLINE" is not a
        # country or a provider. It stays in stake_by_*, but the metrics below are counted
        # over the stake with a known location, rescaled to 100
        def located(by):
            known = [v for k, v in by.items() if k != "OFFLINE"]
            total = sum(known)
            return [v * 100.0 / total for v in known] if total > 0 else []
        cs, as_, cis, vss = located(sc), located(sa), located(sci), [s for s in vs if s>0]
        pvs = located(spv)  # v3.11: provider dimension
        m["decentralization"] = {"methodology": METRIC_METHODOLOGY, "current": {},
                                 "located_stake_pct": round(sum(v for k, v in sc.items() if k != "OFFLINE"), 2)}
        cur = m["decentralization"]["current"]
        # v3.16: over 20 means that an ordinary failure, one provider or one country, is enough to end one-round finality
        spreading = getattr(self, "spreading", None)
        m["decentralization"]["shared_fate"] = {
            "pct": round(100 * self.net_fate, 2), "spreading_validators": sum(below for _, below in spreading),
            "spreading_stake_pct": round(100 * sum(s for s, below in spreading if below) / sum(s for s, _ in spreading), 2),
        } if spreading else None

        for l, sh in [("country",cs),("asn",as_),("provider",pvs),("city",cis),("validator",vss)]:
            n = calc_nakamoto(sh); cur[f"nakamoto_{l}"] = {"value":n, "rating":rate_nakamoto(n)}
        for thr in [20.0,33.33,40.0,50.0,66.67]:  # v3.13 step 6: 20 and 40 are the Alpenglow lines
            ti = int(thr)
            for l, sh in [("country",cs),("asn",as_),("provider",pvs),("validator",vss)]:
                cur[f"superminority_{l}_{ti}"] = {"value": calc_nakamoto(sh,thr)}
        for l, sh in [("country",cs),("asn",as_),("provider",pvs),("validator",vss)]:
            h = calc_hhi(sh); cur[f"hhi_{l}"] = {"value":round(h,1), "rating":rate_hhi(h)}
        g = calc_gini(vs); cur["gini_validators"] = {"value":round(g,4), "rating":rate_gini(g)}
        for l, sh in [("country",cs),("asn",as_),("provider",pvs),("validator",vss)]:
            h, hn = calc_shannon(sh); cur[f"shannon_{l}"] = {"entropy":round(h,4), "normalized":round(hn,4), "rating":rate_shannon(hn)}
        return m

    # ----------------------------------------------------------------
    # SORT KEY
    # ----------------------------------------------------------------

    def _sort_key(self, r):
        ro = {"validator":0,"validator-hidden":1,"validator-inactive":2,"rpc":3,"co-hosted":4,"unknown-node":5,"dz-device":6}
        if r.endpoint_provider:
            po = {"jito":100,"harmonic":200,"solana":300}
            so = {"block-engine":0,"shred-receiver":1,"ntp":2,"bam":3,"auction":0,"tpu-relayer":1,"bundles":3,"rpc-official":0,"entrypoint":1}
            order = po.get(r.endpoint_provider,400) + so.get(r.endpoint_service,10)
        else:
            order = ro.get(r.role, 7)
        # Validators sorted by stake desc
        stake = -(r.stake_percentage or 0) if r.is_validator else 0
        sd = r.slot_duration_median if r.slot_duration_median is not None else 999999
        geo = self.geo_data.get(r.ip_address, GeolocationData(ip="")) if r.ip_address else None
        cc = geo.country_code if geo else "ZZ"
        # DZ devices sorted by location
        dz_loc = r.dz_location or "zzz" if r.is_dz_device else ""
        return (order, stake, r.endpoint_label or "", sd, dz_loc, cc, r.ip_address or "zzz")

    # ----------------------------------------------------------------
    # REPORT
    # ----------------------------------------------------------------

    def print_full_report(self):
        W = 160
        print("\n" + "="*W)
        print(f"{'SOLANA '+self.cluster.upper()+' NETWORK DECENTRALIZATION REPORT':^{W}}")
        print("="*W)
        if self.current_epoch:
            print(f"\n📅 Epoch: {self.current_epoch} | Slot: {self.current_slot} | {self.epoch_completed_percent:.1f}% | {self.run_timestamp}")
        print("\n"+"-"*W)
        print(f"{'#':>5} | {'Identity':13} | {'Name':20} | {'IP Address':15} | {'CC':2} | {'Cf':2} | "
              f"{'City':15} | {'ASN':9} | {'Provider':20} | {'Role':20} | {'DZ':3} | {'BT':>10} | {'Ver':7} | {'VS':3}")
        print("-"*W)

        for i, rec in enumerate(sorted(self.records, key=self._sort_key), 1):
            if rec.ip_address:
                geo = self.geo_data.get(rec.ip_address, GeolocationData(ip=rec.ip_address))
                ip_d, city, cc = rec.ip_address, (geo.city or "?")[:15], geo.country_code
                conf, asn, prov = geo.confidence[0].upper(), (geo.asn or "N/A")[:9], (geo.asn_name or "?")[:20]
            else:
                ip_d, city, cc, conf, asn, prov = "offline", "-", "-", "-", "-", "-"
            ident = truncate_id(rec.identity_pubkey); nm = (rec.name or "-")[:20]; role = rec.role[:20]
            dz = "Yes" if rec.dz_connected else "-"
            vs = (rec.version_status or "-")[:3].upper() if rec.version_status else "-"
            bt = f"{float(rec.slot_duration_median):.3f}" if rec.slot_duration_median is not None else "N/A"
            ver = (rec.version or "-")[:7]
            if rec.endpoint_reachable is True: role = f"{role[:18]} ✓"
            elif rec.endpoint_reachable is False: role = f"{role[:18]} ✗"
            elif rec.endpoint_reachable is None and rec.endpoint_provider: role = f"{role[:18]} ?"
            print(f"{i:5} | {ident:13} | {nm:20} | {ip_d:15} | {cc:2} | {conf:2} | {city:15} | {asn:9} | {prov:20} | {role:20} | {dz:3} | {bt:>10} | {ver:7} | {vs:3}")
        self._print_summary()

    def _print_summary(self):
        metrics = self.calculate_metrics(); vm = metrics["validators"]; W = 160
        print("\n"+"="*W); print(f"{'SUMMARY':^{W}}"); print("="*W)
        print(f"\n📊 Overview:")
        print(f"  Records: {len(self.records)} | Online: {metrics['overall']['total']} | IPs: {metrics['overall']['unique_ips']}")
        print(f"  Validators: {vm.get('total_all')} (online={vm['total']}, hidden={vm.get('hidden',0)}, inactive={vm.get('inactive',0)})")
        print(f"  RPC: {metrics['rpc']['total']}")

        ep = metrics["endpoints"]
        if ep:
            print(f"\n🔗 Endpoints:")
            for prov, m in ep.items():
                print(f"  {prov.title()}: {m['total']} (✓{m.get('reachable',0)} ✗{m.get('unreachable',0)} ?{m.get('unverifiable',0)})")

        dz = metrics["doublezero"]
        print(f"\n🔌 DoubleZero: {dz['total']} total")
        print(f"  Validators: {dz['validators']} ({dz['validators_percent']}% of all, {dz['validators_stake_percent']}% stake)")
        dz_other = dz['other']
        other_str = ", ".join(f"{r}={c}" for r, c in dz_other.items()) if dz_other else "0"
        print(f"  RPC: {dz['rpc']} | Devices: {dz['devices']} | Other: {other_str}")

        print(f"\n🌍 Geo (Top 10):")
        for cc, cnt in list(metrics['overall']['country_distribution'].items())[:10]:
            print(f"  {cc}: {cnt} ({cnt/metrics['overall']['total']*100:.1f}%)")

        if 'stake_by_country' in vm:
            for title, key in [("💰 Stake/Country","stake_by_country"),("🏢 Stake/Provider","stake_by_asn"),("🏙️  Stake/City","stake_by_city")]:
                print(f"\n{title} (Top 5):")
                for k, p in list(vm[key].items())[:5]: print(f"  {k[:40]}: {p:.2f}%")

        if "decentralization" in vm:
            cur = vm["decentralization"]["current"]
            print(f"\n🔐 Nakamoto:")
            for d in ["country","asn","city","validator"]:
                k = f"nakamoto_{d}"
                if k in cur: print(f"  {d.title():12}: {cur[k]['value']:>4} — {cur[k]['rating']}")
            print(f"\n🛡️  Superminority:")
            for t in [33,50,66]:
                parts = [f"{d}={cur[f'superminority_{d}_{t}']['value']}" for d in ["validator","country","asn"] if f"superminority_{d}_{t}" in cur]
                print(f"  {t}%: {', '.join(parts)}")
            print(f"\n📏 HHI:")
            for d in ["country","asn","validator"]:
                k = f"hhi_{d}"
                if k in cur: print(f"  {d.title():12}: {cur[k]['value']:>8.0f} — {cur[k]['rating']}")
            if "gini_validators" in cur: print(f"\n⚖️  Gini: {cur['gini_validators']['value']:.4f} — {cur['gini_validators']['rating']}")
            print(f"\n🔀 Shannon:")
            for d in ["country","asn","validator"]:
                k = f"shannon_{d}"
                if k in cur: print(f"  {d.title():12}: {cur[k]['normalized']:.4f} — {cur[k]['rating']}")

        ch = self.cluster_health
        if ch:
            print(f"\n🏥 Health: delinquent={ch.get('delinquent_stake_percent',0):.2f}%", end="")
            if ch.get('average_skip_rate') is not None:
                print(f" | skip={ch['average_skip_rate']:.2f}% (weighted={ch.get('average_stake_weighted_skip_rate',0):.2f}%)")
            else: print()

        gs = self.geo_service.stats; cs = self.geo_service.cache.stats()
        print(f"\n📡 Geo: cache={gs['cache_hits']}, DB-IP={gs['dbip']}, IPInfo={gs['ipinfo']}, GeoJS={gs['geojs']}, ip-api={gs['ipapi']}, disc={gs['discrepancies']}")
        print(f"  Conf: H={gs['high']} M={gs['medium']} L={gs['low']} | Cache: {cs['valid']}v {cs['expired']}e")
        print("\n"+"="*W+"\n✅ Complete!")

    # ----------------------------------------------------------------
    # EXPORT
    # ----------------------------------------------------------------

    def _build_record(self, rec):
        """Build JSON record with fixed field sets per role."""
        geo = self.geo_data.get(rec.ip_address) if rec.ip_address else None

        # Base fields (ALL records)
        d = {
            "identity_pubkey": rec.identity_pubkey,
            "role": rec.role,
            "ip_address": rec.ip_address if rec.seen_epoch is None else None,
            "name": rec.name,
            "gossip_port": rec.gossip_port,
            "tpu_port": rec.tpu_port,
            "tpu_quic_port": rec.tpu_quic_port,
            "rpc_port": rec.rpc_port,
            "version": rec.version,
            "version_status": rec.version_status,
            "feature_set": rec.feature_set,
        }

        # Geolocation (all records with IP)
        if geo:
            d["geolocation"] = {
                "country": geo.country, "country_code": geo.country_code,
                "city": geo.city, "region": geo.region,
                "latitude": geo.latitude, "longitude": geo.longitude,
                "asn": geo.asn, "asn_name": geo.asn_name, "asn_number": geo.asn_number,
                "asn_name_raw": geo.asn_name_raw, "provider": geo.provider,  # v3.11
                "metro": geo.metro,  # v3.15
                "isp": geo.isp, "continent_code": geo.continent_code,
                "confidence": geo.confidence, "discrepancy": geo.discrepancy,
                "discrepancy_details": geo.discrepancy_details,
                "primary_source": geo.primary_source,
            }
            if geo.discrepancy_alternatives:
                d["geolocation"]["discrepancy_alternatives"] = geo.discrepancy_alternatives
            if geo.sources.get("_geo_override"):
                d["geolocation"]["geo_override"] = geo.sources["_geo_override"]
            if geo.sources.get("_measured"):
                d["geolocation"]["measured"] = geo.sources["_measured"]   # v3.13.8
            d["geolocation"]["basis"] = basis_of(geo)                     # v3.23
            if geo.sources.get("_neighbours"):
                d["geolocation"]["neighbours"] = geo.sources["_neighbours"]
            if geo.sources.get("_route"):
                d["geolocation"]["route"] = geo.sources["_route"]         # v3.25
            if geo.sources.get("_region"):
                d["geolocation"]["cloud_region"] = geo.sources["_region"]
            if rec.is_validator and rec.vote_account in self.since:
                d["geolocation"]["since"], d["geolocation"]["since_exact"] = self.since[rec.vote_account]     # v3.26
            if rec.seen_epoch is not None:
                d["geolocation"]["as_of_epoch"] = rec.seen_epoch          # v3.36
        else:
            d["geolocation"] = None

        # Validator fields (ALWAYS present for validators, even if null)
        if rec.is_validator:
            d.update({
                "vote_account": rec.vote_account,
                "identity_next": rec.identity_next,                      # v3.36
                "second_server": rec.second_server,                      # v3.37
                "commission": rec.commission,
                "epoch_credits": rec.epoch_credits,
                "activated_stake_lamports": rec.activated_stake_lamports,
                "stake_percentage": rec.stake_percentage,
                "cumulative_stake_percent": rec.cumulative_stake_percent,
                "is_superminority": rec.is_superminority,
                "delinquent": rec.delinquent,
                "skip_rate": rec.skip_rate,
                "client_type": rec.client_type,
                "client_id_raw": rec.client_id_raw,  # v3.12
                "is_rakurai": rec.is_rakurai or None,  # Only present when True
                "slot_duration_median": rec.slot_duration_median,
                "median_vote_latency": rec.median_vote_latency,
                "mean_vote_latency": rec.mean_vote_latency,              # v3.13
                "epoch_credits_prev": rec.epoch_credits_prev,            # v3.13
                "vote_credits_ratio": rec.vote_credits_ratio,            # v3.13
                "vote_credits_ratio_prev": rec.vote_credits_ratio_prev,  # v3.13
                "first_seen_epoch": rec.first_seen_epoch,                # v3.13 step 2 (item #44)
                "age_epochs": rec.age_epochs,                            # v3.13 step 2
                "age_as_of_epoch": rec.age_as_of_epoch,                  # v3.13 step 2
                "age_method": rec.age_method,                            # v3.13 step 2
                "age_sources": rec.age_sources,                          # v3.13 step 2
                "pool_ranks": rec.pool_ranks,                            # v3.13 step 3 (mainnet; {} = in no pool)
                "votes": rec.votes,                                      # v3.13 step 7
                "shared_fate": rec.shared_fate,                          # v3.16
                "uptime": rec.uptime,                                    # v3.16
                "commission_record": rec.commission_record,              # v3.16
                "ticket": rec.ticket,                                    # v3.19
                "rewards": rec.rewards,                                  # v3.23
                "stake_sources": rec.stake_sources,                      # v3.26 (mainnet)
                "commission_ahead": rec.commission_ahead,                # v3.27 (mainnet)
                "earnings": rec.earnings,                                # v3.27 (mainnet)
                "bam_subsidy": rec.bam_subsidy,                          # v3.30 (mainnet)
                "tip_account": rec.tip_account,                          # v3.31 (mainnet)
                "doublezero_pay": rec.doublezero_pay,                    # v3.32 (mainnet)
                "upgrades": rec.upgrades,                                # v3.21
                "checks": rec.checks,                                    # v3.16
                "mev_commission": rec.mev_commission,
                "is_sfdp": rec.is_sfdp,
                "sfdp_state": rec.sfdp_state,
                "sfdp": rec.sfdp,                                        # v3.28 (mainnet)
                "testnet_pubkey": rec.testnet_pubkey,
                "mainnet_pubkey": rec.mainnet_pubkey,                    # v3.40 (testnet)
                # v6.1: BLS pubkey for Alpenglow consensus (null on other clusters)
                "bls_pubkey": rec.bls_pubkey,
                "website": rec.website,
                "icon_url": rec.icon_url,
                "logo": rec.logo,                                        # v3.17
                "details": rec.details,  # v6.3 — was missing from output despite being set in _fetch_validator_info
                "bam_node": rec.bam_node,
                "bam_region": rec.bam_region,
                "ibrl": rec.ibrl,
            })

        # DZ fields (ALWAYS present for DZ nodes)
        if rec.dz_connected or rec.is_dz_device:
            dz_block = {
                "dz_connected": rec.dz_connected,
                "dz_device_name": rec.dz_device_name,
                "dz_location": rec.dz_location,
                "dz_exchange": rec.dz_exchange,
                "dz_metro_code": rec.dz_metro_code,
            }
            if rec.dz_connection_type: dz_block["dz_connection_type"] = rec.dz_connection_type
            if rec.dz_tenant: dz_block["dz_tenant"] = rec.dz_tenant  # v3.13e
            if rec.dz_multicast_publisher: dz_block["dz_multicast_publisher"] = True
            if rec.dz_multicast_groups: dz_block["dz_multicast_groups"] = rec.dz_multicast_groups
            if rec.is_dz_device and rec.dz_contributor:
                dz_block["dz_contributor"] = rec.dz_contributor
            # Device capacity/traffic (only for dz-device role)
            if rec.is_dz_device and rec.dz_device_name and rec.dz_device_name in self.dz_device_details:
                dd = self.dz_device_details[rec.dz_device_name]
                dz_block["dz_device_type"] = dd.get("device_type")
                if dd.get("max_users") is not None:
                    dz_block["dz_capacity"] = f"{dd.get('current_users', 0)}/{dd['max_users']}"
                if dd.get("in_bps") is not None:
                    dz_block["dz_in_bandwidth"] = _format_bandwidth(dd["in_bps"])
                    dz_block["dz_out_bandwidth"] = _format_bandwidth(dd.get("out_bps"))
            d.update(dz_block)

        # Endpoint fields (ALWAYS present for endpoints)
        if rec.endpoint_provider:
            d["endpoint"] = {
                "provider": rec.endpoint_provider,
                "service": rec.endpoint_service,
                "label": rec.endpoint_label,
                "port": rec.endpoint_port,
                "reachable": rec.endpoint_reachable,
                "shared": rec.endpoint_shared,
            }

        # Co-hosted
        if rec.is_co_hosted:
            d["vote_account"], d["co_hosted_with"] = None, rec.co_hosted_with

        # Multi-IP
        if rec.is_multi_ip:
            d["multi_ip_count"] = rec.multi_ip_count

        return d

    def _jito_pool(self):
        """v3.20: jito.json, who keeps a place in the pool of Jito at the next scoring and what the others can change. The
        rules and the forecast come from pools_fetch.py (steward_rules.py). rank, place, failed and the figures behind them
        are those of the coming scoring if everybody goes on as now, *_today those of a scoring today."""
        check, outlook, pool = self.jito_check, self.jito_check["next"] or {}, self.jito_check["pool"]
        ahead = outlook.get("at_scoring") or {}
        people, rows = (outlook.get("validators") or {}) if ahead else {}, []
        for r in self.records:
            x = people.get(r.vote_account) if r.is_validator and r.vote_account else None
            if not x:
                continue
            mine, then = (r.pool_ranks or {}).get("jito") or {}, x["at_scoring"]
            mev = r.mev_commission
            rows.append((r.vote_account, r.name, (r.logo or "").partition("?v=")[2] or None, round((r.activated_stake_lamports or 0) / 1e9),
                         round(mine.get("stake_sol") or 0), bool(mine.get("in_set")), r.commission, None if mev is None else mev / 100,
                         x["rank"], x["place"], then["rank"], then["place"], then["failed"], then["commission_max"],
                         then["mev_commission_avg"], then["age"], then["bam_epochs"], x.get("way"), then.get("leaves"), then.get("back")))
        rows.sort(key=lambda row: (row[10] is None, row[10], -row[3]))
        share, place = JITO_FIELDS.index("has_share"), JITO_FIELDS.index("place")
        count = lambda a, b: sum(row[share] == a and row[place] == b for row in rows)
        gone, again = (JITO_FIELDS.index(k) for k in ("leaves", "back"))
        lose = [row for row in rows if row[share] and not row[place]]
        lose = {"leaves": sum(bool(row[gone]) for row in lose), "back": sum(bool(row[again]) for row in lose), "nothing": sum(not row[gone] and not row[again] for row in lose)}
        # every place gets the same part; a few validators have much more, stake that holders of the token direct themselves
        gets = [row[JITO_FIELDS.index("pool_sol")] for row in rows if row[share] and row[JITO_FIELDS.index("pool_sol")] > POOL_DUST_SOL]
        worth = statistics.median(gets) if gets else None
        keys = ("scoring_epoch", "scoring_at", "places", "rules")
        return {"cluster": self.cluster, "epoch": check.get("epoch"), "checked": check.get("at"), **{k: outlook.get(k) for k in keys},
                "last_scoring": check["since"], "shares_now": pool["places"], "pool_sol": pool["pool_stake_sol"],
                "place_sol": {"now": round(worth), "next": round(worth * pool["places"] / outlook["places"])} if worth else None,
                "today": {k: outlook.get(k) for k in ("eligible", "last_place")} if rows else None,
                "forecast": {**{k: ahead[k] for k in ("eligible", "last_place", "later")}, "keep": count(True, True), "lose": count(True, False),
                             "come": count(False, True)} if rows else None,
                "leaving": {**ahead["leaving"], "lose": lose if check.get("says") else None} if ahead.get("leaving") else None,      # v3.30: when the stake of those without a place goes; lose: v3.34
                "history": ahead.get("history"), "tried": ahead.get("tried"),
                "proof": {"scoring_epoch": check.get("cycle"), "compared": check.get("compared"), "match_pct": check.get("match_pct")},
                "fields": JITO_FIELDS, "rows": rows}

    def export_data(self, output_file=None):
        # All known roles — always present in record_counts (0 if absent)
        ALL_ROLES = [
            "validator", "validator-hidden", "validator-inactive", "backup-node",
            "rpc", "co-hosted", "unknown-node", "dz-device",
            "jito-block-engine", "jito-shred-receiver", "jito-ntp", "jito-bam",
            "harmonic-auction", "harmonic-tpu-relayer", "harmonic-shred-receiver", "harmonic-bundles",
            "solana-rpc-official", "solana-entrypoint",
        ]
        role_counts = Counter(r.role for r in self.records)
        # Merge: all known roles (0 default) + any unexpected roles from data
        full_counts = {role: role_counts.get(role, 0) for role in ALL_ROLES}
        for role, count in role_counts.items():
            if role not in full_counts:
                full_counts[role] = count
        sorted_recs = sorted(self.records, key=self._sort_key)
        records_data = [self._build_record(r) for r in sorted_recs]

        full = {
            "timestamp": self.run_timestamp, "cluster": self.cluster,
            "analyzer_version": ANALYZER_VERSION,  # v3.13 step 6
            "epoch": self.current_epoch, "slot": self.current_slot,
            "epoch_completed_percent": self.epoch_completed_percent,
            # v6.1: cluster identity for rollback detection in timeseries
            "genesis_hash": self.genesis_hash,
            "genesis_cached": self.genesis_cached,  # v3.13 step 6: last known hash, not confirmed this cycle
            # v6.1: pending/inactive features for frontend display
            "features": self.features,
            # v3.10: explicit consensus state (all clusters), see _derive_consensus
            "consensus": self.consensus,
            "record_counts": full_counts,
            "records": records_data,
            "metrics": self.calculate_metrics(),
        }
        if self.jito_check:
            try:
                full["jito_pool"] = self._jito_pool()
            except Exception as e:                       # a page of its own, the snapshot goes out without it
                logger.warning(f"⚠️  Jito pool: {type(e).__name__}: {e}")
        if self.on_the_way:                       # v3.28: a file of its own
            full["unheard"] = {"meta": {"cluster": self.cluster, "timestamp": self.run_timestamp}, "fields": ["leader", "validator", "lost", "of", "since_epoch", "since_exact", "cost_sol"],
                               **{k: {"epoch": self.votes_doc[k]["epoch"], **self.on_the_way[k][0], "pairs": self.on_the_way[k][1]} if k in self.on_the_way else None for k in ("now", "previous")}}
        if self.stake_sources_file:
            full["stake_sources"] = {"meta": {"cluster": self.cluster, "timestamp": self.run_timestamp}, **self.stake_sources_file}   # v3.26: a file of its own as well
        out = json.dumps(full, indent=2, ensure_ascii=False)
        if output_file:
            with open(output_file, "w") as f: f.write(out)
            logger.info(f"💾 Exported to {output_file} ({len(out)//1024}KB)")
        else: print(out)
        return full


def main():
    parser = argparse.ArgumentParser(description="Solana Network Decentralization Analyzer v3.7")
    parser.add_argument("--dbip-key", default=os.getenv("DBIP_KEY",""))
    parser.add_argument("--ipinfo-token", default=os.getenv("IPINFO_TOKEN",""))
    parser.add_argument("--token", default=None, help="(deprecated)")
    parser.add_argument("--cluster", choices=["mainnet-beta","testnet","devnet","alpenglow-community"], default="mainnet-beta")
    parser.add_argument("--rpc-url", action="append", default=None,
                        help="RPC URL; repeat the flag to define a fallback chain (first = primary)")
    parser.add_argument("--rpc-reserve", action="append", default=None,
                        help="public RPC URL for a run in which no --rpc-url answers; may be repeated")
    parser.add_argument("--endpoints", default="endpoints.yaml")
    parser.add_argument("--geo-overrides", default="geo_overrides.yaml", help="Geo overrides YAML (auto-generated from DZ + admin)")
    parser.add_argument("--dc-overrides", default=None, help="dc_overrides.yaml (default: next to this script); provider names for ASNs")
    parser.add_argument("--data-dir", default=None, help="sonda_data directory: validator age oracle index, pools cache (v3.13)")
    parser.add_argument("--export", action="store_true")
    parser.add_argument("--output", help="Output file")
    args = parser.parse_args()
    ipinfo = args.ipinfo_token or args.token or ""
    if not args.dbip_key: logger.warning("⚠️  No DB-IP key")
    a = SolanaNetworkAnalyzer(dbip_key=args.dbip_key, ipinfo_token=ipinfo, cluster=args.cluster,
                              endpoints_config=args.endpoints, rpc_url=args.rpc_url,
                              geo_overrides_path=args.geo_overrides,
                              dc_overrides_path=args.dc_overrides, data_dir=args.data_dir, rpc_reserve=args.rpc_reserve)
    if not a.fetch_all_data(): sys.exit(EXIT_CRITICAL)
    if args.export or args.output: a.export_data(output_file=args.output)
    else: a.print_full_report()
    sys.exit(EXIT_OK)

if __name__ == "__main__":
    main()