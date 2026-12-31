# Field by field

What every field of a snapshot says. `validators.json`, `rpc.json` and `infrastructure.json` in `current/<cluster>/` have one record for each node, `network_summary.json` has the figures of the whole cluster. All other files are described in [DATA.md](DATA.md), and how the figures are counted in [METHODS.md](METHODS.md).

Three things hold everywhere:

- null means "not known", never zero, and a field that has nothing to say on a cluster is null there
- the end of a name gives the unit: `_pct` percent, `_sol` SOL, `_lamports` lamports, `_min` minutes, `_ms` milliseconds
- "of all stake" means the active stake of the cluster

Contents: [the record of a node](#the-record-of-a-node), [the summary of a cluster](#the-summary-of-a-cluster), [every validator in one line](#cardsjson-every-validator-in-one-line), [what else a staker asks](#checkjson-what-else-a-staker-asks)

## The record of a node

```json
{ "meta": { "cluster": "mainnet-beta", "epoch": 1128, "timestamp": "2026-12-29T09:58:01+00:00", "count": 693 }, "records": [{ "identity_pubkey": "...", "role": "validator" }] }
```

Every record has `identity_pubkey`, `role`, `name`, the address with its ports, the place and the software. The rest is for validators only, or for the nodes that are named.

### Who it is

| Field | What it says |
|---|---|
| `identity_pubkey` | The identity under which the server runs. An endpoint without one has its address or its name here |
| `vote_account` | The vote account. It stays the same when the identity changes: use it as the key of a validator |
| `role` | `validator`: it votes and is in gossip. `validator-inactive`: it has a vote account and does not vote. `validator-hidden`: it votes and is not in gossip. `rpc`: it opens a port for RPC. `co-hosted`: another node at the address of a validator, in `validators.json` like the validator itself, with null as its vote account. `dz-device` and the names of services such as `jito-bam`, `harmonic-auction`, `solana-entrypoint`: infrastructure. `unknown-node`: in gossip, and it says nothing more; only counted here, one by one in the archive of whole snapshots |
| `identity_next` | The vote account names another identity already: `identity`, `from_epoch`, the first epoch in which the network wants its blocks from it |
| `name`, `website`, `details`, `icon_url` | What the operator has written on the chain with `validator-info` |
| `logo` | Our copy of the picture, a path on `data.sonda.network`; null = none, or it does not load |
| `testnet_pubkey`, `mainnet_pubkey` | The identity of the same validator on the other network, for those in the program of the Solana Foundation. The first is on mainnet, the second on testnet |
| `bls_pubkey` | The key with which it signs its votes under Alpenglow. It changes together with the authorized voter |
| `first_seen_epoch` | The first epoch in which the vote account earned credits |
| `age_epochs`, `age_as_of_epoch` | In how many epochs it has earned credits, up to and with this one: the age by the definition of Jito (JIP-25) |
| `age_method`, `age_sources` | `jip25`: from the account that Jito keeps on the chain. `history`: from svt.one and our own count, on testnet. `lower_bound`: at least so many. And what it was read from |

### Address and ports

| Field | What it says |
|---|---|
| `ip_address` | The address in gossip; null when it is in none |
| `gossip_port`, `tpu_port`, `tpu_quic_port`, `rpc_port` | The ports that it announces |
| `multi_ip_count` | So many nodes share this address; only there when it is more than one |
| `co_hosted_with` | The identities of the validators at the same address; only for `co-hosted` |

### Where it stands

`geolocation`, null without an address:

| Field | What it says |
|---|---|
| `country`, `country_code`, `continent_code`, `region`, `city` | The place. Several databases are asked, and a ping has the last word |
| `metro` | The large city to which the city belongs, or the city itself. Everything that SONDA counts by city uses this one |
| `latitude`, `longitude` | The middle of the city |
| `asn`, `asn_number`, `asn_name`, `asn_name_raw` | The network: `AS20326`, the number alone, the name that people know, the name in the registry |
| `provider` | The company from which such a server is rented. One provider can have several networks, and one network can belong to several |
| `isp` | What the database calls it |
| `basis` | What proves the place, the strongest first: `ping`, `neighbours`, `route`, `only_site`, `databases`, see [METHODS.md](METHODS.md#locations-proven-by-ping) |
| `measured` | The ping: `rtt_ms` from probes in the city `from`, out of so many independent `networks`, `checked` on this day |
| `neighbours` | So many servers in the same block of 256 addresses have been proven, all in this city |
| `route` | The last named `router` before the server, `rtt_ms`, `networks`, `checked` |
| `cloud_region` | The region that the cloud itself names for the address |
| `confidence` | How sure the country is: `high` at least two databases agree or the place is proven, `medium` they name two, `low` they name three or only one of them has answered |
| `primary_source` | The database whose answer is taken, or `ping` and `route` where these have put it right |
| `discrepancy`, `discrepancy_details`, `discrepancy_alternatives` | They do not agree, in words, and what each of them says: `dbip`, `ipinfo`, `geojs`, `ipapi` |
| `geo_override` | Another database than usual was taken, by a correction of ours: `source`, `matched_via`, and what stood there before, `original_primary`, `original_country` |
| `since`, `since_exact` | The day on which the validator came to this place; false = it was there on that day already |
| `as_of_epoch` | It is not in gossip now, and this is where it was in that epoch |

`second_server` says where its other server stands, see [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy).

### Software

| Field | What it says |
|---|---|
| `client_type`, `client_id_raw` | The client, `Agave`, `JitoBAM`, `Firedancer` and so on, and the code that the node sends |
| `version`, `feature_set` | The release, and the number of the set of features that it knows |
| `version_status` | Against others with the same kind of client: `current`, `outdated` one step behind, `ancient` more. Null for a client that hardly anybody runs |
| `upgrades` | For how many of the next activations it is ready: `ready` `of`, `misses` their ids, `below_floor` it is older than the network needs right now |

### Stake

| Field | What it says |
|---|---|
| `activated_stake_lamports`, `stake_percentage` | Its active stake, and the share of all stake |
| `cumulative_stake_percent` | The share of everybody with as much stake or more, itself included |
| `is_superminority` | It is one of the largest that hold a third of all stake together |
| `delinquent` | It does not vote right now |
| `stake_sources` | Mainnet: on how few decisions its stake hangs, in the last `epoch`: `foundation_pct`, `pools_pct`, `others_pct`, and the `largest` single source, `[name, percent]` |
| `is_sfdp`, `sfdp_state`, `sfdp` | Mainnet: the delegation program of the Solana Foundation. Whether it is in, what the program says (`Approved`, `TestnetOnboarded`, `Retired`, `Rejected`), and how it stands with the rules. `sfdp` has its own part in [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy) |
| `pool_ranks` | Mainnet: its rank in five stake pools, see below. `{}` = it is in none |

`pool_ranks` has `jito`, `shinobi` (xSHIN), `solstrategies`, `jpool_perf` and `jagpool`. Each of them:

| Field | What it says |
|---|---|
| `rank`, `score` | By the rules of the pool |
| `has_stake`, `stake_sol` | The pool has given it stake |
| `source_epoch`, `updated` | Of which epoch the ranking is, and when we have read it |
| `eligible`, `in_set`, `failed`, `validator_age` | Jito: it keeps all rules, it had a place at the last scoring, the rules that it missed, its age by the count of Jito |
| `next` | Jito: the same rules today and, in `at_scoring`, at the coming scoring if everybody goes on as now: `rank`, `place`, `failed`, `leaves` and `back` (see `jito.json`). `commission_max`, `mev_commission_avg`, `age`, `bam_epochs` and `votes_ratio_pct` are what the rules look at |
| `status`, `in_pool`, `pool_rank`, `rank_eligible`, `noneligibility`, `target_sol` | xSHIN: what the pool does with it, whether it is in, its rank among those in the pool and among those that qualify, why it does not qualify, the stake that it is to get |
| `score_30d`, `days_30d`, `rank_30d` | SOL Strategies: the average of 30 days, by which the pool chooses, over how many days it is, and the rank by it. null as long as we do not have the 30 days, the rank until we have them of all |
| `location_penalty`, `components` | SOL Strategies: what its place costs, made of `asn_concentration_score`, `city_concentration_score`, `asncity_concentration_score` and `tpu_ip_concentration_score` |
| `has_perf_stake`, `perf_stake_sol` | JPool: the stake that it has for its yield |
| `region`, `region_validators`, `target_sol`, `parts` | JagPool: the region and how many are ranked there, the stake that it is to get and what it is made of by the words of the pool: `perf`, `directed`, `goods` and so on |

### How it does its work

| Field | What it says |
|---|---|
| `votes` | Votes that did not arrive, whose, and its share in finalization, see [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy) |
| `uptime` | Time offline, from a snapshot every minute: `online_90d_pct`; `offline_30d_min`, `offline_90d_min`, `offline_180d_min` and as many breaks in `outages_30d`, `outages_90d`, `outages_180d`; since the day `since` `offline_min` and `outages`; `last_outage` as `[start, minutes]`. Written at the beginning of an epoch, `as_of` says when |
| `skip_rate` | Leader slots of this epoch without a block, percent |
| `slot_duration_median` | Mainnet: how long its slots last in milliseconds, the one in the middle, by Trillium |
| `ibrl` | Mainnet: does it pass its leader slots on in time, in the last finished `epoch`. `ibrl_score` is `slot_time_score` times the part of its slots that it has filled, `avg_slot_time_ms` how long they lasted, `blocks` and `skipped_slots` how many; `low_sample`: fewer than ten turns. `source`: `bam` for the explorer of BAM, `trillium` when we count it ourselves; then the tests of the explorer are null: `windows` and `slow_windows`, `flagged` with `mean_flag` and `slow_flag`, `raw_excess_ms`, `median_block_build_ms` |
| `checks` | Five questions, true or false, null = nothing to judge by: `votes`, `online`, `slots`, `fees`, `named`; and how many it `passed` and `failed`. The limits are in `metrics.validators.checks.limits` |
| `shared_fate` | How much of all stake goes dark together with it: `pct` at the same provider or in the same country, and what stands at the same `provider_pct`, in the same `city_pct` and `country_pct` |
| `epoch_credits`, `epoch_credits_prev`, `vote_credits_ratio`, `vote_credits_ratio_prev` | The vote credits of this epoch and of the last one, and the ratio to the most that anybody has. **Under Alpenglow credits are lamports and follow the stake, so they say nothing about how well somebody votes: take `votes`** |
| `median_vote_latency`, `mean_vote_latency` | After how many slots its votes arrived, until Alpenglow; null since then |

### Money

| Field | What it says |
|---|---|
| `commission`, `mev_commission` | What it takes of the inflation rewards, percent, and of the tips, in basis points: 500 = 5% |
| `commission_record` | Since `from_epoch`: how often the commission has changed, `changes`, the highest, `max`, and the `last_raise` as `[epoch, from, to]`; the same for the tips, in percent, in `mev_max` and `mev_last_raise` |
| `commission_ahead` | A change of the commission that does not count yet |
| `rewards` | What of the rewards reaches the people who stake, over the last `epochs`, and in how many of these it did not vote, `silent_epochs` |
| `earnings` | What an epoch brings to the operator |
| `ticket` | The admission ticket of Alpenglow. `paid` for this epoch; `balance_sol` on the vote account; `epochs`, for so many more it lasts when nobody adds money, null = its commission pays it; `income_sol`, what an epoch brings to the account; `topped_up` in so many `of` the last epochs, `topped_up_now` in this one |
| `bam_subsidy`, `tip_account`, `doublezero_pay` | Mainnet: the subsidy of Jito for BAM, the account for the tips of this epoch, what DoubleZero pays |

The ones without an explanation here have one with an example in [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy).

### Networks next to Solana

| Field | What it says |
|---|---|
| `bam_node`, `bam_region` | The node of BAM to which it is connected |
| `is_rakurai` | It runs the scheduler of Rakurai |
| `dz_connected` | It is connected to DoubleZero. The other fields are there only then |
| `dz_device_name`, `dz_location`, `dz_metro_code`, `dz_exchange` | At which device, and where that stands |
| `dz_connection_type` | `ibrl` for its own traffic, `multicast` for the feeds, `ibrl+multicast` for both |
| `dz_multicast_publisher`, `dz_multicast_groups` | It is set up to send its blocks, and the feeds that it takes part in |
| `dz_tenant` | For which network of Solana it is registered |
| `dz_contributor`, `dz_device_type`, `dz_capacity`, `dz_in_bandwidth`, `dz_out_bandwidth` | Only for `dz-device`: whose it is, what kind, users now and at most, the traffic |

### Endpoints

Records of `infrastructure.json` have `endpoint`: `provider` (`jito`, `harmonic`, `solana`), `service` (`block-engine`, `bam`, `entrypoint` and so on), `label` for the region, `port`, `reachable` (null = it cannot be tested from outside, such as a receiver on UDP), `shared` (all regions of the service lead to the same servers).

## The summary of a cluster

`network_summary.json`. On the outside:

| Field | What it says |
|---|---|
| `timestamp`, `split_at` | When the figures were taken, and when they were published |
| `cluster`, `epoch`, `slot`, `epoch_completed_percent` | Where the chain stands |
| `genesis_hash`, `genesis_cached` | Which chain it is; true = nobody could be asked this time, and it is the last known one |
| `analyzer_version` | The release of SONDA, see [CHANGELOG.md](../CHANGELOG.md) |
| `features` | Feature gates of the runtime: `total_count`, `active_count`, `pending_count`, and the `pending` ones, which open with the next epoch. `unknown`: accounts of the feature program that no release of Agave or Firedancer knows. Anybody can make one, it waits forever and nothing depends on it |
| `consensus` | `mode`: `alpenglow` or `tower`; the state of the gate that switches, `simd_0326`, its `feature_id`, and when it did: `activation_slot`, `activation_epoch` |
| `record_counts` | How many nodes there are of every `role` |

Everything else is in `metrics`. `upgrades`, `rewards`, `earnings`, `commission_ahead`, `second_servers` and `sol_usd` have a part of their own in [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy).

### `metrics.chain`: does it make blocks

| Field | What it says |
|---|---|
| `status`, `halted_since` | `live`; `degraded`: blocks come, and much stake is offline or finality is late; `halted`: no server that we ask has a new block; `unknown`: nobody has answered, or they do not agree which chain it is |
| `slot`, `block_height` | The newest ones |
| `slot_time_ms`, `tps`, `tps_non_vote`, `tx_per_slot` | Over the last `window_s` seconds |
| `slot_time_ms_typical` | The middle of `slot_time_ms_typical_samples` readings in the last `slot_time_ms_typical_window_h` hours |
| `finality_lag_slots`, `finality_ms` | How far the newest final slot is behind the newest slot at one moment. Under Alpenglow that is 0 or 1, and which of the two is chance |
| `finality_lag_slots_avg`, `finality_ms_avg` | The same on average over the last hour, without the time that passes between the two questions; null until there are ten scans |
| `stake_in_gossip_pct`, `delinquent_stake_pct` | The stake that is in gossip, and the stake that does not vote |
| `shred_version`, `shred_since` | What a node has to know to join, and since when it is this one |
| `configured_rpcs`, `active_rpc`, `checked_rpcs`, `stale_rpcs`, `rpc_disagreement`, `snapshot_rpc_stale`, `source` | How SONDA has asked: 1 = the first of its servers. A server that stands still while others go on does not make a halt |
| `cu_per_block_avg` | Always null for now |

### `metrics.validators`: how the stake is spread

| Field | What it says |
|---|---|
| `total`, `total_all`, `offline`, `inactive`, `hidden`, `unique_ips` | Validators that are connected; all of them; those that are not: `inactive` do not vote, `hidden` vote and are not in gossip; different addresses |
| `country_distribution`, `asn_distribution`, `city_distribution`, `provider_distribution` | How many validators there are |
| `stake_by_country`, `stake_by_asn`, `stake_by_city`, `stake_by_provider` | Percent of all stake. `OFFLINE` is the stake whose place nobody knows |
| `decentralization` | See the next table |
| `checks` | How many have `passed` and `failed` each of the five questions, `all` of them and `all_stake_pct`. The `limits`: fewer than `votes_missed_pct`, at least `online_90d_pct` and `ibrl_score`, not more than `commission_pct` |
| `location_check` | `online` validators, for how many a ping from two networks has `proven` the place, how many of these it has `corrected`, how many only `one_network` has proven, the stake of the first two in `proven_stake_pct` and `corrected_stake_pct`; and what every place rests on, `basis` |
| `age_summary` | For how many of `total` the age is `known`, by which `methods`, and the middle, `median_age_epochs` |
| `no_fees_steady` | Mainnet: how many of those that vote take nothing, neither of the rewards nor of MEV, have not raised either commission since May 2024 and were not offline in the last 90 days. A validator that we have watched for less than 30 days does not count. null elsewhere, and as long as the record of the past is not there |
| `vote_credits_max`, `vote_credits_max_prev` | The most credits that anybody has; see the warning at `epoch_credits` above |

`decentralization.current` has one entry for each measure, `{ "value": 18, "rating": "Good" }`, and `methodology` says what the measures and the ratings mean: `description`, `scale`, `reference`. The end of the name says of what: `country`, `asn`, `provider`, `city`, `validator`.

| Field | What it says |
|---|---|
| `nakamoto_country`, `nakamoto_asn`, `nakamoto_provider`, `nakamoto_city`, `nakamoto_validator` | How many of the largest hold more than a third of all stake together |
| `superminority_country_20` and so on, for `country`, `asn`, `provider` and `validator`, with `_20`, `_33`, `_40`, `_50`, `_66` | How many hold more than so many percent. Under Alpenglow 20 ends finality in one round, and 40 ends finality |
| `hhi_country`, `hhi_asn`, `hhi_provider`, `hhi_validator` | Herfindahl-Hirschman index, from 0 to 10,000, higher is more concentrated |
| `gini_validators` | How unevenly the stake is spread, from 0 to 1 |
| `shannon_country`, `shannon_asn`, `shannon_provider`, `shannon_validator` | `entropy`, and `normalized` from 0 to 1, higher is more even |
| `shared_fate` | `pct`: how much of all stake an average SOL shares its provider or its country with. `spreading_validators` and `spreading_stake_pct`: the validators below that average, so stake given to them spreads it |
| `located_stake_pct` | For how much of the stake the place is known. The rest does not count as a country or a provider |

### `metrics.votes`: who votes, and who finalizes

`now` is the epoch so far, `previous` the last one, `updated` the time of the last reading.

| Field | What it says |
|---|---|
| `epoch`, `since`, `since_slot`, `last_slot`, `samples`, `watched_pct` | What has been counted: `samples` readings, for so much of the time |
| `possible` | So many votes there were to get |
| `measured`, `missed_nothing`, `missed_everything` | Validators |
| `missed_own_pct_by_stake` | The share of votes that did not arrive, every validator by its stake, without those that a leader has left out for everybody |
| `not_admitted` | They have no ticket for this epoch or no BLS key, so they cannot vote |
| `finality` | `one_round_pct`: how often one round was enough. `signed_stake_pct`: how much stake had signed the newest certificate, on average. `rare`: those that are in fewer than `below_pct` percent of the certificates. `by_continent`, `by_country`, `by_provider`, `by_city`: `stake_pct` against `signed_pct`, their share of the signatures, and `finality_pct`, how often their stake is in it |
| `on_the_way` | Votes that a leader did not get: `turns` of leaders that we have looked at, `complete_pct` had all votes, `left_out_pct` of all votes were missing, `unsolved_pct` of the turns nobody can tell whose. `pairs` of a leader and a voter, `couples` of two servers, `hubs` that have it with three others or more, `hub_couples` with one of these; how many `validators` lose votes and `leaders` leave them out, and `cost_sol` of an epoch |

### `metrics.pools`: stake pools

`cache_generated`, `cache_age_s` and `stale` say how old the figures are. In `pools`, for the same five as in `pool_ranks`:

| Field | What it says |
|---|---|
| `total_ranked`, `eligible`, `places`, `cutoff_score` | How many validators have a rank, keep all rules, get stake; the lowest score that is in |
| `pool_stake_sol`, `validators_with_stake`, `matched` | The stake of the pool, how many have some of it, how many of the ranked we know |
| `source_epoch`, `updated`, `error` | Of which epoch the ranking is, when it was read, and what went wrong |
| `steward` | Jito: the settings on the chain by their own names: `num_delegation_validators` places, a scoring every `num_epochs_between_scoring` epochs, `epoch_credits_range` epochs of votes count, at least `minimum_voting_epochs` of them and `minimum_stake_sol`; and `next_cycle_epoch`, when it counts again, with `next_places` |
| `next` | Jito: the outlook. `scoring_epoch` and `scoring_at` (Unix time), the `rules`, `places`, `eligible`, what the `last_place` has now and `at_scoring`; `match_pct` says how well our count of the last scoring agrees with the chain, over `compared` validators, `as_of_epoch` when it was made |
| `next.rules` | Jito, over the last `window_epochs`: `commission_max` and `mev_commission_max` in any of them, `historical_commission_max` at any time before; votes in none of them below `votes_ratio_min_pct` of what was expected; BAM in `bam_epochs_min` of the last `bam_window`; `stake_sol_min`. After a scoring the program takes back at most `unstake_cap_pct` of the stake that it spreads. It counts when `scoring_progress` of the epoch is over, 0.5 = half |
| `total_eligible`, `joining`, `leaving`, `ranked_by` | xSHIN: how many qualify, are on their way in and out, and the weights of the parts of the score, by the names of the pool |
| `regions` | JagPool: how many are ranked in each region |

### `metrics.doublezero`, `metrics.bam`, `metrics.rakurai`

| Field | What it says |
|---|---|
| `doublezero.total`, `validators`, `validators_percent`, `validators_stake_percent`, `rpc`, `devices`, `other` | Nodes that are connected, by role |
| `doublezero.connection_types` | How many use the link for their own traffic, `ibrl_only`, for the feeds, `multicast_only`, for both, `ibrl_and_multicast` |
| `doublezero.multicast_publishers`, `multicast_groups` | Who is set up to send blocks, `total` and `stake_percent`; the feeds: `code`, `multicast_ip`, `max_bandwidth`, `publishers`, `subscribers`, `status` |
| `doublezero.contributors` | Who gives how many `devices` and `links`, and the traffic on them now, `in_bandwidth` and `out_bandwidth` |
| `doublezero.network_health` | `devices_total`, `devices_reporting`, `devices_no_telemetry`; `links_total`, `links_healthy`, `links_degraded`, `links_unavailable`; and the ones that are not well: `devices_issues`, `link_issues` with `quality`, `rtt_ms` and `packet_loss` |
| `doublezero.device_geo`, `validator_geo` | Where they stand |
| `doublezero.source`, `source_age_s` | From where the list is, and how old it is when the interface does not answer |
| `doublezero.matching` | How its `users` were matched with nodes: `policy`, the address or the identity, so many `by_ip` and `by_owner`; `excluded_tenant` belong to another network of Solana, of `tenant_unknown` nobody says to which; `tenant_source`, who says it |
| `bam.total_stake_lamports`, `stake_percentage`, `total_connected_validators` | How much stake runs BAM |
| `bam.node_count`, `nodes` | Its nodes, with `connected_validators` and `node_stake_lamports` |
| `bam.node_geo`, `validator_geo` | Where the nodes and the validators stand |
| `bam.registry` | From 1 February 2027 on, `until`, only a release that knows the list of nodes on the chain finds them: which one it `needs`, who is `ready` and who is not |
| `bam.ibrl_summary` | The cluster by the same score as `ibrl`: `scored` validators, `ibrl_score` weighted by slots, `median_slot_time_ms`; `flagged`, `flagged_stake_pct` and `slow_windows_pct` only from the explorer |
| `bam.ibrl_aggregates`, `ibrl_total_validators` | `avg_ibrl_score`, `avg_slot_time_score` and the other figures of `ibrl`, `by_country`, `by_asn`, `by_city` |
| `rakurai` | The same for Rakurai: the validators on its list that run now (`matched_validators` of `total_validators`, `validators_percent`), their stake (`total_stake_lamports`, `stake_percent`) and where they stand (`country_distribution`, `city_distribution`, `asn_distribution`, `provider_distribution`, `stake_by_country`, `stake_by_provider`); null while its list is empty |

### Stake and money, summed up

Mainnet only. What the same names say about one validator is in [DATA.md](DATA.md#real-time-snapshot-solana_analyzerpy).

| Field | What it says |
|---|---|
| `stake_sources` | Who delegates, in the last `epoch`: the `foundation`, `pools` (from so many `sources`), and all `others`. `more_than_half_of`: for so many validators it is the Foundation that gives more than half; `under_50k_without_it`: so many would have less than 50,000 SOL without it. `participants`: those in its program, with the stake `from_foundation_sol` and `from_others_sol`. `shared_fate_pct` and `effect` are in [METHODS.md](METHODS.md#who-delegates-the-stake) |
| `sfdp` | The program of the Foundation: `validators` in it, `versions` that it asks for by epoch, with those that are `not_ready` and what is `at_risk` |
| `sfdp.fail`, `will_fail` | How many miss each rule now, and each rule that is announced; `fail_any`, `will_fail_any`: at least one; `will_fail_sol`: the stake that they have from the program; `not_checked`: rules that nobody could look at |
| `sfdp.rules` | The limits: not more than `commission_pct`, `mev_commission_pct`, `skipped_pct` and `others_sol`; votes at least `votes_pct`, for whoever has `votes_from_sol`; at most `metrics_missed` hours of an epoch without metrics; `testnet_passes` of the last `testnet_of` epochs on testnet; not more than `provider_pct` of all stake at one provider and `site_pct` in one data center; out after `idle_epochs` epochs without stake. `votes_from` and `metrics_from` are the days on which a rule begins, `votes_in_force` and `metrics_in_force` whether it counts already |
| `sfdp.places` | The `providers` and the data centers, `sites`, with the most stake, how many `participants` stand there, and whether they are `over` the limit |
| `sfdp.votes_epoch`, `votes_below`, `testnet`, `official`, `stake` | The epoch by whose votes we go, and how many had too few; the same questions for the nodes on testnet; how the Foundation has judged; where its stake is now |
| `bam_subsidy` | In the last `epoch` that Jito has counted: so many `validators` got `jitosol`. `unclaimed_jitosol` waits for `unclaimed_validators`, and `next` is what goes back to Jito first, with the epoch `until_epoch` |
| `tip_accounts` | `had_in_last_epoch`: so many had an account for tips; `open`: so many of them have opened the one of this epoch; `missing`: they have made `missing_blocks` without one |
| `doublezero_pay` | `slots_pct`: the part of all leader slots of the `epoch` that has arrived, from so many `validators`. `no_address`: so many cannot be paid, `waits_usdc` waits for them; `silent`: set up to send, and nothing arrives. `months`: what the feeds have brought, `usdc`, what of it goes to validators, `validators_usdc`, and the day on which it was `posted`, null = not yet. `terms`: null as long as DoubleZero asks for no yes to terms of use, then their `sha256`, how many have `agreed` `of` all with an address, and whether it is on `hold` for the others |

### The rest of `metrics`

| Field | What it says |
|---|---|
| `overall`, `rpc` | How many nodes there are in all, and with a port for RPC, and where: `total`, `unique_ips`, and by country, network, city and provider |
| `endpoints` | Public services by `jito`, `harmonic`, `solana`, and `by_service`: how many are `reachable`, `unreachable`, `unverifiable` from outside, and where they stand |
| `providers` | For every provider: its networks, `asns`; `tags`: `solana-focused`, `DZ-partner`, `banned` (it does not allow validators), `isp`, `transit`, `private` (the network of the operator itself); `website`; the page of its `incidents`; `logo`; `in_registry`: false = nobody has checked its name yet |
| `asn_names` | The names of the networks |
| `cluster_health` | As the command `solana validators` says it, in lamports: `total_active_stake`, `total_current_stake`, `total_delinquent_stake`, `delinquent_stake_percent`, `average_skip_rate`, `average_stake_weighted_skip_rate`, `stake_by_version` |
| `tickets` | The admission ticket of Alpenglow: `price_sol`, who has `paid`, for whom the commission `pays_for_itself`, for whom the money is `running_out`; `reserve_sol` has to stay on the account; `epochs_known` and `balances_as_of` say what the figures rest on |
| `post_quantum` | `features`: the gates for post-quantum signatures, and how much stake is ready: `tx_v2` and `tx_8192_bytes` for transactions, `finality` for the votes that finalize. On a cluster that has them also the last 24 hours: `blocks` that were read, `txs`, `pq_txs`, `pq_share_pct`, their size `avg_bytes_pq` against `avg_bytes_classic`, `senders`, `pq_senders`, `top10_senders_pct`, `versions` of the transactions, `signatures` by kind (`ml_dsa_44`, `ed25519`), `by_hour`, and `unreadable` ones |
| `sources` | How old the figures of every outside source are, `ibrl`, `trillium`, `bam`, `rakurai`, `doublezero`, `doublezero_multicast` and the pools, see [METHODS.md](METHODS.md#how-old-a-figure-may-be) |
| `client_unknown_codes` | Codes of clients that nobody has a name for yet, and who sends them |

## `cards.json`: every validator in one line

For lists, previews and widgets: on the way it is a seventh as large as `validators.json`. `fields` has the names of the columns, and each of the `rows` is one validator in the same order, the largest stake first. A new column goes to the end, so a column never changes its place.

| Column | What it says |
|---|---|
| `vote`, `identity`, `name` | The vote account, the identity and the name. The first one is the key |
| `logo_v` | Its logo is `assets/validators/<vote>.png?v=<logo_v>`; null = it has none |
| `city`, `metro`, `country_code`, `provider`, `lat`, `lon`, `basis` | Where it stands, as in `geolocation`: `metro` is the city together with its suburbs, `basis` what proves the place |
| `stake_sol`, `stake_rank`, `stake_pct` | Its stake, its place by stake, and the part of all stake |
| `delinquent`, `in_gossip` | It does not vote now; its node is seen and it votes |
| `commission_pct`, `mev_commission_pct` | What it takes of the rewards and of MEV; null for MEV = it does not work with the tips of Jito |
| `commission_next_pct`, `commission_from_epoch`, `commission_from_pct` | A commission that has been announced, the first epoch in which it is paid, and what is paid until then |
| `raised` | Has it raised one of its two commissions at any time since May 2024; null = its past is not known |
| `shared_fate_pct` | How much of the stake would go dark together with it |
| `online_90d_pct`, `outages_90d` | The part of the last 90 days in which it voted, and how many outages there were; the second is null while we have watched it for less than 30 days |
| `missed_votes_pct`, `admitted`, `admitted_last`, `skip_pct` | The votes that it lost by its own doing in the last whole epoch; whether its vote account has paid for this epoch, and for the last one; the part of its slots without a block |
| `checks_passed`, `checks_failed` | How many of the five questions in `checks` it passes |
| `ticket_epochs` | For how many epochs its vote account can pay the admission ticket |
| `client`, `version`, `upgrades_missed` | Its software, and for how many of the next activations that is not ready |
| `kept_pct`, `apy_pct`, `net_sol` | What of the possible rewards reaches the stakers and what that gives in a year; what an epoch brings to the operator, less the ticket |
| `other_server` | Provider, country and city of the server where a node of it waits right now, null = none is seen |
| `dz`, `bam`, `sfdp` | DoubleZero: 0 = no, 1 = connected, 2 = it sends its blocks there too; whether it builds its blocks through BAM; its state in the program of the Foundation |
| `mainnet_pubkey` | On testnet: the identity of the same validator on mainnet |

## `check.json`: what else a staker asks

Mainnet only. Is the validator with which I stake all right? Most of the answer is in `cards.json`, and this file has the rest, in the same form and in the same order of the validators: `fields` and `rows`, one for each vote account.

| Column | What it says |
|---|---|
| `vote` | The vote account, the key in both files |
| `earned_pct`, `epochs`, `silent_epochs` | What it has earned of the rewards that its stake could have earned, over so many finished epochs, and in how many of them it did not vote at all. What its commission leaves of that is `kept_pct` in `cards.json` |
| `offline_30d_min`, `offline_90d_min` | How many minutes it was offline in the last 30 and 90 days |
| `last_raise` | The last time when it raised its commission on rewards: `[epoch, from, to]`; null = never since `commissions_from` |
| `commissions_from` | The first epoch of which its commission is known |
| `ticket` | Its admission ticket of Alpenglow, as in the record of the node |
| `foundation_pct` | The part of its stake that comes from the Solana Foundation |
| `sfdp_fails`, `sfdp_will_fail` | The rules of the delegation program of the Foundation that it does not meet, and those that it will not meet when nothing changes; null = it is not in the program |
| `first_seen_epoch` | The first epoch in which it earned credits |
| `second` | Its second server, null = none is seen: `[kind, runs_on, provider of the main one, provider of the second one, city of the second one, apart, times]`, the words are those of `second_server` |
