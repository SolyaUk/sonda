# analyzer/

Core SONDA analysis pipeline: collects validator and infrastructure data
from Solana clusters and produces JSON snapshots.

## Files

- **`solana_analyzer.py`**: main analyzer.
  Single-run script that:
  1. Fetches gossip + validators from RPC
  2. Loads endpoints from `endpoints.yaml` and checks reachability
  3. Fetches genesis_hash, features, BLS pubkeys, validator-info. Nodes with
     Agave 5.0 have no `getProgramAccounts`; feature gates and validator-info
     are read by address then, new names come from the latest transactions of
     the Config program
  4. Geolocates all IPs (DB-IP primary, IPInfo + GeoJS verification)
  5. Fetches DoubleZero, Jito BAM, Rakurai status (not on Alpenglow)
  6. Writes a snapshot JSON to disk

- **`solana_history.py`**: historical collector.
  Pulls full validator location history from Jito kobe API (mainnet,
  epoch 500+) and SFDP API (pre-Jito epochs). Initial run completed
  in April 2026 (results in `/home/solya/sonda_data/history/`).
  Re-run anytime to fill gaps between historical data and the moment
  regular SONDA collection started, see "Re-running history" below.

- **`upgrades.py`** - what is about to be switched on and whose software is ready for it.
  `run_sonda.py` runs it once an hour. It reads the queue of activations, the version floor and
  the release calendar that Anza publishes, and calculates the feature set numbers of every
  release that validators run from its source code (`upgrades.json` in the data directory).
  The analyzer compares them with what the nodes announce: `metrics.upgrades`,
  `record.upgrades`, readiness for post-quantum signatures. A build of a test cluster that is
  in neither main repository goes to `OTHER_BUILDS`.

- **`unheard.py`**: which leader leaves out whose votes, from the credits of the leaders. Pure
  functions: `automation/vote_watch.py` counts with them every 20 seconds, the analyzer makes
  `votes.unheard` and `votes.leaves_out` of the count.

- **`second_server.py`**: which server of a validator is its spare one, from the addresses of the last
  seven months. `automation/epochs.py` judges once an epoch (`second_server.json`, with addresses, not
  published), the analyzer goes on counting in between and publishes the place: `record.second_server`,
  `metrics.second_servers`. `second_nodes.json` tells `automation/geo_watch.py` which of them to ping.

- **`delegation_program.py`**: the rules of the delegation program of the Solana Foundation, and who
  meets them. The lowest releases for the running epoch and the next five come from
  `api.solana.org`, read by `upgrades.py`; the other limits, and what only the Foundation knows,
  from the same place, read by `automation/program_watch.py`. The limits at the top of the file are
  used as long as that one has nothing. A rule that is announced for a day has to be added by hand,
  see `VOTES_FROM` and `METRICS_FROM`.

- **`endpoints.yaml`**: endpoint definitions per cluster
  (Solana entrypoints, RPC official, Jito BAM/block-engine, Harmonic, etc.)
  used for reachability checks. Add new clusters here when expanding.

- **`geo_overrides.yaml`**: manual geolocation overrides for IPs where
  automatic providers disagree or are wrong. Mostly DoubleZero devices
  (verified by the DZ team). Safe to commit, no secrets.

- **`geo_overrides.example.yaml`**: template for the above.

- **`geo_measured.yaml`**: locations measured by ping and checked by hand,
  where the databases are wrong. Wins over every other source, until the
  automatic check (`automation/geo_watch.py`) has a newer measurement. How an
  address gets here is written at the top of the file.

- **`proven_places.py`**: a node that does not answer to ping takes the place that
  is proven for its neighbours in the same /24, that the last routers before it name
  (`automation/geo_route.py`), or that its provider names: the region of a cloud
  (`automation/cloud_regions.py`) or its only site in the country (`only_city` in
  `dc_overrides.yaml`). Also used for the past, by `automation/epochs.py`.

- **`stake_sources.py`**: how much of the stake of a validator comes from the Foundation
  and from pools, from the labels that Trillium gives to stake accounts. Names and groups are at the top of the file: when a
  new pool shows up as "Unnamed" or with an ugly name, add it to `NAMES`. Also reads the
  past, for `automation/source_watch.py`.

- **`metros.yaml`**: large cities with their districts, suburbs and data center
  towns. Everything that is counted by city is counted by metro.

- **`network_names.yaml`**: numbers of networks by the names that databases gave
  them, for epochs recorded before December 2026. Nothing to maintain.

## Usage (standalone, not via orchestrator)

```bash
# Run analyzer once for a cluster, write snapshot to file
python3 /home/solya/sonda/analyzer/solana_analyzer.py \
    --cluster mainnet-beta \
    --rpc-url https://mainnet.helius-rpc.com/?api-key=YOUR_KEY \
    --dbip-key YOUR_KEY \
    --ipinfo-token YOUR_TOKEN \
    --endpoints /home/solya/sonda/analyzer/endpoints.yaml \
    --geo-overrides /home/solya/sonda/analyzer/geo_overrides.yaml \
    --export \
    --output /tmp/test-snapshot.json
```

In production, the orchestrator (`automation/run_sonda.py`) calls the
analyzer as a subprocess every cycle (60s mainnet/alpenglow, 300s testnet/
devnet) with the right arguments from `automation/config.yaml`.

## Adding a new cluster

The names of the clusters stand in several files, so a new one has to be added to each of them:

1. `analyzer/solana_analyzer.py`:
   - `--cluster choices` (argparse)
   - `CLUSTER_URLS` dict
   - `CLUSTER_YAML_MAP` dict
2. `analyzer/endpoints.yaml`: new cluster section
3. `automation/run_once.py`: `--cluster choices`
4. `automation/r2_upload.py`: `CLUSTERS` list
5. `automation/config.yaml`: new cluster block

Frontend (sonda.network, separate repo) needs:
6. Cluster switcher dropdown
7. Cluster-specific routing

## Re-running history (filling gaps)

`solana_history.py` can be re-run anytime to refresh or extend historical
data. Useful when there's a gap between the initial import and when
regular SONDA collection started (typical scenario when bringing up
frontend history features long after backend went live).

The convention: input files for `split_history.py` live in
`/home/solya/sonda_data/imports/`. `solana_history.py` writes
`validator_history_{cluster}.json` to the current working directory,
so `cd` there first:

```bash
# Ensure imports directory exists
mkdir -p /home/solya/sonda_data/imports

# Collect history for one cluster
cd /home/solya/sonda_data/imports
python3 /home/solya/sonda/analyzer/solana_history.py \
    --cluster mainnet-beta \
    --rpc-url https://mainnet.helius-rpc.com/?api-key=YOUR_KEY

# Output: /home/solya/sonda_data/imports/validator_history_mainnet-beta.json
# (file naming follows {suffix}.json where suffix is the cluster name)
```

Then split it into per-validator R2-ready files:

```bash
python3 /home/solya/sonda/automation/split_history.py \
    --config /home/solya/sonda/automation/config.yaml \
    --cluster mainnet-beta
# Writes per-validator files to /home/solya/sonda_data/history/mainnet-beta/
```

Finally upload to R2. `r2_upload.py` in cluster mode handles only
`current/` files, so for `history/` use either:

Option A: recursive aws-cli (if installed, configured with R2 keys):
```bash
aws s3 sync /home/solya/sonda_data/history/mainnet-beta/ \
    s3://sonda-data/history/mainnet-beta/ \
    --endpoint-url https://YOUR_CF_ACCOUNT_ID.r2.cloudflarestorage.com
```

Option B: file-by-file via `r2_upload.py --file --key`:
```bash
cd /home/solya/sonda_data/history/mainnet-beta
for f in *.json; do
    python3 /home/solya/sonda/automation/r2_upload.py \
        --config /home/solya/sonda/automation/config.yaml \
        --file "$f" \
        --key "history/mainnet-beta/$f"
done
```

Option B is slower (~1 sec per file, 780 validators on mainnet) but
requires no extra tools.

**Time estimates:**
- `solana_history.py mainnet-beta`: 2-4 hours (Jito kobe API rate-limited)
- `solana_history.py testnet`: 30-60 min
- `solana_history.py devnet`: ~5 min (less data)
- `split_history.py`: seconds
- `r2_upload.py history`: 1-2 min per cluster

`solana_history.py` writes a `_progress` field that allows resumption if
interrupted. Re-run the same command, it picks up where it left off.
