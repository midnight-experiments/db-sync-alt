# Rebuild

`db-sync-alt rebuild` builds a database from the provider alone, without a
snapshot file and without another database, checks it and opens it for the
node. The service `run` then follows the chain from it.

A snapshot file stays the recommended first start
([snapshots](snapshots.md#restore)): a restore sends no request to the provider
and takes seconds, a build sends many requests and takes hours. Use `rebuild`
when:

- no snapshot file of the network is at hand;
- you want to check a published snapshot file against the chain itself: a
  build with the file's horizon and target builds the same blocks, and the two
  content digests can be compared ([check a published file](#check-a-published-file)).

## Build a database

Create the database and its logins as for a restore
([PostgreSQL](postgresql.md#the-database-and-its-logins)), then:

```sh
db-sync-alt rebuild --network mainnet \
  --database 'host=db.example dbname=db_sync_alt user=db_sync_alt_owner' \
  --password-file /etc/db-sync-alt/owner.password \
  --tls-root-cert /etc/db-sync-alt/root-ca.crt \
  --provider-key-file /etc/db-sync-alt/blockfrost-mainnet.key
```

The database must be blank or hold the empty layout that `create` makes; any
other database is refused unchanged (`destination_not_empty`). The build runs
in the foreground and prints its report on standard output when it has
published. Then start the service on the same database, without `--snapshot`:

```sh
db-sync-alt run --network mainnet \
  --database 'host=db.example dbname=db_sync_alt user=db_sync_alt_owner' \
  --password-file /etc/db-sync-alt/owner.password \
  --tls-root-cert /etc/db-sync-alt/root-ca.crt \
  --provider-key-file /etc/db-sync-alt/blockfrost-mainnet.key \
  --reader db_sync_alt_reader \
  --snapshot-dir /var/lib/db-sync-alt/snapshots
```

The flags are in [configuration](configuration.md#rebuild). The build works
for a horizon H and a target T:

- T is `--target-block`, or the provider's tip minus k when the build starts.
  A target above the provider's tip minus k is refused
  (`target_above_provider_final`).
- H is `--horizon-block`, or the newest block at or before T's time minus
  `--window-seconds` (default: the retention, `--retention-seconds`, 7 days).
  `--window-seconds` is from 86,400 to the retention and is not given with
  `--horizon-block` (`window_with_horizon`).
- With `--horizon-block`, the chain time from H to T must be at least 86,400
  seconds and may be longer than the retention: this is how the horizon and
  target of a snapshot file are given. A shorter window, and without
  `--horizon-block` a chain younger than the window, are refused
  (`invalid_window`); a horizon of 0 or above T is refused (`invalid_horizon`).
- The built database stores the retention and serves the blocks from H to T,
  as a restored file does. The plan, the report and the database's origin
  hold the window as the chain time from H to T.

## What it reads

A build first reads the provider's `/genesis`: a provider of another network
ends it with `provider_network_mismatch` before the database changes. Then it
works in phases, in this order. Each phase stores what it read in the database
being built before the next one starts, so a stopped build asks the provider
only for what it does not hold yet.

| Phase | What it reads |
| --- | --- |
| `listing` | The outputs the node needs that are unspent now and were created below H: for each asset unit of the profile (with every unit of the two governance policies, from `/assets/policy/{policy}`) `/assets/{unit}/utxos` by ranges of creation height: one request for every height below H and, when its page is full, eight segments of the heights left, of equal width, read side by side within `--max-in-flight` and the pace; for each address of the profile `/addresses/{address}/utxos`, read again until two reads agree, or the union of eight reads. |
| `quantities` | For each asset unit of the listing and each fixed-supply asset, one unit at a time: every page of its mints and burns (`/assets/{unit}/history`), then its quantity (`/assets/{unit}`). A unit's reading is taken when no transaction occurs twice in the history, the history has as many rows as the quantity's answer counts and its amounts add up to the quantity; otherwise the unit is read again, five readings in all, and then the build ends with `provider_mint_history_mismatch`. A unit of the network's table of fixed-supply assets exists on the network: the provider must know it (`provider_unit_unknown`). |
| `since` | The provider's tip, then every transaction from H up to that tip's height that created an output holding a unit read in `quantities` or touched a profile address (`/assets/{unit}/transactions`, `/addresses/{address}/transactions`). When the tip's block has left the chain by the time these lists are read (another block at its height, or a 404 that lasted as long as any refused answer may), the address listings and the lists are read again, at most three times (`provider_tip_left_chain`). A transaction that burns all it spends of a unit is in no list of the unit, only in its history: each burn that no list names is placed by its own `/txs/{hash}`. A mint creates an output holding its unit, so a mint from H on is in the unit's list: a mint that no list names is below H. |
| `transactions` | The inputs of those transactions (`/txs/{hash}/utxos`). |
| `addresses` | For each address of the profile, its full transaction list up to H − 1, and the outputs of every transaction in it with the transaction that spent each one (`consumed_by_tx` of `/txs/{hash}/utxos`). |
| `history` | The full transaction lists of the asset units up to H − 1: the block and position of each transaction that created an output unspent at H. |
| `validity` | Whether those transactions passed (`/txs/{hash}`), where their outputs do not already tell. |
| `datums` | A datum the node reads that is not inline in its output (`/scripts/datum/{hash}/cbor`). |
| `carried` | The governance and permissioned-candidates transactions below H that the keep rule keeps, from the lists read backward from H − 1. |
| `epochs` | The epoch values below the window: the newest block and the parameters of each of the two epochs before H's epoch, and the headers from H − 1 to H − 1 + k. An epoch without a block ends the build with `provider_epoch_blocks_missing`, missing parameters with `provider_epoch_parameters_missing`. |
| `base` | No new read: the supply proof (below), then the rows below H, written in one transaction. |
| `window` | Every block from H to T, made final exactly as the service follows the chain, with all its checks; then the stake distributions of the epochs from two before H's through T's. |
| `publish` | The publication (below). |

The outputs unspent at H are the listed outputs and the outputs the
transactions since H spent, without the outputs those transactions created.
A row of `/txs/{hash}/utxos` flagged `collateral` or `reference` is an output
the transaction did not spend; such an output, when the node needs it, is
listed while it is unspent, or it is an input of the transaction that spends
it later. A transaction that the build needs and the provider answers with 404
is asked again as every refused answer is, and then ends the build
(`provider_transaction_unknown`).

What a build reads for the asset units grows with their mints and burns. On
2026-11-25 the Mainnet auth unit had 5,703 mints and burns on 58 history
pages, 723 of them burns, and every other unit of the listing on Mainnet had
one. On Preprod the auth unit had 102 (21 burns), cNIGHT 320 mints on 4 pages,
the bridge unit 81 mints and the others one. Each burn that no list from H on
names is one `/txs/{hash}` request.

## What it proves before the gate opens

The gate stays closed for the whole build. Before it opens:

1. **Every unit read.** For every asset unit with a reading (the
   fixed-supply assets and every unit of the listing), the unspent amount at
   H equals the provider's quantity minus the mints and plus the burns of the
   unit's history whose transactions are from H on, whatever their height.
   Otherwise the build ends with `rebuild_supply_mismatch`, which names the
   unit and the amounts. The supply written is that of the fixed-supply
   assets.
2. **Every output placed.** The transaction that created each output unspent
   at H is in a list below H, and a listed output created from H on is an
   output of a transaction of a list from H on. Otherwise:
   `rebuild_listing_incomplete`.
3. **Each profile address twice.** The outputs unspent at H at each address
   of the profile are derived a second time, from the address's full list
   below H: an output that a transaction of the list created there is unspent
   at H unless a transaction of the same list spent it. The two derivations
   must give the same outputs with the same content. Otherwise:
   `rebuild_address_outputs_mismatch`.
4. **Conservation.** Every block of the window passes the checks of following.
   A transaction that spends more of a profile asset than the database holds
   closes the build's gate with `asset_conservation`.
5. **Publication.** In one transaction: when the window holds no spend, the
   newest relevant spend below H is added (the keep rule keeps it); the keep
   rule is applied once; the asset descriptors are put at their IDs, the
   network's fixed units at the table's and every other one after them by
   the rows kept ([limits](#limits)); every block from H to T gets its
   first-served time; `verify` runs with all its checks
   ([verify](snapshots.md#verify)); the gate opens. A fault found by `verify`
   ends the build with its code and nothing is served.

### What rests on the provider

A build checks the provider's answers against each other: the outputs it
lists against the quantities and histories of the units, the lists from H on
against the listings, each profile address's listing against its own history,
and the window against the chain's blocks. An output that every one of these
answers leaves out in the same way, or a mint or burn that both a unit's
history and its quantity leave out, is not found by any check. The endpoint
that lists the unspent outputs of a unit (`/assets/{unit}/utxos`) is not in the
provider's public source, so it is not known how it shows the collateral
return of a transaction that failed phase 2: if it leaves such an output out,
the build ends with `rebuild_supply_mismatch` rather than with a wrong
database. The datums, the places of transactions and their validity are the
provider's answers for each transaction.

For an output that the node needs for its asset alone, the build proves the
asset's total at H, not how the total is shared among the outputs: each
output's address, lovelace, amount of the asset and datum hash are one answer
of the provider, a listing row or an input row, that no other answer is
compared with. The governance and permissioned-candidates transactions kept
below H, the epoch values below the window and the newest spend below H are
each read once. A build with the horizon and target of a published snapshot
file that gives the file's content digest is the one check of everything a
build reads ([check a published file](#check-a-published-file)).

## Progress

`status` prints the progress from the database alone, also while the build
runs on another connection:

```sh
db-sync-alt status --network mainnet --database '<connection string>' \
  --password-file owner.password --tls-root-cert root-ca.crt
```

While a build fills the database, or after it stopped:

- `serving` is `unready`, `position.serving` is `false` and `position.reason`
  is `rebuilding`; `identity.origin.kind` is `rebuilding`.
- `state` is `stopped` with `state_reason` `service_not_running`: `status`
  cannot tell whether a build runs. The build's own record is
  `service_state`.
- Before the window, `service_state.state` is `rebuilding` and
  `service_state.reason` the phase. Its `detail` holds `phase`,
  `provider_requests` (the requests of the whole build so far, earlier runs
  included), `horizon`, `target`, `remaining` with `transactions_to_read` and
  `window_blocks` (the blocks from the newest stored target to T), and
  `expected_remaining_requests`, the sum of the two: an estimate of one
  request per transaction and per block. A window with many empty blocks
  costs fewer requests, the stake distributions at its end more. The record
  is written at the start of each phase, and again once 30 seconds have
  passed since the last one while a phase stores what it read.
- In the window, `service_state` is the follower's own record, as for the
  service: its `state` and `reason` (for example `catching_up`), and
  `build_target`, T, in its `detail`. `served_target` and `stored_tip` grow
  towards T and T plus k, and `last_update` describes the last update.
- `provider.calls_today` and `provider.calls_previous_days` count the build's
  requests per UTC day. After a stop that the process sees the counts are
  exact; after the process is killed, the requests since the last record (30
  seconds before the window, the follower's own in the window) are not
  counted.
- After the build ended without publishing, `service_state.state` is
  `stopped` and its reason the code that ended it (`stop_requested` after
  SIGINT or SIGTERM); `state_reason` shows the same code.

No process answers `/status` for a database being built: `run` does not
serve it ([stop, continue, discard](#stop-continue-discard)).

The build logs one JSON line per event on standard error: `rebuild_started`
with the horizon, target and tip and whether it continues a build;
`rebuild_phase` at every record above, with the requests so far and the
`detail`; `rebuild_waiting` while a 402, 418 or 429 of the provider is waited
out; `rebuild_listing_moving` when an address's outputs kept changing over
eight reads, whose union is then taken; `rebuild_reading_again` when a unit's
history and quantity did not agree and the unit is read again;
`rebuild_tip_left_chain` when the lists from H on are read again;
`rebuild_listings_discarded` when a refusal makes the next run read again
what its cause requires, with `continue_at` (the phase the next run continues
at), `unit_listings` true when the unit listings go and `address_histories`
true when the profile addresses' full lists below H go too;
`rebuild_window_cleared` with the check's code (`error`) and the service state
recorded with it (`service_state`) when a build whose window a check closed
is built again; in the window the `update` and
`follower_state` lines of following; `rebuild_published` with the content
digest and the requests; `rebuild_failed` with the error's report, the code
and any `detail`, when the build ends on an answer of the provider, one of its
own checks or refusals, or a stop. A code that the database gives, such as
`destination_not_empty` or a fault that `verify` finds at
the publication, is on the failure's own line alone. The report on standard
output holds the `plan`
(network, horizon, target, tip, the window as the chain time from H to T, the
retention, the `version` that began the build and its `flags`), `resumed`,
the `verified` report of `verify`, `calls` (the requests of the whole build
that were sent), `requests` (the same requests by endpoint family, counted
when they are sent: a request sent again after a failed attempt counts again,
and a page asked ahead that its list did not need before it was sent does not
count; the families add up to `calls`), `counts` (what the base holds) and
`seconds`.

A run stopped by SIGINT or SIGTERM that ends within its grace of 5 seconds
records all its requests; a stop forced after the grace leaves them as a
killed run does. A run that is killed leaves them as of its last record:
before the window, at the start of each phase and at least every 30 seconds;
in the window, at each update the follower stores (the requests sent until
that update's blocks were read) and at least every ten minutes without one.
The next run counts the recorded requests in `calls`, and those the killed
run's families do not hold in the family `unrecorded`. The requests the killed
run sent after its last record are in no count.

## Stop, continue, discard

SIGINT or SIGTERM stops the build. It exits with status 1 and the code
`stop_requested`; a build that has not stopped within its grace of 5 seconds
has its statements cancelled ([exit status](operations.md#exit-status)). What
it has stored stays.

The same command continues a stopped build: with the same `--horizon-block`,
`--target-block`, `--window-seconds` and `--retention-seconds`, given or left
out as at the start (`rebuild_plan_mismatch`), and by the same version of
db-sync-alt (`rebuild_version_mismatch`).

A build also ends when the provider's transport fails, the provider answers
5xx or the client refuses an answer for 30 minutes in a row (exit status 1
with the provider's code), and when the database cannot be reached (exit
status 75); the same command continues it. A build that ends with a code of
its own is listed in [troubleshooting](troubleshooting.md#rebuild) with what
to do. A 402, 418 or 429 is waited out until the time the provider names; it
never ends the build.

A database that a build fills never serves until the build has published:

- the node's queries get SQLSTATE 55000 (`db_sync_alt_not_serving`);
- `run` refuses it with exit status 1 (`database_not_serving`, with the reason
  `rebuilding`), also with `--snapshot`, while no build runs on it. Beside a
  running build, `run` waits for the writer lock that the build holds and
  ends with exit status 1 (`writer_busy`) after 120 seconds; when it gets the
  lock in a moment in which the build holds no connection, it refuses the
  database as above and writes nothing;
- `restore` refuses it unchanged (`destination_not_empty`).

To discard a build, drop the database and create it again
([PostgreSQL](postgresql.md#the-database-and-its-logins)).

A refusal before the window discards what its cause requires, and the same
command reads that again:

- After `rebuild_supply_mismatch`, `rebuild_listing_incomplete` or
  `rebuild_address_outputs_mismatch`, the build discards its listings, the
  readings of the units and the lists from H on, and keeps the places, the
  validity answers and the other results below H. After
  `rebuild_listing_incomplete` and `rebuild_address_outputs_mismatch` it also
  discards each profile address's full list below H and the outputs of its
  transactions, from which the address's outputs are derived the second time:
  the answer that missed an output may be on either side, so the same command
  reads both again.
- After `provider_tip_left_chain`, it discards the address listings and the
  lists from H on only, which the same command reads again up to a new tip;
  the unit listings, the readings and the lists below H stay.
- After `provider_transaction_unknown` for a transaction that a list from H on
  or a history named (phases `since` and `transactions`), it discards what it
  discards after `rebuild_supply_mismatch`. For a transaction below H it
  discards nothing: the same command asks for that transaction again.
- After `provider_mint_history_mismatch`, the same command reads the units
  that have no reading yet.

A check that closes the build's gate in the window (`asset_conservation` or
another) ends the run. The same command, with the same flags and version,
then builds again in the same database: it logs `rebuild_window_cleared`
with the check's code and the service state recorded with it, clears the base
and the window (the served tables, the follower's state and every stored
result except the places, the validity answers, the burns below H, the datums
and the request counts, which are final facts below H) and continues at
`listing`. The supply proof, the second derivation, every check of the window
and `verify` run again. When the same check fails again, an answer kept below
H may be its cause: drop the database and build again. Until the clear, the
service state keeps the check's record (`status` shows it): a run refused
before, by another version or other flags, does not replace it.

## Check a published file

Take the horizon and target of a snapshot file from its description, as a
restore of the file reports them (`state.horizon.height` and
`state.target.height`), and build with them into a new database:

```sh
db-sync-alt rebuild --network preprod --database '<connection string>' \
  --password-file owner.password --tls-root-cert root-ca.crt \
  --provider-key-file blockfrost-preprod.key \
  --horizon-block <horizon> --target-block <target>
```

Compare `verified.content_digest` of the build's report with the file's
content digest. When they differ, `verify` on the built database and on a
restore of the file prints the digest and row count of each table
(`families`), which shows where they differ; [`compare`](comparison.md) runs
the node's queries against both. The [limits](#limits) below say when a build
cannot give the file's digest.

## Cost

Measured on Preprod:

- A build with the horizon and target of the Preprod snapshot file of release
  0.6.0 (5,414,627 and 5,455,057: 40,430 blocks, about 10.4 days), at 3
  requests a second, gave the file's content digest
  `6b37a7162b44182e733c66d1e5d2833fa1f00f39e17e27a3e1234640451502b0`. It sent
  32,182 requests in 3 h 1 min: 670 before the window, 108 of them for the
  full lists of the five profile addresses below H and the outputs of their
  transactions, and 31,512 for the window and its stake distributions.
  `verify` passed, and [`compare`](comparison.md) against a restore of the
  file found no difference.
- A build with the default positions, a 7-day window of 27,296 blocks, at 2
  requests a second, sent 20,331 requests in 2 h 53 min. `verify` passed.
  `run` followed from the built database to the chain's tip, and `compare`
  against a database that had followed the chain found no difference. The
  build was stopped once with SIGTERM and continued with the same command;
  its time is that of its two runs together.

Measured on Preview: a build with the default positions and a retention of
two days (`--retention-seconds 172800`), a window of 7,613 blocks (4,908,177
to 4,915,789), at 3 requests a second, sent 18,150 requests in 1 h 45 min.
`verify` passed and gave the content digest the build reported. Before the
window it sent 11,462 requests in 1 h 4 min: about 4,960 for the full lists
of the five profile addresses below H and the outputs of their transactions,
most of them the mapping address's, about 4,990 in `validity` and about 1,180
in `since`. The window and the stake distributions of five epochs took 6,688
requests in 41 min. By family: `transactions` 9,592, `outputs` 4,927, `pools`
3,009, `listings` 239, `headers` 203, `epochs` 94, `assets` 84, `genesis` 2.

Measured on Mainnet: a build with the horizon and target of the Mainnet
snapshot file of release 0.6.0 (14,130,822 and 14,247,629: 116,807 blocks,
about 27.3 days), at 5 requests a second with 4 in flight, gave the file's
content digest
`e56e029745cb183595dd8247f35e5425b13699e1fc07f9ba5b698d85da27d606`, and
`verify` passed. It sent 512,174 requests in 31 h 43 min of running time. It
ran twice: the first run was killed for memory as it entered `datums`
([memory](#memory)), and the same command continued the build.

| Family (`requests` of the report) | Requests |
| --- | ---: |
| `transactions`: `/txs/{hash}`, `/blocks/{hash}/txs/cbor` | 269,504 |
| `outputs`: `/txs/{hash}/utxos` | 197,980 |
| `pools`: the pool requests of the stake distributions | 23,383 |
| `listings`: the unspent outputs and transaction lists of units and addresses | 18,824 |
| `headers`: `/blocks/...` | 2,395 |
| `assets`: `/assets/{unit}`, `/assets/{unit}/history` | 67 |
| `epochs`: `/epochs/...` | 18 |
| `genesis`: `/genesis` | 3 |
| All (`calls`) | 512,174 |

| Phase | Time | Requests |
| --- | ---: | ---: |
| `listing` | 50 min | 2,179 |
| `quantities`, `since` | 11 min | 2,780 |
| `transactions` | 10 h 49 min | 192,540 |
| `addresses`, `history` | 1 h 16 min | 20,072 |
| `validity` | 9 h 19 min | 165,017 |
| `datums` to `base` | 4 min | 45 |
| `window`: the blocks | 6 h 12 min | about 106,100 |
| `window`: the stake distributions of 8 epochs | 3 h 2 min | about 23,400 |
| `publish` | 20 s | 0 |

The unit listing reads cNIGHT's listing in eight segments side by side: a
Mainnet unit listing request answers in 0.25 to 7 seconds, slower the further
its range of heights starts from the unit's first output. The requests of
`since`, `transactions`, the window and its stake distributions grow with the
window; those of `validity` grow with the transactions that created the
outputs unspent at H. That is about two orders of magnitude more requests
than restoring a recent snapshot file and catching up from it: a restore
sends no request, and catching up sends about one request per block
([provider](provider.md#catching-up)).

Check the daily request allowance of your provider plan before a Mainnet
build: at 5 requests a second a build sends up to 432,000 requests a UTC day.
When the provider answers 402, the build waits until the next UTC day and
goes on, as the service does ([provider](provider.md#refusals-and-outages)).
The pace is `--requests-per-second`; lower it when the service of another
database shares the key.

### Memory

On Mainnet, the build above reached 3.64 GiB of resident memory in the phases
from `datums` to `base`, and held about 3.3 to 3.6 GiB through the window. In
a container limited to 2 GiB the kernel killed it as it entered `datums`,
without an error line, after 22 h 27 min and 382,588 requests; the same
command, given more memory, continued from what the build had stored. Give a
Mainnet build at least 4 GiB. On Preview, the build above reached at most
38.3 MiB of resident memory. The figures of the README are those of the
service, `run`.

## Limits

- **The same horizon and target.** A build's content digest can equal a
  snapshot file's only when the build has the file's horizon and target. It
  also needs the provider to still hold the file's k headers above the target:
  the newest of them may have been the provider's tip when the file was
  written, and a short fork can replace them later. And the database that
  wrote the file must have stored the stake distribution of the target's
  epoch: a build stores the stake of every epoch up to the target's before it
  publishes.
- **Datums revealed after the target.** A datum given only by its hash and
  revealed by a spend after the target: a build holds it, a database that
  followed to the same target does not yet. None was found at the profile
  addresses of Mainnet and Preprod, where the datums read are inline in their
  outputs.
- **What every answer leaves out or states alike.** An output that every
  listing, list and history leaves out alike is not found, and what every
  answer states alike is taken as stated: an output's address, lovelace,
  amount and datum hash where one answer alone gives them, and the values
  read once below H ([what rests on the provider](#what-rests-on-the-provider)).
- **IDs of other asset descriptors.** A build gives the asset descriptors
  (`multi_asset` rows) of the network's fixed units the IDs the published
  files hold, and every other descriptor the next IDs after them, in the
  chain order of the first row the build keeps for it; publication refuses
  a fixed unit at another ID (`fixed_descriptor_id_mismatch`). A database
  that followed the chain numbers such a descriptor when it first stores
  it, so its IDs for them can differ from a build's; the node looks up only
  the fixed units' IDs and uses the others to join rows. None was found on
  Mainnet and Preprod.
- **Networks.** Mainnet, Preprod and Preview, as for every command
  ([limitations](limitations.md#networks-and-node-release)).
