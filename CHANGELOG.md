# Changelog

## 0.6.1

- **Preview.** `--network preview` works in every command: Cardano's Preview
  network with a profile generated from the configuration of Midnight node
  2.1.101 (k 432, one-day epochs), the provider
  `https://cardano-preview.blockfrost.io/api/v0` by default and network magic
  2 in its `/genesis`. A first Preview database is restored from the
  release's Preview snapshot file or built from the provider with `rebuild`
  ([compatibility](docs/compatibility.md#networks-and-their-profiles)).
- **Fixed in `rebuild`.** A transaction below the horizon that created two or
  more outputs unspent at the horizon is valid, as a transaction that fails
  creates at most one output. A build works this out from each run's
  listings and stores only the provider's validity answers, which a discard
  or a clear keeps. On 0.6.0 the inferred validity was stored and kept across
  refusals: a provider that once listed an output that does not exist could
  make a continued build publish an invalid transaction as valid.
- **`rebuild`.**
  - A build whose window a check closed (`asset_conservation` or another) is
    built again in the same database by the same command, with the same
    flags and version, instead of being refused with `rebuild_refused`. It
    logs `rebuild_window_cleared` with the check's code, clears the base and
    the window, keeps the provider's final answers below the horizon
    (places, validity answers, burns, datums) and runs every proof and check
    again.
  - A refusal before the window discards only what its cause requires: after
    `provider_tip_left_chain` the unit listings and their readings stay. A
    tip answered 404 is asked again before it counts as a tip that left the
    chain.
  - A unit's listing whose first page is full reads the heights left in eight
    segments side by side, within `--max-in-flight` and the pace.
  - The report's `requests` count each request by endpoint family when it is
    sent and add up to `calls`; what a killed run sent without recording its
    family is the family `unrecorded`.
  - The epochs phase asks once for the newest block of each of the two epochs
    before the horizon's; `provider_epoch_blocks_missing` names an epoch
    without one.
  - Publication puts the asset descriptors of the network's fixed units at
    the table's IDs and numbers every other descriptor after them by the
    first row the build keeps for it; `verify` at publication refuses a fixed
    unit at another ID (`fixed_descriptor_id_mismatch`).
  - A run refused with `rebuild_version_mismatch` writes nothing into the
    build it refuses.
  - A Mainnet build needs at least 4 GiB of memory
    ([rebuild](docs/rebuild.md#memory)).
- **Stake distributions.** A failed read of an epoch's stake distribution is
  tried again after 1, 2, 4, 8, 16, 30, 60, 300, 600 and 3,600 seconds and
  then every 6 hours, whatever made it fail; a read whose epoch summary gets
  no answer costs at most 5 requests and is tried again after at most 600
  seconds, so that it runs soon after an outage. An epoch that never
  succeeds is read at most 14 times in its first 24 hours and 4 times a day
  after. `epochs.stake_failure` of `/status` shows only an epoch whose
  distribution is still missing, and the warning `stake_missing:<epoch>` ends
  when that epoch is stored ([provider](docs/provider.md#stake-distributions)).
- **`/status`.** It warns with
  `postgresql_newer_than_tested:<major>:<newest tested>` when the server's
  major version is newer than the newest one db-sync-alt is tested on;
  `/health` does not change ([operations](docs/operations.md#status)).
- **Compose.** `stop_grace_period` is 30 seconds: more than the service's
  grace of 10 seconds and up to 5 seconds of cancel requests
  ([operations](docs/operations.md#stop-and-restart)).
- **Release job.** A second run for a published release keeps the archive and
  `SHA256SUMS` the release holds, and pushes the image only when the
  registry's inspection does not find its version.
- **Pages.** The measured cost and memory of a Mainnet and a Preview
  `rebuild` ([rebuild](docs/rebuild.md#cost)), the restore times of the
  snapshot files of release 0.6.0 ([snapshots](docs/snapshots.md#restore)),
  the duration of `compare` on Mainnet
  ([comparison](docs/comparison.md#the-result)) and the requests a day at the
  tip ([provider](docs/provider.md#catching-up)).
  Exit status 1 of `run`, in `run --help` and the operations page, also names
  a provider of another network and a `--snapshot` file that cannot be read.
- **Tests.** Every PostgreSQL job of CI pairs two tested major versions (17
  with 19, 18 with 17, 19 with 18), so snapshot files move between each two
  in both directions, and switches its server to TLS with host name
  verification and password (SCRAM) authentication for the TLS test. The
  PostgreSQL 17 suite also runs on Preview.
- **Dependencies.** clap 4.6.9 and toml 1.2.2 in the binary.
- **Formats.** The database format (1), the snapshot file format (1), the
  keep rule (version 2) and the schema are those of 0.6.0: this version runs
  on a 0.6.0 database and restores a 0.6.0 snapshot file as they are
  ([compatibility](docs/compatibility.md)). A build that 0.6.0 began and did
  not publish is refused by this version (`rebuild_version_mismatch`):
  continue a stopped one with 0.6.0, or drop its database.
- **Checks.** On Preprod and on Mainnet, `rebuild` with the horizon and target
  of the network's snapshot file of release 0.6.0 gave the file's content
  digest, and `verify` passed; on Mainnet, a window of 27.3 days, it sent
  512,174 requests in 31 h 43 min at 5 requests a second. On Preprod
  `compare` against a restore of the file found no difference. On Preview a
  build with a retention of two days sent 18,150 requests and `verify`
  passed; a Midnight node 2.1.101 read that database, followed the tip of its
  chain for 2 hours, and its finalized blocks were the network's. On a copy of
  a Mainnet database, the service moved its horizon by 110,568 blocks in one
  advance of 14 seconds at the tip, deleting 1,088,546 rows, while `/health`
  answered 200 ([rebuild](docs/rebuild.md#cost),
  [compatibility](docs/compatibility.md#what-the-release-checks-cover)).

## 0.6.0

- **`rebuild`.** `db-sync-alt rebuild` builds a database from the provider
  alone, without a snapshot file, checks it and opens it for the node; `run`
  then follows the chain from it ([rebuild](docs/rebuild.md)). Before the gate
  opens, the unspent amount of each asset unit at the horizon equals the
  provider's quantity less the mints and plus the burns from the horizon on,
  every output unspent at the horizon is placed in the provider's transaction
  lists, and the outputs at each profile address are derived a second time
  from the address's full transaction list below the horizon. Every block of
  the window passes the checks of following, and `verify` runs with all its
  checks when the build publishes. A build stopped with SIGINT or SIGTERM is
  continued by the same command. A database that a build fills never serves
  until the build has published: the node's queries get SQLSTATE 55000, and
  `run` and `restore` refuse it. A snapshot file stays the recommended first
  start; with the horizon and target of a published snapshot file, a build
  gives the file's content digest ([check a published
  file](docs/rebuild.md#check-a-published-file)).
- **Formats.** The database format (1), the snapshot file format (1) and the
  keep rule (version 2) are those of 0.5.x: this version runs on a 0.5.x
  database and restores a 0.5.x snapshot file as they are, and it reads and
  writes a database that follows the chain as 0.5.x does
  ([compatibility](docs/compatibility.md)).
- **Checks.** On Preprod, a build with the horizon and target of the Preprod
  snapshot file of release 0.5.1 gave the file's content digest with 26,653
  requests in 3 h 46 min at 2 requests a second; a build with the default
  positions, a 7-day window, sent 20,331 requests in 2 h 53 min, and `run`
  followed from it to the chain's tip. `verify` passed on both builds, and
  `compare` found no difference against a restore of the file and against a
  database that had followed the chain. A Mainnet build is not part of the
  checks ([rebuild](docs/rebuild.md#cost),
  [compatibility](docs/compatibility.md#what-the-release-checks-cover)).

## 0.5.1

- **PostgreSQL 17 or newer.** db-sync-alt accepts PostgreSQL 17 and every
  newer major version and refuses a server older than 17
  (`postgresql_17_or_newer_required`). It is tested on 17, 18 and 19, also
  over TLS with password authentication, and snapshot files move between 17
  and each of 18 and 19 with their content digests
  ([PostgreSQL](docs/postgresql.md)). The Compose deployment runs
  PostgreSQL 17.
- **Formats.** The database format (1), the snapshot file format (1) and the
  keep rule (version 2) are those of 0.5.0: this version runs on a 0.5.0
  database and restores a 0.5.0 snapshot file as they are
  ([compatibility](docs/compatibility.md)).
- **Dependencies.** bech32 0.12 and zstd 0.14 in the binary; the PostgreSQL
  17.11 image of the Compose deployment is pinned to its current build.
- **README.** The system requirements are one table of memory and disk per
  network, next to the same figures of a stack with a Cardano node and
  cardano-db-sync; the first start is a list of what `run` does
  ([README](README.md#system-requirements)).
- **Checks.** A Midnight node 2.1.101 on Preprod reads a db-sync-alt database
  and imports blocks at the tip of its chain. A node on Mainnet, and a Cardano
  epoch change while a node reads the database, are not part of the checks
  ([compatibility](docs/compatibility.md#what-the-release-checks-cover)).

## 0.5.0

The first release. db-sync-alt follows Cardano through the Blockfrost API and
serves Midnight node 2.1.101 the cardano-db-sync tables its queries read, from
a small PostgreSQL 17 database that prunes itself.

- **The database.** It keeps the events of the retention (default 7 days after
  this database first served them, at least 24 hours), the unspent outputs of
  the profile's addresses and assets, the governance records and the epoch
  values the node reads, and deletes the rest. The node reads eleven views
  through a read-only login; while the database is not serving, every view
  raises SQLSTATE 55000 instead of returning an empty answer. A different
  `--retention-seconds` is refused unless `--change-retention` is given
  ([measured sizes](README.md#system-requirements), [PostgreSQL](docs/postgresql.md)).
- **Snapshot files.** One file holds a whole database and its content digest.
  `snapshot` writes one, `restore` and `run --snapshot` load one into an empty
  database with `--expect-content-digest`, without PostgreSQL client tools; the
  node gets SQLSTATE 55000 until the restore publishes. With `--snapshot-dir`
  the service writes one file a day and keeps the newest `--snapshot-keep`
  ([snapshot files](docs/snapshots.md)).
- **Following.** Each final block is read once, as transaction CBOR whose
  hashes are checked; spends are matched to the outputs the database holds
  without a request. An update and its pruning are one transaction. Asset
  conservation in every transaction and a supply check every 6 hours close the
  gate when they fail (`asset_conservation`, `supply_mismatch`), as does a
  provider that contradicts a final block twice (`canonical_conflict`).
- **Provider.** Requests per second (default 8, at most 10) and in flight
  (default 4) are flags. A 402 is waited out until the next UTC day, 418 and
  429 until the time the provider names; `/status` shows the calls of each UTC
  day for a week ([provider](docs/provider.md)).
- **Service.** `db-sync-alt run` restores an empty database from a snapshot
  file, grants and checks the node's reader login, follows the chain, keeps
  the database in shape and answers `/health` (200 only when the database
  serves at the tip) and `/status` (one JSON document in every state) on
  `0.0.0.0:18080` by default. Temporary conditions are retried; a database or
  transport failure that lasts longer than `--database-fatal-after-seconds`
  (default 1,800) ends it with exit status 75 ([operations](docs/operations.md)).
- **Configuration.** No configuration file: flags, each also readable from a
  `DSA_` variable; secrets only as file paths. Every value is checked before
  anything connects; an invalid one ends the command with exit status 2 and
  names the flag ([configuration](docs/configuration.md)).
- **Commands.** `run`, `create`, `restore`, `snapshot`, `verify`, `status`,
  `grant-reader`, `compare`, `profile` and `health`.
- **Install.** One binary for Linux x86-64 with glibc 2.39 or newer, and the
  image `ghcr.io/midnight-experiments/db-sync-alt`, with a Compose deployment
  that runs it next to its own PostgreSQL 17 server over TLS
  ([deployment](deploy/README.md)). The release archive and the image carry
  the license texts of every crate in the binary.
- **Networks.** Mainnet and Preprod, with profiles generated from the
  configuration of Midnight node 2.1.101 ([compatibility](docs/compatibility.md)).
- **Checks.** The node's query catalogue returns the same rows from a 0.5.0
  database as from a full-history database of the same chain at the same block.
  The follower ran on real Preprod and Mainnet blocks, and on Preprod its
  database had the content digest of a database built from the full history at
  the same blocks. No Midnight node has run against a 0.5.0 database as part of
  these checks ([compatibility](docs/compatibility.md#what-the-release-checks-cover)).
- **Limitations.** Queries about history older than the window, the
  registered-candidate results of the node's operator RPCs and CLI, and the
  node's genesis subcommands are not supported; stake distributions exist for
  recent epochs only ([limitations](docs/limitations.md)).
