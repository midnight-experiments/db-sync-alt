# Compare two databases

`db-sync-alt compare` runs the SQL queries of Midnight node 2.1.101 against
two databases, A and B, at cursor and reference positions across the window,
and reports every row that differs. Use it to check a restored file against
the database that wrote it, or two databases of the same network at the same
target.

```sh
db-sync-alt compare --network mainnet --horizon-block <height> \
  --a 'host=db-a.example dbname=db_sync_alt user=db_sync_alt_reader' \
  --a-password-file a-reader.password --a-tls-root-cert root-ca.crt \
  --b 'host=db-b.example dbname=db_sync_alt user=db_sync_alt_reader' \
  --b-password-file b-reader.password --b-tls-root-cert root-ca.crt
```

`--horizon-block` is the oldest block of the positions: give the higher of the
two databases' horizons (`horizon` in `/status`). Each side is a db-sync-alt
database, read as a reader login, with exactly the node's rights, in one
read-only consistent read; a database without db-sync-alt's gate is refused
(`comparison_unsupported_gate`). The command writes nothing. Its flags are in
[configuration](configuration.md#compare).

## What is compared

- The queries are the pinned catalogue of the node's SQL statements, extracted
  from the node's sources under `reference/`. The node's genesis subcommands
  are not in it ([limitations](limitations.md)).
- Positions: with `--positions auto`, consecutive cursor and reference pairs
  spread across the whole window (`--max-pairs`, default 500), a pair that
  spans it, every epoch boundary, and real transactions of each kind (cNIGHT
  creates and spends, registrations, deregistrations, ICS outputs). A JSON file
  of positions can be given instead: `horizon`, `target` and `pairs`, each pair
  with a `cursor` and a `reference` of `block` and `tx_index`.
- Every event and state answer must be equal row by row, including NULL, wide
  integers and JSON, in the order the SQL sets; unordered answers are compared
  as multisets. The result columns are compared by name and PostgreSQL type,
  because the node decodes each column by its type.
- Side B repeats every event query with unbounded IDs and must return the same
  events; `--a-verify-unbounded` does the same on side A, which reads A's whole
  history.
- The two internal bound queries of the node may return other IDs on a pruned
  database. Their guarantees are checked on each side, and differing IDs are
  reported as information, not as differences.
- The registered-candidate queries run at the configured address and their
  rows are reported under `unsupported_registered_candidates`; a difference
  there does not fail the comparison ([limitations](limitations.md)).

## The result

`compare` prints one JSON report. `matched: true` and exit status 0 mean that
every supported query returned the same rows on both sides. `matched: false`
and exit status 3 mean at least one difference: the report lists, per query,
each position whose rows differ (or each row present on one side only), up to
`--max-differing-rows` rows per query; `differing_rows` counts them all and
`rows_truncated` says when the list was cut. Column differences are listed in
`column_differences`, unbounded-query differences in `unbounded_differences_b`.
Exit status 1 is a refusal or a query that failed, 75 a database that could not
be reached.

A difference means the two databases do not give the node the same answer at
that position: do not switch a node to B until it is understood.

Measured: on Preprod, a database restored from an older file and followed
over 43,919 real blocks gave the same answers as a full-history database of
the same chain at the same target: 8,137 cases, 19,478 query executions, no
difference, 41.3 s (2026-11-23, release build of a pre-release commit,
PostgreSQL 17 in a container with 4 CPUs and 4 GiB).

On Mainnet, `compare` runs far longer than the default
`--overall-timeout-seconds` of 3,600 seconds: give it a larger value. Every
comparison holds the pair that spans the whole window, whatever `--max-pairs`
is, and on it the node's query of the cNIGHT outputs returns about 289,000
rows, read 256 at a time at about 4.5 seconds a page: more than an hour for
that query on one side alone. A run at the default 500 pairs had not finished
after 46 minutes (2026-11-28, db-sync-alt 0.6.0, two restores of the Mainnet
snapshot file of release 0.6.0, PostgreSQL 17 with the memory settings of the
Compose file in a container with 4 CPUs, 4 GiB and NVMe writes capped at
48 MiB/s).
