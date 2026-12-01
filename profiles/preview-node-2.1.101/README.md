# Preview profile — Midnight node 2.1.101

The six JSON configuration files are byte-for-byte copies of `res/preview/` in
[midnightntwrk/midnight-node at 86774edf8cc76345a5c3a4221f3fe80c094b1c33](https://github.com/midnightntwrk/midnight-node/tree/86774edf8cc76345a5c3a4221f3fe80c094b1c33/res/preview)
(tag `node-2.1.101`). `source-manifest.json` pins their SHA-256 hashes and the
upstream source files that define how they are read. `profile.json` names the
profile and its network.

- Cardano network: `preview` (network magic 2, k = 432, one-day epochs).
- Start cursor: block `0`, transaction index `0`, the start of the chain:
  there is no history before the cursor, and the required epochs start at
  epoch 0.
- cNIGHT unit: policy `d2dbff622e509dda256fedbd31ef6e9fd98ed49ad91d5c0e07f68af1`,
  empty asset name; the ICS and reserve configurations use the same unit.
- The ICS and reserve configurations each name one genesis output
  (transaction hash zero, index 0) with the amount it holds at the start of
  the chain.
- `cnight-config.json` also names a `redemption_validator_address`, which the
  node's queries never read.

db-sync-alt compiles its own profile from Midnight node 2.1.101
([compatibility](../../docs/compatibility.md#networks-and-their-profiles)),
the release these files come from. These files are test input.
`crates/dsa-chain/tests/legacy_profiles.rs` checks that the compiled Preview
profile names the same addresses and asset units and the same start cursor as
these files. The public-source check (`.github/scripts/check_public_source.py`)
compares them with the hashes in `source-manifest.json`; the reference-source
check (`.github/scripts/check_reference_source.py`) compares them byte for byte
with the node source at the manifest's commit.
