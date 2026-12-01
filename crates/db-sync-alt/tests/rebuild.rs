//! The build from the provider alone against PostgreSQL in DSA_TEST_DATABASE
//! and the fake provider of the testkit: a generated chain converted from
//! its full history at horizon H and target T, and the same chain built from
//! the provider's listings at the same H and T, give the same content and
//! state digests, supply and position. DSA_REBUILD_CASES sets the number of
//! generated chains of the property test (default 16), DSA_REBUILD_PARALLEL
//! how many run at once (default 4), DSA_REBUILD_KILL_POINTS how many more
//! points, spread over the requests, a build is stopped at besides one in
//! every phase (default 0) and DSA_REBUILD_FOLLOW_CASES the
//! chains followed on after their build (default 4).

#[path = "common/legacy.rs"]
#[allow(dead_code)]
mod common;
#[path = "follow/harness.rs"]
#[allow(dead_code)]
mod harness;
#[path = "follower/support.rs"]
#[allow(dead_code)]
mod support;

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use common::Database;
use dsa_chain::{block::BlockOutput, profiles::Profile};
use dsa_service::{
    follow::{self, Progress, Settings},
    rebuild::{self, Options, Report},
    retry::Stop,
};
use dsa_store::rebuild::Building;
use dsa_testkit::{
    chain::{Block, Chain},
    generate::{self, Counts, Generated},
    server::Behavior,
    tx::{Datum, Output, Tx, enterprise_address, hash, int_datum},
};
use futures_util::StreamExt;
use harness::{
    K, Random, Result, Source, convert, derive, generated, header, profile, reset, same,
};
use serde_json::json;
use support::{DAY, Fake, Hook, connect};
use tokio::sync::watch;

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// A store database emptied for a build: the closed layout without rows and
/// without an earlier build's schema.
async fn empty(database: &Database, profile: &Profile) -> Result {
    reset(database, profile).await?;
    common::connect(&database.config)
        .await?
        .batch_execute("DROP SCHEMA IF EXISTS dsa_rebuild CASCADE")
        .await?;
    Ok(())
}

/// Requests a build sends at once (`Settings::max_in_flight` of `build`):
/// a stopped build may have counted these without the provider answering.
const IN_FLIGHT: i64 = 4;

/// Requests a continued run sends before it reaches the phase it stopped
/// in: the provider's network, and the tip a stopped window starts from.
const RUN_START: usize = 4;

/// The choices of the kill test's builds: its case's H and T, `batch` items
/// stored at once (0: the default).
fn kill_options(case: &Case, batch: usize) -> Options {
    Options {
        horizon_block: Some(case.horizon),
        target_block: Some(case.target),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: 0,
        batch_items: batch,
        listing_segments: 0,
    }
}

/// The phase a build in `database` recorded, if any.
async fn stored_phase(database: &Database) -> Option<String> {
    common::connect(&database.config)
        .await
        .ok()?
        .query_opt("SELECT phase FROM dsa_rebuild.progress WHERE id=1", &[])
        .await
        .ok()
        .flatten()
        .map(|row| row.get(0))
}

/// One build into `database` from `fake`, at H and T.
async fn build(
    profile: &Profile,
    fake: &Fake,
    database: &Database,
    horizon: u32,
    target: u32,
    stop: Stop,
) -> std::result::Result<Report, follow::Error> {
    let options = Options {
        horizon_block: Some(horizon),
        target_block: Some(target),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: 0,
        batch_items: 0,
        listing_segments: 0,
    };
    build_with(profile, fake, database, options, stop).await
}

/// One build into `database` from `fake` with the given choices.
async fn build_with(
    profile: &Profile,
    fake: &Fake,
    database: &Database,
    options: Options,
    stop: Stop,
) -> std::result::Result<Report, follow::Error> {
    let (progress, _view) = watch::channel(Progress::default());
    build_observed(profile, fake, database, options, stop, progress).await
}

/// `build_with`, the build's progress (its phase until the window) sent to
/// `progress`.
async fn build_observed(
    profile: &Profile,
    fake: &Fake,
    database: &Database,
    options: Options,
    stop: Stop,
    progress: watch::Sender<Progress>,
) -> std::result::Result<Report, follow::Error> {
    rebuild::rebuild(rebuild::Context {
        profile,
        provider: fake.provider(),
        connect: connect(&database.config),
        settings: Settings {
            max_in_flight: 4,
            fatal_after: Duration::from_secs(600),
            ..Settings::default()
        },
        options,
        time: fake.clock.clone(),
        stop,
        progress,
    })
    .await
}

/// The heights of a chain from the first block of its third epoch on: from
/// there epoch(H) − 2 has blocks, as on a real network.
fn third_epoch(g: &Generated) -> u32 {
    let first = g.blocks[0].epoch;
    g.blocks
        .iter()
        .find(|block| block.epoch >= first + 2)
        .map_or(g.blocks[0].height, |block| block.height)
}

#[derive(Default, Debug, Clone)]
struct Totals {
    chains: u64,
    quiet_windows: u64,
    markers: u64,
    revealed_at_spend: usize,
    invalid: usize,
    /// The flagged rows of the generated chains.
    flagged: Flagged,
    burns: Burns,
    requests: BTreeMap<String, u64>,
    calls: i64,
    /// The chains whose build was refused or differs from the conversion.
    failures: Vec<serde_json::Value>,
}

/// The rows of the generated chains that a transaction's answer flags or
/// that an invalid transaction does not spend.
#[derive(Default, Debug, Clone, Copy)]
struct Flagged {
    collateral_also_spent: usize,
    collateral_not_spent: usize,
    unspent_returns: usize,
    references: usize,
    invalid_relevant_inputs: usize,
}

impl Flagged {
    fn of(counts: &Counts) -> Self {
        Self {
            collateral_also_spent: counts.collateral_also_spent,
            collateral_not_spent: counts.collateral_not_spent,
            unspent_returns: counts.unspent_returns,
            references: counts.references,
            invalid_relevant_inputs: counts.invalid_relevant_inputs,
        }
    }

    fn json(&self) -> serde_json::Value {
        json!({"collateral_also_spent": self.collateral_also_spent,
            "collateral_not_spent": self.collateral_not_spent,
            "unspent_returns": self.unspent_returns, "references": self.references,
            "invalid_relevant_inputs": self.invalid_relevant_inputs})
    }

    fn add(&mut self, other: Flagged) {
        self.collateral_also_spent += other.collateral_also_spent;
        self.collateral_not_spent += other.collateral_not_spent;
        self.unspent_returns += other.unspent_returns;
        self.references += other.references;
        self.invalid_relevant_inputs += other.invalid_relevant_inputs;
    }
}

/// Complete burns of an eligible unit (a valid transaction that burns it and
/// creates no output holding it), by their height against H and T.
#[derive(Default, Debug, Clone, Copy)]
struct Burns {
    below_horizon: usize,
    in_window: usize,
    after_target: usize,
    /// At or after H, of an output created at or after H.
    created_since_horizon: usize,
}

impl Burns {
    fn add(&mut self, other: Burns) {
        self.below_horizon += other.below_horizon;
        self.in_window += other.in_window;
        self.after_target += other.after_target;
        self.created_since_horizon += other.created_since_horizon;
    }

    fn of(case: &Case) -> Burns {
        let rule = dsa_chain::assets::AssetRule::from_profile(&case.profile);
        let mut created_at: BTreeMap<&str, u32> = BTreeMap::new();
        let mut burns = Burns::default();
        for block in &case.g.blocks {
            for built in &block.transactions {
                created_at.insert(&built.hash, block.height);
                let Some(facts) = case.g.facts.get(&built.hash) else {
                    continue;
                };
                if !facts.valid {
                    continue;
                }
                let mut net: BTreeMap<(&str, &str), i128> = BTreeMap::new();
                for token in &facts.mint {
                    *net.entry((&token.policy, &token.name)).or_default() += token.quantity;
                }
                for ((policy, name), quantity) in net {
                    let held = facts.created().iter().any(|(_, output)| {
                        output.tokens.iter().any(|token| {
                            token.policy == policy && token.name == name && token.quantity > 0
                        })
                    });
                    if quantity >= 0 || held || !rule.allows(policy, name) {
                        continue;
                    }
                    if block.height < case.horizon {
                        burns.below_horizon += 1;
                    } else {
                        if block.height <= case.target {
                            burns.in_window += 1;
                        } else {
                            burns.after_target += 1;
                        }
                        let young = facts.spent().iter().any(|input| {
                            created_at
                                .get(input.hash.as_str())
                                .is_some_and(|height| *height >= case.horizon)
                        });
                        burns.created_since_horizon += usize::from(young);
                    }
                }
            }
        }
        burns
    }
}

/// A generated chain, its full history and a source written through T.
struct Case {
    profile: Profile,
    g: Generated,
    history: Vec<BlockOutput>,
    horizon: u32,
    target: u32,
}

impl Case {
    async fn new(seed: u64, random: &mut Random) -> Result<Self> {
        Self::with_profile(profile(seed), seed, random).await
    }

    /// As [`Case::new`] on the given profile.
    async fn with_profile(profile: Profile, seed: u64, random: &mut Random) -> Result<Self> {
        let blocks = 45 + random.below(30) as u32;
        let g =
            generated(&profile, seed, 1, blocks, seed.is_multiple_of(4), true).known_from_start();
        let history = derive(&profile, &g).await?;
        let last_target = blocks - K;
        let low = third_epoch(&g).min(last_target);
        let target = low + random.below(u64::from(last_target - low + 1)) as u32;
        let horizon = low + random.below(u64::from(target - low + 1)) as u32;
        Ok(Self {
            profile,
            g,
            history,
            horizon,
            target,
        })
    }

    /// Converts the full history at H and T into `converted`.
    async fn convert(
        &self,
        source: &mut Source,
        converted: &Database,
    ) -> Result<dsa_store::verify::Verification> {
        let headers = (1..=self.target + K)
            .map(|height| header(self.g.block(height).unwrap()))
            .collect::<Vec<_>>();
        source
            .start(&self.g, &self.history, self.target, &headers)
            .await?;
        convert(
            converted,
            &source.database,
            &self.profile,
            self.horizon,
            DAY,
        )
        .await
    }
}

async fn marker_count(database: &Database) -> Result<i64> {
    Ok(common::connect(&database.config)
        .await?
        .query_one("SELECT count(*) FROM dsa.consumed_before_horizon", &[])
        .await?
        .get(0))
}

/// One property case: the build equals the conversion. A build that is
/// refused or differs is recorded in `totals.failures`; an error of the test's
/// own databases ends the case with an error.
async fn equivalence(
    seed: u64,
    source: &mut Source,
    converted: &Database,
    rebuilt: &Database,
    totals: &mut Totals,
) -> Result {
    let mut random = Random::new(seed ^ 0x0d2b_d2b0);
    let case = Case::new(seed, &mut random).await?;
    let burns = Burns::of(&case);
    let conversion = case.convert(source, converted).await?;
    empty(rebuilt, &case.profile).await?;
    let fake = Fake::start(&case.g, &case.profile).await;
    let (_stopper, stop) = Stop::new();
    let context = format!("seed {seed} at H {} T {}", case.horizon, case.target);
    let failure = |kind: &str, code: &str, detail: serde_json::Value| {
        json!({"seed": seed, "horizon": case.horizon, "target": case.target, "kind": kind,
            "code": code, "burns": format!("{burns:?}"), "detail": detail})
    };
    let report = match build(
        &case.profile,
        &fake,
        rebuilt,
        case.horizon,
        case.target,
        stop,
    )
    .await
    {
        Ok(report) => report,
        Err(error) => {
            let report = error.report();
            let failed = failure("refused", &code(&error), report);
            println!(
                "{}",
                json!({"event":"rebuild_equivalence_failure","failure":failed})
            );
            totals.failures.push(failed);
            return Ok(());
        }
    };
    // The digests, then every row with its ID: the digest holds natural keys
    // only, so the IDs and ordinals of the rows below H are compared here,
    // and the descriptor IDs held to the build's rule.
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let ids = descriptor_ids(&case.profile, rebuilt).await?;
    let compared = same(&report.verified, &conversion, &context)
        .map_err(|error| error.to_string())
        .and_then(|()| {
            if rows == json!({}) && ids == json!([]) {
                Ok(())
            } else {
                Err("rows differ".to_owned())
            }
        });
    if let Err(error) = compared {
        let failed = failure(
            "differs",
            "differs",
            json!({"same": error, "rows": rows, "descriptor_ids": ids}),
        );
        println!(
            "{}",
            json!({"event":"rebuild_equivalence_failure","failure":failed})
        );
        totals.failures.push(failed);
        return Ok(());
    }
    totals.chains += 1;
    totals.burns.add(burns);
    let window_spent = common::connect(&rebuilt.config)
        .await?
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM serve.tx_in WHERE id>=$1::bigint*16777216)",
            &[&i64::from(case.horizon)],
        )
        .await?
        .get::<_, bool>(0);
    totals.quiet_windows += u64::from(!window_spent);
    totals.markers += marker_count(rebuilt).await? as u64;
    totals.revealed_at_spend += case.g.counts.revealed_at_spend;
    totals.invalid += case.g.counts.invalid;
    totals.flagged.add(Flagged::of(&case.g.counts));
    totals.calls += report.calls;
    for (family, count) in &report.requests {
        *totals.requests.entry(family.clone()).or_default() += count;
    }
    Ok(())
}

/// The descriptor IDs a build wrote, which `harness::diff` leaves out (it
/// renders an asset row's descriptor by its policy and name). A conversion
/// of a test chain numbers the descriptors in the order its source first
/// saw them, which is the order of the network's table of fixed descriptors
/// only on the real networks; so a build is held to its own rule: each unit
/// of the table has the table's ID, and every other descriptor follows the
/// table's highest ID without a gap, in the chain order of the first row
/// kept for it (its lowest `ma_tx_out` ID). Returns the descriptors that
/// break it, `[]` when none does.
async fn descriptor_ids(profile: &Profile, rebuilt: &Database) -> Result<serde_json::Value> {
    let table: BTreeMap<String, i64> = dsa_chain::profiles::fixed_descriptor_ids(profile)
        .into_iter()
        .collect();
    let highest = table.values().copied().max().unwrap_or(0);
    let rows = common::connect(&rebuilt.config)
        .await?
        .query(
            "SELECT m.id,encode(m.policy,'hex')||encode(m.name,'hex'),
              (SELECT min(a.id) FROM serve.ma_tx_out a WHERE a.ident=m.id)
             FROM serve.multi_asset m ORDER BY 3 NULLS LAST,1",
            &[],
        )
        .await?;
    let mut next = highest + 1;
    let mut breaking = Vec::new();
    for row in &rows {
        let (id, unit, first): (i64, String, Option<i64>) = (row.get(0), row.get(1), row.get(2));
        let expected = match table.get(&unit) {
            Some(fixed) => Some(*fixed),
            None if first.is_some() => {
                next += 1;
                Some(next - 1)
            }
            None => None,
        };
        if expected != Some(id) {
            breaking.push(json!({"unit": unit, "id": id, "expected": expected,
                "table": table.get(&unit), "first_row": first}));
        }
    }
    Ok(json!(breaking))
}

/// Property test: built from the provider's listings, each generated chain
/// has the content digest, state digest, supply and position of a
/// conversion of its full history at the same horizon and target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_from_the_provider_equals_a_conversion() -> Result {
    let cases = setting("DSA_REBUILD_CASES", 16);
    let parallel = setting("DSA_REBUILD_PARALLEL", 4).clamp(1, 16);
    let start = setting("DSA_REBUILD_SEED_START", 0);
    let began = Instant::now();
    let workers = (0..parallel).map(|worker| async move {
        let mut totals = Totals::default();
        let mut source = Source::new().await?;
        let converted = Database::new().await?;
        let rebuilt = Database::new().await?;
        let mut seed = start + worker;
        while seed < start + cases {
            equivalence(seed, &mut source, &converted, &rebuilt, &mut totals).await?;
            let ran = totals.chains + totals.failures.len() as u64;
            if (ran * parallel).is_multiple_of(50) {
                println!(
                    "{}",
                    json!({"worker":worker,"chains":totals.chains,"seed":seed,"seconds":began.elapsed().as_secs_f64()})
                );
            }
            seed += parallel;
        }
        source.database.cleanup().await?;
        converted.cleanup().await?;
        rebuilt.cleanup().await?;
        Result::<Totals>::Ok(totals)
    });
    let mut totals = Totals::default();
    for result in futures_util::future::join_all(workers).await {
        let result = result?;
        totals.chains += result.chains;
        totals.quiet_windows += result.quiet_windows;
        totals.markers += result.markers;
        totals.revealed_at_spend += result.revealed_at_spend;
        totals.invalid += result.invalid;
        totals.flagged.add(result.flagged);
        totals.burns.add(result.burns);
        totals.calls += result.calls;
        for (family, count) in result.requests {
            *totals.requests.entry(family).or_default() += count;
        }
        totals.failures.extend(result.failures);
    }
    let mut by_code: BTreeMap<String, u64> = BTreeMap::new();
    for failure in &totals.failures {
        *by_code
            .entry(failure["code"].as_str().unwrap_or_default().to_owned())
            .or_default() += 1;
    }
    let burns = totals.burns;
    println!(
        "{}",
        json!({"event":"rebuild_equivalence","cases":cases,"chains":totals.chains,
            "failed":totals.failures.len(),"failed_by_code":by_code,
            "quiet_windows":totals.quiet_windows,"markers":totals.markers,
            "datums_revealed_at_spend":totals.revealed_at_spend,"invalid_transactions":totals.invalid,
            "flagged_rows":totals.flagged.json(),
            "complete_burns":{"below_horizon":burns.below_horizon,"in_window":burns.in_window,
                "after_target":burns.after_target,"of_outputs_created_since_horizon":burns.created_since_horizon},
            "calls":totals.calls,"requests":totals.requests,"seconds":began.elapsed().as_secs_f64()})
    );
    assert!(
        totals.failures.is_empty(),
        "{} of {cases} chains refused or differ: {by_code:?}",
        totals.failures.len()
    );
    assert_eq!(totals.chains, cases);
    // The paths the build's design names are reached at the size the
    // integration job runs (sixteen chains), so that a change of the
    // generator cannot take one of them out unnoticed.
    if cases >= 16 {
        let f = totals.flagged;
        for (path, count) in [
            ("window without a spend", totals.quiet_windows as usize),
            (
                "output spent before the horizon marked",
                totals.markers as usize,
            ),
            ("datum revealed at its spend", totals.revealed_at_spend),
            ("phase-2-invalid transaction", totals.invalid),
            ("complete burn below the horizon", burns.below_horizon),
            ("complete burn after the target", burns.after_target),
            ("collateral input also spent", f.collateral_also_spent),
            ("collateral input not spent", f.collateral_not_spent),
            (
                "collateral return of a valid transaction",
                f.unspent_returns,
            ),
            ("reference input at a profile address", f.references),
            (
                "relevant input of an invalid transaction",
                f.invalid_relevant_inputs,
            ),
        ] {
            assert!(count > 0, "no {path} in {cases} chains");
        }
    }
    Ok(())
}

// ----- a scripted chain for the listing edges ------------------------------

/// Blocks of hand-built transactions, eight to an epoch, from height 1.
/// Block 1 ends with a transaction that mints one of every unit of the
/// network's table of fixed descriptors (those `left_out` excepted), as the
/// real networks hold each of them, into an output of no profile.
struct Script {
    g: Generated,
    next_fund: u64,
    /// Slots from one block to the next.
    step: u64,
    table: Vec<String>,
    network: u8,
    /// Epochs left without a block so far.
    skipped: u32,
    /// Units of the table that block 1 does not mint.
    left_out: Vec<String>,
}

impl Script {
    fn new(profile: &Profile) -> Self {
        Self::with_step(profile, 20)
    }

    /// `new`, block 1 leaving the units `left_out` of the table unminted.
    fn leaving_out(profile: &Profile, left_out: &[String]) -> Self {
        Self {
            left_out: left_out.to_vec(),
            ..Self::new(profile)
        }
    }

    fn with_step(profile: &Profile, step: u64) -> Self {
        let table: std::collections::BTreeSet<String> =
            dsa_chain::profiles::fixed_descriptor_ids(profile)
                .into_iter()
                .map(|(unit, _)| unit)
                .collect();
        Self {
            g: Generated {
                blocks: Vec::new(),
                datums: BTreeMap::new(),
                metadata: BTreeMap::new(),
                epochs: BTreeMap::new(),
                stake: BTreeMap::new(),
                facts: BTreeMap::new(),
                counts: Counts::default(),
            },
            next_fund: 0,
            step,
            table: table.into_iter().collect(),
            network: u8::from(profile.network == "mainnet"),
            skipped: 0,
            left_out: Vec::new(),
        }
    }

    /// The epoch of `height`, eight blocks to an epoch from 200, after the
    /// skipped ones.
    fn epoch(&self, height: u32) -> u32 {
        200 + (height - 1) / 8 + self.skipped
    }

    /// The next block starts an epoch one later than it would: the epoch
    /// between has no block, and so, as db-sync writes them at an epoch's
    /// first block, no parameters and no stake.
    fn skip_epoch(&mut self) {
        self.skipped += 1;
    }

    fn register(&mut self, epoch: u32) {
        self.g
            .epochs
            .entry(epoch)
            .or_insert_with(|| (hash(format!("nonce {epoch}").as_bytes()), 16_384));
        self.g.stake.entry(epoch).or_insert_with(|| {
            (0..2_u64)
                .map(|n| {
                    (
                        hash(format!("script pool {n}").as_bytes())[..56].to_owned(),
                        1_000_000 + n * 1_000 + u64::from(epoch),
                    )
                })
                .collect()
        });
    }

    /// A transaction funded by an input the chain does not know.
    fn tx(&mut self) -> Tx {
        self.next_fund += 1;
        Tx::new()
            .input(
                &hash(format!("script fund {}", self.next_fund).as_bytes()),
                0,
            )
            .fee(170_000 + self.next_fund)
    }

    fn block(&mut self, mut transactions: Vec<Tx>) -> Vec<String> {
        let height = 1 + self.g.blocks.len() as u32;
        if height == 1 {
            let mut output = Output::new(enterprise_address(self.network, [0x7e; 28]), 2_000_000);
            let mut tx = self.tx();
            for unit in self.table.clone() {
                if self.left_out.contains(&unit) {
                    continue;
                }
                tx = tx.mint(&unit[..56], &unit[56..], 1);
                output = output.token(&unit[..56], &unit[56..], 1);
            }
            transactions.push(tx.output(output));
        }
        let epoch = self.epoch(height);
        self.register(epoch);
        let mut built = Vec::new();
        for tx in transactions {
            let facts = tx.facts();
            let done = tx.build();
            for output in facts.outputs.iter().chain(facts.collateral_return.iter()) {
                if let Datum::Inline(bytes) = &output.datum {
                    self.g
                        .datums
                        .entry(hash(bytes))
                        .or_insert((height, bytes.clone()));
                }
            }
            self.g.facts.insert(done.hash.clone(), facts);
            built.push(done);
        }
        let previous = self.g.blocks.last().map(|block| block.hash.clone());
        let slot = 1_000 + u64::from(height) * self.step;
        let mut seed = format!("script block {height} {previous:?}").into_bytes();
        for tx in &built {
            seed.extend(tx.hash.as_bytes());
        }
        let hashes = built.iter().map(|tx| tx.hash.clone()).collect();
        self.g.blocks.push(Block {
            hash: hash(&seed),
            height,
            slot,
            epoch,
            time: 1_596_059_091 + slot,
            previous,
            transactions: built,
        });
        hashes
    }
}

/// The scripted chain's horizon and target.
const EDGE_HORIZON: u32 = 33;
const EDGE_TARGET: u32 = 40;
const EDGE_END: u32 = 60;

/// What the edge chain's tests refer to by name.
struct Edges {
    g: Generated,
    /// The transaction at height 36 that spends the governance output of a
    /// name outside the fixed descriptors.
    governance_spend: String,
    cnight: String,
}

/// Mainnet profile, k 12. Height 1: one transaction with 250 cNIGHT outputs
/// (one height with more than 100 rows); 2: 130 auth outputs at the mapping
/// address (more than 100 of one asset at one address); 3: exactly 100
/// outputs at the reserve address; 4: the permissioned-candidates token,
/// one holder; 5: a council record with its datum; 6: a council-policy token
/// of another name at an ordinary address; 7: a newer council-policy output
/// at the council address without a datum (K5 skips it); 8: a mapping
/// output whose datum is never revealed; 9–30: thirty cNIGHT outputs a
/// block; from 33 on: spends of the earlier outputs in every block, the
/// governance token of height 6 spent at 36, outputs of 41 spent at 45.
fn edges(profile: &Profile) -> Edges {
    let key = |index: u8| {
        let mut key = [0x5a; 28];
        key[0] = index;
        key
    };
    let ordinary = |index: u8| enterprise_address(1, key(index));
    let unit = |asset: &dsa_chain::profiles::Asset| (asset.policy.clone(), asset.name.clone());
    let (cn_policy, cn_name) = unit(&profile.assets.cnight);
    let (auth_policy, auth_name) = unit(&profile.assets.auth);
    let (pc_policy, pc_name) = unit(&profile.assets.permissioned_candidates);
    let council_policy = profile.assets.council.policy.clone();
    let council_name = profile.assets.council.name.clone();
    let addresses = &profile.addresses;
    let mut s = Script::new(profile);
    // 1
    let mut tx = s.tx().mint(&cn_policy, &cn_name, 250);
    for index in 0..250_u32 {
        tx = tx.output(
            Output::new(ordinary((index % 7) as u8), 1_500_000 + u64::from(index))
                .token(&cn_policy, &cn_name, 1),
        );
    }
    let wide = s.block(vec![tx])[0].clone();
    // 2
    let mut tx = s.tx().mint(&auth_policy, &auth_name, 130);
    for index in 0..130_i64 {
        tx = tx.output(
            Output::to(&addresses.mapping, 1_700_000)
                .token(&auth_policy, &auth_name, 1)
                .inline_datum(int_datum(index)),
        );
    }
    let mapping = s.block(vec![tx])[0].clone();
    // 3
    let mut tx = s.tx();
    for index in 0..100_u64 {
        tx = tx.output(Output::to(&addresses.reserve, 1_200_000 + index));
    }
    s.block(vec![tx]);
    // 4
    let tx = s.tx().mint(&pc_policy, &pc_name, 1).output(
        Output::new(ordinary(7), 2_000_000)
            .token(&pc_policy, &pc_name, 1)
            .inline_datum(int_datum(5_000)),
    );
    s.block(vec![tx]);
    // 5
    let tx = s.tx().mint(&council_policy, &council_name, 1).output(
        Output::to(&addresses.council, 2_000_000)
            .token(&council_policy, &council_name, 1)
            .inline_datum(int_datum(1_001)),
    );
    s.block(vec![tx]);
    // 6
    let tx = s
        .tx()
        .mint(&council_policy, "01", 1)
        .output(Output::new(ordinary(8), 2_000_000).token(&council_policy, "01", 1));
    let governance = s.block(vec![tx])[0].clone();
    // 7
    let tx = s
        .tx()
        .mint(&council_policy, "02", 1)
        .output(Output::to(&addresses.council, 2_000_000).token(&council_policy, "02", 1));
    s.block(vec![tx]);
    // 8
    let tx = s.tx().mint(&auth_policy, &auth_name, 1).output(
        Output::to(&addresses.mapping, 1_700_000)
            .token(&auth_policy, &auth_name, 1)
            .datum_hash(&hash(&int_datum(999_999))),
    );
    s.block(vec![tx]);
    // 9..=30
    for height in 9..=30_u16 {
        let spent = 2 * (height - 9);
        let mut tx = s
            .tx()
            .input(&wide, spent)
            .input(&wide, spent + 1)
            .mint(&cn_policy, &cn_name, 28);
        for index in 0..30_u8 {
            tx = tx.output(
                Output::new(ordinary(index % 5), 1_300_000 + u64::from(height))
                    .token(&cn_policy, &cn_name, 1),
            );
        }
        s.block(vec![tx]);
    }
    // 31, 32: empty blocks.
    s.block(Vec::new());
    s.block(Vec::new());
    let mut governance_spend = String::new();
    let mut created_41 = String::new();
    for height in 33..=EDGE_END {
        let spent = 100 + 2 * (height as u16 - 33);
        let mut transactions = vec![
            s.tx()
                .input(&wide, spent)
                .input(&wide, spent + 1)
                .output(Output::new(ordinary(3), 3_000_000).token(&cn_policy, &cn_name, 2)),
        ];
        match height {
            35 | 55 | 58 => {
                let first = match height {
                    35 => 0,
                    55 => 10,
                    _ => 20,
                };
                transactions.push(
                    s.tx()
                        .input(&mapping, first)
                        .input(&mapping, first + 1)
                        .output(
                            Output::to(&addresses.mapping, 1_800_000)
                                .token(&auth_policy, &auth_name, 2)
                                .inline_datum(int_datum(77_000 + i64::from(height))),
                        ),
                );
            }
            36 => transactions.push(
                s.tx()
                    .input(&governance, 0)
                    .output(Output::new(ordinary(9), 2_000_000).token(&council_policy, "01", 1)),
            ),
            45 => transactions.push(
                s.tx()
                    .input(&created_41, 0)
                    .output(Output::new(ordinary(4), 2_900_000).token(&cn_policy, &cn_name, 2)),
            ),
            _ => {}
        }
        let hashes = s.block(transactions);
        if height == 36 {
            governance_spend = hashes[1].clone();
        }
        if height == 41 {
            created_41 = hashes[0].clone();
        }
    }
    Edges {
        g: s.g,
        governance_spend,
        cnight: profile.assets.cnight.unit(),
    }
}

/// The edge chain converted at its horizon and target into `converted`.
async fn edge_conversion(
    profile: &Profile,
    g: &Generated,
    converted: &Database,
) -> Result<(Source, dsa_store::verify::Verification)> {
    conversion_at(profile, g, converted, EDGE_HORIZON, EDGE_TARGET).await
}

/// A scripted chain converted at `horizon` and `target` into `converted`.
async fn conversion_at(
    profile: &Profile,
    g: &Generated,
    converted: &Database,
    horizon: u32,
    target: u32,
) -> Result<(Source, dsa_store::verify::Verification)> {
    conversion_with(profile, g, converted, (horizon, target), DAY).await
}

/// A scripted chain converted at `horizon` and `target` with a retention of
/// `retention_seconds` into `converted`.
async fn conversion_with(
    profile: &Profile,
    g: &Generated,
    converted: &Database,
    (horizon, target): (u32, u32),
    retention_seconds: i64,
) -> Result<(Source, dsa_store::verify::Verification)> {
    let history = derive(profile, g).await?;
    let mut source = Source::new().await?;
    let headers = (1..=target + K)
        .map(|height| header(g.block(height).unwrap()))
        .collect::<Vec<_>>();
    source.start(g, &history, target, &headers).await?;
    let conversion = convert(
        converted,
        &source.database,
        profile,
        horizon,
        retention_seconds,
    )
    .await?;
    Ok((source, conversion))
}

fn edge_chain(profile: &Profile, g: &Generated, through: u32) -> Chain {
    let mut chain = support::provided(g, profile);
    chain.blocks_mut().retain(|block| block.height <= through);
    chain
}

/// Whether the database serves: the gate of a build that did not publish
/// raises SQLSTATE 55000.
async fn serving(database: &Database) -> Result<bool> {
    let client = common::connect(&database.config).await?;
    // A build stopped before it laid out the database has no gate.
    let laid_out: bool = client
        .query_one("SELECT to_regclass('dsa.position') IS NOT NULL", &[])
        .await?
        .get(0);
    if !laid_out {
        return Ok(false);
    }
    let position: bool = client
        .query_one("SELECT serving FROM dsa.position WHERE id=1", &[])
        .await?
        .get(0);
    let gate = client.query_one("SELECT dsa.gate()", &[]).await;
    if gate.is_ok() != position {
        return Err("the gate and the position disagree".into());
    }
    if let Err(error) = gate {
        assert_eq!(error.code().map(|code| code.code()), Some("55000"));
    }
    Ok(position)
}

/// The listings' paging edges give the conversion's content: one
/// height with 250 outputs of one asset (read through its transactions),
/// 130 outputs of one
/// asset at one address, exactly 100 outputs at an address (the second page
/// is read and empty), one holder of an asset, a governance output without a
/// datum, a datum never revealed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn listing_edges_give_the_conversion() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    if let Err(error) = same(&report.verified, &conversion, "edges") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    let paths = fake.paths();
    let reserve = format!(
        "/addresses/{}/utxos?count=100&page=2&order=asc",
        profile.addresses.reserve
    );
    let mapping = format!(
        "/addresses/{}/utxos?count=100&page=2&order=asc",
        profile.addresses.mapping
    );
    let single = format!(
        "/assets/{}/transactions?count=100&page=1&order=asc&from=1&to=1",
        edges.cnight
    );
    for wanted in [&reserve, &mapping, &single] {
        assert!(
            paths.iter().any(|path| path.contains(wanted.as_str())),
            "no request {wanted}"
        );
    }
    let client = common::connect(&rebuilt.config).await?;
    let council: i64 = client
        .query_one(
            "SELECT count(*) FROM serve.tx_out o WHERE o.address=$1",
            &[&profile.addresses.council],
        )
        .await?
        .get(0);
    let unrevealed: i64 = client
        .query_one(
            "SELECT count(*) FROM serve.tx_out o WHERE o.data_hash=$1",
            &[&hex::decode(hash(&int_datum(999_999)))?],
        )
        .await?
        .get(0);
    let unrevealed_datum: i64 = client
        .query_one(
            "SELECT count(*) FROM serve.datum WHERE hash=$1",
            &[&hex::decode(hash(&int_datum(999_999)))?],
        )
        .await?
        .get(0);
    println!(
        "{}",
        json!({"event":"listing_edges","requests":fake.paths().len(),"calls":report.calls,
            "council_outputs":council,"unrevealed_outputs":unrevealed,"unrevealed_datum_rows":unrevealed_datum})
    );
    assert_eq!((council, unrevealed, unrevealed_datum), (2, 1, 0));
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

// ----- complete burns --------------------------------------------------------

/// Where a scripted chain burns a whole cNIGHT output: a transaction that
/// spends it, burns all of it and creates no output holding cNIGHT. Such a
/// transaction is in no transaction list of cNIGHT, only in its history.
#[derive(Clone, Copy, Debug)]
enum BurnAt {
    /// In the window, H … T.
    Window,
    /// After T, before the listing reads the provider.
    AfterTarget,
    /// The output is minted from H on and burnt from H on.
    MintedSinceHorizon,
    /// Below H, the newest relevant spend before a window without one.
    BelowHorizon,
}

/// Mainnet profile, k 12, the edge chain's H, T and length. Height 1 mints
/// 10 cNIGHT into five outputs of 2 at ordinary addresses; when the window
/// holds no relevant spend, height 10 spends one of them into a new cNIGHT
/// output; the other blocks are empty except for the case's transactions.
/// Returns the chain and the burning transaction.
fn burn_chain(profile: &Profile, at: BurnAt) -> (Generated, String) {
    let (s, burn) = burn_script(profile, at);
    (s.g, burn)
}

/// The script of `burn_chain`, to which a test may add blocks.
fn burn_script(profile: &Profile, at: BurnAt) -> (Script, String) {
    let ordinary = |index: u8| {
        let mut key = [0x6b; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let mut s = Script::new(profile);
    let mut tx = s.tx().mint(&policy, &name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(&policy, &name, 2));
    }
    let minted = s.block(vec![tx])[0].clone();
    let (mut young, mut burn) = (String::new(), String::new());
    for height in 2..=EDGE_END {
        let burning = matches!(
            (at, height),
            (BurnAt::Window, 35)
                | (BurnAt::AfterTarget, 45)
                | (BurnAt::BelowHorizon, 20)
                | (BurnAt::MintedSinceHorizon, 37)
        );
        let transaction = match (at, height) {
            // An older relevant spend that the list of cNIGHT names (a
            // conversion needs one at or below T).
            (BurnAt::BelowHorizon | BurnAt::AfterTarget, 10) => Some(
                s.tx()
                    .input(&minted, 1)
                    .output(Output::new(ordinary(5), 1_400_000).token(&policy, &name, 2)),
            ),
            (BurnAt::MintedSinceHorizon, 34) => Some(
                s.tx()
                    .mint(&policy, &name, 3)
                    .output(Output::new(ordinary(7), 1_600_000).token(&policy, &name, 3)),
            ),
            (BurnAt::MintedSinceHorizon, 37) => Some(
                s.tx()
                    .input(&young, 0)
                    .mint(&policy, &name, -3)
                    .output(Output::new(ordinary(6), 1_300_000)),
            ),
            _ if burning => Some(
                s.tx()
                    .input(&minted, 0)
                    .mint(&policy, &name, -2)
                    .output(Output::new(ordinary(6), 1_300_000)),
            ),
            _ => None,
        };
        let hashes = s.block(transaction.into_iter().collect());
        if matches!((at, height), (BurnAt::MintedSinceHorizon, 34)) {
            young = hashes[0].clone();
        }
        if burning {
            burn = hashes[0].clone();
        }
    }
    (s, burn)
}

/// The burn chain of `at` converted at H and T and built from the provider
/// at the same H and T: equal content and state digests, supply and
/// position. The build reads cNIGHT's history and asks for the burning
/// transaction, which no list names.
async fn burn_case(at: BurnAt) -> Result {
    let profile = profile(1);
    let (g, burn) = burn_chain(&profile, at);
    let name = format!("{at:?}");
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("{name}: {}", error.report()))?;
    if let Err(error) = same(&report.verified, &conversion, &name) {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    let cnight = profile.assets.cnight.unit();
    let paths = fake.paths();
    let history = format!("/assets/{cnight}/history?");
    assert!(
        paths.iter().any(|path| path.contains(&history)),
        "{name}: the history of cNIGHT was not read"
    );
    // The burn is placed by its own answer in the lists' phase, before the
    // epochs are read; the search for the newest spend below H, which asks
    // the same path, comes after the window.
    let placed = paths
        .iter()
        .position(|path| path.ends_with(&format!("/txs/{burn}")));
    let epochs = paths.iter().position(|path| path.contains("/epochs/"));
    assert!(
        placed.is_some() && placed < epochs,
        "{name}: the burning transaction was not placed by its own answer: {placed:?} {epochs:?}"
    );
    // The burn's input is a row of the built database: in the window, or
    // below H as the newest relevant spend (the keep rule's clause K10).
    let inputs: i64 = common::connect(&rebuilt.config)
        .await?
        .query_one(
            "SELECT count(*) FROM serve.tx_in i JOIN serve.tx t ON t.id=i.tx_in_id WHERE t.hash=$1",
            &[&hex::decode(&burn)?],
        )
        .await?
        .get(0);
    let expected = i64::from(!matches!(at, BurnAt::AfterTarget));
    println!(
        "{}",
        json!({"event":"complete_burn","case":name,"burn":burn,"burn_input_rows":inputs,
            "requests":paths.len(),"calls":report.calls})
    );
    assert_eq!(inputs, expected, "{name}: rows of the burn's input");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A transaction in the window spends a cNIGHT output and burns all of it:
/// the build holds the output at H, and the window's conservation check
/// passes on the burn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_complete_burn_in_the_window_gives_the_conversion() -> Result {
    burn_case(BurnAt::Window).await
}

/// A transaction after the target burns a whole cNIGHT output before the
/// listing: the output is unspent at H and T, and the build holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_complete_burn_after_the_target_gives_the_conversion() -> Result {
    burn_case(BurnAt::AfterTarget).await
}

/// An output minted from H on and burnt whole from H on: the supply proof
/// counts both the mint and the burn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_mint_and_a_complete_burn_since_the_horizon_give_the_conversion() -> Result {
    burn_case(BurnAt::MintedSinceHorizon).await
}

/// A complete burn below H is the newest relevant spend before a window
/// without one: the build keeps it as the conversion does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_complete_burn_below_the_horizon_gives_the_conversion() -> Result {
    burn_case(BurnAt::BelowHorizon).await
}

// ----- the readings of the units ------------------------------------------------

/// The scripted chain `g` converted at the edge chain's H and T and built
/// from `fake` into a new database: equal content and state digests,
/// supply and position, and the same rows table by table.
async fn built_equal(profile: &Profile, g: &Generated, fake: &Fake, name: &str) -> Result<Report> {
    Ok(built_equal_ids(profile, g, fake, name).await?.0)
}

/// The descriptor IDs of a database, by unit.
async fn unit_ids(database: &Database) -> Result<BTreeMap<String, i64>> {
    Ok(common::connect(&database.config)
        .await?
        .query(
            "SELECT encode(policy,'hex')||encode(name,'hex'),id FROM serve.multi_asset",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

/// `built_equal`, with the descriptor IDs of the build and of the
/// conversion, by unit.
async fn built_equal_ids(
    profile: &Profile,
    g: &Generated,
    fake: &Fake,
    name: &str,
) -> Result<(Report, BTreeMap<String, i64>, BTreeMap<String, i64>)> {
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(profile, g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, profile).await?;
    let (_stopper, stop) = Stop::new();
    let report = build(profile, fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("{name}: {}", error.report()))?;
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    if let Err(error) = same(&report.verified, &conversion, name) {
        return Err(format!("{error}; rows {rows}").into());
    }
    if rows != json!({}) {
        return Err(format!("{name}: rows differ: {rows}").into());
    }
    let ids = descriptor_ids(profile, &rebuilt).await?;
    if ids != json!([]) {
        return Err(format!("{name}: descriptor IDs: {ids}").into());
    }
    let (built, conversion) = (unit_ids(&rebuilt).await?, unit_ids(&converted).await?);
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await?;
    Ok((report, built, conversion))
}

/// A hook that rewrites the rows of a list answer whose path holds `part`
/// while `on` is set.
fn rows_hook(
    part: String,
    on: Arc<AtomicBool>,
    change: impl Fn(&mut Vec<serde_json::Value>) + Send + Sync + 'static,
) -> Hook {
    Arc::new(move |path: &str, chain: &mut Chain, _| {
        if !on.load(Ordering::SeqCst) || !path.contains(&part) {
            return None;
        }
        let mut rows: Vec<serde_json::Value> =
            serde_json::from_str(&chain.answer(path).body).ok()?;
        change(&mut rows);
        Some(Behavior::json(serde_json::Value::Array(rows)))
    })
}

/// A history answered without its burn disagrees with the quantity in
/// every reading: after five the build ends with
/// `provider_mint_history_mismatch` and nothing serves; the same command
/// with honest answers then publishes the conversion's digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_history_without_its_burn_refuses_until_it_is_whole() -> Result {
    let profile = profile(1);
    let (g, burn) = burn_chain(&profile, BurnAt::AfterTarget);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let history = format!("/assets/{}/history?", profile.assets.cnight.unit());
    let cut = Arc::new(AtomicBool::new(true));
    let hook = rows_hook(history.clone(), cut.clone(), move |rows| {
        rows.retain(|row| row["tx_hash"] != burn.as_str());
    });
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let error = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("a history without its burn was taken")?;
    let readings = fake.requests(&history);
    assert_eq!(
        code(&error),
        "provider_mint_history_mismatch",
        "{}",
        error.report()
    );
    assert!(!serving(&rebuilt).await?, "the database serves");
    assert_eq!(readings, 5, "readings of the history");
    cut.store(false, Ordering::SeqCst);
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    same(
        &report.verified,
        &conversion,
        "continued with honest answers",
    )?;
    println!(
        "{}",
        json!({"event":"history_without_its_burn","refusal":error.report(),"readings":readings,
            "continued_digest":report.verified.content_digest})
    );
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A mint joins the chain between the first reading of cNIGHT's history
/// and its quantity: the two disagree, cNIGHT is read again, and the build
/// equals the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_event_between_a_history_and_its_quantity_is_read_again() -> Result {
    let profile = profile(1);
    let (mut s, _) = burn_script(&profile, BurnAt::AfterTarget);
    let cnight = profile.assets.cnight.clone();
    let tx = s.tx().mint(&cnight.policy, &cnight.name, 3).output(
        Output::new(enterprise_address(1, [0x2e; 28]), 1_700_000).token(
            &cnight.policy,
            &cnight.name,
            3,
        ),
    );
    s.block(vec![tx]);
    let g = s.g;
    let late = g.blocks.last().expect("a block").clone();
    let quantity = format!("/api/v0/assets/{}", cnight.unit());
    let joined = Arc::new(AtomicBool::new(false));
    let hook: Hook = {
        let joined = joined.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if path == quantity && !joined.swap(true, Ordering::SeqCst) {
                chain.blocks_mut().push(late.clone());
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(hook)).await;
    let report = built_equal(&profile, &g, &fake, "event between the readings").await?;
    let history = fake.requests(&format!("/assets/{}/history?", cnight.unit()));
    println!(
        "{}",
        json!({"event":"event_between_readings","history_readings":history,"calls":report.calls})
    );
    assert!(joined.load(Ordering::SeqCst), "no block joined");
    assert_eq!(history, 2, "readings of the history");
    Ok(())
}

/// Mainnet profile, k 12, the edge chain's H, T and length. Heights 1–17:
/// 101 transactions that each mint 1 cNIGHT into an output of their own at
/// an ordinary address, so that cNIGHT's history has two pages; at each
/// height of `burns` a transaction spends one of those outputs and burns it
/// whole. Returns the chain and the burning transactions in that order.
fn mints_chain(profile: &Profile, burns: &[u32]) -> (Generated, Vec<String>) {
    let ordinary = |index: u8| {
        let mut key = [0x1f; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let mut s = Script::new(profile);
    let mut minted = Vec::new();
    for block in 0..17_u32 {
        let mut transactions = Vec::new();
        for slot in 0..6_u32 {
            let n = block * 6 + slot;
            if n >= 101 {
                break;
            }
            transactions.push(s.tx().mint(&cnight.policy, &cnight.name, 1).output(
                Output::new(ordinary((n % 7) as u8), 1_500_000 + u64::from(n)).token(
                    &cnight.policy,
                    &cnight.name,
                    1,
                ),
            ));
        }
        minted.extend(s.block(transactions));
    }
    let mut burnt = Vec::new();
    for height in 18..=EDGE_END {
        let transaction = burns.contains(&height).then(|| {
            s.tx()
                .input(&minted[burnt.len()], 0)
                .mint(&cnight.policy, &cnight.name, -1)
                .output(Output::new(ordinary(8), 1_300_000))
        });
        let hashes = s.block(transaction.into_iter().collect());
        if burns.contains(&height) {
            burnt.push(hashes[0].clone());
        }
    }
    (s.g, burnt)
}

/// A history of two pages: 101 mints below H and a complete burn at H + 2.
/// Both pages are read and the build equals the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_history_of_two_pages_gives_the_conversion() -> Result {
    let profile = profile(1);
    let (g, _) = mints_chain(&profile, &[EDGE_HORIZON + 2]);
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    built_equal(&profile, &g, &fake, "history of two pages").await?;
    let second = format!(
        "/assets/{}/history?count=100&page=2",
        profile.assets.cnight.unit()
    );
    assert!(fake.requests(&second) > 0, "no request {second}");
    Ok(())
}

/// A history in which the burn after T is answered as a second copy of the
/// burn below H, of the same amount: the count and the sum agree with the
/// quantity, a transaction occurs twice, and the build refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_history_with_a_row_answered_twice_refuses() -> Result {
    let profile = profile(1);
    let (g, burns) = mints_chain(&profile, &[20, 45]);
    let (below, after) = (burns[0].clone(), burns[1].clone());
    let hook = rows_hook(
        format!("/assets/{}/history?", profile.assets.cnight.unit()),
        Arc::new(AtomicBool::new(true)),
        move |rows| {
            let copy = rows
                .iter()
                .find(|row| row["tx_hash"] == below.as_str())
                .cloned();
            if let (Some(copy), Some(row)) = (
                copy,
                rows.iter_mut().find(|row| row["tx_hash"] == after.as_str()),
            ) {
                *row = copy;
            }
        },
    );
    let (error, serves) = refused(&profile, &g, hook).await?;
    println!(
        "{}",
        json!({"event":"history_row_twice","refusal":error.report(),"serving":serves})
    );
    assert_eq!(
        code(&error),
        "provider_mint_history_mismatch",
        "{}",
        error.report()
    );
    assert_eq!(error.report()["detail"]["distinct_transactions"], false);
    assert!(!serves, "the database serves");
    Ok(())
}

/// A history answered without one mint of 1 and without the burn of 1 after
/// T (a burn of 1 in the window stays): its transactions are distinct and
/// its amounts still add up to the quantity, but it has two rows fewer than
/// the quantity's answer counts. Taken, it would let the build publish a
/// database without the output burnt after T, whose amount the missing mint
/// makes up for. Every reading is refused by that count alone, and after
/// five the build ends with `provider_mint_history_mismatch` while nothing
/// serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_history_short_of_a_mint_and_a_burn_of_one_refuses() -> Result {
    let profile = profile(1);
    let (g, burns) = mints_chain(&profile, &[38, 45]);
    let burn = burns[1].clone();
    let history = format!("/assets/{}/history?", profile.assets.cnight.unit());
    let hook = rows_hook(
        history.clone(),
        Arc::new(AtomicBool::new(true)),
        move |rows| {
            if let Some(at) = rows.iter().position(|row| row["tx_hash"] == burn.as_str()) {
                rows.remove(at);
                if let Some(mint) = rows.iter().position(|row| row["amount"] == "1") {
                    rows.remove(mint);
                }
            }
        },
    );
    let (error, serves) = refused(&profile, &g, hook).await?;
    let report = error.report();
    println!(
        "{}",
        json!({"event":"history_short_of_two_rows","refusal":report,"serving":serves})
    );
    assert_eq!(
        report["error"], "provider_mint_history_mismatch",
        "{report}"
    );
    let detail = &report["detail"];
    let count = detail["mint_or_burn_count"].as_u64().ok_or("no count")?;
    assert_eq!(detail["history_rows"], count - 2, "{detail}");
    assert_eq!(detail["history_sum"], detail["quantity"], "{detail}");
    assert_eq!(detail["distinct_transactions"], true, "{detail}");
    assert_eq!(detail["readings"], 5, "{detail}");
    assert!(!serves, "the database serves");
    Ok(())
}

/// The burn after T is placed by its own answer at a height above the
/// provider's tip: its amount is still taken from the quantity, its input is
/// read, and the build equals the conversion. Answered 404 for its inputs, it
/// refuses the build instead of publishing one without the burnt output;
/// the same command, with its inputs answered, equals the conversion row by
/// row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_burn_placed_above_the_tip_is_counted() -> Result {
    let profile = profile(1);
    let (g, burn) = burn_chain(&profile, BurnAt::AfterTarget);
    let placed = format!("/api/v0/txs/{burn}");
    let higher: Hook = {
        let placed = placed.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if path != placed {
                return None;
            }
            let mut answer: serde_json::Value =
                serde_json::from_str(&chain.answer(path).body).ok()?;
            answer["block_height"] = json!(EDGE_END + 1);
            Some(Behavior::json(answer))
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(higher.clone())).await;
    built_equal(&profile, &g, &fake, "burn placed above the tip").await?;
    assert!(fake.requests(&placed) > 0, "the burn was not asked for");
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    let on = Arc::new(AtomicBool::new(true));
    let unanswered: Hook = {
        let (inputs, on) = (format!("{placed}/utxos"), on.clone());
        Arc::new(move |path: &str, chain: &mut Chain, now| {
            if path == inputs && on.load(Ordering::SeqCst) {
                return Some(Behavior::status(404));
            }
            higher(path, chain, now)
        })
    };
    let outcome = refused_then_continued(
        &profile,
        &g,
        EDGE_END,
        (unanswered, on),
        &converted,
        &conversion,
    )
    .await?;
    println!(
        "{}",
        json!({"event":"burn_above_the_tip","unanswered":outcome})
    );
    refused_then_equal(&outcome, "provider_transaction_unknown");
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A council-policy token of another name at an ordinary address, never
/// spent, missing from its unit's unspent listing: the proof runs for every
/// unit that has a reading and refuses naming that unit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_governance_output_missing_from_its_listing_refuses_the_build() -> Result {
    let profile = profile(1);
    let ordinary = |index: u8| {
        let mut key = [0x48; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let council = profile.assets.council.policy.clone();
    let mut s = Script::new(&profile);
    let mut tx = s.tx().mint(&cnight.policy, &cnight.name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(
            &cnight.policy,
            &cnight.name,
            2,
        ));
    }
    let minted = s.block(vec![tx])[0].clone();
    for height in 2..=EDGE_END {
        let transaction = match height {
            6 => Some(
                s.tx()
                    .mint(&council, "01", 1)
                    .output(Output::new(ordinary(8), 2_000_000).token(&council, "01", 1)),
            ),
            10 | 35 => Some(s.tx().input(&minted, (height / 10) as u16).output(
                Output::new(ordinary(5), 1_400_000).token(&cnight.policy, &cnight.name, 2),
            )),
            _ => None,
        };
        s.block(transaction.into_iter().collect());
    }
    let unit = format!("{council}01");
    let hook = rows_hook(
        format!("/assets/{unit}/utxos?"),
        Arc::new(AtomicBool::new(true)),
        |rows| rows.clear(),
    );
    let (error, serves) = refused(&profile, &s.g, hook).await?;
    println!(
        "{}",
        json!({"event":"governance_output_missing","refusal":error.report(),"serving":serves})
    );
    assert_eq!(
        code(&error),
        "rebuild_supply_mismatch",
        "{}",
        error.report()
    );
    assert_eq!(error.report()["detail"]["unit"], unit.as_str());
    assert!(!serves, "the database serves");
    Ok(())
}

/// Mainnet profile, k 12, the edge chain's H, T and length, with
/// council-policy tokens of names outside the network's table: `01` minted
/// at 6 and burnt at 20, the newest relevant spend below H before a window
/// without one, so that only that spend keeps its row and publication
/// brings its descriptor; `03` minted at 10 and never spent; `02` minted at
/// 37, in the window, never spent. Height 10 also moves a cNIGHT output of
/// height 1 into a new one: an older relevant spend than the burn at 20,
/// which cNIGHT's list names. With `minted_twice`, `04` is minted at 4
/// into an output that height 8 burns, and minted again at 12 into an
/// output never spent: the first row a build keeps for it is the one of 12.
fn descriptor_chain(profile: &Profile, minted_twice: bool) -> Generated {
    descriptor_chain_with(profile, minted_twice, false)
}

/// `descriptor_chain`; with `auth_after_target`, block 1 does not mint the
/// auth unit (the highest ID of the Mainnet table), which is first minted
/// at 45, after T: the build holds no auth descriptor.
fn descriptor_chain_with(
    profile: &Profile,
    minted_twice: bool,
    auth_after_target: bool,
) -> Generated {
    let ordinary = |index: u8| {
        let mut key = [0x52; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let council = profile.assets.council.policy.clone();
    let auth = profile.assets.auth.clone();
    let mut s = if auth_after_target {
        Script::leaving_out(profile, &[auth.unit()])
    } else {
        Script::new(profile)
    };
    let mut tx = s.tx().mint(&cnight.policy, &cnight.name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(
            &cnight.policy,
            &cnight.name,
            2,
        ));
    }
    let cnight_minted = s.block(vec![tx])[0].clone();
    let minted = |s: &mut Script, name: &str, at: u8| {
        s.tx()
            .mint(&council, name, 1)
            .output(Output::new(ordinary(at), 2_000_000).token(&council, name, 1))
    };
    let burnt = |s: &mut Script, created: &str, name: &str, at: u8| {
        s.tx()
            .input(created, 0)
            .mint(&council, name, -1)
            .output(Output::new(ordinary(at), 1_800_000))
    };
    let (mut first, mut once) = (String::new(), String::new());
    for height in 2..=EDGE_END {
        let mut transactions: Vec<Tx> = match height {
            4 if minted_twice => vec![minted(&mut s, "04", 10)],
            6 => vec![minted(&mut s, "01", 8)],
            8 if minted_twice => vec![burnt(&mut s, &once, "04", 11)],
            10 => vec![minted(&mut s, "03", 12)],
            12 if minted_twice => vec![minted(&mut s, "04", 13)],
            20 => vec![burnt(&mut s, &first, "01", 9)],
            37 => vec![minted(&mut s, "02", 14)],
            _ => Vec::new(),
        };
        if height == 10 {
            transactions.push(s.tx().input(&cnight_minted, 1).output(
                Output::new(ordinary(15), 1_400_000).token(&cnight.policy, &cnight.name, 2),
            ));
        }
        if height == 45 && auth_after_target {
            transactions.push(
                s.tx().mint(&auth.policy, &auth.name, 1).output(
                    Output::new(ordinary(18), 2_000_000).token(&auth.policy, &auth.name, 1),
                ),
            );
        }
        let hashes = s.block(transactions);
        match height {
            4 if minted_twice => once = hashes[0].clone(),
            6 => first = hashes[0].clone(),
            _ => {}
        }
    }
    s.g
}

/// Descriptors outside the network's table, each kept by the build at
/// another step: council-policy units `01` (kept only by the newest
/// relevant spend below H, which publication adds), `03` (unspent at H, in
/// the base) and `02` (minted in the window). A build numbers them after
/// the table's highest ID in the chain order of the first row it keeps for
/// each, whichever step wrote them: exactly the conversion's IDs, which
/// number them in the order the chain first holds them. In the second
/// chain `04` is minted at 4, burnt at 8 and minted again at 12: the first
/// row kept for it is the one of 12, so the build numbers it after `03`
/// while the conversion, which saw it at 4, numbers it first; both
/// numberings are printed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn the_newest_spend_below_the_horizon_brings_its_descriptor() -> Result {
    let profile = profile(1);
    let council = profile.assets.council.policy.clone();
    let highest = dsa_chain::profiles::fixed_descriptor_ids(&profile)
        .into_iter()
        .map(|(_, id)| id)
        .max()
        .unwrap_or(0);
    let unit = |name: &str| format!("{council}{name}");
    let numbered = |ids: &BTreeMap<String, i64>, names: &[&str]| -> serde_json::Value {
        names
            .iter()
            .map(|name| ((*name).to_owned(), json!(ids.get(&unit(name)))))
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    let after = |names: &[&str]| -> serde_json::Value {
        names
            .iter()
            .zip(1..)
            .map(|(name, step)| ((*name).to_owned(), json!(highest + step)))
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    let mut cases = Vec::new();
    for (name, minted_twice) in [
        ("brought_by_the_newest_spend", false),
        ("minted_twice", true),
    ] {
        let g = descriptor_chain(&profile, minted_twice);
        let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
        let (_, built, converted) = built_equal_ids(&profile, &g, &fake, name).await?;
        let names: &[&str] = if minted_twice {
            &["01", "02", "03", "04"]
        } else {
            &["01", "02", "03"]
        };
        cases.push(json!({"case": name, "table_highest": highest,
            "build": numbered(&built, names), "conversion": numbered(&converted, names)}));
    }
    println!("{}", json!({"event":"descriptor_numbering","cases":cases}));
    // Each step's descriptor in the chain order of its first kept row, as
    // the conversion numbers them.
    assert_eq!(
        cases[0]["build"],
        after(&["01", "03", "02"]),
        "{}",
        cases[0]
    );
    assert_eq!(cases[0]["conversion"], cases[0]["build"], "{}", cases[0]);
    // A unit whose first rows are not kept: the conversion numbers it where
    // the chain first held it, a build where it first keeps a row.
    assert_eq!(
        cases[1]["build"],
        after(&["01", "03", "04", "02"]),
        "{}",
        cases[1]
    );
    assert_eq!(
        cases[1]["conversion"],
        after(&["04", "01", "03", "02"]),
        "{}",
        cases[1]
    );
    Ok(())
}

/// The newest relevant spend below H, before a window without one, is a
/// valid transaction at height 20 that spends a cNIGHT output and also names
/// a collateral input and a reference input whose transactions sort before
/// it: the input row it keeps has the ordinal of the spent output among the
/// transaction's inputs, the flagged rows not counted, and the build equals
/// the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn the_newest_spend_ranks_its_input_among_its_inputs_only() -> Result {
    let profile = profile(1);
    let ordinary = |index: u8| {
        let mut key = [0x37; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let mut s = Script::new(&profile);
    let mut tx = s.tx().mint(&cnight.policy, &cnight.name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(
            &cnight.policy,
            &cnight.name,
            2,
        ));
    }
    let minted = s.block(vec![tx])[0].clone();
    let first = |last: char| format!("{}{last}", "0".repeat(63));
    for height in 2..=EDGE_END {
        let transaction = (height == 20).then(|| {
            s.tx()
                .input(&minted, 0)
                .collateral(&first('1'), 0)
                .reference(&first('2'), 0)
                .collateral_return(Output::new(ordinary(7), 1_000_000))
                .output(Output::new(ordinary(6), 1_400_000).token(&cnight.policy, &cnight.name, 2))
        });
        s.block(transaction.into_iter().collect());
    }
    let fake = Fake::with_chain(edge_chain(&profile, &s.g, EDGE_END), None).await;
    built_equal(&profile, &s.g, &fake, "flagged rows of the newest spend").await?;
    Ok(())
}

/// Mainnet profile, k 12, the edge chain's H, T and length: cNIGHT minted
/// at height 1 and spent at 10 and 36; at height 35, 110 transactions that
/// create cNIGHT outputs; with `empty_epoch`, the epoch of heights 25–32
/// starts one later, so that epoch(H) − 2 has no block.
fn shapes_chain(profile: &Profile, empty_epoch: bool) -> Script {
    let ordinary = |index: u8| {
        let mut key = [0x2b; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let mut s = Script::new(profile);
    let mut tx = s.tx().mint(&cnight.policy, &cnight.name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(
            &cnight.policy,
            &cnight.name,
            2,
        ));
    }
    let minted = s.block(vec![tx])[0].clone();
    for height in 2..=EDGE_END {
        if height == 25 && empty_epoch {
            s.skip_epoch();
        }
        let transactions =
            match height {
                10 => vec![s.tx().input(&minted, 1).output(
                    Output::new(ordinary(5), 1_400_000).token(&cnight.policy, &cnight.name, 2),
                )],
                35 => (0..110_u64)
                    .map(|n| {
                        s.tx().mint(&cnight.policy, &cnight.name, 1).output(
                            Output::new(ordinary((n % 5) as u8), 1_200_000 + n).token(
                                &cnight.policy,
                                &cnight.name,
                                1,
                            ),
                        )
                    })
                    .collect(),
                36 => vec![s.tx().input(&minted, 2).output(
                    Output::new(ordinary(6), 1_400_000).token(&cnight.policy, &cnight.name, 2),
                )],
                _ => Vec::new(),
            };
        s.block(transactions);
    }
    s
}

/// 110 transactions that create cNIGHT outputs at one height from H on: the
/// list from H on is read for that height on its own, two pages, until two
/// readings agree. The build equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_crowded_height_since_the_horizon_gives_the_conversion() -> Result {
    let profile = profile(1);
    let s = shapes_chain(&profile, false);
    let fake = Fake::with_chain(edge_chain(&profile, &s.g, EDGE_END), None).await;
    built_equal(&profile, &s.g, &fake, "crowded height").await?;
    let crowded = format!(
        "/assets/{}/transactions?count=100&page=2&order=asc&from=35&to=35",
        profile.assets.cnight.unit()
    );
    println!(
        "{}",
        json!({"event":"crowded_height","second_pages":fake.requests(&crowded)})
    );
    assert!(fake.requests(&crowded) > 0, "no request {crowded}");
    Ok(())
}

/// 110 transactions that create cNIGHT outputs at one height from H on,
/// the second page of the list at that height answered without another of
/// its ten rows on each read: no two reads agree, and the build takes the
/// union of the eight reads, which holds every transaction. Eight reads of
/// that page; the build equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_crowded_height_whose_reads_differ_gives_the_conversion() -> Result {
    let profile = profile(1);
    let s = shapes_chain(&profile, false);
    let second = format!(
        "/assets/{}/transactions?count=100&page=2&order=asc&from=35&to=35",
        profile.assets.cnight.unit()
    );
    let reads = Arc::new(AtomicUsize::new(0));
    let hook: Hook = {
        let (second, reads) = (second.clone(), reads.clone());
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if !path.contains(&second) {
                return None;
            }
            let read = reads.fetch_add(1, Ordering::SeqCst);
            let mut rows: Vec<serde_json::Value> =
                serde_json::from_str(&chain.answer(path).body).ok()?;
            if read < rows.len() {
                rows.remove(read);
            }
            Some(Behavior::json(serde_json::Value::Array(rows)))
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &s.g, EDGE_END), Some(hook)).await;
    built_equal(&profile, &s.g, &fake, "crowded height whose reads differ").await?;
    println!(
        "{}",
        json!({"event":"crowded_height_reads_differ","second_pages":fake.requests(&second)})
    );
    assert_eq!(fake.requests(&second), PASSES, "reads of the second page");
    Ok(())
}

/// An epoch without a block two epochs before H's has no newest block and,
/// at a provider fed by db-sync, no parameters: the build asks once and
/// refuses with `provider_epoch_blocks_missing` naming the epoch, and
/// nothing serves. (Every epoch of Mainnet and Preprod has blocks.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_epoch_without_a_block_below_the_horizon_refuses_the_build() -> Result {
    let profile = profile(1);
    let s = shapes_chain(&profile, true);
    let empty = s.epoch(EDGE_HORIZON) - 2;
    assert!(s.g.blocks.iter().all(|block| block.epoch != empty));
    let (error, serves) =
        refused(&profile, &s.g, Arc::new(|_: &str, _: &mut Chain, _| None)).await?;
    println!(
        "{}",
        json!({"event":"empty_epoch","epoch":empty,"refusal":error.report(),"serving":serves})
    );
    assert_eq!(
        code(&error),
        "provider_epoch_blocks_missing",
        "{}",
        error.report()
    );
    assert_eq!(error.report()["detail"], json!({"epoch": empty}));
    assert!(!serves, "the database serves");
    Ok(())
}

// ----- phase-2-invalid transactions ------------------------------------------

/// What the invalid-transaction chain's test refers to.
struct Invalids {
    g: Generated,
    /// The invalid transaction at height 3, beside 120 outputs of cNIGHT.
    wide: String,
    /// The invalid transaction whose collateral return is the newest council
    /// record.
    record: String,
    /// The invalid transaction whose collateral is the newest relevant spend
    /// below H.
    newest: String,
}

/// Mainnet profile, k 12, the edge chain's H, T and length; no relevant
/// transaction from H on. Height 1 mints 10 cNIGHT into five outputs of 2 at
/// ordinary addresses; 2: a council record at the council address; 3: 120
/// outputs of cNIGHT and, in the same block, an invalid transaction whose
/// collateral return holds 2 cNIGHT (one height with more than 100 outputs
/// of cNIGHT, read through its transactions); 10: a valid spend of a cNIGHT
/// output; 12: an invalid transaction whose collateral is the council record
/// and whose collateral return is a newer record at the council address;
/// 20: an invalid transaction whose collateral holds cNIGHT, the newest
/// relevant spend below H.
fn invalid_chain(profile: &Profile) -> Invalids {
    let ordinary = |index: u8| {
        let mut key = [0x4c; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let council = profile.assets.council.clone();
    let council_address = profile.addresses.council.clone();
    let mut s = Script::new(profile);
    let mut tx = s.tx().mint(&policy, &name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(&policy, &name, 2));
    }
    let minted = s.block(vec![tx])[0].clone();
    let tx = s.tx().mint(&council.policy, &council.name, 1).output(
        Output::to(&council_address, 2_000_000)
            .token(&council.policy, &council.name, 1)
            .inline_datum(int_datum(2_001)),
    );
    let first_record = s.block(vec![tx])[0].clone();
    let mut many = s.tx().mint(&policy, &name, 120);
    for index in 0..120_u32 {
        many = many.output(
            Output::new(ordinary((index % 5) as u8), 1_200_000 + u64::from(index))
                .token(&policy, &name, 1),
        );
    }
    let failing = s
        .tx()
        .invalid()
        .collateral(&minted, 2)
        .output(Output::new(ordinary(8), 2_000_000).token(&policy, &name, 3))
        .collateral_return(Output::new(ordinary(9), 1_400_000).token(&policy, &name, 2));
    let wide = s.block(vec![many, failing])[1].clone();
    let (mut record, mut newest) = (String::new(), String::new());
    for height in 4..=EDGE_END {
        let transaction = match height {
            10 => Some(
                s.tx()
                    .input(&minted, 1)
                    .output(Output::new(ordinary(5), 1_400_000).token(&policy, &name, 2)),
            ),
            12 => Some(
                s.tx()
                    .invalid()
                    .collateral(&first_record, 0)
                    .output(Output::new(ordinary(8), 2_000_000))
                    .collateral_return(
                        Output::to(&council_address, 1_900_000)
                            .token(&council.policy, &council.name, 1)
                            .inline_datum(int_datum(2_002)),
                    ),
            ),
            20 => Some(
                s.tx()
                    .invalid()
                    .collateral(&minted, 0)
                    .output(Output::new(ordinary(8), 2_000_000))
                    .collateral_return(
                        Output::new(ordinary(9), 1_300_000).token(&policy, &name, 2),
                    ),
            ),
            _ => None,
        };
        let hashes = s.block(transaction.into_iter().collect());
        match height {
            12 => record = hashes[0].clone(),
            20 => newest = hashes[0].clone(),
            _ => {}
        }
    }
    Invalids {
        g: s.g,
        wide,
        record,
        newest,
    }
}

/// A first run whose cNIGHT listing names a second, nonexistent output of
/// the invalid transaction at height 20 (beside its collateral return)
/// counts two candidates of it, takes it as valid without asking, and ends
/// with `rebuild_supply_mismatch`. The same command, answered honestly, has
/// one candidate of it: the validity the first run's candidates told is
/// not kept, the transaction is asked, and the build equals the conversion
/// row by row, with the transaction invalid.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_validity_the_candidates_told_is_worked_out_again() -> Result {
    let profile = profile(1);
    let chain = invalid_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &chain.g, &converted).await?;
    let listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    let invalid = chain.newest.clone();
    let on = Arc::new(AtomicBool::new(true));
    let hook = rows_hook(listing, on.clone(), move |rows| {
        if let Some(at) = rows
            .iter()
            .position(|row| row["tx_hash"] == invalid.as_str())
        {
            let mut phantom = rows[at].clone();
            phantom["output_index"] = json!(phantom["output_index"].as_u64().unwrap_or(0) + 1);
            rows.insert(at + 1, phantom);
        }
    });
    let (outcome, paths) = refused_then_continued_paths(
        &profile,
        &chain.g,
        EDGE_END,
        (hook, on),
        &converted,
        &conversion,
    )
    .await?;
    let asked = holding(&paths, &format!("/txs/{}", chain.newest));
    println!(
        "{}",
        json!({"event":"validity_worked_out_again","outcome":outcome,"asked_in_continuation":asked})
    );
    refused_then_equal(&outcome, "rebuild_supply_mismatch");
    assert!(asked > 0, "the invalid transaction was not asked");
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Phase-2-invalid transactions as the backend renders them (their
/// collateral inputs as ordinary inputs, their collateral return as their
/// one ordinary output): a return at a height with more than 100 outputs of
/// cNIGHT is found through its transaction, a return at the council address
/// is the newest council record (K5), and an invalid transaction's
/// collateral is the newest relevant spend below H (K10). The build equals
/// the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn invalid_transactions_are_read_as_the_backend_renders_them() -> Result {
    let profile = profile(1);
    let chain = invalid_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &chain.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    if let Err(error) = same(&report.verified, &conversion, "invalid") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    let client = common::connect(&rebuilt.config).await?;
    let outputs = "SELECT count(*) FROM serve.tx_out o JOIN serve.tx t ON t.id=o.tx_id \
        WHERE t.hash=$1 AND NOT t.valid_contract";
    let inputs = "SELECT count(*) FROM serve.tx_in i JOIN serve.tx t ON t.id=i.tx_in_id \
        WHERE t.hash=$1 AND NOT t.valid_contract";
    let mut found = Vec::new();
    for (sql, transaction) in [
        (outputs, &chain.wide),
        (outputs, &chain.record),
        (inputs, &chain.newest),
    ] {
        let hash = hex::decode(transaction)?;
        found.push(client.query_one(sql, &[&hash]).await?.get::<_, i64>(0));
    }
    println!(
        "{}",
        json!({"event":"invalid_transactions","return_beside_many_outputs":found[0],
            "council_record_return":found[1],"newest_spend_collateral":found[2],
            "requests":fake.paths().len(),"calls":report.calls})
    );
    assert_eq!(found, [1, 1, 1]);
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Blocks arrive and a branch replaces the provider's tip while
/// the listings are read; outputs listed on one page are spent before the
/// next one, outputs are created and spent again. The build still equals
/// the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn movement_while_listing_keeps_the_conversion() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let all = edges.g.blocks.clone();
    let start = EDGE_TARGET + K;
    let seen = Arc::new(AtomicUsize::new(0));
    let moves = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook: Hook = {
        let (seen, moves) = (seen.clone(), moves.clone());
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            let listing = path.contains("/utxos?") || path.contains("/transactions?");
            if !listing {
                return None;
            }
            let count = seen.fetch_add(1, Ordering::SeqCst) + 1;
            if count % 2 != 0 {
                return None;
            }
            let blocks = chain.blocks_mut();
            let height = blocks.last().map_or(0, |block| block.height);
            let canonical = blocks.last().map(|b| b.hash.clone())
                == all.get(height as usize - 1).map(|b| b.hash.clone());
            let mut moves = moves.lock().unwrap();
            if !canonical {
                // The branch is abandoned: the canonical blocks come back.
                blocks.truncate(blocks.len() - 2);
                blocks.extend(all[blocks.len()..height as usize].iter().cloned());
                moves.push(format!("restored {height}"));
            } else if height == start + 3 && !moves.iter().any(|m| m.starts_with("branch")) {
                let keep = blocks.len() - 2;
                let branch = generate::branch(&blocks[keep..], 77);
                blocks.truncate(keep);
                blocks.extend(branch);
                moves.push(format!("branch at {height}"));
            } else if (height as usize) < all.len() {
                blocks.push(all[height as usize].clone());
                moves.push(format!("block {}", height + 1));
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, start), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    if let Err(error) = same(&report.verified, &conversion, "movement") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    let moves = moves.lock().unwrap().clone();
    println!(
        "{}",
        json!({"event":"movement_while_listing","listing_requests":seen.load(Ordering::SeqCst),
            "moves":moves,"calls":report.calls})
    );
    assert!(moves.iter().any(|m| m.starts_with("branch")));
    assert!(moves.iter().any(|m| m.starts_with("restored")));
    assert!(moves.iter().filter(|m| m.starts_with("block")).count() >= 5);
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The last height of the moving chain.
const MOVING_END: u32 = 100;

/// Reads of an address listing that never agree before the build takes
/// their union (the build's own number of passes).
const PASSES: usize = 8;

/// What the moving chain's test refers to.
struct Moving {
    g: Generated,
    /// Height 2: five outputs at the reserve address; output 4 is never
    /// spent on the chain.
    creator: String,
    /// Another block at height 62: the chain's block 62 with one more
    /// transaction, which spends the reserve output 4. Its facts are in
    /// `g.facts`; no block of `g` holds it.
    branch: Block,
}

/// Mainnet profile, k 12, the edge chain's H and T. Heights 1 to 60 as the
/// reserve chain without its spend at 61: cNIGHT minted at 1 into five
/// outputs at ordinary addresses, five outputs at the reserve address at 2,
/// spends of reserve outputs at 35 and 50 and of a cNIGHT output at 36.
/// From 61 to `MOVING_END` every block spends the newest output at the
/// reserve address that is still unspent (first the reserve output 2) and
/// creates another there; height 65 also mints 4 cNIGHT into an output at
/// an ordinary address, height 70 also spends the cNIGHT output 2 of height
/// 1 and burns its 2 cNIGHT whole. The reserve outputs 3 and 4 stay
/// unspent; `branch` is a block 62 that spends the reserve output 4.
fn moving_chain(profile: &Profile) -> Moving {
    let ordinary = |index: u8| {
        let mut key = [0x5c; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let reserve = profile.addresses.reserve.clone();
    let mut s = Script::new(profile);
    let mut tx = s.tx().mint(&policy, &name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(&policy, &name, 2));
    }
    let minted = s.block(vec![tx])[0].clone();
    let mut tx = s.tx();
    for index in 0..5_u64 {
        tx = tx.output(Output::to(&reserve, 3_000_000 + index));
    }
    let creator = s.block(vec![tx])[0].clone();
    let mut newest = (creator.clone(), 2_u16);
    for height in 3..=MOVING_END {
        let mut transactions = Vec::new();
        match height {
            35 | 50 => transactions.push(
                s.tx()
                    .input(&creator, if height == 35 { 0 } else { 1 })
                    .output(Output::new(ordinary(9), 2_500_000)),
            ),
            36 => transactions.push(
                s.tx()
                    .input(&minted, 1)
                    .output(Output::new(ordinary(5), 1_400_000).token(&policy, &name, 2)),
            ),
            _ => {}
        }
        if height > EDGE_END {
            transactions.push(
                s.tx()
                    .input(&newest.0, newest.1)
                    .output(Output::to(&reserve, 2_000_000 + u64::from(height))),
            );
        }
        if height == 65 {
            transactions.push(
                s.tx()
                    .mint(&policy, &name, 4)
                    .output(Output::new(ordinary(6), 1_600_000).token(&policy, &name, 4)),
            );
        }
        if height == 70 {
            transactions.push(
                s.tx()
                    .input(&minted, 2)
                    .mint(&policy, &name, -2)
                    .output(Output::new(ordinary(8), 1_300_000)),
            );
        }
        let hashes = s.block(transactions);
        if height > EDGE_END {
            newest = (hashes[0].clone(), 0);
        }
    }
    let spend = s
        .tx()
        .input(&creator, 4)
        .output(Output::new(ordinary(7), 2_900_000));
    let facts = spend.facts();
    let spend = spend.build();
    s.g.facts.insert(spend.hash.clone(), facts);
    let mut branch = s.g.blocks[61].clone();
    branch.hash = hash(format!("branch {} {}", branch.hash, spend.hash).as_bytes());
    branch.transactions.push(spend);
    Moving {
        g: s.g,
        creator,
        branch,
    }
}

/// The provider's chain moves while the build reads: served through 60 at
/// first, a block joins before every answer of the reserve address's
/// listing, each moving an output at that address, so that no two of its
/// eight reads agree and the build takes their union; then a block joins
/// before every answer of a list from H on (the burn at 70 among them, after
/// every history was read). The block that joins before the second read is
/// another block 62, which also spends the reserve output 4 (X, never spent
/// on the chain): only the first read lists X. The first request after the
/// eighth read puts the chain's block 62 back (and the next block joins),
/// so no list from H on names X's spend: X is found only in the union of
/// the reads. The build equals the conversion row by row, X unspent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn movement_during_the_address_passes_and_the_lists_keeps_the_conversion() -> Result {
    let profile = profile(1);
    let moving = moving_chain(&profile);
    let g = moving.g;
    let all = g.blocks.clone();
    let listing = format!("/addresses/{}/utxos?", profile.addresses.reserve);
    let x = (moving.creator.clone(), 4_u64);
    let during_passes = Arc::new(AtomicUsize::new(0));
    let during_lists = Arc::new(AtomicUsize::new(0));
    // Whether each read of the reserve address's listing lists X.
    let lists_x = Arc::new(Mutex::new(Vec::<bool>::new()));
    let restored = Arc::new(AtomicBool::new(false));
    let hook: Hook = {
        let (listing, during_passes, during_lists, lists_x, restored) = (
            listing.clone(),
            during_passes.clone(),
            during_lists.clone(),
            lists_x.clone(),
            restored.clone(),
        );
        let branch = moving.branch.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            let next = |chain: &mut Chain| {
                let blocks = chain.blocks_mut();
                let height = blocks.last().map_or(0, |block| block.height);
                if let Some(block) = all.get(height as usize) {
                    blocks.push(block.clone());
                    return true;
                }
                false
            };
            if path.contains(&listing) {
                let read = during_passes.fetch_add(1, Ordering::SeqCst) + 1;
                if read == 2 {
                    chain.blocks_mut().push(branch.clone());
                } else {
                    next(chain);
                }
                let answer = chain.answer(path);
                let rows: Vec<serde_json::Value> =
                    serde_json::from_str(&answer.body).unwrap_or_default();
                lists_x.lock().unwrap().push(
                    rows.iter()
                        .any(|row| row["tx_hash"] == x.0.as_str() && row["output_index"] == x.1),
                );
                return Some(answer);
            }
            if during_passes.load(Ordering::SeqCst) >= PASSES
                && !restored.swap(true, Ordering::SeqCst)
            {
                // The chain's block 62 back; the next block joins, so the
                // listings are worked out again from the chain's blocks.
                let blocks = chain.blocks_mut();
                if let Some(at) = blocks.iter().position(|block| block.height == 62) {
                    blocks[at] = all[61].clone();
                }
                next(chain);
            }
            if path.contains("/transactions?") && path.contains("from=") && next(chain) {
                during_lists.fetch_add(1, Ordering::SeqCst);
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(hook)).await;
    let report = built_equal(&profile, &g, &fake, "movement during passes and lists").await?;
    let reads = fake.requests(&listing);
    let (during_passes, during_lists) = (
        during_passes.load(Ordering::SeqCst),
        during_lists.load(Ordering::SeqCst),
    );
    let lists_x = lists_x.lock().unwrap().clone();
    let served = fake
        .chain
        .lock()
        .unwrap()
        .blocks_mut()
        .last()
        .map_or(0, |block| block.height);
    println!(
        "{}",
        json!({"event":"movement_during_passes_and_lists","reserve_listings":reads,
            "blocks_during_address_passes":during_passes,"blocks_during_lists":during_lists,
            "reads_listing_x":lists_x,"restored":restored.load(Ordering::SeqCst),
            "served_through":served,"calls":report.calls})
    );
    // Eight reads of one page each, every one after a block that moved an
    // output at the address: no two agreed, so the union was taken; X is in
    // the first read only.
    assert_eq!(reads, PASSES, "reads of the reserve address's listing");
    assert_eq!(during_passes, PASSES, "blocks joined during the reads");
    assert_eq!(
        lists_x,
        [vec![true], vec![false; PASSES - 1]].concat(),
        "reads that list X"
    );
    assert!(restored.load(Ordering::SeqCst), "block 62 was not put back");
    assert!(
        during_lists >= 2,
        "blocks joined during the lists from H on"
    );
    assert!(served >= 70, "the burn at 70 did not join");
    Ok(())
}

/// One refused build of the edge chain under `hook`: the error and a
/// database that does not serve.
async fn refused(profile: &Profile, g: &Generated, hook: Hook) -> Result<(follow::Error, bool)> {
    let rebuilt = Database::new().await?;
    empty(&rebuilt, profile).await?;
    let fake = Fake::with_chain(edge_chain(profile, g, EDGE_END), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let error = build(profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("the build was not refused")?;
    let serves = serving(&rebuilt).await?;
    rebuilt.cleanup().await?;
    Ok((error, serves))
}

fn code(error: &follow::Error) -> String {
    error.report()["error"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// A listing that lacks an output (the supply proof), the lists lacking the
/// window's spend of a council-policy token of another name (the proof of
/// that unit, before the window) and a provider total that does not match
/// the asset's history (the reading) each refuse the build; the gate stays
/// closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn incomplete_answers_refuse_the_build_and_nothing_serves() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let cnight = edges.cnight.clone();
    // A row missing from the listing of an asset.
    let listing = format!("/assets/{cnight}/utxos?");
    let missing_row: Hook = Arc::new(move |path: &str, chain: &mut Chain, _| {
        if !path.contains(&listing) {
            return None;
        }
        let answer = chain.answer(path);
        let mut rows: Vec<serde_json::Value> = serde_json::from_str(&answer.body).ok()?;
        if rows.is_empty() || rows.len() >= 100 {
            return None;
        }
        rows.pop();
        Some(Behavior::json(serde_json::Value::Array(rows)))
    });
    // A transaction from H on missing from every list.
    let hidden = edges.governance_spend.clone();
    let missing_transaction: Hook = Arc::new(move |path: &str, chain: &mut Chain, _| {
        if !path.contains("/transactions?") {
            return None;
        }
        let answer = chain.answer(path);
        let rows: Vec<serde_json::Value> = serde_json::from_str(&answer.body).ok()?;
        let kept: Vec<_> = rows
            .into_iter()
            .filter(|row| row["tx_hash"] != hidden.as_str())
            .collect();
        Some(Behavior::json(serde_json::Value::Array(kept)))
    });
    // A total one unit above the outputs: the history does not add up to
    // it, so the reading refuses before the proof.
    let total = format!("/api/v0/assets/{cnight}");
    let wrong_total: Hook = Arc::new(move |path: &str, chain: &mut Chain, _| {
        if path != total {
            return None;
        }
        let mut answer: serde_json::Value = serde_json::from_str(&chain.answer(path).body).ok()?;
        let quantity: u128 = answer["quantity"].as_str()?.parse().ok()?;
        answer["quantity"] = json!((quantity + 1).to_string());
        Some(Behavior::json(answer))
    });
    let mut outcomes = Vec::new();
    for (name, hook, expected) in [
        (
            "missing_listed_output",
            missing_row,
            "rebuild_supply_mismatch",
        ),
        (
            "missing_transaction",
            missing_transaction,
            "rebuild_supply_mismatch",
        ),
        (
            "wrong_provider_total",
            wrong_total,
            "provider_mint_history_mismatch",
        ),
    ] {
        let (error, serves) = refused(&profile, &edges.g, hook).await?;
        outcomes.push(json!({"case":name,"error":error.report(),"serving":serves}));
        assert_eq!(code(&error), expected, "{name}: {}", error.report());
        assert!(!serves, "{name}: the database serves");
    }
    println!("{}", json!({"event":"refusals","outcomes":outcomes}));
    Ok(())
}

// ----- outputs relevant by their address alone -------------------------------

/// What the reserve chain's tests refer to.
struct Reserve {
    g: Generated,
    /// Height 2: five outputs at the reserve address, without tokens.
    creator: String,
    /// Height 35, in the window: spends the reserve output 0.
    spender: String,
}

/// Mainnet profile, k 12, the edge chain's H and T. Height 1 mints 10
/// cNIGHT into five outputs at ordinary addresses; 2: five outputs at the
/// reserve address without tokens, which only the address makes relevant;
/// 35: a spend of the reserve output 0; 36: a spend of a cNIGHT output (the
/// window holds a spend whatever the reserve's); 50, after T: a spend of the
/// reserve output 1; with `tip_spend`, height 61 spends the reserve output
/// 3. The other blocks are empty.
fn reserve_chain(profile: &Profile, tip_spend: bool) -> Reserve {
    reserve_chain_with(profile, tip_spend, false)
}

/// `reserve_chain`; with `collateral`, the transaction at height 35 is
/// phase-2-invalid and takes the reserve output 0 as its collateral, which
/// it consumes whole (no collateral return).
fn reserve_chain_with(profile: &Profile, tip_spend: bool, collateral: bool) -> Reserve {
    let ordinary = |index: u8| {
        let mut key = [0x3d; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let reserve = profile.addresses.reserve.clone();
    let mut s = Script::new(profile);
    let mut tx = s.tx().mint(&policy, &name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(&policy, &name, 2));
    }
    let minted = s.block(vec![tx])[0].clone();
    let mut tx = s.tx();
    for index in 0..5_u64 {
        tx = tx.output(Output::to(&reserve, 3_000_000 + index));
    }
    let creator = s.block(vec![tx])[0].clone();
    let mut spender = String::new();
    let end = if tip_spend { EDGE_END + 1 } else { EDGE_END };
    for height in 3..=end {
        let spent = match height {
            35 => Some(0),
            50 => Some(1),
            61 => Some(3),
            _ => None,
        };
        let transaction = match (height, spent) {
            (36, _) => Some(
                s.tx()
                    .input(&minted, 1)
                    .output(Output::new(ordinary(5), 1_400_000).token(&policy, &name, 2)),
            ),
            (35, Some(index)) if collateral => Some(
                s.tx()
                    .collateral(&creator, index)
                    .invalid()
                    .output(Output::new(ordinary(9), 2_500_000)),
            ),
            (_, Some(index)) => Some(
                s.tx()
                    .input(&creator, index)
                    .output(Output::new(ordinary(9), 2_500_000)),
            ),
            _ => None,
        };
        let hashes = s.block(transaction.into_iter().collect());
        if height == 35 {
            spender = hashes[0].clone();
        }
    }
    Reserve {
        g: s.g,
        creator,
        spender,
    }
}

/// `hook` while `on` is set; after, the chain answers alone.
fn while_on(on: Arc<AtomicBool>, hook: Hook) -> Hook {
    Arc::new(move |path: &str, chain: &mut Chain, now| {
        if on.load(Ordering::SeqCst) {
            hook(path, chain, now)
        } else {
            None
        }
    })
}

/// A build of `g`, served through `through`, refused under `hook` at the
/// edge chain's H and T; then `on` is cleared, which the hook reads, and
/// the same command runs again on the same database. The outcome: the
/// refusal's code and report, whether the refused database served, the
/// requests of each run, and the continued build: its code when it was
/// refused, else whether it continued the stored build, its difference
/// from `conversion` (`null` when the digests, supply and position are
/// equal) and the rows only one side holds (`harness::diff`).
async fn refused_then_continued(
    profile: &Profile,
    g: &Generated,
    through: u32,
    hook: (Hook, Arc<AtomicBool>),
    converted: &Database,
    conversion: &dsa_store::verify::Verification,
) -> Result<serde_json::Value> {
    let (outcome, _) =
        refused_then_continued_paths(profile, g, through, hook, converted, conversion).await?;
    Ok(outcome)
}

/// `refused_then_continued`, with the paths the continued build asked.
async fn refused_then_continued_paths(
    profile: &Profile,
    g: &Generated,
    through: u32,
    (hook, on): (Hook, Arc<AtomicBool>),
    converted: &Database,
    conversion: &dsa_store::verify::Verification,
) -> Result<(serde_json::Value, Vec<String>)> {
    let rebuilt = Database::new().await?;
    empty(&rebuilt, profile).await?;
    let fake = Fake::with_chain(edge_chain(profile, g, through), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let refusal = build(profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop).await;
    let first = fake.paths().len();
    let serves = serving(&rebuilt).await?;
    on.store(false, Ordering::SeqCst);
    let (_stopper, stop) = Stop::new();
    let continued = match build(profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop).await {
        Ok(report) => {
            let rows = harness::diff(&rebuilt.config, &converted.config).await?;
            let ids = descriptor_ids(profile, &rebuilt).await?;
            let differs = same(&report.verified, conversion, "continued")
                .err()
                .map(|error| error.to_string());
            json!({"code":null,"resumed":report.resumed,"differs":differs,"rows":rows,
                "descriptor_ids":ids})
        }
        Err(error) => json!({"code":code(&error),"error":error.report()}),
    };
    let paths = fake.paths().split_off(first);
    let requests = json!({"refused":first,"continued":paths.len()});
    rebuilt.cleanup().await?;
    let outcome = match refusal {
        Ok(_) => json!({"code":null,"serving":serves,"requests":requests,"continued":continued}),
        Err(error) => json!({"code":code(&error),"error":error.report(),"serving":serves,
            "requests":requests,"continued":continued}),
    };
    Ok((outcome, paths))
}

/// Paths among `paths` that contain `part`.
fn holding(paths: &[String], part: &str) -> usize {
    paths.iter().filter(|path| path.contains(part)).count()
}

/// The outcome of `refused_then_continued` is the refusal `expected` with
/// the gate closed, followed by a build that continued the stored one and
/// equals the conversion row by row.
fn refused_then_equal(outcome: &serde_json::Value, expected: &str) {
    assert_eq!(outcome["code"], expected, "{outcome}");
    assert_eq!(outcome["serving"], false, "{outcome}");
    let continued = &outcome["continued"];
    assert!(continued["code"].is_null(), "continued: {outcome}");
    assert_eq!(continued["resumed"], true, "continued: {outcome}");
    assert!(continued["differs"].is_null(), "continued: {outcome}");
    assert_eq!(continued["rows"], json!({}), "continued: {outcome}");
    assert_eq!(
        continued["descriptor_ids"],
        json!([]),
        "continued: {outcome}"
    );
}

/// Lists and answers that miss an output relevant by its address alone
/// refuse the build, and the gate stays closed: the spend in the window
/// missing from the address's list from H on (the address's own
/// derivation from its full list below H keeps the output), the creating
/// transaction missing from the address's list below H (no list places
/// the listed outputs), and the spend in the window answered 404 every time
/// it is asked. After each refusal the same command, answered honestly,
/// equals the conversion row by row: whichever answer missed the output,
/// the listings and the address's full list below H are read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn listings_that_miss_an_address_output_refuse_the_build() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, false);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &chain.g, &converted).await?;
    let list = format!("/addresses/{}/transactions?", profile.addresses.reserve);
    let without = |hidden: String, since: bool| -> Hook {
        let list = list.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if !path.contains(&list) || path.contains("from=") != since {
                return None;
            }
            let rows: Vec<serde_json::Value> =
                serde_json::from_str(&chain.answer(path).body).ok()?;
            let kept: Vec<_> = rows
                .into_iter()
                .filter(|row| row["tx_hash"] != hidden.as_str())
                .collect();
            Some(Behavior::json(serde_json::Value::Array(kept)))
        })
    };
    let unanswered: Hook = {
        let path = format!("/txs/{}/utxos", chain.spender);
        Arc::new(move |asked: &str, _: &mut Chain, _| {
            asked.ends_with(&path).then(|| Behavior::status(404))
        })
    };
    let mut outcomes = Vec::new();
    for (name, hook, expected) in [
        (
            "spend_missing_from_the_list_since_the_horizon",
            without(chain.spender.clone(), true),
            "rebuild_address_outputs_mismatch",
        ),
        (
            "creator_missing_from_the_list_below_the_horizon",
            without(chain.creator.clone(), false),
            "rebuild_listing_incomplete",
        ),
        (
            "spend_answered_404",
            unanswered,
            "provider_transaction_unknown",
        ),
    ] {
        let on = Arc::new(AtomicBool::new(true));
        let mut outcome = refused_then_continued(
            &profile,
            &chain.g,
            EDGE_END,
            (while_on(on.clone(), hook), on),
            &converted,
            &conversion,
        )
        .await?;
        outcome["case"] = json!(name);
        outcomes.push((expected, outcome));
    }
    println!(
        "{}",
        json!({"event":"address_refusals","outcomes":outcomes.iter().map(|(_, o)| o).collect::<Vec<_>>()})
    );
    for (expected, outcome) in &outcomes {
        refused_then_equal(outcome, expected);
    }
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A reserve output taken as collateral by a phase-2-invalid transaction
/// in the window, which consumes it whole: the provider answers the
/// transaction with that output as its one input, not flagged `collateral`,
/// and the address's listing at the tip leaves the output out, so the
/// build finds it only through that input. It holds the output at H and
/// equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_output_taken_as_collateral_since_the_horizon_gives_the_conversion() -> Result {
    let profile = profile(1);
    let chain = reserve_chain_with(&profile, false, true);
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END), None).await;
    built_equal(&profile, &chain.g, &fake, "collateral since the horizon").await?;
    let output = json!({"tx_hash": chain.creator, "output_index": 0});
    let (answer, listing) = {
        let mut served = fake.chain.lock().unwrap();
        let answer: serde_json::Value = serde_json::from_str(
            &served
                .answer(&format!("/api/v0/txs/{}/utxos", chain.spender))
                .body,
        )?;
        let listing: Vec<serde_json::Value> = serde_json::from_str(
            &served
                .answer(&format!(
                    "/api/v0/addresses/{}/utxos?count=100&page=1&order=asc",
                    profile.addresses.reserve
                ))
                .body,
        )?;
        (answer, listing)
    };
    println!(
        "{}",
        json!({"event":"collateral_since_the_horizon","invalid_transaction":answer,
            "reserve_listing_rows":listing.len()})
    );
    let inputs = answer["inputs"].as_array().ok_or("no inputs")?;
    assert_eq!(inputs.len(), 1, "{answer}");
    assert_eq!(
        json!({"tx_hash": inputs[0]["tx_hash"], "output_index": inputs[0]["output_index"]}),
        output,
        "{answer}"
    );
    assert_eq!(inputs[0]["collateral"], false, "{answer}");
    assert_eq!(answer["outputs"], json!([]), "{answer}");
    assert!(
        !listing.iter().any(|row| row["tx_hash"] == output["tx_hash"]
            && row["output_index"] == output["output_index"]),
        "the listing at the tip holds the output"
    );
    Ok(())
}

/// When the reserve address's two derivations differ, the refusal names
/// each differing output with what the provider said of it: which
/// derivation found it, the `consumed_by_tx` that its creating
/// transaction's answer gave and whether the address's listing shows it.
/// Four answers of the creating transaction at height 2 that contradict
/// the chain: output 0 unspent (`consumed_by_tx` null) while its spend in
/// the window is missing from the list from H on; output 3 spent by a
/// transaction of the list below H while the listing shows it; output 4
/// with other lovelace than the listing's; output 2 at an address of no
/// profile, so that the address's derivation does not hold it although the
/// address's list holds its creating transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_address_outputs_mismatch_names_what_the_provider_said() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, false);
    let creator = chain.creator.clone();
    let outputs = format!("/txs/{creator}/utxos");
    let rewritten = |index: u64, change: fn(&mut serde_json::Value, &str)| -> Hook {
        let (outputs, creator) = (outputs.clone(), creator.clone());
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if !path.ends_with(&outputs) {
                return None;
            }
            let mut answer: serde_json::Value =
                serde_json::from_str(&chain.answer(path).body).ok()?;
            for output in answer["outputs"].as_array_mut()? {
                if output["output_index"] == index {
                    change(output, &creator);
                }
            }
            Some(Behavior::json(answer))
        })
    };
    let since = format!("/addresses/{}/transactions?", profile.addresses.reserve);
    let spender = chain.spender.clone();
    let hide_spend: Hook = Arc::new(move |path: &str, chain: &mut Chain, _| {
        if !path.contains(&since) || !path.contains("from=") {
            return None;
        }
        let rows: Vec<serde_json::Value> = serde_json::from_str(&chain.answer(path).body).ok()?;
        let kept = rows
            .into_iter()
            .filter(|row| row["tx_hash"] != spender.as_str())
            .collect();
        Some(Behavior::json(serde_json::Value::Array(kept)))
    });
    let unspent_output = rewritten(0, |output, _| output["consumed_by_tx"] = json!(null));
    let both: Hook = Arc::new(move |path: &str, chain: &mut Chain, now| {
        hide_spend(path, chain, now).or_else(|| unspent_output(path, chain, now))
    });
    let point = |index: u16| format!("{creator}#{index}");
    let mut outcomes = Vec::new();
    for (name, hook, expected) in [
        (
            "unspent_in_the_history_spent_by_no_list",
            both,
            json!({"output": point(0), "found_by": "address_history", "in_address_history": true,
                "consumed_by_tx": null, "listed": false}),
        ),
        (
            "spent_below_the_horizon_in_the_history_and_listed",
            rewritten(3, |output, creator| {
                output["consumed_by_tx"] = json!(creator)
            }),
            json!({"output": point(3), "found_by": "listings", "in_address_history": true,
                "consumed_by_tx": creator.clone(), "listed": true}),
        ),
        (
            "other_lovelace_in_the_history",
            rewritten(4, |output, _| {
                output["amount"][0]["quantity"] = json!("2999999")
            }),
            json!({"output": point(4), "found_by": "both", "in_address_history": true,
                "consumed_by_tx": null, "listed": true}),
        ),
        (
            "output_at_another_address_in_the_history",
            rewritten(2, |output, _| {
                output["address"] = json!(dsa_testkit::listing::address_text(&enterprise_address(
                    1, [0x44; 28]
                )))
            }),
            json!({"output": point(2), "found_by": "listings", "in_address_history": false,
                "consumed_by_tx": null, "listed": true}),
        ),
    ] {
        let (error, serves) = refused(&profile, &chain.g, hook).await?;
        let report = error.report();
        outcomes.push(json!({"case":name,"error":report,"serving":serves}));
        assert_eq!(
            report["error"], "rebuild_address_outputs_mismatch",
            "{name}: {report}"
        );
        assert!(!serves, "{name}: the database serves");
        let detail = &report["detail"];
        assert_eq!(detail["address"], profile.addresses.reserve, "{name}");
        assert_eq!(detail["differing"], 1, "{name}: {detail}");
        assert_eq!(detail["outputs"], json!([expected]), "{name}: {detail}");
    }
    println!(
        "{}",
        json!({"event":"address_mismatch_detail","outcomes":outcomes})
    );
    Ok(())
}

/// The provider's tip block is replaced each time the build checks it
/// after the lists from H on: the address listings and the lists are read
/// again three times, and the fourth reading ends the build with
/// `provider_tip_left_chain` while nothing serves. The same command, with
/// the tip left in place, reads the address listings and the lists from H
/// on again, keeps the unit listings and the readings, and equals the
/// conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_tip_that_keeps_leaving_the_chain_refuses_until_it_stays() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, true);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &chain.g, &converted).await?;
    let replaced = Arc::new(AtomicUsize::new(0));
    let tip = format!("/blocks/{}", EDGE_END + 1);
    let hook: Hook = {
        let replaced = replaced.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if path.ends_with(&tip) {
                let salt = replaced.fetch_add(1, Ordering::SeqCst) as u64 + 1;
                let blocks = chain.blocks_mut();
                let last = blocks.pop().expect("a tip");
                blocks.push(generate::alternative(&last, salt, 0));
            }
            None
        })
    };
    let on = Arc::new(AtomicBool::new(true));
    let (outcome, paths) = refused_then_continued_paths(
        &profile,
        &chain.g,
        EDGE_END + 1,
        (while_on(on.clone(), hook), on),
        &converted,
        &conversion,
    )
    .await?;
    let replaced = replaced.load(Ordering::SeqCst);
    let cnight = profile.assets.cnight.unit();
    let (unit_listing, history) = (
        format!("/assets/{cnight}/utxos?"),
        format!("/assets/{cnight}/history?"),
    );
    let reserve = format!("/addresses/{}/utxos?", profile.addresses.reserve);
    let continued = json!({"unit_listings":holding(&paths, &unit_listing),
        "histories":holding(&paths, &history),"reserve_listings":holding(&paths, &reserve)});
    println!(
        "{}",
        json!({"event":"tip_left_chain_four_times","outcome":outcome,"tip_replaced":replaced,
            "continued_paths":continued})
    );
    refused_then_equal(&outcome, "provider_tip_left_chain");
    assert_eq!(outcome["error"]["detail"]["reads"], 4, "{outcome}");
    assert_eq!(replaced, 4, "checks of the tip");
    // The continuation reads the address listings and the lists from H on
    // again, and keeps the unit listings and the readings.
    assert_eq!(continued["unit_listings"], 0, "{continued}");
    assert_eq!(continued["histories"], 0, "{continued}");
    assert!(
        continued["reserve_listings"].as_u64() > Some(0),
        "{continued}"
    );
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// What the ten chain's tests refer to.
struct Ten {
    g: Generated,
    /// Heights 2–11: ten transactions below H that each mint cNIGHT into
    /// one output at an ordinary address, 2 cNIGHT in the first, 3 in the
    /// second, 1 in each other.
    creators: Vec<String>,
    /// Height 35, in the window: spends the first creator's output (A).
    x: String,
    /// Height 36, in the window: spends the second creator's output (B).
    y: String,
}

/// Mainnet profile, k 12, the edge chain's H and T: ten creating
/// transactions below H with one output each, so that the build asks each
/// one's validity, and X and Y in the window spending A (2 cNIGHT) and B
/// (3 cNIGHT). The other blocks are empty.
fn ten_chain(profile: &Profile) -> Ten {
    let ordinary = |index: u8| {
        let mut key = [0x4e; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let mut s = Script::new(profile);
    s.block(Vec::new());
    let mut creators = Vec::new();
    for n in 0..10_u8 {
        let amount = match n {
            0 => 2,
            1 => 3,
            _ => 1,
        };
        let tx = s.tx().mint(&policy, &name, amount).output(
            Output::new(ordinary(n), 1_500_000 + u64::from(n)).token(&policy, &name, amount),
        );
        creators.push(s.block(vec![tx])[0].clone());
    }
    let (mut x, mut y) = (String::new(), String::new());
    for height in 12..=EDGE_END {
        let spent = match height {
            35 => Some((0, 2)),
            36 => Some((1, 3)),
            _ => None,
        };
        let transaction = spent.map(|(creator, amount)| {
            s.tx().input(&creators[creator], 0).output(
                Output::new(ordinary(20 + creator as u8), 1_400_000).token(&policy, &name, amount),
            )
        });
        let hashes = s.block(transaction.into_iter().collect());
        match height {
            35 => x = hashes[0].clone(),
            36 => y = hashes[0].clone(),
            _ => {}
        }
    }
    Ten {
        g: s.g,
        creators,
        x,
        y,
    }
}

/// A hook that answers 404 for the path that ends with `path`.
fn unknown(path: String) -> Hook {
    Arc::new(move |asked: &str, _: &mut Chain, _| {
        asked.ends_with(&path).then(|| Behavior::status(404))
    })
}

/// `/txs/{hash}` of a creating transaction below H answers 404 while the
/// build asks the transactions' validity: after `fatal_after` the build
/// ends with `provider_transaction_unknown` and nothing serves. Listing
/// again does not cure an unknown transaction below H, so the build
/// discards nothing: the same command, answered honestly, asks for the
/// transaction again, reads no unit listing again and equals the
/// conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_unknown_transaction_below_the_horizon_keeps_the_listings() -> Result {
    let profile = profile(1);
    let ten = ten_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &ten.g, &converted).await?;
    let on = Arc::new(AtomicBool::new(true));
    let hook = while_on(on.clone(), unknown(format!("/txs/{}", ten.creators[4])));
    let (outcome, paths) = refused_then_continued_paths(
        &profile,
        &ten.g,
        EDGE_END,
        (hook, on),
        &converted,
        &conversion,
    )
    .await?;
    let unit_listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    let asked = holding(&paths, &format!("/txs/{}", ten.creators[4]));
    println!(
        "{}",
        json!({"event":"unknown_below_the_horizon","outcome":outcome,
            "continued_unit_listings":holding(&paths, &unit_listing),"asked_again":asked})
    );
    refused_then_equal(&outcome, "provider_transaction_unknown");
    assert_eq!(
        holding(&paths, &unit_listing),
        0,
        "the unit listings were read again"
    );
    assert!(asked > 0, "the unknown transaction was not asked again");
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// `/txs/{hash}/utxos` of X, a transaction in the window that the unit's
/// list from H on names, answers 404 while the build reads the
/// transactions from H on: after `fatal_after` the build ends with
/// `provider_transaction_unknown`. The lists from H on may have named a
/// transaction that left the chain, so the build discards the listings and
/// the lists from H on: the same command, answered honestly, reads the unit
/// listings again and equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_unknown_transaction_since_the_horizon_reads_the_listings_again() -> Result {
    let profile = profile(1);
    let ten = ten_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &ten.g, &converted).await?;
    let on = Arc::new(AtomicBool::new(true));
    let hook = while_on(on.clone(), unknown(format!("/txs/{}/utxos", ten.x)));
    let (outcome, paths) = refused_then_continued_paths(
        &profile,
        &ten.g,
        EDGE_END,
        (hook, on),
        &converted,
        &conversion,
    )
    .await?;
    let unit_listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    println!(
        "{}",
        json!({"event":"unknown_since_the_horizon","outcome":outcome,
            "continued_unit_listings":holding(&paths, &unit_listing)})
    );
    refused_then_equal(&outcome, "provider_transaction_unknown");
    assert!(
        holding(&paths, &unit_listing) > 0,
        "the unit listings were not read again"
    );
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A hook that, while `on` is set, gives the inputs A and B of X and Y each
/// other's cNIGHT amount in their `/txs/{hash}/utxos` answers: the amounts
/// at H still add up to the supply, so the proof passes, and the window's
/// conservation check of X fails.
fn swapped(profile: &Profile, ten: &Ten, on: Arc<AtomicBool>) -> Hook {
    let cnight = profile.assets.cnight.unit();
    let amounts = [
        (ten.creators[0].clone(), "3"),
        (ten.creators[1].clone(), "2"),
    ];
    let paths = [
        format!("/txs/{}/utxos", ten.x),
        format!("/txs/{}/utxos", ten.y),
    ];
    Arc::new(move |path: &str, chain: &mut Chain, _| {
        if !on.load(Ordering::SeqCst) || !paths.iter().any(|end| path.ends_with(end)) {
            return None;
        }
        let mut answer: serde_json::Value = serde_json::from_str(&chain.answer(path).body).ok()?;
        for input in answer["inputs"].as_array_mut()? {
            let Some((_, other)) = amounts
                .iter()
                .find(|(hash, _)| input["tx_hash"] == hash.as_str())
            else {
                continue;
            };
            for amount in input["amount"].as_array_mut()? {
                if amount["unit"] == cnight.as_str() {
                    amount["quantity"] = json!(other);
                }
            }
        }
        Some(Behavior::json(answer))
    })
}

/// The rows of every table of the schemas `serve` and `dsa`, by name.
async fn table_rows(database: &Database) -> Result<BTreeMap<String, i64>> {
    let client = common::connect(&database.config).await?;
    let names: Vec<String> = client
        .query(
            "SELECT n.nspname||'.'||c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE c.relkind IN ('r','p') AND n.nspname IN ('serve','dsa') ORDER BY 1",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let mut rows = BTreeMap::new();
    for name in names {
        let count: i64 = client
            .query_one(&format!("SELECT count(*) FROM {name}"), &[])
            .await?
            .get(0);
        rows.insert(name, count);
    }
    Ok(rows)
}

/// The position without its time and the four ID sequences.
async fn position_and_sequences(database: &Database) -> Result<serde_json::Value> {
    let client = common::connect(&database.config).await?;
    let position: serde_json::Value = client
        .query_one(
            "SELECT to_jsonb(p)-'updated_at' FROM dsa.position p WHERE id=1",
            &[],
        )
        .await?
        .get(0);
    let mut sequences = serde_json::Map::new();
    for table in ["multi_asset", "datum", "pool_hash", "epoch_stake"] {
        let row = client
            .query_one(
                &format!("SELECT last_value,is_called FROM dsa.{table}_id_seq"),
                &[],
            )
            .await?;
        sequences.insert(
            table.to_owned(),
            json!([row.get::<_, i64>(0), row.get::<_, bool>(1)]),
        );
    }
    Ok(json!({"position": position, "sequences": sequences}))
}

/// A build whose window a check closed (X's input A stored with B's amount,
/// so `asset_conservation` fails at X), cleared by the store: every table
/// of `serve` and `dsa` is empty but `identity`, `position` and `calls`;
/// the position and the four ID sequences are those a new build starts
/// with; the stored items are the places, validity answers, burns below H,
/// datums and request counts, and the build continues at `listing`. A
/// second clear is refused: a cleared build is not closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_cleared_build_holds_what_a_new_build_holds() -> Result {
    let profile = profile(1);
    let ten = ten_chain(&profile);
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let on = Arc::new(AtomicBool::new(true));
    let fake = Fake::with_chain(
        edge_chain(&profile, &ten.g, EDGE_END),
        Some(swapped(&profile, &ten, on)),
    )
    .await;
    let (_stopper, stop) = Stop::new();
    let error = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("the build with swapped amounts published")?;
    let mut store = connect(&rebuilt.config)().await?;
    let closed = store.building(&profile).await?;
    let before = table_rows(&rebuilt).await?;
    store.clear_building_window().await?;
    let after = table_rows(&rebuilt).await?;
    let cleared = position_and_sequences(&rebuilt).await?;
    let client = common::connect(&rebuilt.config).await?;
    let kinds: Vec<String> = client
        .query("SELECT DISTINCT kind FROM dsa_rebuild.item ORDER BY 1", &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let phase: String = client
        .query_one("SELECT phase FROM dsa_rebuild.progress WHERE id=1", &[])
        .await?
        .get(0);
    let again = store.clear_building_window().await.err();
    let fresh = Database::new().await?;
    empty(&fresh, &profile).await?;
    connect(&fresh.config)()
        .await?
        .start_building(&profile, &json!({"version": "fresh"}))
        .await?;
    let started = position_and_sequences(&fresh).await?;
    println!(
        "{}",
        json!({"event":"cleared_build","error":error.report(),"closed":format!("{closed:?}"),
            "rows_before":before,"rows_after":after,"cleared":cleared,"new_build":started,
            "kinds":kinds,"phase":phase,"second_clear":again.as_ref().map(refused_with)})
    );
    let Building::Closed { reason, .. } = closed else {
        return Err(format!("not a closed build: {closed:?}").into());
    };
    assert_eq!(reason, "asset_conservation");
    assert_eq!(code(&error), "asset_conservation", "{}", error.report());
    assert!(
        before["serve.tx_out"] > 0 && before["serve.block"] > 0,
        "{before:?}"
    );
    for (table, rows) in &after {
        if !["dsa.identity", "dsa.position", "dsa.calls"].contains(&table.as_str()) {
            assert_eq!(*rows, 0, "{table} after the clear");
        }
    }
    assert!(after["dsa.calls"] > 0, "the request counts per day went");
    assert_eq!(cleared, started, "position and sequences");
    assert!(
        kinds
            .iter()
            .all(|kind| ["position", "valid", "burn", "datum", "requests"].contains(&kind.as_str())),
        "{kinds:?}"
    );
    for kept in ["position", "valid", "requests"] {
        assert!(
            kinds.iter().any(|kind| kind == kept),
            "{kept} went: {kinds:?}"
        );
    }
    assert_eq!(phase, "listing");
    assert_eq!(
        again.as_ref().map(refused_with).as_deref(),
        Some("rebuild_not_closed")
    );
    rebuilt.cleanup().await?;
    fresh.cleanup().await
}

/// A build whose window a check closed is built again in the same database.
/// X's and Y's answers give A and B each other's amount, so the supply proof
/// passes and `asset_conservation` closes the window at X. A run of another
/// version and a run without the horizon given are refused before they
/// write (`rebuild_version_mismatch`, `rebuild_plan_mismatch`): each table's
/// rows, every stored item, the position, the progress and the service
/// state are as they were, and the service state holds the check's record
/// (its code, transaction and amounts). The same command, answered
/// honestly, clears the base and the window and equals the conversion row
/// by row; it asks no `/txs/{hash}` of the ten creating transactions (their
/// validity answers are kept) and reads no cNIGHT list below H (their places
/// are kept), and its families add up to `calls`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_window_check_failure_is_built_again_in_the_same_database() -> Result {
    let profile = profile(1);
    let ten = ten_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &ten.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let on = Arc::new(AtomicBool::new(true));
    let fake = Fake::with_chain(
        edge_chain(&profile, &ten.g, EDGE_END),
        Some(swapped(&profile, &ten, on.clone())),
    )
    .await;
    let (_stopper, stop) = Stop::new();
    let error = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("the build with swapped amounts published")?;
    assert_eq!(code(&error), "asset_conservation", "{}", error.report());
    // Another version, and the same version with other flags, refuse the
    // closed build and change nothing.
    let client = common::connect(&rebuilt.config).await?;
    let items = "SELECT kind,key,value FROM dsa_rebuild.item ORDER BY kind,key";
    let stored = |rows: Vec<tokio_postgres::Row>| {
        rows.iter()
            .map(|row| {
                (
                    row.get::<_, String>(0),
                    row.get::<_, String>(1),
                    row.get::<_, serde_json::Value>(2),
                )
            })
            .collect::<Vec<_>>()
    };
    let state = "SELECT jsonb_build_object(
        'service_state',(SELECT to_jsonb(s)-'updated_at' FROM dsa.service_state s),
        'position',(SELECT to_jsonb(p)-'updated_at' FROM dsa.position p),
        'progress',(SELECT to_jsonb(g)-'updated_at' FROM dsa_rebuild.progress g))";
    let snapshot = || async {
        Result::Ok((
            table_rows(&rebuilt).await?,
            stored(client.query(items, &[]).await?),
            client
                .query_one(state, &[])
                .await?
                .get::<_, serde_json::Value>(0),
        ))
    };
    let other_version = format!("{}+other", env!("CARGO_PKG_VERSION"));
    let set_version = "UPDATE dsa_rebuild.progress SET plan=jsonb_set(plan,'{version}',to_jsonb($1::text)) WHERE id=1";
    client.execute(set_version, &[&other_version]).await?;
    let before_version = snapshot().await?;
    let (_stopper, stop) = Stop::new();
    let version = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop).await;
    let after_version = snapshot().await?;
    client
        .execute(set_version, &[&env!("CARGO_PKG_VERSION")])
        .await?;
    let before_flags = snapshot().await?;
    let forgotten = Options {
        horizon_block: None,
        target_block: Some(EDGE_TARGET),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: 0,
        batch_items: 0,
        listing_segments: 0,
    };
    let (_stopper, stop) = Stop::new();
    let flags = build_with(&profile, &fake, &rebuilt, forgotten, stop).await;
    let after_flags = snapshot().await?;
    let check = &after_flags.2["service_state"];
    println!(
        "{}",
        json!({"event":"closed_build_refused_twice","service_state":check,
            "other_version":version.as_ref().err().map(code),"other_flags":flags.as_ref().err().map(code)})
    );
    assert_eq!(
        flags.as_ref().err().map(code).as_deref(),
        Some("rebuild_plan_mismatch")
    );
    assert_eq!(
        before_version, after_version,
        "another version changed the build"
    );
    assert_eq!(before_flags, after_flags, "other flags changed the build");
    assert_eq!(check["reason"], "asset_conservation", "{check}");
    assert_eq!(
        check["last_error"]["error"], "asset_conservation",
        "{check}"
    );
    let detail = &check["last_error"]["detail"];
    assert_eq!(detail["transaction"], ten.x.as_str(), "{check}");
    assert_eq!(
        (&detail["held"], &detail["outputs"]),
        (&json!("3"), &json!("2")),
        "{check}"
    );
    on.store(false, Ordering::SeqCst);
    let first = fake.paths().len();
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("built again: {}", error.report()))?;
    let paths = fake.paths().split_off(first);
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let ids = descriptor_ids(&profile, &rebuilt).await?;
    let validity: usize = ten
        .creators
        .iter()
        .map(|creator| {
            paths
                .iter()
                .filter(|path| path.ends_with(&format!("/txs/{creator}")))
                .count()
        })
        .sum();
    let unit_list = format!("/assets/{}/transactions?", profile.assets.cnight.unit());
    let below = paths
        .iter()
        .filter(|path| path.contains(&unit_list) && !path.contains("from="))
        .count();
    let total: u64 = report.requests.values().sum();
    println!(
        "{}",
        json!({"event":"window_check_built_again","refusal":error.report(),
            "other_version":version.as_ref().err().map(code),"rows":rows,"resumed":report.resumed,
            "continued_requests":paths.len(),"validity_asked":validity,"unit_lists_below_h":below,
            "requests":report.requests,"calls":report.calls})
    );
    assert_eq!(
        version.as_ref().err().map(code).as_deref(),
        Some("rebuild_version_mismatch")
    );
    same(&report.verified, &conversion, "built again")?;
    assert_eq!(rows, json!({}), "rows differ");
    assert_eq!(ids, json!([]), "descriptor IDs");
    assert!(report.resumed);
    assert_eq!(validity, 0, "validity answers asked again");
    assert_eq!(below, 0, "cNIGHT lists below H read again");
    assert_eq!(total as i64, report.calls, "families against calls");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The listing test's horizon and target, and the last block it serves.
const LISTING_HORIZON: u32 = 73;
const LISTING_TARGET: u32 = 80;
const LISTING_END: u32 = 95;

/// Heights 2–72 each hold one transaction that mints 25 cNIGHT into 25
/// outputs at ordinary addresses: 1,775 rows below the listing test's H,
/// which a listing in one sequence reads in more than twenty requests;
/// height 76 spends one of height 2. The other blocks are empty.
fn crowded_listing_chain(profile: &Profile) -> Generated {
    let ordinary = |index: u8| {
        let mut key = [0x5c; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let mut s = Script::new(profile);
    s.block(Vec::new());
    let mut first = String::new();
    for height in 2..=LISTING_END {
        let mut transactions = Vec::new();
        if height < LISTING_HORIZON {
            let mut tx = s.tx().mint(&policy, &name, 25);
            for n in 0..25_u8 {
                let lovelace = 1_200_000 + u64::from(height) * 100 + u64::from(n);
                tx = tx.output(Output::new(ordinary(n), lovelace).token(&policy, &name, 1));
            }
            transactions.push(tx);
        } else if height == LISTING_HORIZON + 3 {
            transactions.push(
                s.tx()
                    .input(&first, 0)
                    .output(Output::new(ordinary(30), 1_100_000).token(&policy, &name, 1)),
            );
        }
        let hashes = s.block(transactions);
        if height == 2 {
            first = hashes[0].clone();
        }
    }
    s.g
}

/// The unit listing in height segments read side by side is faster than in
/// one sequence and gives the conversion. Every cNIGHT listing request
/// answers after `DSA_REBUILD_LISTING_LATENCY_MS` (default 1,000; the
/// hosted provider's are 0.25–7 s). Two builds into new databases: one
/// sequence (each request `from` the last to H − 1), and the default
/// segments. Both
/// equal the conversion row by row; the listing phase (from `listing` to
/// `quantities` in the progress) is at least twice as fast in segments,
/// with at least two and at most the in-flight limit of requests at once,
/// and at most one more request per segment after the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_listing_in_segments_is_faster_and_gives_the_conversion() -> Result {
    let profile = profile(1);
    let g = crowded_listing_chain(&profile);
    let latency = setting("DSA_REBUILD_LISTING_LATENCY_MS", 1000);
    let converted = Database::new().await?;
    let (source, conversion) =
        conversion_at(&profile, &g, &converted, LISTING_HORIZON, LISTING_TARGET).await?;
    let listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    // The default: eight segments.
    let segmented = 8;
    let mut runs = Vec::new();
    for segments in [1, 0] {
        let hook: Hook = {
            let listing = listing.clone();
            Arc::new(move |path: &str, chain: &mut Chain, _| {
                path.contains(&listing)
                    .then(|| chain.answer(path).delayed(latency))
            })
        };
        let fake = Fake::with_chain(edge_chain(&profile, &g, LISTING_END), Some(hook)).await;
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let (progress, mut view) = watch::channel(Progress::default());
        let phases = tokio::spawn(async move {
            let (mut listing_at, mut quantities_at) = (None, None);
            while view.changed().await.is_ok() {
                let reason = view.borrow_and_update().reason.clone();
                let now = Instant::now();
                match reason.as_str() {
                    "listing" => listing_at = listing_at.or(Some(now)),
                    "quantities" => quantities_at = quantities_at.or(Some(now)),
                    _ => {}
                }
            }
            (listing_at, quantities_at)
        });
        let (_stopper, stop) = Stop::new();
        let report = rebuild::rebuild(rebuild::Context {
            profile: &profile,
            provider: fake.provider_with(|config| {
                config.idle_timeout = Duration::from_secs(30);
                config.request_timeout = Duration::from_secs(60);
            }),
            connect: connect(&rebuilt.config),
            settings: Settings {
                max_in_flight: 4,
                fatal_after: Duration::from_secs(600),
                ..Settings::default()
            },
            options: Options {
                horizon_block: Some(LISTING_HORIZON),
                target_block: Some(LISTING_TARGET),
                window_seconds: None,
                retention_seconds: DAY,
                shortest_window_seconds: 0,
                batch_items: 0,
                listing_segments: segments,
            },
            time: fake.clock.clone(),
            stop,
            progress,
        })
        .await
        .map_err(|error| format!("segments {segments}: {}", error.report()))?;
        let (listing_at, quantities_at) = phases.await?;
        let seconds = quantities_at
            .zip(listing_at)
            .map(|(end, start)| end.duration_since(start).as_secs_f64())
            .ok_or("the listing phase was not observed")?;
        same(&report.verified, &conversion, "listing in segments")?;
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        let paths: Vec<String> = fake
            .paths()
            .into_iter()
            .filter(|path| path.contains(&listing))
            .collect();
        let at_once = fake.server.state.maximum_active.load(Ordering::SeqCst);
        runs.push(
            json!({"segments":segments,"listing_seconds":seconds,"requests":paths.len(),
            "at_once":at_once,"rows":rows,"paths":paths}),
        );
        rebuilt.cleanup().await?;
    }
    let (sequence, side_by_side) = (&runs[0], &runs[1]);
    let seconds = |run: &serde_json::Value| run["listing_seconds"].as_f64().unwrap_or(0.0);
    let ratio = seconds(sequence) / seconds(side_by_side).max(f64::EPSILON);
    println!(
        "{}",
        json!({"event":"listing_in_segments","latency_ms":latency,"ratio":ratio,
            "runs":runs.iter().map(|run| json!({"segments":run["segments"],
                "listing_seconds":run["listing_seconds"],"requests":run["requests"],
                "at_once":run["at_once"]})).collect::<Vec<_>>()})
    );
    for run in &runs {
        assert_eq!(run["rows"], json!({}), "rows differ: {run}");
    }
    // One sequence: every request reads from its `from` to H − 1, each from
    // the last one's next height.
    let to = format!("&to={}", LISTING_HORIZON - 1);
    let froms: Vec<u32> = sequence["paths"]
        .as_array()
        .ok_or("paths")?
        .iter()
        .filter_map(|path| path.as_str())
        .map(|path| {
            assert!(path.ends_with(&to), "{path}");
            path.split("&from=")
                .nth(1)
                .and_then(|rest| rest.split('&').next())
                .and_then(|from| from.parse().ok())
                .unwrap_or(u32::MAX)
        })
        .collect();
    assert!(froms.len() >= 20, "{froms:?}");
    assert!(froms.windows(2).all(|pair| pair[0] < pair[1]), "{froms:?}");
    assert!(ratio >= 2.0, "segments {ratio} times as fast");
    let at_once = side_by_side["at_once"].as_u64().unwrap_or(0);
    assert!((2..=4).contains(&at_once), "{at_once} requests at once");
    let requests = |run: &serde_json::Value| run["requests"].as_u64().unwrap_or(0);
    assert!(
        requests(side_by_side) < requests(sequence) + segmented as u64,
        "{} requests against {}",
        requests(side_by_side),
        requests(sequence)
    );
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A chain whose cNIGHT outputs below the listing test's H are `counts`
/// (height, outputs minted by one transaction at that height, at ordinary
/// addresses), with `spends` (height, (creating height, output index)).
/// Returns the chain and each height's creating transaction.
fn segment_chain(
    profile: &Profile,
    counts: &[(u32, u32)],
    spends: &[(u32, (u32, u16))],
) -> (Generated, BTreeMap<u32, String>) {
    let ordinary = |index: u32| {
        let mut key = [0x3a; 28];
        key[0] = (index % 251) as u8;
        key[1] = (index / 251) as u8;
        enterprise_address(1, key)
    };
    let policy = profile.assets.cnight.policy.clone();
    let name = profile.assets.cnight.name.clone();
    let mut s = Script::new(profile);
    s.block(Vec::new());
    let mut creators: BTreeMap<u32, String> = BTreeMap::new();
    for height in 2..=LISTING_END {
        let mut transactions = Vec::new();
        if let Some((_, count)) = counts.iter().find(|(h, _)| *h == height) {
            let mut tx = s.tx().mint(&policy, &name, i128::from(*count));
            for n in 0..*count {
                let lovelace = 1_200_000 + u64::from(height) * 1_000 + u64::from(n);
                tx = tx.output(Output::new(ordinary(n), lovelace).token(&policy, &name, 1));
            }
            transactions.push(tx);
        }
        for (_, (created, index)) in spends.iter().filter(|(h, _)| *h == height) {
            let creator = creators[created].clone();
            transactions.push(
                s.tx().input(&creator, *index).output(
                    Output::new(ordinary(900 + height), 1_100_000).token(&policy, &name, 1),
                ),
            );
        }
        let hashes = s.block(transactions);
        if counts.iter().any(|(h, _)| *h == height) {
            creators.insert(height, hashes[0].clone());
        }
    }
    (s.g, creators)
}

/// The choices of a build of a segment chain: the listing test's H and T,
/// `segments` (0: the default).
fn segment_options(segments: usize) -> Options {
    Options {
        horizon_block: Some(LISTING_HORIZON),
        target_block: Some(LISTING_TARGET),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: 0,
        batch_items: 0,
        listing_segments: segments,
    }
}

/// How a built database compares with the conversion: the rows only one
/// side holds, the descriptor IDs that differ and the digests' difference
/// (`null` when equal).
async fn against_conversion(
    profile: &Profile,
    report: &Report,
    rebuilt: &Database,
    converted: &Database,
    conversion: &dsa_store::verify::Verification,
) -> Result<serde_json::Value> {
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let ids = descriptor_ids(profile, rebuilt).await?;
    let differs = same(&report.verified, conversion, "segments")
        .err()
        .map(|error| error.to_string());
    Ok(json!({"rows":rows,"ids":ids,"differs":differs}))
}

fn equals_conversion(outcome: &serde_json::Value) -> bool {
    outcome["rows"] == json!({}) && outcome["ids"] == json!([]) && outcome["differs"].is_null()
}

/// The heights read through their transactions (`from=h&to=h` on the
/// unit's transaction list).
fn crowded_heights_read(paths: &[String], unit: &str) -> Vec<u32> {
    let list = format!("/assets/{unit}/transactions?");
    let mut heights: Vec<u32> = paths
        .iter()
        .filter(|path| path.contains(&list))
        .filter_map(|path| {
            let from = path
                .split("from=")
                .nth(1)?
                .split('&')
                .next()?
                .parse::<u32>()
                .ok()?;
            let to = path
                .split("to=")
                .nth(1)?
                .split('&')
                .next()?
                .parse::<u32>()
                .ok()?;
            (from == to).then_some(from)
        })
        .collect();
    heights.sort_unstable();
    heights.dedup();
    heights
}

/// The heights of the crowded segment chain with more than 25 outputs:
/// 100 or more at the unit's first height, at the end and the start of
/// segments, in a segment's middle and at H − 1; exactly 100 at a segment's
/// end and 99 at the next segment's start.
const CROWDED: [(u32, u32); 7] = [
    (2, 120),
    (9, 120),
    (10, 120),
    (23, 130),
    (27, 100),
    (28, 99),
    (72, 120),
];

/// The crowded segment chain: 25 outputs at every other height below H,
/// and spends of crowded outputs in the window and after T.
fn crowded_segment_chain(profile: &Profile) -> Generated {
    let counts: Vec<(u32, u32)> = (2..LISTING_HORIZON)
        .map(|height| {
            let crowded = CROWDED.iter().find(|(h, _)| *h == height);
            (height, crowded.map_or(25, |(_, count)| *count))
        })
        .collect();
    segment_chain(
        profile,
        &counts,
        &[(76, (9, 5)), (85, (72, 7)), (88, (23, 3))],
    )
    .0
}

/// Heights with 100 or more outputs at the edges of segments and inside
/// them: with eight segments and with one, the build equals the conversion
/// row by row and the crowded heights are read through their transactions.
/// Then a unit whose first output is near H: three heights, two crowded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn crowded_heights_at_segment_edges_give_the_conversion() -> Result {
    let profile = profile(1);
    let unit = profile.assets.cnight.unit();
    let near = segment_chain(
        &profile,
        &[(70, 120), (71, 50), (72, 120)],
        &[(76, (70, 1)), (85, (72, 7))],
    )
    .0;
    let mut results = Vec::new();
    for (name, g, expected) in [
        (
            "edges",
            crowded_segment_chain(&profile),
            vec![2_u32, 9, 10, 23, 27, 72],
        ),
        ("near_h", near, vec![70, 72]),
    ] {
        let converted = Database::new().await?;
        let (source, conversion) =
            conversion_at(&profile, &g, &converted, LISTING_HORIZON, LISTING_TARGET).await?;
        for segments in [0_usize, 1] {
            let rebuilt = Database::new().await?;
            empty(&rebuilt, &profile).await?;
            let fake = Fake::with_chain(edge_chain(&profile, &g, LISTING_END), None).await;
            let (_stopper, stop) = Stop::new();
            let report = build_with(&profile, &fake, &rebuilt, segment_options(segments), stop)
                .await
                .map_err(|error| format!("{name} {segments}: {}", error.report()))?;
            let outcome =
                against_conversion(&profile, &report, &rebuilt, &converted, &conversion).await?;
            let paths = fake.paths();
            let heights = crowded_heights_read(&paths, &unit);
            println!(
                "{}",
                json!({"event":"crowded_segment_edges","chain":name,"segments":segments,
                    "outcome":outcome,"crowded_read":heights,"calls":report.calls})
            );
            results.push((
                name,
                segments,
                equals_conversion(&outcome),
                heights == expected,
            ));
            rebuilt.cleanup().await?;
        }
        converted.cleanup().await?;
        source.database.cleanup().await?;
    }
    for (name, segments, equal, crowded_as_expected) in results {
        assert!(equal, "{name} with {segments} segments differs");
        assert!(
            crowded_as_expected,
            "{name} with {segments}: crowded heights"
        );
    }
    Ok(())
}

/// The crowded segment chain built with the default eight segments and
/// killed in its unit listing: the build's future is dropped when the fake
/// receives the k-th `/assets/{unit}/utxos` request, with the segments'
/// cursors as the run left them, and the same command continues it. Each
/// continuation equals the conversion row by row and its families add up
/// to `calls`, and at least one kill leaves open segments. The kill at the
/// second request falls between the statement that stores the segments
/// and the first segment's step: the segments' answers are held back, so
/// the run leaves every segment open at its start. `DSA_REBUILD_SEGMENT_KILL_STEP`
/// (default 4) spaces the kill points: 1 kills at every listing request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_inside_its_segments_continues_to_the_conversion() -> Result {
    let profile = profile(1);
    let step = setting("DSA_REBUILD_SEGMENT_KILL_STEP", 4).max(1) as usize;
    let g = crowded_segment_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) =
        conversion_at(&profile, &g, &converted, LISTING_HORIZON, LISTING_TARGET).await?;
    let listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    let whole = Database::new().await?;
    empty(&whole, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, LISTING_END), None).await;
    let (_stopper, stop) = Stop::new();
    build_with(&profile, &fake, &whole, segment_options(0), stop)
        .await
        .map_err(|error| format!("whole: {}", error.report()))?;
    whole.cleanup().await?;
    let total = fake
        .paths()
        .iter()
        .filter(|path| path.contains(&listing))
        .count();
    let points: Vec<usize> = (1..=total)
        .filter(|k| *k == 1 || *k == total || (k - 2) % step == 0)
        .collect();
    let mut outcomes = Vec::new();
    for kill_at in points {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let seen = Arc::new(AtomicUsize::new(0));
        let (killer, mut killed) = watch::channel(false);
        let hook: Hook = {
            let (seen, listing) = (seen.clone(), listing.clone());
            Arc::new(move |path: &str, chain: &mut Chain, _| {
                if !path.contains(&listing) {
                    return None;
                }
                let request = seen.fetch_add(1, Ordering::SeqCst) + 1;
                if request == kill_at {
                    let _ = killer.send(true);
                }
                // At the second request the segments are stored and none
                // has stepped: their answers are held back past the kill.
                (kill_at == 2 && request >= 2).then(|| chain.answer(path).delayed(3_000))
            })
        };
        let fake = Fake::with_chain(edge_chain(&profile, &g, LISTING_END), Some(hook)).await;
        let (_stopper, stop) = Stop::new();
        let first = tokio::select! {
            result = build_with(&profile, &fake, &rebuilt, segment_options(0), stop) => Some(result.is_ok()),
            _ = killed.wait_for(|killed| *killed) => None,
        };
        let segments: (i64, i64, i64) = common::connect(&rebuilt.config)
            .await?
            .query_one(
                "SELECT count(*),count(*) FILTER (WHERE NOT (value->>'done')::boolean),
                  count(*) FILTER (WHERE NOT (value->>'done')::boolean
                   AND (value->>'from')::bigint=split_part(key,'@',2)::bigint)
                 FROM dsa_rebuild.item WHERE kind='cursor' AND key LIKE 'unit:%@%'",
                &[],
            )
            .await
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .unwrap_or((0, 0, 0));
        let open = segments.1;
        let answered_first = quiet(&fake).await;
        let recorded = recorded_requests(&rebuilt).await?;
        let (_stopper, stop) = Stop::new();
        let continued = build_with(&profile, &fake, &rebuilt, segment_options(0), stop).await;
        let (outcome, counts) = match &continued {
            Ok(report) => (
                against_conversion(&profile, report, &rebuilt, &converted, &conversion).await?,
                counted(report, recorded, fake.paths().len() - answered_first),
            ),
            Err(error) => (json!({"error": error.report()}), json!({"holds": false})),
        };
        println!(
            "{}",
            json!({"event":"killed_inside_segments","kill_at":kill_at,"of":total,
                "first_finished":first,"segments":[segments.0,segments.1,segments.2],
                "open_segments":open,"outcome":outcome,"counts":counts})
        );
        if kill_at == 2 {
            // The segments stored, every one open and at its start.
            assert!(
                segments.0 > 1 && segments == (segments.0, segments.0, segments.0),
                "kill at 2: segments {segments:?}"
            );
        }
        assert_eq!(counts["holds"], true, "kill at {kill_at}: {counts}");
        outcomes.push((kill_at, open, equals_conversion(&outcome)));
        rebuilt.cleanup().await?;
    }
    converted.cleanup().await?;
    source.database.cleanup().await?;
    assert!(
        outcomes.iter().any(|(_, open, _)| *open > 0),
        "no kill left open segments: {outcomes:?}"
    );
    for (kill_at, _, equal) in &outcomes {
        assert!(equal, "killed at listing request {kill_at}: {outcomes:?}");
    }
    Ok(())
}

/// A build killed when its segments were planned, one of whose open
/// segment cursors then lacks its end: the same command refuses with
/// `rebuild_progress_invalid` naming that cursor, before it reads the
/// segment as one height.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_segment_cursor_without_its_end_refuses_the_build() -> Result {
    let profile = profile(1);
    let g = crowded_segment_chain(&profile);
    let listing = format!("/assets/{}/utxos?", profile.assets.cnight.unit());
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let seen = Arc::new(AtomicUsize::new(0));
    let (killer, mut killed) = watch::channel(false);
    let hook: Hook = {
        let (seen, listing) = (seen.clone(), listing.clone());
        Arc::new(move |path: &str, _: &mut Chain, _| {
            if path.contains(&listing) && seen.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                let _ = killer.send(true);
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &g, LISTING_END), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    tokio::select! {
        _ = build_with(&profile, &fake, &rebuilt, segment_options(0), stop) => {
            return Err("the build ended before its second listing request".into());
        }
        _ = killed.wait_for(|killed| *killed) => {}
    }
    let client = common::connect(&rebuilt.config).await?;
    let segment: String = client
        .query_one(
            "SELECT key FROM dsa_rebuild.item WHERE kind='cursor' AND key LIKE 'unit:%@%'
             AND NOT (value->>'done')::boolean ORDER BY key DESC LIMIT 1",
            &[],
        )
        .await?
        .get(0);
    client
        .execute(
            "UPDATE dsa_rebuild.item SET value=value-'to' WHERE kind='cursor' AND key=$1",
            &[&segment],
        )
        .await?;
    let (_stopper, stop) = Stop::new();
    let refused = build_with(&profile, &fake, &rebuilt, segment_options(0), stop)
        .await
        .err()
        .ok_or("the build published")?;
    println!(
        "{}",
        json!({"event":"segment_without_end","cursor":segment,"refusal":refused.report()})
    );
    assert_eq!(
        code(&refused),
        "rebuild_progress_invalid",
        "{}",
        refused.report()
    );
    assert_eq!(refused.report()["detail"], json!({"cursor": segment}));
    assert!(!serving(&rebuilt).await?, "the database serves");
    rebuilt.cleanup().await
}

/// A tip answered 404 once and then with its block is asked again within
/// the outcome rules: it has not left the chain, so the address listings
/// and the lists from H on are not read again, and the build equals the
/// conversion. The reserve chain's tip, height 61, spends a reserve output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_tip_answered_404_once_is_asked_again() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, true);
    let tip = format!("/blocks/{}", EDGE_END + 1);
    let asked = |fake: &Fake| {
        fake.paths()
            .iter()
            .filter(|path| path.ends_with(&tip))
            .count()
    };
    let listing = format!("/addresses/{}/utxos?", profile.addresses.reserve);
    let plain = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END + 1), None).await;
    built_equal(&profile, &chain.g, &plain, "tip answered").await?;
    let answered = Arc::new(AtomicBool::new(false));
    let hook: Hook = {
        let (answered, tip) = (answered.clone(), tip.clone());
        Arc::new(move |path: &str, _: &mut Chain, _| {
            (path.ends_with(&tip) && !answered.swap(true, Ordering::SeqCst))
                .then(|| Behavior::status(404))
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END + 1), Some(hook)).await;
    let report = built_equal(&profile, &chain.g, &fake, "tip answered 404 once").await?;
    println!(
        "{}",
        json!({"event":"tip_answered_404_once","tip_asked":asked(&fake),
            "tip_asked_without_404":asked(&plain),"reserve_listings":fake.requests(&listing),
            "reserve_listings_without_404":plain.requests(&listing),"calls":report.calls})
    );
    assert!(
        answered.load(Ordering::SeqCst),
        "the tip was not answered 404"
    );
    assert!(asked(&fake) >= 2, "the tip was asked once");
    assert_eq!(asked(&fake), asked(&plain) + 1, "the tip asked again once");
    assert_eq!(
        fake.requests(&listing),
        plain.requests(&listing),
        "the address listings were read again"
    );
    Ok(())
}

/// The reserve chain's tip block, height 61, spends a reserve output; it is
/// served while the listings are read and removed for good when the lists
/// from H on begin, so `/blocks/61` answers 404 from then on. The build asks
/// it again within the outcome rules until the 404 has lasted `fatal_after`,
/// counts the tip as left, reads the address listings and the lists from H
/// on again up to the new tip and equals the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_tip_answered_404_until_fatal_after_has_left_the_chain() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, true);
    let tip = format!("/blocks/{}", EDGE_END + 1);
    let removed = Arc::new(AtomicBool::new(false));
    let hook: Hook = {
        let removed = removed.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if path.contains("/transactions?")
                && path.contains(&format!("from={EDGE_HORIZON}"))
                && !removed.swap(true, Ordering::SeqCst)
            {
                chain.blocks_mut().pop();
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END + 1), Some(hook)).await;
    let report = built_equal(&profile, &chain.g, &fake, "tip removed for good").await?;
    let asked: Vec<u64> = fake
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|(path, _)| path.ends_with(&tip))
        .map(|(_, at)| *at)
        .collect();
    let lasted = asked
        .last()
        .zip(asked.first())
        .map_or(0, |(last, first)| last - first);
    let listing = format!("/addresses/{}/utxos?", profile.addresses.reserve);
    println!(
        "{}",
        json!({"event":"tip_404_until_fatal_after","tip_asked":asked.len(),"lasted_seconds":lasted,
            "reserve_listings":fake.requests(&listing),"calls":report.calls})
    );
    assert!(removed.load(Ordering::SeqCst), "the tip was not removed");
    assert!(lasted >= 600, "the 404 was asked again for {lasted} s only");
    // Two passes that agree before the tip left the chain, two after.
    assert!(
        fake.requests(&listing) >= 4,
        "the address listings were not read again"
    );
    Ok(())
}

/// A tip block that spends an output relevant by its address alone is
/// served while the listings are read and replaced for good when the lists
/// from H on begin: the address listing did not show the output, which was
/// spent when it was read, and no list names the spend. The tip the lists were read up to has left the
/// chain, the address listings and the lists from H on are read again, and
/// the build equals the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_spend_that_leaves_the_chain_while_listing_gives_the_conversion() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, true);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &chain.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let replaced = Arc::new(AtomicUsize::new(0));
    let hook: Hook = {
        let replaced = replaced.clone();
        Arc::new(move |path: &str, chain: &mut Chain, _| {
            if path.contains("/transactions?")
                && path.contains("from=33")
                && replaced.fetch_add(1, Ordering::SeqCst) == 0
            {
                let blocks = chain.blocks_mut();
                let tip = blocks.pop().expect("a tip");
                blocks.push(generate::alternative(&tip, 7, 0));
            }
            None
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END + 1), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    if let Err(error) = same(&report.verified, &conversion, "tip spend left the chain") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    let listings = fake.requests(&format!(
        "/addresses/{}/utxos?count=100&page=1",
        profile.addresses.reserve
    ));
    println!(
        "{}",
        json!({"event":"tip_spend_left_the_chain","reserve_listings":listings,
            "tip_checks":fake.requests("/blocks/61"),"calls":report.calls})
    );
    assert!(
        replaced.load(Ordering::SeqCst) > 0,
        "the tip was not replaced"
    );
    // Two passes that agree, then two more after the tip left the chain.
    assert!(listings >= 4, "the reserve address was not listed again");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A listing that lacks a cNIGHT output refuses the build in its proof; the
/// same command, now answered honestly, reads the listings, the readings of
/// the units and the lists from H on again, keeps the places and validity
/// answers below H, and publishes the conversion's digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_refused_proof_is_read_again_by_the_same_command() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let listing = format!("/assets/{}/utxos?", edges.cnight);
    let cut = Arc::new(AtomicBool::new(true));
    let hook = rows_hook(listing.clone(), cut.clone(), |rows| {
        if !rows.is_empty() && rows.len() < 100 {
            rows.pop();
        }
    });
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    let error = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("a listing without an output was published")?;
    assert_eq!(
        code(&error),
        "rebuild_supply_mismatch",
        "{}",
        error.report()
    );
    assert!(!serving(&rebuilt).await?, "the database serves");
    let first = fake.paths();
    cut.store(false, Ordering::SeqCst);
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    same(&report.verified, &conversion, "read again")?;
    let second: Vec<String> = fake.paths()[first.len()..].to_vec();
    let count = |part: &str, paths: &[String]| paths.iter().filter(|p| p.contains(part)).count();
    // A list below H read for places: `to` below H without `from`.
    let below = format!("&to={}", EDGE_HORIZON - 1);
    let places = |paths: &[String]| {
        paths
            .iter()
            .filter(|p| p.contains("/transactions?") && p.contains(&below) && !p.contains("from="))
            .count()
    };
    // `/txs/{hash}` without `/utxos`: places and validity of single transactions.
    let single = |paths: &[String]| {
        paths
            .iter()
            .filter(|p| p.contains("/api/v0/txs/") && !p.ends_with("/utxos"))
            .count()
    };
    // The address listings, the lists from H on, and the provider's tip
    // those lists are read up to, asked before the first of them.
    let addresses = |paths: &[String]| {
        paths
            .iter()
            .filter(|p| p.contains("/addresses/") && p.contains("/utxos?"))
            .count()
    };
    let from_horizon = format!("from={EDGE_HORIZON}&");
    let since = |paths: &[String]| {
        paths
            .iter()
            .filter(|p| p.contains("/transactions?") && p.contains(&from_horizon))
            .count()
    };
    let tip_before_lists = |paths: &[String]| {
        paths
            .iter()
            .position(|p| p.contains("/transactions?") && p.contains(&from_horizon))
            .is_some_and(|at| paths[..at].iter().any(|p| p.ends_with("/blocks/latest")))
    };
    let outcome = json!({"refusal":error.report(),"resumed":report.resumed,
        "first_run":{"requests":first.len(),"listing":count(&listing, &first),
            "histories":count("/history?", &first),"lists_below_h":places(&first),"single_transactions":single(&first),
            "address_listings":addresses(&first),"lists_from_h":since(&first),"tip_before_lists":tip_before_lists(&first)},
        "second_run":{"requests":second.len(),"listing":count(&listing, &second),
            "histories":count("/history?", &second),"lists_below_h":places(&second),"single_transactions":single(&second),
            "address_listings":addresses(&second),"lists_from_h":since(&second),"tip_before_lists":tip_before_lists(&second)}});
    println!("{}", json!({"event":"read_again","outcome":outcome}));
    assert!(report.resumed);
    assert!(
        count(&listing, &second) > 0,
        "the listing was not read again"
    );
    assert!(
        count("/history?", &second) > 0,
        "the readings were not read again"
    );
    assert!(
        addresses(&second) >= 2 * profile.addresses.iter().count(),
        "the address listings were not read again: {outcome}"
    );
    assert_eq!(
        since(&second),
        since(&first),
        "the lists from H on were not read again: {outcome}"
    );
    assert!(
        tip_before_lists(&second),
        "the tip was not read again before the lists: {outcome}"
    );
    assert_eq!(places(&second), 0, "the places below H were read again");
    // Only the first mints of the fixed units are asked again: the
    // validity answers are kept.
    assert!(
        single(&second) <= dsa_chain::assets::fixed_units(&profile).len(),
        "validity was read again: {outcome}"
    );
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Mainnet profile, k 12, sixty blocks two hours apart. Height 1 mints 10
/// cNIGHT into five outputs at ordinary addresses; heights 10 and 40 each
/// spend one of them into a new cNIGHT output.
fn slow_chain(profile: &Profile) -> Generated {
    slow_chain_to(profile, EDGE_END)
}

/// [`slow_chain`] through height `end`.
fn slow_chain_to(profile: &Profile, end: u32) -> Generated {
    let ordinary = |index: u8| {
        let mut key = [0x6e; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let mut s = Script::with_step(profile, 7_200);
    let mut tx = s.tx().mint(&cnight.policy, &cnight.name, 10);
    for index in 0..5_u8 {
        tx = tx.output(Output::new(ordinary(index), 1_500_000).token(
            &cnight.policy,
            &cnight.name,
            2,
        ));
    }
    let minted = s.block(vec![tx])[0].clone();
    for height in 2..=end {
        let transaction = matches!(height, 10 | 40).then(|| {
            s.tx()
                .input(&minted, (height / 10) as u16)
                .output(Output::new(ordinary(5), 1_400_000).token(&cnight.policy, &cnight.name, 2))
        });
        s.block(transaction.into_iter().collect());
    }
    s.g
}

/// The command as an operator types it, without a position: the target is
/// the provider's tip less k (60 − 12 = 48) and the horizon the newest block
/// at or before the target's time less the retention of one day (twelve
/// blocks of two hours: 36). The build equals a conversion at those
/// positions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_without_positions_takes_them_from_the_provider() -> Result {
    let profile = profile(1);
    let g = slow_chain(&profile);
    let (horizon, target) = (36, EDGE_END - K);
    let converted = Database::new().await?;
    let (source, conversion) = conversion_at(&profile, &g, &converted, horizon, target).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let options = Options {
        horizon_block: None,
        target_block: None,
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: DAY,
        batch_items: 0,
        listing_segments: 0,
    };
    let report = build_with(&profile, &fake, &rebuilt, options, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    println!(
        "{}",
        json!({"event":"positions_from_the_provider","plan":report.plan,"calls":report.calls})
    );
    assert_eq!((report.plan.horizon, report.plan.target), (horizon, target));
    if let Err(error) = same(&report.verified, &conversion, "positions from the provider") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Preview's security parameter of 432 places and keeps the positions. A
/// build without positions on the unmodified Preview profile, from a
/// provider whose tip is 480 (blocks two hours apart), takes the target
/// 480 − 432 = 48 and the horizon 36 (the newest block at or before the
/// target's time less one day), keeps the 432 headers above the target, and
/// equals a conversion at those positions. Followed to the target 58 of the
/// tip 490, the tip stays 432 blocks above the target and the store equals
/// a conversion again; with the provider's tip at 495 the follower reports
/// 495 − 432 − 58 = 5 blocks remaining.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_preview_build_and_its_follower_keep_k_432() -> Result {
    let profile = Profile::load("preview")?;
    let k = profile.cardano.security_parameter;
    assert_eq!(k, 432);
    let (tip, later) = (480, 490);
    let g = slow_chain_to(&profile, later + 5);
    let (horizon, target) = (36, tip - k);
    let history = derive(&profile, &g).await?;
    let mut source = Source::new().await?;
    let headers = (1..=target + k)
        .map(|height| header(g.block(height).unwrap()))
        .collect::<Vec<_>>();
    source.start(&g, &history, target, &headers).await?;
    let converted = Database::new().await?;
    let conversion = convert(&converted, &source.database, &profile, horizon, DAY).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, tip), None).await;
    let (_stopper, stop) = Stop::new();
    let options = Options {
        horizon_block: None,
        target_block: None,
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: DAY,
        batch_items: 0,
        listing_segments: 0,
    };
    let report = build_with(&profile, &fake, &rebuilt, options, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    assert_eq!((report.plan.horizon, report.plan.target), (horizon, target));
    let mut store = dsa_store::Store::connect(rebuilt.config.clone(), None).await?;
    let above = store.headers_above(target).await.map_err(harness::named)?;
    assert_eq!(
        (above.len(), above.last().map(|row| row.height)),
        (k as usize, Some(tip)),
        "the headers above the built target"
    );
    if let Err(error) = same(&report.verified, &conversion, "a Preview build") {
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        return Err(format!("{error}; rows {rows}").into());
    }
    fake.serve(support::served(&g, later + 5));
    let (_stopper, stop) = Stop::new();
    let (progress, view) = watch::channel(Progress::default());
    tokio::time::timeout(
        Duration::from_secs(300),
        follow::follow(support::context(
            &profile,
            &fake,
            &rebuilt.config,
            support::until(later - k),
            stop,
            progress,
        )),
    )
    .await
    .map_err(|_| "the follower did not reach the target 432 below the tip")?
    .map_err(|error| error.report().to_string())?;
    assert_eq!(
        (view.borrow().target, view.borrow().blocks_remaining),
        (Some(later - k), Some(5)),
        "the follower's target and the blocks it reports remaining"
    );
    let state = store.follow_state(&profile).await.map_err(harness::named)?;
    let above = store
        .headers_above(state.target.height)
        .await
        .map_err(harness::named)?;
    assert_eq!(
        (
            state.target.height,
            above.len(),
            above.last().map(|row| row.height)
        ),
        (later - k, k as usize, Some(later)),
        "the followed target and the headers above it"
    );
    let headers = (source.through + 1..=state.target.height)
        .map(|height| header(g.block(height).unwrap()))
        .chain(above)
        .collect::<Vec<_>>();
    source
        .extend(&g, &history, state.target.height, &headers)
        .await?;
    let conversion = convert(
        &converted,
        &source.database,
        &profile,
        state.horizon.height,
        DAY,
    )
    .await?;
    let verified = store.verify(&profile).await.map_err(harness::named)?;
    same(&verified, &conversion, "a Preview build followed")?;
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// `--window-seconds` below the retention, without a position: the target is
/// 48 as above; the horizon is the newest block at or before the target's
/// time less 90,000 seconds (twelve and a half blocks of two hours: 35, not
/// 36, the oldest at or after it), and the plan and the database's origin
/// hold the window as the chain time from 35 to 48, 93,600 seconds. The
/// build equals a conversion at those positions with the build's retention
/// of two days.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_window_below_the_retention_starts_at_the_newest_block_before_it() -> Result {
    let profile = profile(1);
    let g = slow_chain(&profile);
    let (horizon, target) = (35, EDGE_END - K);
    let converted = Database::new().await?;
    let (source, conversion) =
        conversion_with(&profile, &g, &converted, (horizon, target), 2 * DAY).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let options = Options {
        horizon_block: None,
        target_block: None,
        window_seconds: Some(90_000),
        retention_seconds: 2 * DAY,
        shortest_window_seconds: DAY,
        batch_items: 0,
        listing_segments: 0,
    };
    let report = build_with(&profile, &fake, &rebuilt, options, stop)
        .await
        .map_err(|error| error.report().to_string())?;
    let origin: serde_json::Value = common::connect(&rebuilt.config)
        .await?
        .query_one("SELECT origin FROM dsa.identity WHERE id=1", &[])
        .await?
        .get(0);
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let ids = descriptor_ids(&profile, &rebuilt).await?;
    println!(
        "{}",
        json!({"event":"window_below_the_retention","plan":report.plan,"origin":origin,
            "rows":rows,"descriptor_ids":ids,"calls":report.calls})
    );
    assert_eq!((report.plan.horizon, report.plan.target), (horizon, target));
    assert_eq!(report.plan.window_seconds, 93_600, "the stored window");
    assert_eq!(origin["window_seconds"], 93_600, "the origin's window");
    same(
        &report.verified,
        &conversion,
        "a window below the retention",
    )
    .map_err(|error| format!("{error}; rows {rows}"))?;
    assert_eq!(rows, json!({}), "rows differ");
    assert_eq!(ids, json!([]), "descriptor IDs");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Positions a build refuses before it changes the database: a target above
/// the provider's tip less k, a window shorter than a day or longer than the
/// retention, a horizon of 0 or above the target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn positions_out_of_range_refuse_the_build_before_it_starts() -> Result {
    let profile = profile(1);
    let g = slow_chain(&profile);
    let options = |horizon, target, window| Options {
        horizon_block: horizon,
        target_block: target,
        window_seconds: window,
        retention_seconds: 2 * DAY,
        shortest_window_seconds: DAY,
        batch_items: 0,
        listing_segments: 0,
    };
    let mut outcomes = Vec::new();
    for (name, choices, expected) in [
        (
            "target above the provider's tip less k",
            options(None, Some(EDGE_END - K + 1), None),
            "target_above_provider_final",
        ),
        (
            "window shorter than a day",
            options(None, None, Some(DAY - 1)),
            "invalid_window",
        ),
        (
            "window longer than the retention",
            options(None, None, Some(2 * DAY + 1)),
            "invalid_window",
        ),
        (
            "horizon 0",
            options(Some(0), Some(40), None),
            "invalid_horizon",
        ),
        (
            "horizon above the target",
            options(Some(41), Some(40), None),
            "invalid_horizon",
        ),
    ] {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
        let (_stopper, stop) = Stop::new();
        let error = build_with(&profile, &fake, &rebuilt, choices, stop)
            .await
            .err()
            .ok_or_else(|| format!("{name}: the build ran"))?;
        let blank: bool = common::connect(&rebuilt.config)
            .await?
            .query_one(
                "SELECT to_regclass('dsa.identity') IS NULL AND to_regnamespace('dsa_rebuild') IS NULL",
                &[],
            )
            .await?
            .get(0);
        outcomes.push(json!({"case":name,"error":error.report(),"blank":blank}));
        assert_eq!(code(&error), expected, "{name}: {}", error.report());
        assert!(blank, "{name}: the build changed the database");
        rebuilt.cleanup().await?;
    }
    println!(
        "{}",
        json!({"event":"positions_refused","outcomes":outcomes})
    );
    Ok(())
}

/// Facts the provider must have and denies refuse the build, and the gate
/// stays closed: a unit of the network's table of fixed descriptors (every
/// request about the permissioned-candidates unit answered 404), the
/// parameters of epoch(H) − 2, and the blocks of the epochs whose newest
/// block the build keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn facts_the_provider_denies_refuse_the_build() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let permissioned = format!("/assets/{}", profile.assets.permissioned_candidates.unit());
    let unknown_unit: Hook = Arc::new(move |path: &str, _: &mut Chain, _| {
        path.contains(&permissioned).then(|| Behavior::status(404))
    });
    let horizon_epoch = edges
        .g
        .block(EDGE_HORIZON)
        .map(|block| block.epoch)
        .ok_or("no horizon block")?;
    let parameters = format!("/epochs/{}/parameters", horizon_epoch - 2);
    let no_parameters: Hook = Arc::new(move |path: &str, _: &mut Chain, _| {
        path.ends_with(&parameters).then(|| Behavior::status(404))
    });
    let no_blocks: Hook = Arc::new(move |path: &str, _: &mut Chain, _| {
        (path.contains("/epochs/") && path.contains("/blocks?")).then(|| Behavior::json(json!([])))
    });
    let mut outcomes = Vec::new();
    for (name, hook, expected) in [
        ("fixed unit unknown", unknown_unit, "provider_unit_unknown"),
        (
            "parameters of epoch(H) - 2 missing",
            no_parameters,
            "provider_epoch_parameters_missing",
        ),
        (
            "epochs without blocks",
            no_blocks,
            "provider_epoch_blocks_missing",
        ),
    ] {
        let outcome = match refused(&profile, &edges.g, hook).await {
            Ok((error, serves)) => {
                json!({"case":name,"code":code(&error),"error":error.report(),"serving":serves})
            }
            Err(error) => json!({"case":name,"code":null,"failure":error.to_string()}),
        };
        outcomes.push((expected, outcome));
    }
    println!(
        "{}",
        json!({"event":"denied_facts","outcomes":outcomes.iter().map(|(_, o)| o).collect::<Vec<_>>()})
    );
    for (expected, outcome) in &outcomes {
        assert_eq!(outcome["code"], *expected, "{outcome}");
        assert_eq!(outcome["serving"], false, "{outcome}");
    }
    Ok(())
}

/// The request counts a build in `database` stored, by key.
async fn stored_requests(database: &Database) -> Result<Vec<(String, serde_json::Value)>> {
    Ok(common::connect(&database.config)
        .await?
        .query(
            "SELECT key,value FROM dsa_rebuild.item WHERE kind='requests' ORDER BY key",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect())
}

/// The service state row a build in `database` stored.
async fn stored_service_state(database: &Database) -> Result<serde_json::Value> {
    Ok(common::connect(&database.config)
        .await?
        .query_one(
            "SELECT to_jsonb(s) FROM dsa.service_state s WHERE id=1",
            &[],
        )
        .await?
        .get(0))
}

/// A build stopped in its window continues only with the choices it began
/// with and by the version that began it: another version is
/// `rebuild_version_mismatch` and leaves the build's stored request counts
/// and its stored service state as they are; another retention, window or
/// horizon is
/// `rebuild_plan_mismatch`. Continued with the same choices it equals
/// the conversion, and its report holds the real window, the base's counts
/// and the requests of the whole build by family, which add up to `calls`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_stopped_build_continues_only_as_it_began() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), None).await;
    let choices = |retention: i64, window: Option<i64>, horizon: u32| Options {
        horizon_block: Some(horizon),
        target_block: Some(EDGE_TARGET),
        window_seconds: window,
        retention_seconds: retention,
        shortest_window_seconds: 0,
        batch_items: 0,
        listing_segments: 0,
    };
    let (stopper, stop) = Stop::new();
    let run = build_with(
        &profile,
        &fake,
        &rebuilt,
        choices(DAY, None, EDGE_HORIZON),
        stop,
    );
    let stopping = async {
        let mut from = None;
        loop {
            let answered = fake.paths().len();
            if from.is_none() && stored_phase(&rebuilt).await.as_deref() == Some("window") {
                from = Some(answered);
            }
            if from.is_some_and(|from| answered >= from + 5) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = stopper.send(true);
    };
    let (result, ()) = tokio::join!(run, stopping);
    assert_eq!(
        code(&result.err().ok_or("the stopped build published")?),
        "stop_requested"
    );
    // Another version refuses the build and changes none of its stored
    // request counts and not its stored service state.
    let client = common::connect(&rebuilt.config).await?;
    let other_version = format!("{}+other", env!("CARGO_PKG_VERSION"));
    client
        .execute(
            "UPDATE dsa_rebuild.progress SET plan=jsonb_set(plan,'{version}',to_jsonb($1::text)) WHERE id=1",
            &[&other_version],
        )
        .await?;
    let before_version = stored_requests(&rebuilt).await?;
    let state_before_version = stored_service_state(&rebuilt).await?;
    let (_stopper, stop) = Stop::new();
    let outcome = match build_with(
        &profile,
        &fake,
        &rebuilt,
        choices(DAY, None, EDGE_HORIZON),
        stop,
    )
    .await
    {
        Ok(_) => json!({"case":"version","code":null}),
        Err(error) => json!({"case":"version","code":code(&error),"error":error.report()}),
    };
    let after_version = stored_requests(&rebuilt).await?;
    let state_after_version = stored_service_state(&rebuilt).await?;
    let mut outcomes = vec![("rebuild_version_mismatch", outcome)];
    client
        .execute(
            "UPDATE dsa_rebuild.progress SET plan=jsonb_set(plan,'{version}',to_jsonb($1::text)) WHERE id=1",
            &[&env!("CARGO_PKG_VERSION")],
        )
        .await?;
    for (name, other, expected) in [
        (
            "retention",
            choices(2 * DAY, None, EDGE_HORIZON),
            "rebuild_plan_mismatch",
        ),
        (
            "window",
            choices(DAY, Some(DAY), EDGE_HORIZON),
            "rebuild_plan_mismatch",
        ),
        (
            "horizon",
            choices(DAY, None, EDGE_HORIZON + 1),
            "rebuild_plan_mismatch",
        ),
    ] {
        let (_stopper, stop) = Stop::new();
        let outcome = match build_with(&profile, &fake, &rebuilt, other, stop).await {
            Ok(_) => json!({"case":name,"code":null}),
            Err(error) => json!({"case":name,"code":code(&error),"error":error.report()}),
        };
        outcomes.push((expected, outcome));
    }
    let (_stopper, stop) = Stop::new();
    let report = build_with(
        &profile,
        &fake,
        &rebuilt,
        choices(DAY, None, EDGE_HORIZON),
        stop,
    )
    .await
    .map_err(|error| format!("continued: {}", error.report()))?;
    same(&report.verified, &conversion, "continued as it began")?;
    let time = |height: u32| edges.g.block(height).map(|block| block.time).unwrap_or(0);
    let window = (time(EDGE_TARGET) - time(EDGE_HORIZON)) as i64;
    let requests: u64 = report.requests.values().sum();
    println!(
        "{}",
        json!({"event":"continued_as_it_began","refused":outcomes.iter().map(|(_, o)| o).collect::<Vec<_>>(),
            "window_seconds":report.plan.window_seconds,"counts":report.counts,
            "requests":report.requests,"requests_total":requests,"calls":report.calls,
            "answered":fake.paths().len(),
            "stored_requests":{"before_other_version":format!("{before_version:?}"),
                "after_other_version":format!("{after_version:?}")}})
    );
    for (expected, outcome) in &outcomes {
        assert_eq!(outcome["code"], *expected, "{outcome}");
    }
    assert!(
        before_version.iter().any(|(key, _)| key == "run"),
        "the stopped run recorded no requests"
    );
    assert_eq!(
        before_version, after_version,
        "another version changed the stored request counts"
    );
    assert_eq!(
        state_before_version, state_after_version,
        "another version changed the stored service state"
    );
    assert!(report.resumed);
    assert_eq!(report.plan.window_seconds, window, "the real window");
    assert!(
        report.counts["unspent_at_horizon"]
            .as_u64()
            .is_some_and(|n| n > 0),
        "counts {}",
        report.counts
    );
    assert_eq!(
        requests as i64, report.calls,
        "requests by family against those sent"
    );
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A build killed in its window after the follower stored the requests
/// per day of an update (its future dropped: no error path runs, so the
/// run's families are those of its last record before the window). The
/// same command folds what the earlier run recorded and its families do
/// not hold into the family `unrecorded`: exactly the gap between the
/// larger of the recorded total and the requests per day and the stored
/// families. Its `calls` is that recorded total plus the requests it sent,
/// and its families add up to `calls`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_in_its_window_counts_what_it_recorded() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    // Slow stake reads keep the build in its window after its update.
    let hook: Hook = Arc::new(|path: &str, chain: &mut Chain, _| {
        path.contains("/pools")
            .then(|| chain.answer(path).delayed(300))
    });
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), Some(hook)).await;
    let client = common::connect(&rebuilt.config).await?;
    let updated = async {
        loop {
            let target: Option<i32> = client
                .query_one(
                    "SELECT target_height::integer FROM dsa.position WHERE id=1",
                    &[],
                )
                .await
                .ok()
                .and_then(|row| row.get(0));
            if target.is_some_and(|target| target >= EDGE_HORIZON as i32) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let (_stopper, stop) = Stop::new();
    let options = Options {
        horizon_block: Some(EDGE_HORIZON),
        target_block: Some(EDGE_TARGET),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: 0,
        batch_items: 0,
        listing_segments: 0,
    };
    tokio::select! {
        _ = build_with(&profile, &fake, &rebuilt, options.clone(), stop) => {
            return Err("the build ended before it was killed".into());
        }
        () = updated => {}
    }
    // The dropped run's stake read runs in a task of its own and may still
    // ask: wait until the provider has had no request for a second, as a
    // killed process sends none.
    let mut answered = fake.paths().len();
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = fake.paths().len();
        if now == answered {
            break;
        }
        answered = now;
    }
    let progress: i64 = client
        .query_one("SELECT calls FROM dsa_rebuild.progress WHERE id=1", &[])
        .await?
        .get(0);
    let per_day: i64 = client
        .query_one(
            "SELECT coalesce(sum(requests),0)::bigint FROM dsa.calls",
            &[],
        )
        .await?
        .get(0);
    let families: u64 = stored_requests(&rebuilt)
        .await?
        .iter()
        .flat_map(|(_, counts)| counts.as_object().cloned().unwrap_or_default())
        .filter_map(|(_, count)| count.as_u64())
        .sum();
    let recorded = progress.max(per_day);
    let gap = u64::try_from(recorded)? - families;
    let first = fake.paths().len();
    let (_stopper, stop) = Stop::new();
    let report = build_with(&profile, &fake, &rebuilt, options, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    let sent = fake.paths().len() - first;
    let total: u64 = report.requests.values().sum();
    println!(
        "{}",
        json!({"event":"killed_in_window","progress_calls":progress,"per_day":per_day,
            "families":families,"gap":gap,"continued_sent":sent,"calls":report.calls,
            "requests":report.requests,"answered":fake.paths().len()})
    );
    same(&report.verified, &conversion, "killed in its window")?;
    assert!(gap > 0, "no request recorded beyond the families");
    assert_eq!(
        report.requests.get("unrecorded"),
        Some(&gap),
        "{:?}",
        report.requests
    );
    assert_eq!(
        report.calls,
        recorded + sent as i64,
        "calls against what was recorded and sent"
    );
    assert_eq!(total as i64, report.calls, "families against calls");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The endpoint family a request path is counted in by the client.
fn family_of(path: &str) -> &'static str {
    let path = path.split('?').next().unwrap_or(path);
    let path = path.split_once("/v0/").map_or(path, |(_, rest)| rest);
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match parts.as_slice() {
        ["assets", "policy", ..] | ["assets", _, "utxos" | "transactions"] | ["addresses", ..] => {
            "listings"
        }
        ["assets", ..] => "assets",
        ["blocks", _, "txs", "cbor"] => "transactions",
        ["blocks", ..] => "headers",
        ["txs", _, "utxos"] => "outputs",
        ["txs", _, "metadata"] => "metadata",
        ["txs", ..] => "transactions",
        ["scripts", "datum", ..] => "datums",
        ["epochs", ..] => "epochs",
        ["pools", ..] => "pools",
        ["genesis"] => "genesis",
        _ => "unknown",
    }
}

/// The requests of a build by family are those the provider received: four
/// requests in flight at ten a second, the reserve address's list below H
/// shorter than one page (the pages asked with page 1 are dropped when it
/// ends, sent or not) and one 429 with `retry-after: 1` that every request
/// in flight waits out. Each family of the report equals the fake's tally of
/// the paths it received, and the families add up to `calls`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn requests_by_family_are_those_the_provider_received() -> Result {
    let profile = profile(1);
    let chain = reserve_chain(&profile, false);
    let limited = Arc::new(AtomicBool::new(false));
    let hook: Hook = {
        let limited = limited.clone();
        Arc::new(move |path: &str, _: &mut Chain, _| {
            (path.contains("/txs/") && !limited.swap(true, Ordering::SeqCst))
                .then(|| Behavior::status(429).retry_after("1"))
        })
    };
    let fake = Fake::with_chain(edge_chain(&profile, &chain.g, EDGE_END), Some(hook)).await;
    let report = built_equal(&profile, &chain.g, &fake, "requests by family").await?;
    let mut received: BTreeMap<String, u64> = BTreeMap::new();
    for path in fake.paths() {
        *received.entry(family_of(&path).to_owned()).or_default() += 1;
    }
    let list = format!("/addresses/{}/transactions?", profile.addresses.reserve);
    println!(
        "{}",
        json!({"event":"requests_by_family","report":report.requests,"received":received,
            "calls":report.calls,"reserve_list_pages":fake.requests(&list)})
    );
    assert!(limited.load(Ordering::SeqCst), "no request was refused");
    assert_eq!(
        report.requests, received,
        "families against the paths received"
    );
    let total: u64 = report.requests.values().sum();
    assert_eq!(total as i64, report.calls, "families against calls");
    Ok(())
}

/// The window of a given horizon is the chain time from it to the target:
/// stored as such, refused below the shortest, and allowed above the
/// retention. Without a horizon, a chain younger than the window is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn the_window_of_a_build_is_its_chain_time() -> Result {
    let profile = profile(1);
    let slow = slow_chain(&profile);
    let target = EDGE_END - K;
    let converted = Database::new().await?;
    let (source, conversion) = conversion_at(&profile, &slow, &converted, 20, target).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &slow, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let long = Options {
        horizon_block: Some(20),
        target_block: Some(target),
        window_seconds: None,
        retention_seconds: DAY,
        shortest_window_seconds: DAY,
        batch_items: 0,
        listing_segments: 0,
    };
    let report = build_with(&profile, &fake, &rebuilt, long, stop)
        .await
        .map_err(|error| format!("a window above the retention: {}", error.report()))?;
    same(
        &report.verified,
        &conversion,
        "a window above the retention",
    )?;
    let long_window = report.plan.window_seconds;
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await?;
    let edges = edges(&profile);
    let mut outcomes = Vec::new();
    for (name, g, options) in [
        (
            "a given horizon less than a day below the target",
            &edges.g,
            Options {
                horizon_block: Some(EDGE_HORIZON),
                target_block: Some(EDGE_TARGET),
                window_seconds: None,
                retention_seconds: DAY,
                shortest_window_seconds: DAY,
                batch_items: 0,
                listing_segments: 0,
            },
        ),
        (
            "a chain younger than the window",
            &slow,
            Options {
                horizon_block: None,
                target_block: None,
                window_seconds: None,
                retention_seconds: 7 * DAY,
                shortest_window_seconds: DAY,
                batch_items: 0,
                listing_segments: 0,
            },
        ),
    ] {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let fake = Fake::with_chain(edge_chain(&profile, g, EDGE_END), None).await;
        let (_stopper, stop) = Stop::new();
        let outcome = match build_with(&profile, &fake, &rebuilt, options, stop).await {
            Ok(report) => json!({"case":name,"code":null,"plan":report.plan}),
            Err(error) => json!({"case":name,"code":code(&error),"error":error.report()}),
        };
        rebuilt.cleanup().await?;
        outcomes.push(outcome);
    }
    println!(
        "{}",
        json!({"event":"window_is_chain_time","above_retention":long_window,"refused":outcomes})
    );
    assert_eq!(long_window, 28 * 7_200, "the window above the retention");
    for outcome in &outcomes {
        assert_eq!(outcome["code"], "invalid_window", "{outcome}");
    }
    Ok(())
}

/// Stops a build of the edge chain into `rebuilt` five requests into its
/// window.
async fn stopped_in_window(profile: &Profile, fake: &Fake, rebuilt: &Database) -> Result {
    let (stopper, stop) = Stop::new();
    let run = build(profile, fake, rebuilt, EDGE_HORIZON, EDGE_TARGET, stop);
    let stopping = async {
        let mut from = None;
        loop {
            let answered = fake.paths().len();
            if from.is_none() && stored_phase(rebuilt).await.as_deref() == Some("window") {
                from = Some(answered);
            }
            if from.is_some_and(|from| answered >= from + 5) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = stopper.send(true);
    };
    let (result, ()) = tokio::join!(run, stopping);
    let error = result.err().ok_or("the stopped build published")?;
    assert_eq!(code(&error), "stop_requested");
    Ok(())
}

/// The code of a store's refusal.
fn refused_with(error: &dsa_store::Error) -> String {
    error.report()["error"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// The gate of a database being built: whether it serves, the reason its
/// position records and, with `reader`, how the gate refuses the reader
/// (SQLSTATE, message and detail of the server's error).
async fn gate_of(database: &Database, reader: bool) -> Result<serde_json::Value> {
    let serves = serving(database).await?;
    let reason: String = common::connect(&database.config)
        .await?
        .query_one("SELECT reason FROM dsa.position WHERE id=1", &[])
        .await?
        .get(0);
    let mut gate = json!({"serving": serves, "reason": reason});
    if reader {
        let refused = common::connect(&database.reader_config())
            .await?
            .query_one("SELECT count(*) FROM block", &[])
            .await
            .err();
        let server = refused.as_ref().and_then(|error| error.as_db_error());
        gate["reader"] = json!({
            "sqlstate": refused.as_ref().and_then(|error| error.code()).map(|code| code.code()),
            "message": server.map(|server| server.message()),
            "detail": server.and_then(|server| server.detail())});
    }
    Ok(gate)
}

/// Every other command against a database whose build stopped in its
/// window, through the functions the commands run (the test profile's k is
/// not the network's, so the binary would refuse the profile first):
/// `verify` and `snapshot` meet the closed gate's own error (SQLSTATE 55000,
/// `db_sync_alt_not_serving`, detail `unready`), `restore` and `convert`
/// refuse a database that is not empty, `grant-reader` grants and the reader
/// meets the gate, `run` and `follow` refuse a database that does not
/// serve, `compare` cannot read side A (its cause `comparison_not_serving`),
/// and `status` calls it unready. After every command the gate is closed with
/// the reason `rebuilding`, which a build continues (any other reason is a
/// build closed by a check, which the next build clears). A second build
/// beside a running one is refused by the writer lock, and a build into a
/// database that serves as not empty. The stopped build then continues to
/// the conversion's digest and serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn the_other_commands_refuse_a_database_being_built() -> Result {
    use dsa_service::{config, retry::WallTime, run, status, upkeep::IndexPolicy};
    use dsa_store::{Store, compare};
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let files = tempfile::tempdir()?;
    let file = files.path().join("conversion.snapshot");
    Store::connect(converted.config.clone(), None)
        .await?
        .snapshot(&profile, &file)
        .await
        .map_err(harness::named)?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), None).await;
    stopped_in_window(&profile, &fake, &rebuilt).await?;
    // The gate after the stop and after each command.
    let mut gates: Vec<(&str, serde_json::Value)> =
        vec![("stopped", gate_of(&rebuilt, false).await?)];
    let mut outcomes: BTreeMap<&str, String> = BTreeMap::new();
    // The whole report of the refusals that wrap the gate's.
    let mut reports: BTreeMap<&str, serde_json::Value> = BTreeMap::new();
    let mut store = Store::connect(rebuilt.config.clone(), None).await?;
    let outcome = |result: std::result::Result<(), dsa_store::Error>| match result {
        Ok(()) => "ok".to_owned(),
        Err(error) => refused_with(&error),
    };
    if let Err(error) = store.verify(&profile).await {
        reports.insert("verify", error.report());
    }
    gates.push(("verify", gate_of(&rebuilt, false).await?));
    if let Err(error) = store
        .snapshot(&profile, &files.path().join("built.snapshot"))
        .await
    {
        reports.insert("snapshot", error.report());
    }
    gates.push(("snapshot", gate_of(&rebuilt, false).await?));
    outcomes.insert(
        "restore",
        outcome(store.restore(&profile, &file, None).await.map(|_| ())),
    );
    gates.push(("restore", gate_of(&rebuilt, false).await?));
    outcomes.insert(
        "grant-reader",
        outcome(
            store
                .grant_reader(&profile, &rebuilt.reader)
                .await
                .map(|_| ()),
        ),
    );
    drop(store);
    gates.push(("grant-reader", gate_of(&rebuilt, true).await?));
    let reader_gate = common::connect(&rebuilt.reader_config())
        .await?
        .query_one("SELECT count(*) FROM block", &[])
        .await
        .err()
        .and_then(|error| error.code().map(|code| code.code().to_owned()));
    outcomes.insert("reader after grant-reader", reader_gate.unwrap_or_default());
    // `convert` itself, not the harness's helper, which empties its
    // destination first.
    let mut legacy =
        dsa_store::convert::LegacySource::connect(source.database.reader_config(), None).await?;
    let converting = Store::connect(rebuilt.config.clone(), None)
        .await?
        .convert(
            &profile,
            &mut legacy,
            &dsa_store::convert::ConvertOptions {
                horizon_block: Some(EDGE_HORIZON),
                retention_seconds: DAY,
                ..dsa_store::convert::ConvertOptions::default()
            },
        )
        .await;
    outcomes.insert(
        "convert",
        converting
            .err()
            .map_or("ok".to_owned(), |error| refused_with(&error)),
    );
    gates.push(("convert", gate_of(&rebuilt, true).await?));
    let followed = support::follow_to(
        &profile,
        &fake,
        &rebuilt.config,
        support::until(EDGE_TARGET),
    )
    .await;
    outcomes.insert(
        "follow",
        followed.err().map_or("ok".to_owned(), |error| code(&error)),
    );
    gates.push(("follow", gate_of(&rebuilt, true).await?));
    let open: run::Open = {
        let config = rebuilt.config.clone();
        Arc::new(move |_| {
            let config = config.clone();
            Box::pin(async move { Store::connect(config, None).await })
        })
    };
    let settings = config::Settings::check(config::Input {
        listen: "127.0.0.1:0".to_owned(),
        reader: rebuilt.reader.clone(),
        snapshot: None,
        expect_content_digest: None,
        retention_seconds: None,
        change_retention: false,
        snapshot_dir: None,
        snapshot_keep: 3,
        snapshot_at: "00:30".to_owned(),
        health_max_lag_blocks: 9,
        database_fatal_after_seconds: 60,
    })
    .map_err(|invalid| format!("{invalid:?}"))?;
    let (_stopper, stop) = Stop::new();
    let service = run::run(run::Context {
        profile: profile.clone(),
        provider: fake.provider(),
        open,
        settings,
        follower: Settings::default(),
        index_policy: IndexPolicy::default(),
        refresh_interval: Duration::from_secs(20),
        upkeep_tick: Duration::from_secs(60),
        listener: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        time: Arc::new(WallTime),
        stop,
    });
    outcomes.insert(
        "run",
        tokio::time::timeout(Duration::from_secs(120), service)
            .await?
            .err()
            .map_or("ok".to_owned(), |error| code(&error)),
    );
    gates.push(("run", gate_of(&rebuilt, true).await?));
    // Side B, the conversion, is open to its reader.
    Store::connect(converted.config.clone(), None)
        .await?
        .grant_reader(&profile, &converted.reader)
        .await
        .map_err(harness::named)?;
    let compared = compare::compare_databases(
        compare::Request {
            profile: profile.clone(),
            a: compare::SideA::Database {
                config: Box::new(rebuilt.reader_config()),
                root: None,
            },
            b: converted.reader_config(),
            b_root: None,
            positions: None,
            horizon_block: Some(EDGE_HORIZON),
            max_pairs: 50,
            statement_timeout_seconds: None,
            idle_transaction_timeout_seconds: None,
            a_verify_unbounded: false,
            candidate_address: None,
            max_differing_rows: 100,
        },
        |_| {},
    )
    .await;
    if let Err(error) = compared {
        reports.insert("compare", error.report());
    }
    gates.push(("compare", gate_of(&rebuilt, true).await?));
    let view = Store::connect(rebuilt.config.clone(), None)
        .await?
        .service_view(&profile, None)
        .await?;
    let document = serde_json::to_value(status::compose(
        Some(&view),
        None,
        &status::Settings::new(&profile.network),
        0,
    ))?;
    outcomes.insert(
        "status",
        format!(
            "{} {}",
            document["serving"].as_str().unwrap_or_default(),
            document["position"]["reason"].as_str().unwrap_or_default()
        ),
    );
    gates.push(("status", gate_of(&rebuilt, true).await?));
    // A second build beside a running one: the first holds the writer
    // lock while its listing waits four seconds for its first answer, longer
    // than the second waits for the lock.
    let beside = Database::new().await?;
    empty(&beside, &profile).await?;
    let slowed = Arc::new(AtomicBool::new(false));
    let slow: Hook = Arc::new(move |path: &str, chain: &mut Chain, _| {
        (path.contains("/assets/policy/") && !slowed.swap(true, Ordering::SeqCst)).then(|| {
            Behavior {
                delay: Duration::from_secs(4),
                ..chain.answer(path)
            }
        })
    });
    let slow_fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), Some(slow)).await;
    let (_stopper, stop) = Stop::new();
    let first = build(
        &profile,
        &slow_fake,
        &beside,
        EDGE_HORIZON,
        EDGE_TARGET,
        stop,
    );
    let second = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (_stopper, stop) = Stop::new();
        build(
            &profile,
            &slow_fake,
            &beside,
            EDGE_HORIZON,
            EDGE_TARGET,
            stop,
        )
        .await
    };
    let (first, second) = tokio::join!(first, second);
    outcomes.insert(
        "second rebuild beside a running one",
        second.err().map_or("ok".to_owned(), |error| code(&error)),
    );
    let first = first.map_err(|error| format!("the first build: {}", error.report()))?;
    same(
        &first.verified,
        &conversion,
        "the build beside which another ran",
    )?;
    beside.cleanup().await?;
    // A build into a database that serves.
    let (_stopper, stop) = Stop::new();
    outcomes.insert(
        "rebuild into a serving database",
        build(&profile, &fake, &converted, EDGE_HORIZON, EDGE_TARGET, stop)
            .await
            .err()
            .map_or("ok".to_owned(), |error| code(&error)),
    );
    gates.push(("other builds", gate_of(&rebuilt, true).await?));
    println!(
        "{}",
        json!({"event":"other_commands","outcomes":outcomes,"reports":reports,"gates":gates})
    );
    // `verify` and `snapshot` meet the gate's own error, `compare` names
    // side A as not serving.
    let gate_error = json!({"error":"database_error","sqlstate":"55000",
        "message":"db_sync_alt_not_serving","detail":"unready"});
    for command in ["verify", "snapshot"] {
        assert_eq!(reports.get(command), Some(&gate_error), "{command}");
    }
    assert_eq!(
        reports.get("compare"),
        Some(&json!({"error":"comparison_source_failed","side":"a",
            "cause":{"error":"comparison_not_serving"}})),
        "compare"
    );
    // No command opened the gate or recorded a reason of its own: the
    // build stays one that continues.
    for (command, gate) in &gates {
        assert_eq!(gate["serving"], false, "{command}: {gate}");
        assert_eq!(gate["reason"], "rebuilding", "{command}: {gate}");
        if let Some(reader) = gate.get("reader") {
            assert_eq!(
                reader,
                &json!({"sqlstate":"55000","message":"db_sync_alt_not_serving","detail":"unready"}),
                "{command}: {gate}"
            );
        }
    }
    let expected = BTreeMap::from([
        ("restore", "destination_not_empty"),
        ("convert", "destination_not_empty"),
        ("grant-reader", "ok"),
        ("reader after grant-reader", "55000"),
        ("follow", "database_not_serving"),
        ("run", "database_not_serving"),
        ("status", "unready rebuilding"),
        ("second rebuild beside a running one", "writer_busy"),
        ("rebuild into a serving database", "destination_not_empty"),
    ]);
    for (command, code) in expected {
        assert_eq!(outcomes[command], code, "{command}: {outcomes:?}");
    }
    // The stopped build continues.
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    assert!(report.resumed, "the build did not continue the stopped one");
    same(
        &report.verified,
        &conversion,
        "continued after the commands",
    )?;
    let published = gate_of(&rebuilt, false).await?;
    assert_eq!(published["serving"], true, "{published}");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A provider of another network ends a build at its first request,
/// before the database changes; the command logs it as `rebuild_failed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_provider_of_another_network_ends_the_build_before_it_starts() -> Result {
    let seed = 7;
    for profile in [profile(seed), harness::profile_of("preview")] {
        let mut random = Random::new(seed ^ 0x0d2b_d2b0);
        another_network(Case::with_profile(profile, seed, &mut random).await?).await?;
    }
    Ok(())
}

/// One case of `a_provider_of_another_network_ends_the_build_before_it_starts`,
/// on the network of `case`.
async fn another_network(case: Case) -> Result {
    let (expected, other) = support::magics(&case.profile.network);
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &case.profile).await?;
    let fake = Fake::start(&case.g, &case.profile).await;
    fake.chain.lock().unwrap().network_magic = Some(other);
    let (_stopper, stop) = Stop::new();
    let error = build(
        &case.profile,
        &fake,
        &rebuilt,
        case.horizon,
        case.target,
        stop,
    )
    .await
    .err()
    .ok_or("the build ran on a provider of another network")?;
    let report = error.report();
    assert_eq!(code(&error), "provider_network_mismatch", "{report}");
    assert_eq!(report["detail"]["expected_magic"], expected, "{report}");
    assert_eq!(report["detail"]["received_magic"], other, "{report}");
    assert_eq!(fake.paths(), vec!["/api/v0/genesis".to_owned()]);
    // The command logs the build's failure as `rebuild_failed`, with the
    // code and its detail, and ends with exit status 1.
    let key = tempfile::NamedTempFile::new()?;
    std::fs::write(key.path(), dsa_testkit::server::KEY)?;
    let output = rebuilt
        .start_cli(
            "rebuild",
            &case.profile.network,
            &[
                "--provider-url",
                &fake.server.url,
                "--provider-key-file",
                key.path().to_str().ok_or("a key path")?,
            ],
        )?
        .wait_with_output()
        .await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    let failed = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|line| {
            line["event"]
                .as_str()
                .is_some_and(|event| event.ends_with("_failed"))
        })
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 1, "{stderr}");
    assert_eq!(failed[0]["event"], "rebuild_failed", "{stderr}");
    assert_eq!(
        failed[0]["error"]["error"], "provider_network_mismatch",
        "{stderr}"
    );
    assert_eq!(
        failed[0]["error"]["detail"]["received_magic"], other,
        "{stderr}"
    );
    assert_eq!(fake.paths(), vec!["/api/v0/genesis".to_owned(); 2]);
    // The new database is still blank: no layout, no build.
    let blank: bool = common::connect(&rebuilt.config)
        .await?
        .query_one(
            "SELECT to_regclass('dsa.identity') IS NULL AND to_regnamespace('dsa_rebuild') IS NULL",
            &[],
        )
        .await?
        .get(0);
    assert!(blank, "the build changed the database");
    rebuilt.cleanup().await
}

/// What the other commands make of a stopped build, before its rows below
/// the horizon are written and after: the service refuses to start on it as
/// not serving with the reason `rebuilding`, also with a snapshot file to
/// restore; a restore refuses it as not empty; the status document calls it
/// unready.
async fn refused_while_building(
    case: &Case,
    database: &Database,
    file: &std::path::Path,
) -> Result {
    use dsa_service::{config, retry::WallTime, run, status, upkeep::IndexPolicy};
    let open: run::Open = {
        let config = database.config.clone();
        Arc::new(move |_| {
            let config = config.clone();
            Box::pin(async move { dsa_store::Store::connect(config, None).await })
        })
    };
    let settings = config::Settings::check(config::Input {
        listen: "127.0.0.1:0".to_owned(),
        reader: database.reader.clone(),
        snapshot: Some(file.to_owned()),
        expect_content_digest: None,
        retention_seconds: None,
        change_retention: false,
        snapshot_dir: None,
        snapshot_keep: 3,
        snapshot_at: "00:30".to_owned(),
        health_max_lag_blocks: 9,
        database_fatal_after_seconds: 60,
    })
    .map_err(|invalid| format!("{invalid:?}"))?;
    let fake = Fake::start(&case.g, &case.profile).await;
    let (_stopper, stop) = Stop::new();
    let service = run::run(run::Context {
        profile: case.profile.clone(),
        provider: fake.provider(),
        open,
        settings,
        follower: Settings::default(),
        index_policy: IndexPolicy::default(),
        refresh_interval: Duration::from_secs(20),
        upkeep_tick: Duration::from_secs(60),
        listener: tokio::net::TcpListener::bind("127.0.0.1:0").await?,
        time: Arc::new(WallTime),
        stop,
    });
    let error = tokio::time::timeout(Duration::from_secs(120), service)
        .await?
        .err()
        .ok_or("the service started on a database being built")?;
    assert_eq!(code(&error), "database_not_serving", "{}", error.report());
    assert_eq!(error.report()["detail"]["reason"], "rebuilding");
    assert!(fake.paths().is_empty(), "the service asked the provider");
    let mut store = dsa_store::Store::connect(database.config.clone(), None).await?;
    let refused = store
        .restore(&case.profile, file, None)
        .await
        .err()
        .ok_or("a restore loaded a database being built")?;
    assert_eq!(refused.report()["error"], "destination_not_empty");
    let view = store.service_view(&case.profile, None).await?;
    let document = serde_json::to_value(status::compose(
        Some(&view),
        None,
        &status::Settings::new(&case.profile.network),
        0,
    ))?;
    assert_eq!(document["serving"], "unready");
    assert_eq!(document["position"]["reason"], "rebuilding");
    assert_eq!(document["identity"]["origin"]["kind"], "rebuilding");
    Ok(())
}

/// The advisory lock a held statement waits for.
const HELD_LOCK: (i32, i32) = (2611, 28);

/// A statement of a build held inside its transaction: a trigger on the
/// build's database calls a function that waits for an advisory lock the
/// test holds, so the statement that fires it blocks. The trigger and its
/// function live in a schema of their own (`dsa_test`), which the build's
/// checks of its layout do not read.
struct Held {
    holder: tokio_postgres::Client,
    table: String,
}

impl Held {
    /// Holds the statements of `database` that fire a trigger `spec` (its
    /// timing, event, table, level and condition) on `table` while the SQL
    /// condition `when` holds (a trigger's own condition cannot read other
    /// tables), once a build has laid the table out.
    async fn on(database: &Database, table: &str, spec: &str, when: &str) -> Result<Self> {
        let holder = common::connect(&database.config).await?;
        for _ in 0..12_000 {
            let laid_out: bool = holder
                .query_one("SELECT to_regclass($1) IS NOT NULL", &[&table])
                .await?
                .get(0);
            if laid_out {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        holder
            .execute(
                "SELECT pg_advisory_lock($1,$2)",
                &[&HELD_LOCK.0, &HELD_LOCK.1],
            )
            .await?;
        holder
            .batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS dsa_test;
                 CREATE OR REPLACE FUNCTION dsa_test.held() RETURNS trigger LANGUAGE plpgsql AS
                 $$BEGIN IF {when} THEN PERFORM pg_advisory_xact_lock({},{}); END IF; RETURN NEW; END$$;
                 CREATE TRIGGER dsa_test_held {spec} EXECUTE FUNCTION dsa_test.held()",
                HELD_LOCK.0, HELD_LOCK.1
            ))
            .await?;
        Ok(Self {
            holder,
            table: table.to_owned(),
        })
    }

    /// The backend that waits for the lock and its statement, once one
    /// does.
    async fn waiting(&self) -> Result<(i32, String)> {
        for _ in 0..12_000 {
            let row = self
                .holder
                .query_opt(
                    "SELECT a.pid,a.query FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
                     WHERE l.locktype='advisory' AND NOT l.granted AND l.classid=$1::integer::oid
                     AND l.objid=$2::integer::oid AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())",
                    &[&HELD_LOCK.0, &HELD_LOCK.1],
                )
                .await?;
            if let Some(row) = row {
                return Ok((row.get(0), row.get(1)));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err("no statement waited for the held lock".into())
    }

    /// Ends the held backend (its transaction rolls back), removes the
    /// trigger and its function, and releases the lock.
    async fn release(self, pid: i32) -> Result {
        self.holder
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await?;
        for _ in 0..12_000 {
            let gone: bool = self
                .holder
                .query_one(
                    "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)",
                    &[&pid],
                )
                .await?
                .get(0);
            if gone {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.holder
            .batch_execute(&format!(
                "DROP TRIGGER dsa_test_held ON {};DROP SCHEMA dsa_test CASCADE",
                self.table
            ))
            .await?;
        self.holder
            .execute(
                "SELECT pg_advisory_unlock($1,$2)",
                &[&HELD_LOCK.0, &HELD_LOCK.1],
            )
            .await?;
        Ok(())
    }
}

/// Runs `build` while a trigger `spec` on `table` holds the statements of
/// `database` that fire it (`Held::on`), until one waits; then drops the
/// build, as a killed process ends, and returns the held state with the
/// waiting backend's pid and statement. An error when the build ends first.
async fn killed_at_held<F>(
    database: &Database,
    (table, spec): (&str, &str),
    build: F,
) -> Result<(Held, i32, String)>
where
    F: std::future::Future<Output = std::result::Result<Report, follow::Error>>,
{
    killed_at_held_when(database, (table, spec, "true"), build).await
}

/// `killed_at_held`, holding only while the SQL condition `when` holds.
async fn killed_at_held_when<F>(
    database: &Database,
    (table, spec, when): (&str, &str, &str),
    build: F,
) -> Result<(Held, i32, String)>
where
    F: std::future::Future<Output = std::result::Result<Report, follow::Error>>,
{
    let hold = async {
        let held = Held::on(database, table, spec, when).await?;
        let (pid, statement) = held.waiting().await?;
        Result::Ok((held, pid, statement))
    };
    tokio::select! {
        result = build => Err(format!(
            "the build ended before the held statement: {:?}",
            result.map(|report| report.calls).map_err(|error| error.report())
        )
        .into()),
        held = hold => held,
    }
}

/// The requests the earlier runs of a build recorded, as a continuation
/// folds them: the larger of the recorded total, the requests per day and
/// the stored families; 0 when the database holds no build. Also the gap
/// the continuation reports as `unrecorded`.
async fn recorded_requests(database: &Database) -> Result<(i64, u64)> {
    let client = common::connect(&database.config).await?;
    let Some(progress) = client
        .query_opt("SELECT calls FROM dsa_rebuild.progress WHERE id=1", &[])
        .await
        .ok()
        .flatten()
        .map(|row| row.get::<_, i64>(0))
    else {
        return Ok((0, 0));
    };
    let per_day: i64 = client
        .query_one(
            "SELECT coalesce(sum(requests),0)::bigint FROM dsa.calls",
            &[],
        )
        .await?
        .get(0);
    let families: u64 = stored_requests(database)
        .await?
        .iter()
        .flat_map(|(_, counts)| counts.as_object().cloned().unwrap_or_default())
        .filter_map(|(_, count)| count.as_u64())
        .sum();
    let recorded = u64::try_from(progress.max(per_day))?;
    Ok((
        i64::try_from(recorded.max(families))?,
        recorded.saturating_sub(families),
    ))
}

/// Waits until `fake` has had no request for a second: a killed run's
/// stake read runs in a task of its own and may still ask, as a killed
/// process does not. Returns the requests answered.
async fn quiet(fake: &Fake) -> usize {
    let mut answered = fake.paths().len();
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = fake.paths().len();
        if now == answered {
            return answered;
        }
        answered = now;
    }
}

/// A continued build's report counts what the earlier runs recorded and
/// what it sent: `calls` is exactly `recorded` plus the requests it sent,
/// the family `unrecorded` is the recorded gap, and the families add up to
/// `calls`.
fn counted(report: &Report, recorded: (i64, u64), sent: usize) -> serde_json::Value {
    let families: u64 = report.requests.values().sum();
    let unrecorded = report.requests.get("unrecorded").copied().unwrap_or(0);
    json!({"calls": report.calls, "recorded": recorded.0, "sent": sent,
        "families": families, "unrecorded": unrecorded, "gap": recorded.1,
        "holds": report.calls == recorded.0 + sent as i64
            && families as i64 == report.calls && unrecorded == recorded.1})
}

/// A build stopped at any point continues to the conversion's
/// digest; until it publishes the database never serves, and dropping it
/// discards the build. Each continuation counts what the killed run
/// recorded and what it sent itself: the record holds every request sent
/// before the phase the run was killed in began (in the window, before the
/// window began), so the requests a killed run sends and does not count
/// are at most those of that phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_at_any_point_continues_to_the_same_digest() -> Result {
    let seed = setting("DSA_REBUILD_KILL_SEED", 5);
    let mut random = Random::new(seed ^ 0x0d2b_d2b0);
    let case = Case::new(seed, &mut random).await?;
    let mut source = Source::new().await?;
    let converted = Database::new().await?;
    let conversion = case.convert(&mut source, &converted).await?;
    // An uninterrupted build: the phase each request was sent in.
    let whole = Database::new().await?;
    empty(&whole, &case.profile).await?;
    let (progress, view) = watch::channel(Progress::default());
    let sent_in = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook: Hook = {
        let sent_in = sent_in.clone();
        Arc::new(move |_: &str, _: &mut Chain, _| {
            let phase = view.borrow().reason.clone();
            sent_in.lock().unwrap().push(if phase.is_empty() {
                "plan".to_owned()
            } else {
                phase
            });
            None
        })
    };
    let fake = Fake::with_chain(support::provided(&case.g, &case.profile), Some(hook)).await;
    let (_stopper, stop) = Stop::new();
    build_observed(
        &case.profile,
        &fake,
        &whole,
        kill_options(&case, 0),
        stop,
        progress,
    )
    .await
    .map_err(|error| error.report().to_string())?;
    let sent_in = sent_in.lock().unwrap().clone();
    let total = sent_in.len();
    whole.cleanup().await?;
    // The phases in their order, with the first request of each.
    let mut phases: Vec<(String, usize, usize)> = Vec::new();
    for (index, phase) in sent_in.iter().enumerate() {
        match phases.last_mut() {
            Some((last, _, end)) if last == phase => *end = index,
            _ => phases.push((phase.clone(), index, index)),
        }
    }
    // A kill in the middle of every phase at the default batch size, one
    // late in each phase that stores its answers in batches with a batch of
    // 2 (a continuation from a partly stored phase, which asks again only
    // what the run had not stored), and the points DSA_REBUILD_KILL_POINTS
    // spreads over the requests.
    let mut points: Vec<(usize, usize)> = phases
        .iter()
        .map(|(_, start, end)| (1 + start + (end - start) / 2, 0))
        .collect();
    let batched = ["transactions", "addresses", "validity"];
    for (phase, start, end) in &phases {
        if batched.contains(&phase.as_str()) && end - start >= 3 {
            points.push((1 + start + 3 * (end - start) / 4, 2));
        }
    }
    // A run killed late in a batched phase asks again at most a batch, the
    // requests in flight and those a run starts with; at least one such
    // phase is longer than twice that, so that asking the phase again
    // whole breaks the bound.
    let batch_bound = 2 + IN_FLIGHT as usize + RUN_START;
    assert!(
        phases
            .iter()
            .any(|(phase, start, end)| batched.contains(&phase.as_str())
                && end - start + 1 > 2 * batch_bound),
        "no batched phase longer than twice {batch_bound}: {phases:?}"
    );
    // The first request of the window: before it, the build recorded every
    // request it had sent.
    let build_phases = [
        "plan",
        "positions",
        "listing",
        "quantities",
        "since",
        "transactions",
        "addresses",
        "history",
        "validity",
        "datums",
        "carried",
        "epochs",
        "base",
    ];
    let window_start = phases
        .iter()
        .find(|(phase, _, _)| !build_phases.contains(&phase.as_str()))
        .map_or(total, |(_, start, _)| *start);
    let extra = setting("DSA_REBUILD_KILL_POINTS", 0) as usize;
    points.extend((1..=extra).map(|point| ((total * point / (extra + 1)).max(1), 0)));
    let point = |(kill_at, batch): (usize, usize)| {
        let (case, conversion, phases, sent_in) = (&case, &conversion, &phases, &sent_in);
        let build_phases = &build_phases;
        async move {
            let phase = sent_in[kill_at - 1].clone();
            let phase_start = phases
                .iter()
                .find(|(name, start, end)| {
                    *name == phase && (*start..=*end).contains(&(kill_at - 1))
                })
                .map_or(0, |(_, start, _)| *start);
            let rebuilt = Database::new().await?;
            empty(&rebuilt, &case.profile).await?;
            let seen = Arc::new(AtomicUsize::new(0));
            let (killer, mut killed) = watch::channel(false);
            let hook: Hook = {
                let seen = seen.clone();
                Arc::new(move |_: &str, _: &mut Chain, _| {
                    if seen.fetch_add(1, Ordering::SeqCst) + 1 == kill_at {
                        let _ = killer.send(true);
                    }
                    None
                })
            };
            let fake =
                Fake::with_chain(support::provided(&case.g, &case.profile), Some(hook)).await;
            let (_stopper, stop) = Stop::new();
            let first = tokio::select! {
                result = build_with(&case.profile, &fake, &rebuilt, kill_options(case, batch), stop) => Some(result),
                _ = killed.wait_for(|killed| *killed) => None,
            };
            if first.is_some() {
                return Err(format!("kill point {kill_at} of {total} came after the end").into());
            }
            let answered_first = quiet(&fake).await;
            let recorded = recorded_requests(&rebuilt).await?;
            let client = common::connect(&rebuilt.config).await?;
            let stored_phase: Option<String> = client
                .query_opt("SELECT phase FROM dsa_rebuild.progress WHERE id=1", &[])
                .await
                .ok()
                .flatten()
                .map(|row| row.get(0));
            assert!(
                !serving(&rebuilt).await?,
                "kill at {kill_at}: the database serves"
            );
            // What `status` prints of a build: the stored service state.
            let stored = client
                .query_opt(
                    "SELECT state,reason,detail FROM dsa.service_state WHERE id=1",
                    &[],
                )
                .await
                .ok()
                .flatten()
                .map(|row| {
                    json!({"state": row.get::<_, String>(0), "reason": row.get::<_, String>(1),
                    "detail": row.get::<_, serde_json::Value>(2)})
                });
            let (_stopper, stop) = Stop::new();
            let report = build_with(
                &case.profile,
                &fake,
                &rebuilt,
                kill_options(case, batch),
                stop,
            )
            .await
            .map_err(|error| format!("resume after {kill_at}: {}", error.report()))?;
            same(
                &report.verified,
                conversion,
                &format!("killed at request {kill_at}"),
            )?;
            assert!(serving(&rebuilt).await?);
            let answered = fake.paths().len();
            // A request is counted once: never more than the provider answered.
            assert!(
                report.calls <= answered as i64 + IN_FLIGHT,
                "kill at {kill_at}: {} requests counted, {answered} answered",
                report.calls
            );
            // A build that stopped before it wrote anything starts anew; any
            // other continues, and asks again at most what its phase had asked
            // before the kill (with a batch of 2, at most a batch), the
            // requests in flight and the few a run starts with.
            let asked_again = answered.saturating_sub(total);
            let bound = if batch == 2 {
                batch_bound
            } else {
                (kill_at - phase_start) + IN_FLIGHT as usize + RUN_START
            };
            // The killed run recorded every request sent before its phase
            // began (in the window, before the window began); those it sent
            // since are the most it can leave uncounted.
            let floor = if stored_phase.as_deref() == Some("window")
                || !build_phases.contains(&phase.as_str())
            {
                window_start
            } else {
                phase_start
            };
            let counts = counted(&report, recorded, answered - answered_first);
            let outcome = json!({"kill_at_request":kill_at,"phase":phase,"batch":batch,
            "stored_phase":stored_phase,"stored_state":stored,"resumed":report.resumed,
            "calls":report.calls,"answered":answered,"asked_again":asked_again,"bound":bound,
            "answered_by_the_killed_run":answered_first,"recorded_before_phase":floor,
            "uncounted":answered_first as i64 - recorded.0,"counts":counts});
            println!("{}", json!({"event":"kill","outcome":outcome}));
            assert_eq!(report.resumed, stored_phase.is_some(), "{outcome}");
            assert!(asked_again <= bound, "{outcome}");
            assert_eq!(counts["holds"], true, "{outcome}");
            if stored_phase.is_some() {
                assert!(recorded.0 >= floor as i64, "{outcome}");
            }
            rebuilt.cleanup().await?;
            Result::<serde_json::Value>::Ok(outcome)
        }
    };
    // Four points at once: each has its own database and provider.
    let outcomes = futures_util::stream::iter(points.clone())
        .map(point)
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let covered: std::collections::BTreeSet<String> = outcomes
        .iter()
        .map(|outcome| outcome["phase"].as_str().unwrap_or_default().to_owned())
        .collect();
    println!(
        "{}",
        json!({"event":"kill_points","phases":phases.iter().map(|(p, s, e)| json!([p, s, e])).collect::<Vec<_>>(),
            "covered":covered,"points":outcomes.len()})
    );
    assert_eq!(
        covered.len(),
        phases
            .iter()
            .map(|(name, _, _)| name)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        "a phase without a kill"
    );
    // A build stopped by request, before the window and inside it, then
    // continued, reports the requests the provider answered, and at most
    // those in flight at the stop more. While it is stopped, the service, a
    // restore of a snapshot file of the conversion and the status document
    // treat it as a database being built.
    let files = tempfile::tempdir()?;
    let file = files.path().join("conversion.snapshot");
    dsa_store::Store::connect(converted.config.clone(), None)
        .await?
        .snapshot(&case.profile, &file)
        .await
        .map_err(harness::named)?;
    for in_window in [false, true] {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &case.profile).await?;
        let fake = Fake::start(&case.g, &case.profile).await;
        let (stopper, stop) = Stop::new();
        let run = build(
            &case.profile,
            &fake,
            &rebuilt,
            case.horizon,
            case.target,
            stop,
        );
        let stopping = async {
            let mut window_from = None;
            loop {
                let answered = fake.paths().len();
                let due = if in_window {
                    if window_from.is_none()
                        && stored_phase(&rebuilt).await.as_deref() == Some("window")
                    {
                        window_from = Some(answered);
                    }
                    window_from.is_some_and(|from| answered >= from + 5)
                } else {
                    answered >= total / 2
                };
                if due {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = stopper.send(true);
        };
        let (result, ()) = tokio::join!(run, stopping);
        let error = result.err().ok_or("the stopped build published")?;
        assert_eq!(code(&error), "stop_requested");
        let phase = stored_phase(&rebuilt).await;
        refused_while_building(&case, &rebuilt, &file)
            .await
            .map_err(|error| format!("stopped in {phase:?}: {error}"))?;
        // The requests recorded per day, spread over ten days with the same
        // total, as a build whose runs span ten days records them: the
        // client keeps the counts of eight days, the build's total all.
        common::connect(&rebuilt.config)
            .await?
            .batch_execute(
                "CREATE TEMP TABLE spread AS SELECT max(day) AS day,sum(requests)::bigint AS n FROM dsa.calls;
                 DELETE FROM dsa.calls;
                 INSERT INTO dsa.calls(day,requests)
                 SELECT s.day-g,CASE WHEN g=0 THEN s.n-9*(s.n/10) ELSE s.n/10 END
                 FROM spread s CROSS JOIN generate_series(0,9) g",
            )
            .await?;
        let (_stopper, stop) = Stop::new();
        let report = build(
            &case.profile,
            &fake,
            &rebuilt,
            case.horizon,
            case.target,
            stop,
        )
        .await
        .map_err(|error| format!("continued after a stop in {phase:?}: {}", error.report()))?;
        same(
            &report.verified,
            &conversion,
            &format!("stopped in {phase:?}"),
        )?;
        let answered = fake.paths().len() as i64;
        assert!(
            (answered..=answered + IN_FLIGHT).contains(&report.calls),
            "stopped in {phase:?}: {} requests counted, {answered} answered",
            report.calls
        );
        let families: u64 = report.requests.values().sum();
        assert_eq!(
            families as i64, report.calls,
            "stopped in {phase:?}: families against calls"
        );
        assert_eq!(in_window, phase.as_deref() == Some("window"));
        println!(
            "{}",
            json!({"event":"stopped_and_continued","phase":phase,"calls":report.calls,"answered":answered})
        );
        rebuilt.cleanup().await?;
    }
    // A discarded build: stopped, then the database dropped.
    let discarded = Database::new().await?;
    empty(&discarded, &case.profile).await?;
    let fake = Fake::start(&case.g, &case.profile).await;
    let (stopper, stop) = Stop::new();
    let run = build(
        &case.profile,
        &fake,
        &discarded,
        case.horizon,
        case.target,
        stop,
    );
    let stopping = async {
        while fake.paths().len() < total / 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = stopper.send(true);
    };
    let (result, ()) = tokio::join!(run, stopping);
    let error = result.err().ok_or("the stopped build published")?;
    assert_eq!(code(&error), "stop_requested");
    assert!(!serving(&discarded).await?);
    let stopped: (String, String) = common::connect(&discarded.config)
        .await?
        .query_one("SELECT state,reason FROM dsa.service_state WHERE id=1", &[])
        .await
        .map(|row| (row.get(0), row.get(1)))?;
    assert_eq!(stopped, ("stopped".to_owned(), "stop_requested".to_owned()));
    discarded.cleanup().await?;
    println!(
        "{}",
        json!({"event":"kills","requests_whole_build":total,"points":outcomes.len(),
            "discarded_state":stopped})
    );
    assert_eq!(outcomes.len(), points.len());
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Kills at statements that send no request, on the kill test's chain:
/// the base's first output rows (`INSERT INTO serve.tx_out` while the
/// stored phase is `base`) and the publication's opening of the gate (the
/// update of `dsa.position` to serving). Each is held by a trigger until the
/// build's future is dropped and its backend ended, so its transaction
/// rolls back whole: the same command continues the stored build, equals
/// the conversion and serves, and counts what was recorded and what it
/// sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_in_its_base_or_publication_continues_to_the_same_digest() -> Result {
    let seed = setting("DSA_REBUILD_KILL_SEED", 5);
    let mut random = Random::new(seed ^ 0x0d2b_d2b0);
    let case = Case::new(seed, &mut random).await?;
    let mut source = Source::new().await?;
    let converted = Database::new().await?;
    let conversion = case.convert(&mut source, &converted).await?;
    let mut outcomes = Vec::new();
    for (name, table, spec, statement, phase) in [
        (
            "base",
            "serve.tx_out",
            "BEFORE INSERT ON serve.tx_out FOR EACH STATEMENT",
            "INSERT INTO serve.tx_out",
            "base",
        ),
        (
            "publication",
            "dsa.position",
            "BEFORE UPDATE ON dsa.position FOR EACH ROW WHEN (NEW.serving AND NOT OLD.serving)",
            "UPDATE dsa.position SET serving=true",
            "window",
        ),
    ] {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &case.profile).await?;
        let fake = Fake::start(&case.g, &case.profile).await;
        let (_stopper, stop) = Stop::new();
        let (held, pid, text) = killed_at_held(
            &rebuilt,
            (table, spec),
            build(
                &case.profile,
                &fake,
                &rebuilt,
                case.horizon,
                case.target,
                stop,
            ),
        )
        .await?;
        let stored = stored_phase(&rebuilt).await;
        held.release(pid).await?;
        let killed_serving = serving(&rebuilt).await?;
        let answered_first = quiet(&fake).await;
        let recorded = recorded_requests(&rebuilt).await?;
        let (_stopper, stop) = Stop::new();
        let report = build(
            &case.profile,
            &fake,
            &rebuilt,
            case.horizon,
            case.target,
            stop,
        )
        .await
        .map_err(|error| format!("continued after the {name} kill: {}", error.report()))?;
        same(&report.verified, &conversion, &format!("killed in {name}"))?;
        let counts = counted(&report, recorded, fake.paths().len() - answered_first);
        let outcome = json!({"point":name,"statement":text,"stored_phase":stored,
            "serving_after_kill":killed_serving,"resumed":report.resumed,
            "serving":serving(&rebuilt).await?,"counts":counts});
        println!(
            "{}",
            json!({"event":"killed_at_statement","outcome":outcome})
        );
        assert!(text.starts_with(statement), "{outcome}");
        assert_eq!(stored.as_deref(), Some(phase), "{outcome}");
        assert!(!killed_serving, "{outcome}");
        assert!(report.resumed, "{outcome}");
        assert_eq!(outcome["serving"], true, "{outcome}");
        assert_eq!(counts["holds"], true, "{outcome}");
        outcomes.push(outcome);
        rebuilt.cleanup().await?;
    }
    assert_eq!(outcomes.len(), 2);
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// A refused proof's discard killed before it commits: a listing that
/// lacks a cNIGHT output refuses the build with `rebuild_supply_mismatch`,
/// and the discard of what the next run reads again (the items, and the
/// stored phase moved back to `listing`, in one transaction) is held at its
/// update of the phase until the build's future is dropped and its backend
/// ended: nothing of it stays. The same command, still answered without the
/// output, refuses again by the same proof and discards; answered honestly,
/// it equals the conversion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_in_its_discard_refuses_again_then_continues() -> Result {
    let profile = profile(1);
    let edges = edges(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &edges.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let listing = format!("/assets/{}/utxos?", edges.cnight);
    let cut = Arc::new(AtomicBool::new(true));
    let hook = rows_hook(listing, cut.clone(), |rows| {
        if !rows.is_empty() && rows.len() < 100 {
            rows.pop();
        }
    });
    let fake = Fake::with_chain(edge_chain(&profile, &edges.g, EDGE_END), Some(hook)).await;
    // The build's own step from `positions` to `listing` is not a discard.
    let spec = "BEFORE UPDATE ON dsa_rebuild.progress FOR EACH ROW
        WHEN (NEW.phase='listing' AND OLD.phase NOT IN ('positions','listing'))";
    let client = common::connect(&rebuilt.config).await?;
    let (_stopper, stop) = Stop::new();
    let (held, pid, text) = killed_at_held(
        &rebuilt,
        ("dsa_rebuild.progress", spec),
        build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop),
    )
    .await?;
    let stored = stored_phase(&rebuilt).await;
    held.release(pid).await?;
    let kept: i64 = client
        .query_one(
            "SELECT count(*) FROM dsa_rebuild.item WHERE kind='listed'",
            &[],
        )
        .await?
        .get(0);
    let (_stopper, stop) = Stop::new();
    let again = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("a listing without an output was published")?;
    let after_again = stored_phase(&rebuilt).await;
    cut.store(false, Ordering::SeqCst);
    let answered_first = quiet(&fake).await;
    let recorded = recorded_requests(&rebuilt).await?;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    same(&report.verified, &conversion, "after a killed discard")?;
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let counts = counted(&report, recorded, fake.paths().len() - answered_first);
    let outcome = json!({"statement":text,"stored_phase":stored,"listed_kept":kept,
        "again":again.report(),"phase_after_again":after_again,"resumed":report.resumed,
        "rows":rows,"counts":counts});
    println!("{}", json!({"event":"killed_in_discard","outcome":outcome}));
    assert!(
        text.starts_with("UPDATE dsa_rebuild.progress SET phase="),
        "{outcome}"
    );
    assert_ne!(stored.as_deref(), Some("listing"), "{outcome}");
    assert!(kept > 0, "{outcome}");
    assert_eq!(code(&again), "rebuild_supply_mismatch", "{outcome}");
    assert_eq!(after_again.as_deref(), Some("listing"), "{outcome}");
    assert!(report.resumed, "{outcome}");
    assert_eq!(rows, json!({}), "{outcome}");
    assert_eq!(counts["holds"], true, "{outcome}");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The item-8 chain (a window without a relevant spend, so publication
/// adds the newest relevant spend below H) killed in its search for that
/// spend, at the second transaction list it reads backward (`order=desc`)
/// after the window: cNIGHT's list has given an older spend (height 10), while the
/// newest (the burn at 20) is among the burns, read after every list. The
/// same command searches again and equals the conversion. Killed instead at
/// publication (held at the opening of the gate), the same command
/// publishes again. Each build numbers the descriptors outside the table as
/// the uninterrupted build and the conversion do: no stopped run's sequence
/// values show.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_in_its_newest_spend_search_or_publication_keeps_the_conversion() -> Result {
    let profile = profile(1);
    let g = descriptor_chain(&profile, false);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    // The descriptors outside the network's table: the conversion of a test
    // chain numbers the table's own in the order its source saw them.
    let table: Vec<String> = dsa_chain::profiles::fixed_descriptor_ids(&profile)
        .into_iter()
        .map(|(unit, _)| unit)
        .collect();
    let outside = |ids: BTreeMap<String, i64>| -> BTreeMap<String, i64> {
        ids.into_iter()
            .filter(|(unit, _)| !table.contains(unit))
            .collect()
    };
    let expected = outside(unit_ids(&converted).await?);
    // The uninterrupted build and the transaction lists it reads backward
    // after the window (its first block read), which are the search's.
    let whole = Database::new().await?;
    empty(&whole, &profile).await?;
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    build(&profile, &fake, &whole, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("whole: {}", error.report()))?;
    let whole_ids = outside(unit_ids(&whole).await?);
    whole.cleanup().await?;
    let paths = fake.paths();
    let window = paths
        .iter()
        .position(|path| path.contains("/txs/cbor"))
        .ok_or("no block read in the window")?;
    let backward: Vec<String> = paths[window..]
        .iter()
        .filter(|path| path.contains("/transactions?") && path.contains("order=desc"))
        .cloned()
        .collect();
    let mut outcomes = Vec::new();
    for point in ["search", "publication"] {
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let seen = Arc::new(AtomicUsize::new(0));
        let in_window = Arc::new(AtomicBool::new(false));
        let (killer, mut killed) = watch::channel(false);
        let hook: Hook = {
            let (seen, in_window) = (seen.clone(), in_window.clone());
            Arc::new(move |path: &str, _: &mut Chain, _| {
                if path.contains("/txs/cbor") {
                    in_window.store(true, Ordering::SeqCst);
                }
                if in_window.load(Ordering::SeqCst)
                    && path.contains("/transactions?")
                    && path.contains("order=desc")
                    && seen.fetch_add(1, Ordering::SeqCst) + 1 == 2
                {
                    let _ = killer.send(true);
                }
                None
            })
        };
        let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(hook)).await;
        let (_stopper, stop) = Stop::new();
        let run = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop);
        let (statement, stored) = if point == "search" {
            tokio::select! {
                result = run => {
                    return Err(format!("the build ended before its search: {:?}",
                        result.map(|report| report.calls).map_err(|error| error.report())).into());
                }
                _ = killed.wait_for(|killed| *killed) => {}
            }
            (None, stored_phase(&rebuilt).await)
        } else {
            let (held, pid, text) = killed_at_held(
                &rebuilt,
                (
                    "dsa.position",
                    "BEFORE UPDATE ON dsa.position FOR EACH ROW WHEN (NEW.serving AND NOT OLD.serving)",
                ),
                run,
            )
            .await?;
            let stored = stored_phase(&rebuilt).await;
            held.release(pid).await?;
            (Some(text), stored)
        };
        let answered_first = quiet(&fake).await;
        let recorded = recorded_requests(&rebuilt).await?;
        let (_stopper, stop) = Stop::new();
        let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
            .await
            .map_err(|error| format!("continued after the {point} kill: {}", error.report()))?;
        let rows = harness::diff(&rebuilt.config, &converted.config).await?;
        let differs = same(&report.verified, &conversion, point)
            .err()
            .map(|error| error.to_string());
        let ids = outside(unit_ids(&rebuilt).await?);
        let counts = counted(&report, recorded, fake.paths().len() - answered_first);
        let outcome = json!({"point":point,"statement":statement,"stored_phase":stored,
            "resumed":report.resumed,"differs":differs,"rows":rows,"ids":ids,
            "ids_as_whole":ids == whole_ids,"ids_equal":ids == expected,"counts":counts});
        println!(
            "{}",
            json!({"event":"killed_in_publication_steps","outcome":outcome})
        );
        outcomes.push(outcome);
        rebuilt.cleanup().await?;
    }
    println!(
        "{}",
        json!({"event":"newest_spend_kills","backward_lists":backward,
            "ids_conversion":expected,"ids_whole":whole_ids})
    );
    assert!(backward.len() >= 2, "fewer than two backward lists");
    // The search reads the units in bytewise order, so its first list is
    // that of the smallest exact unit or governance policy (cNIGHT's on
    // Mainnet).
    let rule = dsa_chain::assets::AssetRule::from_profile(&profile);
    let first = rule
        .exact_units()
        .iter()
        .chain(rule.governance_policies())
        .min()
        .ok_or("no unit")?;
    assert!(
        backward[0].contains(&format!("/assets/{first}")),
        "the first backward list is not {first}'s: {backward:?}"
    );
    assert_eq!(whole_ids, expected, "the uninterrupted build's IDs");
    for outcome in &outcomes {
        assert_eq!(outcome["stored_phase"], "window", "{outcome}");
        assert_eq!(outcome["resumed"], true, "{outcome}");
        assert!(outcome["differs"].is_null(), "{outcome}");
        assert_eq!(outcome["rows"], json!({}), "{outcome}");
        assert_eq!(outcome["ids_as_whole"], true, "{outcome}");
        assert_eq!(outcome["ids_equal"], true, "{outcome}");
        assert_eq!(outcome["counts"]["holds"], true, "{outcome}");
    }
    assert!(
        outcomes[1]["statement"]
            .as_str()
            .is_some_and(|text| text.starts_with("UPDATE dsa.position SET serving=true")),
        "{}",
        outcomes[1]
    );
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// Mainnet profile, the edge chain's H, T and length. Block 1 mints every
/// unit of the network's table into one output (the `Script`'s rule) and
/// cNIGHT into another. Height 10 mints council-policy `03`, never spent.
/// Height 22, below H, spends block 1's table output, burns its auth unit
/// and keeps the other table units in a new output: no auth output is
/// unspent at H. Height 37, in the window, mints council-policy `02` and
/// auth again. Returns the chain and block 1's table transaction (every
/// table unit's first mint).
fn fixed_unit_chain(profile: &Profile) -> (Generated, String) {
    let ordinary = |index: u8| {
        let mut key = [0x53; 28];
        key[0] = index;
        enterprise_address(1, key)
    };
    let cnight = profile.assets.cnight.clone();
    let auth = profile.assets.auth.clone();
    let council = profile.assets.council.policy.clone();
    let table: Vec<String> = dsa_chain::profiles::fixed_descriptor_ids(profile)
        .into_iter()
        .map(|(unit, _)| unit)
        .collect();
    let mut s = Script::new(profile);
    let minted = s
        .tx()
        .mint(&cnight.policy, &cnight.name, 10)
        .output(Output::new(ordinary(0), 1_500_000).token(&cnight.policy, &cnight.name, 10));
    let table_tx = s.block(vec![minted])[1].clone();
    for height in 2..=EDGE_END {
        let transactions: Vec<Tx> = match height {
            10 => vec![
                s.tx()
                    .mint(&council, "03", 1)
                    .output(Output::new(ordinary(12), 2_000_000).token(&council, "03", 1)),
            ],
            22 => {
                let mut output = Output::new(ordinary(17), 1_900_000);
                for unit in table.iter().filter(|unit| **unit != auth.unit()) {
                    output = output.token(&unit[..56], &unit[56..], 1);
                }
                vec![
                    s.tx()
                        .input(&table_tx, 0)
                        .mint(&auth.policy, &auth.name, -1)
                        .output(output),
                ]
            }
            37 => vec![
                s.tx()
                    .mint(&council, "02", 1)
                    .output(Output::new(ordinary(14), 2_000_000).token(&council, "02", 1)),
                s.tx().mint(&auth.policy, &auth.name, 1).output(
                    Output::new(ordinary(16), 2_000_000).token(&auth.policy, &auth.name, 1),
                ),
            ],
            _ => Vec::new(),
        };
        s.block(transactions);
    }
    (s.g, table_tx)
}

/// A unit of the network's table that the base does not write: the
/// provider answers the auth unit's first mint (block 1's table
/// transaction, asked right after `/assets/{auth}`) with a height after T,
/// and auth has no output unspent at H; minted again in the window, its
/// descriptor gets the follower's next sequence value there. Built without
/// a stop, and killed once in the window (its first asset-row insert held,
/// the build dropped and its backend ended, the sequence keeping the values
/// the rolled-back insert took) then continued: each run ends in the
/// conversion's database with auth at its table ID and every descriptor by
/// the rule, or in a named refusal with nothing served; never in a bare
/// database error or with auth at another ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_table_unit_the_base_leaves_out_gets_its_table_id() -> Result {
    let profile = profile(1);
    let (g, table_tx) = fixed_unit_chain(&profile);
    let auth = profile.assets.auth.unit();
    let auth_id = dsa_chain::profiles::fixed_descriptor_ids(&profile)
        .into_iter()
        .find(|(unit, _)| *unit == auth)
        .map(|(_, id)| id)
        .ok_or("auth in the table")?;
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    let mut outcomes = Vec::new();
    for case in ["uninterrupted", "killed_in_window"] {
        let after_auth = Arc::new(AtomicBool::new(false));
        let rewritten = Arc::new(AtomicUsize::new(0));
        let hook: Hook = {
            let (asset, txs) = (format!("/assets/{auth}"), format!("/txs/{table_tx}"));
            let (after_auth, rewritten) = (after_auth.clone(), rewritten.clone());
            Arc::new(move |path: &str, chain: &mut Chain, _| {
                let path_only = path.split('?').next().unwrap_or(path);
                if path_only.ends_with(&asset) {
                    after_auth.store(true, Ordering::SeqCst);
                    return None;
                }
                if path_only.ends_with(&txs) && after_auth.swap(false, Ordering::SeqCst) {
                    let mut answer: serde_json::Value =
                        serde_json::from_str(&chain.answer(path).body).ok()?;
                    answer["block_height"] = json!(EDGE_END - 1);
                    rewritten.fetch_add(1, Ordering::SeqCst);
                    return Some(Behavior::json(answer));
                }
                None
            })
        };
        let rebuilt = Database::new().await?;
        empty(&rebuilt, &profile).await?;
        let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), Some(hook)).await;
        let mut held = None;
        if case == "killed_in_window" {
            let (_stopper, stop) = Stop::new();
            let (holder, pid, text) = killed_at_held_when(
                &rebuilt,
                (
                    "serve.ma_tx_out",
                    "BEFORE INSERT ON serve.ma_tx_out FOR EACH STATEMENT",
                    "(SELECT phase FROM dsa_rebuild.progress WHERE id=1)='window'",
                ),
                build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop),
            )
            .await?;
            holder.release(pid).await?;
            held = Some(text);
        }
        let (_stopper, stop) = Stop::new();
        let result = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop).await;
        let ended = match &result {
            Ok(report) => {
                let differs = same(&report.verified, &conversion, case)
                    .err()
                    .map(|error| error.to_string());
                json!({"published": true, "resumed": report.resumed, "differs": differs,
                    "rows": harness::diff(&rebuilt.config, &converted.config).await?})
            }
            Err(error) => json!({"published": false, "error": error.report()}),
        };
        let ids = unit_ids(&rebuilt).await?;
        let outcome = json!({"case": case, "first_mint_rewritten": rewritten.load(Ordering::SeqCst),
            "held": held, "ended": ended, "serving": serving(&rebuilt).await?,
            "auth_id": ids.get(&auth), "rule_breaks": descriptor_ids(&profile, &rebuilt).await?});
        println!(
            "{}",
            json!({"event":"table_unit_left_out","outcome":outcome})
        );
        outcomes.push(outcome);
        rebuilt.cleanup().await?;
    }
    for outcome in &outcomes {
        let ended = &outcome["ended"];
        assert_eq!(outcome["first_mint_rewritten"], 1, "{outcome}");
        if ended["published"] == true {
            // The conversion's database, auth at its table ID, every
            // descriptor by the rule.
            assert!(ended["differs"].is_null(), "{outcome}");
            assert_eq!(ended["rows"], json!({}), "{outcome}");
            assert_eq!(outcome["auth_id"], auth_id, "{outcome}");
            assert_eq!(outcome["rule_breaks"], json!([]), "{outcome}");
            assert_eq!(outcome["serving"], true, "{outcome}");
        } else {
            // A refusal by name, nothing served.
            assert_ne!(ended["error"]["error"], "database_error", "{outcome}");
            assert_eq!(outcome["serving"], false, "{outcome}");
        }
    }
    assert!(
        outcomes[1]["held"]
            .as_str()
            .is_some_and(|text| text.starts_with("INSERT INTO serve.ma_tx_out")),
        "{}",
        outcomes[1]
    );
    // The move places the table unit: both runs publish.
    for outcome in &outcomes {
        assert_eq!(outcome["ended"]["published"], true, "{outcome}");
    }
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The item-8 chain (`descriptor_chain`, case a) built until its
/// publication, killed while that opens the gate: the stored build with its
/// window final and its newest spend below H, and the sequence value the
/// rolled-back publication took for that spend's descriptor. Returns the
/// database and its provider.
async fn killed_at_publication(profile: &Profile, g: &Generated) -> Result<(Database, Fake)> {
    let rebuilt = Database::new().await?;
    empty(&rebuilt, profile).await?;
    let fake = Fake::with_chain(edge_chain(profile, g, EDGE_END), None).await;
    let (_stopper, stop) = Stop::new();
    let (held, pid, _) = killed_at_held(
        &rebuilt,
        (
            "dsa.position",
            "BEFORE UPDATE ON dsa.position FOR EACH ROW WHEN (NEW.serving AND NOT OLD.serving)",
        ),
        build(profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop),
    )
    .await?;
    held.release(pid).await?;
    Ok((rebuilt, fake))
}

/// An asset row that names no descriptor is refused at publication by name
/// (`referential_closure_failed`), as `verify`'s closure check refuses it:
/// numbering the descriptors does not give it one. The item-8 chain killed
/// at publication holds the descriptors outside the table at IDs with a
/// gap (the rolled-back publication took a sequence value); an asset row is
/// added on a cNIGHT output below H naming the ID in that gap, which the
/// numbering hands to a descriptor. The same command refuses, twice, and
/// nothing serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn an_asset_row_naming_no_descriptor_is_refused_at_publication() -> Result {
    let profile = profile(1);
    let g = descriptor_chain(&profile, false);
    let highest = dsa_chain::profiles::fixed_descriptor_ids(&profile)
        .into_iter()
        .map(|(_, id)| id)
        .max()
        .unwrap_or(0);
    let (rebuilt, fake) = killed_at_publication(&profile, &g).await?;
    let client = common::connect(&rebuilt.config).await?;
    // The IDs the descriptors outside the table hold at publication: those
    // stored and the sequence's next value, which the newest spend's
    // descriptor takes; and the IDs the numbering gives them.
    let mut before: std::collections::BTreeSet<i64> = client
        .query("SELECT id FROM serve.multi_asset WHERE id>$1", &[&highest])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    let next: i64 = client
        .query_one(
            "SELECT CASE WHEN is_called THEN last_value+1 ELSE last_value END FROM dsa.multi_asset_id_seq",
            &[],
        )
        .await?
        .get(0);
    before.insert(next);
    let after: std::collections::BTreeSet<i64> =
        (highest + 1..=highest + before.len() as i64).collect();
    let free = *after
        .difference(&before)
        .next()
        .ok_or("no gap in the descriptor IDs after the kill")?;
    let (output, row): (i64, i64) = client
        .query_one(
            "SELECT tx_out_id,max(id)+1 FROM serve.ma_tx_out WHERE tx_out_id<$1::bigint*16777216
             GROUP BY tx_out_id ORDER BY tx_out_id LIMIT 1",
            &[&i64::from(EDGE_HORIZON)],
        )
        .await
        .map(|row| (row.get(0), row.get(1)))?;
    rebuilt
        .write(&format!(
            "INSERT INTO serve.ma_tx_out(id,quantity,tx_out_id,ident) VALUES ({row},7,{output},{free})"
        ))
        .await?;
    let mut refusals = Vec::new();
    for _ in 0..2 {
        let (_stopper, stop) = Stop::new();
        let result = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop).await;
        refusals.push(match result {
            Ok(_) => json!({"published": true}),
            Err(error) => error.report(),
        });
    }
    let serves = serving(&rebuilt).await?;
    println!(
        "{}",
        json!({"event":"asset_row_naming_no_descriptor","ids_before":before,"ids_after":after,
            "orphan_ident":free,"refusals":refusals,"serving":serves})
    );
    for refusal in &refusals {
        assert_eq!(refusal["error"], "referential_closure_failed", "{refusal}");
    }
    assert!(!serves, "the database serves");
    rebuilt.cleanup().await
}

/// Descriptors are numbered by the rows the keep rule leaves. The item-8
/// chain killed at publication; then a row the keep rule removes is added
/// below H: an output of block 1's cNIGHT transaction, recorded as spent
/// before H, holding `02`, earlier on the chain than every kept row of
/// `01`, `03` and `02`. The same command publishes the conversion's
/// database without that row, and numbers `01`, `03`, `02` after the
/// table's highest ID by their kept rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn descriptor_ids_follow_the_rows_the_keep_rule_leaves() -> Result {
    let profile = profile(1);
    let g = descriptor_chain(&profile, false);
    let council = profile.assets.council.policy.clone();
    let highest = dsa_chain::profiles::fixed_descriptor_ids(&profile)
        .into_iter()
        .map(|(_, id)| id)
        .max()
        .unwrap_or(0);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &g, &converted).await?;
    let (rebuilt, fake) = killed_at_publication(&profile, &g).await?;
    let client = common::connect(&rebuilt.config).await?;
    let (tx, index, address): (i64, i32, String) = client
        .query_one(
            "SELECT tx_id,max(index)::integer+1,min(address) FROM serve.tx_out
             WHERE tx_id BETWEEN 4096 AND 8191 GROUP BY tx_id ORDER BY tx_id LIMIT 1",
            &[],
        )
        .await
        .map(|row| (row.get(0), row.get(1), row.get(2)))?;
    let ident: i64 = client
        .query_one(
            "SELECT id FROM serve.multi_asset WHERE policy=decode($1,'hex') AND name='\\x02'::bytea",
            &[&council],
        )
        .await?
        .get(0);
    let output = tx * 4096 + i64::from(index);
    rebuilt
        .write(&format!(
            "INSERT INTO serve.tx_out(id,tx_id,index,address,value,data_hash,consumed_by_tx_id)
              VALUES ({output},{tx},{index},'{address}',1000000,NULL,NULL);
             INSERT INTO serve.ma_tx_out(id,quantity,tx_out_id,ident) VALUES ({},1,{output},{ident});
             INSERT INTO dsa.consumed_before_horizon(tx_out_id) VALUES ({output})",
            output * 4096
        ))
        .await?;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("continued: {}", error.report()))?;
    let differs = same(&report.verified, &conversion, "keep rule")
        .err()
        .map(|error| error.to_string());
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let rule = descriptor_ids(&profile, &rebuilt).await?;
    let ids = unit_ids(&rebuilt).await?;
    let removed: i64 = common::connect(&rebuilt.config)
        .await?
        .query_one("SELECT count(*) FROM serve.tx_out WHERE id=$1", &[&output])
        .await?
        .get(0);
    let named = |name: &str| ids.get(&format!("{council}{name}")).copied();
    let outcome = json!({"differs":differs,"rows":rows,"rule_breaks":rule,
        "added_row_left":removed,"ids":{"01":named("01"),"02":named("02"),"03":named("03")}});
    println!(
        "{}",
        json!({"event":"keep_rule_removes_a_first_row","outcome":outcome})
    );
    assert!(outcome["differs"].is_null(), "{outcome}");
    assert_eq!(outcome["rows"], json!({}), "{outcome}");
    assert_eq!(removed, 0, "{outcome}");
    assert_eq!(outcome["rule_breaks"], json!([]), "{outcome}");
    assert_eq!(
        outcome["ids"],
        json!({"01": highest + 1, "03": highest + 2, "02": highest + 3}),
        "{outcome}"
    );
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The descriptors outside the table follow the table's highest ID also
/// when the unit that holds it is absent: auth, the highest ID of the
/// Mainnet table, is first minted after T, so the build holds no auth
/// descriptor; `01`, `03` and `02` still take the table's highest + 1, + 2
/// and + 3, and the build equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn descriptor_ids_follow_the_tables_highest_id_when_its_unit_is_absent() -> Result {
    let profile = harness::profile_of("mainnet");
    let g = descriptor_chain_with(&profile, false, true);
    let council = profile.assets.council.policy.clone();
    let table = dsa_chain::profiles::fixed_descriptor_ids(&profile);
    let auth = profile.assets.auth.unit();
    let highest = table.iter().map(|(_, id)| *id).max().unwrap_or(0);
    assert_eq!(
        table
            .iter()
            .find(|(unit, _)| *unit == auth)
            .map(|(_, id)| *id),
        Some(highest),
        "auth holds the table's highest ID"
    );
    let fake = Fake::with_chain(edge_chain(&profile, &g, EDGE_END), None).await;
    let (_, built, _) =
        built_equal_ids(&profile, &g, &fake, "the table's highest unit absent").await?;
    let named = |name: &str| built.get(&format!("{council}{name}")).copied();
    let ids =
        json!({"auth": built.get(&auth), "01": named("01"), "03": named("03"), "02": named("02")});
    println!("{}", json!({"event":"table_highest_absent","ids":ids}));
    assert_eq!(
        ids,
        json!({"auth": null, "01": highest + 1, "03": highest + 2, "02": highest + 3})
    );
    Ok(())
}

/// A build whose window a check closed, killed inside the clear before it
/// commits (held at its truncation of the served tables): nothing of the
/// clear stays, the build is still closed by the check, and the same
/// command clears it again and equals the conversion row by row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_build_killed_in_its_clear_is_cleared_again() -> Result {
    let profile = profile(1);
    let ten = ten_chain(&profile);
    let converted = Database::new().await?;
    let (source, conversion) = edge_conversion(&profile, &ten.g, &converted).await?;
    let rebuilt = Database::new().await?;
    empty(&rebuilt, &profile).await?;
    let on = Arc::new(AtomicBool::new(true));
    let fake = Fake::with_chain(
        edge_chain(&profile, &ten.g, EDGE_END),
        Some(swapped(&profile, &ten, on.clone())),
    )
    .await;
    let (_stopper, stop) = Stop::new();
    let error = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .err()
        .ok_or("the build with swapped amounts published")?;
    assert_eq!(code(&error), "asset_conservation", "{}", error.report());
    on.store(false, Ordering::SeqCst);
    let (_stopper, stop) = Stop::new();
    let (held, pid, text) = killed_at_held(
        &rebuilt,
        (
            "serve.block",
            "BEFORE TRUNCATE ON serve.block FOR EACH STATEMENT",
        ),
        build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop),
    )
    .await?;
    held.release(pid).await?;
    let client = common::connect(&rebuilt.config).await?;
    let (reason, blocks): (String, i64) = client
        .query_one(
            "SELECT (SELECT reason FROM dsa.position WHERE id=1),(SELECT count(*) FROM serve.block)",
            &[],
        )
        .await
        .map(|row| (row.get(0), row.get(1)))?;
    let stored = stored_phase(&rebuilt).await;
    let answered_first = quiet(&fake).await;
    let recorded = recorded_requests(&rebuilt).await?;
    let (_stopper, stop) = Stop::new();
    let report = build(&profile, &fake, &rebuilt, EDGE_HORIZON, EDGE_TARGET, stop)
        .await
        .map_err(|error| format!("cleared again: {}", error.report()))?;
    same(&report.verified, &conversion, "cleared again")?;
    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
    let ids = descriptor_ids(&profile, &rebuilt).await?;
    let counts = counted(&report, recorded, fake.paths().len() - answered_first);
    let outcome = json!({"statement":text,"reason_after_kill":reason,"blocks_after_kill":blocks,
        "stored_phase":stored,"resumed":report.resumed,"rows":rows,"descriptor_ids":ids,
        "counts":counts});
    println!("{}", json!({"event":"killed_in_clear","outcome":outcome}));
    assert!(text.starts_with("TRUNCATE serve."), "{outcome}");
    assert_eq!(reason, "asset_conservation", "{outcome}");
    assert!(blocks > 0, "{outcome}");
    assert!(report.resumed, "{outcome}");
    assert_eq!(rows, json!({}), "{outcome}");
    assert_eq!(ids, json!([]), "{outcome}");
    assert_eq!(counts["holds"], true, "{outcome}");
    rebuilt.cleanup().await?;
    converted.cleanup().await?;
    source.database.cleanup().await
}

/// The fixed `multi_asset` IDs of Mainnet and Preprod that a build writes
/// are the IDs the published snapshot files hold: each `*.snapshot` file of
/// the directory in DSA_RELEASE_FILES is restored and its fixed descriptors
/// compared with the network's table. The descriptors a file holds outside
/// the table, which a build numbers by its own rule, are printed with their
/// IDs. Without the variable the test says so and passes: the files are not
/// part of the repository.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn fixed_descriptor_ids_are_those_of_the_published_files() -> Result {
    let Ok(directory) = std::env::var("DSA_RELEASE_FILES") else {
        println!("DSA_RELEASE_FILES is not set: no published file is compared");
        return Ok(());
    };
    let mut compared = Vec::new();
    for entry in std::fs::read_dir(&directory)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_owned();
        if !name.ends_with(".snapshot") {
            continue;
        }
        let network = name.split('-').next().unwrap_or_default();
        let profile = Profile::load(network)?;
        let database = Database::new().await?;
        let mut store = dsa_store::Store::connect(database.config.clone(), None).await?;
        store
            .restore(&profile, &path, None)
            .await
            .map_err(harness::named)?;
        let stored: BTreeMap<String, i64> = common::connect(&database.config)
            .await?
            .query(
                "SELECT encode(policy,'hex')||encode(name,'hex'),id FROM serve.multi_asset",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let table = dsa_chain::profiles::fixed_descriptor_ids(&profile);
        let differing: Vec<_> = table
            .iter()
            .filter(|(unit, id)| stored.get(unit) != Some(id))
            .map(|(unit, id)| json!({"unit": unit, "table": id, "file": stored.get(unit)}))
            .collect();
        let ids: BTreeMap<&String, Option<&i64>> = table
            .iter()
            .map(|(unit, _)| (unit, stored.get(unit)))
            .collect();
        let outside: BTreeMap<&String, &i64> = stored
            .iter()
            .filter(|(unit, _)| !table.iter().any(|(fixed, _)| fixed == *unit))
            .collect();
        compared.push(
            json!({"file": name, "fixed": table.len(), "differing": differing,
            "ids": ids, "outside_table": outside}),
        );
        drop(store);
        database.cleanup().await?;
        assert!(differing.is_empty(), "{name}: {differing:?}");
    }
    println!(
        "{}",
        json!({"event":"fixed_descriptor_ids","compared":compared})
    );
    assert!(!compared.is_empty(), "no snapshot file in {directory}");
    Ok(())
}

/// The table of fixed descriptor IDs of Mainnet and Preprod is the one read
/// from the published snapshot files (`fixtures/published-fixed-descriptors.json`,
/// recorded by the test above with DSA_RELEASE_FILES).
#[test]
fn the_fixed_descriptor_ids_are_those_recorded_from_the_published_files() {
    let recorded: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/published-fixed-descriptors.json"))
            .expect("the fixture");
    let files = recorded["files"].as_object().expect("the files");
    for network in ["mainnet", "preprod"] {
        let profile = Profile::load(network).expect("the profile");
        let table: BTreeMap<String, i64> = dsa_chain::profiles::fixed_descriptor_ids(&profile)
            .into_iter()
            .collect();
        let (name, ids) = files
            .iter()
            .find(|(name, _)| name.starts_with(&format!("{network}-")))
            .expect("a file of the network");
        let ids: BTreeMap<String, i64> =
            serde_json::from_value(ids.clone()).expect("the recorded IDs");
        assert_eq!(table, ids, "{name}");
    }
}

/// A rebuilt database follows on: after the build, the follower makes more
/// blocks final while the oldest heights age past the retention, so that
/// the horizon moves and the outputs spent before it stay recorded; after
/// each round the database equals a conversion of the full history at its
/// new horizon and target. DSA_REBUILD_FOLLOW_CASES chains (default 4).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL server"]
async fn a_rebuilt_database_follows_through_a_horizon_advance() -> Result {
    let cases = setting("DSA_REBUILD_FOLLOW_CASES", 4);
    let parallel = setting("DSA_REBUILD_PARALLEL", 4).clamp(1, 16);
    let workers = (0..parallel).map(|worker| async move {
        let mut source = Source::new().await?;
        let converted = Database::new().await?;
        let rebuilt = Database::new().await?;
        let (mut chains, mut advances, mut rounds) = (0_u64, 0_u64, 0_u64);
        let mut seed = 1_000 + worker;
        while seed < 1_000 + cases {
            let mut random = Random::new(seed ^ 0x0d2b_d2b0);
            let case = Case::new(seed, &mut random).await?;
            let conversion = case.convert(&mut source, &converted).await?;
            empty(&rebuilt, &case.profile).await?;
            let fake = Fake::start(&case.g, &case.profile).await;
            let (_stopper, stop) = Stop::new();
            let report = build(&case.profile, &fake, &rebuilt, case.horizon, case.target, stop)
                .await
                .map_err(|error| format!("seed {seed}: {}", error.report()))?;
            same(&report.verified, &conversion, &format!("seed {seed} built"))?;
            let last_target = case.g.blocks.last().unwrap().height - K;
            let mut target = case.target;
            while target < last_target {
                let next = (target + 1 + random.below(8) as u32).min(last_target);
                let aged = target.saturating_sub(random.below(4) as u32);
                common::connect(&rebuilt.config)
                    .await?
                    .execute(
                        "UPDATE dsa.first_served SET first_served_at=first_served_at-interval '2 days' WHERE height<=$1",
                        &[&(aged as i32)],
                    )
                    .await?;
                let mut store = dsa_store::Store::connect(rebuilt.config.clone(), None).await?;
                let before = store
                    .follow_state(&case.profile)
                    .await
                    .map_err(harness::named)?
                    .horizon
                    .height;
                support::follow_to(
                    &case.profile,
                    &fake,
                    &rebuilt.config,
                    Settings {
                        prune_interval: Duration::from_secs(60),
                        ..support::until(next)
                    },
                )
                .await
                .map_err(|error| format!("seed {seed} to {next}: {}", error.report()))?;
                let state = store
                    .follow_state(&case.profile)
                    .await
                    .map_err(harness::named)?;
                advances += u64::from(state.horizon.height > before);
                let above = store
                    .headers_above(state.target.height)
                    .await
                    .map_err(harness::named)?;
                let headers = (source.through + 1..=state.target.height)
                    .map(|height| header(case.g.block(height).unwrap()))
                    .chain(above)
                    .collect::<Vec<_>>();
                source
                    .extend(&case.g, &case.history, state.target.height, &headers)
                    .await?;
                let conversion = convert(
                    &converted,
                    &source.database,
                    &case.profile,
                    state.horizon.height,
                    DAY,
                )
                .await?;
                let verified = store.verify(&case.profile).await.map_err(harness::named)?;
                let context = format!(
                    "seed {seed} followed to H {} T {}",
                    state.horizon.height, state.target.height
                );
                if let Err(error) = same(&verified, &conversion, &context) {
                    let rows = harness::diff(&rebuilt.config, &converted.config).await?;
                    return Err(format!("{error}; rows {rows}").into());
                }
                target = next;
                rounds += 1;
            }
            chains += 1;
            seed += parallel;
        }
        source.database.cleanup().await?;
        converted.cleanup().await?;
        rebuilt.cleanup().await?;
        Result::<(u64, u64, u64)>::Ok((chains, rounds, advances))
    });
    let (mut chains, mut rounds, mut advances) = (0, 0, 0);
    for result in futures_util::future::join_all(workers).await {
        let (c, r, a) = result?;
        chains += c;
        rounds += r;
        advances += a;
    }
    println!(
        "{}",
        json!({"event":"rebuilt_then_followed","chains":chains,"rounds":rounds,"horizon_advances":advances})
    );
    assert_eq!(chains, cases);
    assert!(advances > 0, "no horizon moved");
    Ok(())
}

/// The command refuses a window longer than the retention, a horizon above
/// the target and a window given with a horizon before it connects
/// anywhere.
#[test]
fn the_command_checks_its_positions_before_connecting() {
    for (arguments, error, flag) in [
        (
            vec!["--retention-seconds", "86400", "--window-seconds", "172800"],
            "window_above_retention",
            "--window-seconds",
        ),
        (
            vec!["--horizon-block", "10", "--target-block", "5"],
            "horizon_above_target",
            "--horizon-block",
        ),
        (
            vec!["--horizon-block", "10", "--window-seconds", "86400"],
            "window_with_horizon",
            "--window-seconds",
        ),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_db-sync-alt"))
            .args([
                "rebuild",
                "--database",
                "host=127.0.0.1 port=1 user=nobody dbname=none",
                "--network",
                "preprod",
                "--provider-key-file",
                "/nonexistent",
            ])
            .args(&arguments)
            .env_clear()
            .output()
            .expect("the binary runs");
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
        let refusal: serde_json::Value =
            serde_json::from_slice(output.stderr.split(|byte| *byte == b'\n').next().unwrap())
                .expect("a JSON refusal");
        assert_eq!(
            refusal,
            json!({"error": error, "flag": flag}),
            "{arguments:?}"
        );
    }
}
