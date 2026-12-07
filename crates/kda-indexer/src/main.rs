use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use kda_indexer::config::{Config, LogConfig};
use tracing_subscriber::EnvFilter;

/// jemalloc replaces glibc malloc, whose per-thread arenas kept freed memory resident (run
/// MEM). Linux and macOS only; the symbols are `_rjem_` prefixed, so nothing else
/// in the process is affected.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's embedded configuration (read at its first allocation; no environment variable
/// needed): a background thread returns dirty and muzzy pages to the OS within about 5 s.
/// `malloc_conf` is a `const char *` in C, so this is a thin pointer to a NUL-terminated array.
#[cfg(target_os = "linux")]
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
pub static malloc_conf: &[u8; 63] =
    b"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000\0";

/// macOS (development only): jemalloc has no background threads there and prints a warning
/// when asked for one, so the same decay times without that option.
#[cfg(target_os = "macos")]
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
pub static malloc_conf: &[u8; 40] = b"dirty_decay_ms:5000,muzzy_decay_ms:5000\0";

#[derive(Parser)]
#[command(name = "kda-indexer", version, about = "Kadena chainweb indexer")]
struct Cli {
    /// Path to the TOML config file.
    #[arg(long, short, global = true, default_value = "config.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Configuration utilities.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Probe node routes and limits.
    Probe {
        /// Call each client method once and print sizes (client smoke check).
        #[arg(long)]
        smoke: bool,
        /// Report path (default test-runs/probe-<network>.json).
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Fetch, decode and round-trip a bounded height range.
    Dump {
        /// First height (number or `tip-N`). `tip` is the final tip: the lowest cut height
        /// minus `ingest.finality_depth`; heights above it are refused.
        #[arg(long)]
        from: String,
        /// Last height, inclusive (number or `tip-N`, at most the final tip).
        #[arg(long)]
        to: String,
        /// Restrict to these chains (default: every chain that exists at each height).
        #[arg(long, value_delimiter = ',')]
        chains: Option<Vec<u8>>,
        /// Print one JSON line per tx instead of only the summary.
        #[arg(long)]
        json: bool,
        /// Write (kind, len, record) frames plus a `.dict.json` side file.
        #[arg(long)]
        records_out: Option<PathBuf>,
        /// Also write the summary as JSON.
        #[arg(long)]
        summary_out: Option<PathBuf>,
        /// Run index extraction (postings, defpacts, code hashes) and the adjacent-ref
        /// encoding round trip; print per-family posting counts.
        #[arg(long)]
        index: bool,
        /// Recompute the payload Merkle roots per block from the served leaves and
        /// from the built records; print verified / mismatch per block and write a summary
        /// JSON (default `test-runs/dump-merkle-<network>-<from>-<to>.json`).
        #[arg(long)]
        merkle: bool,
    },
    /// Fetch canonical blocks into frozen segments (resumes at the manifest frontier).
    Backfill {
        /// First height (number or `tip-N`); ignored when segments exist (resume).
        #[arg(long)]
        from: String,
        /// Last height, inclusive (number or `tip-N`); clamped to the final tip and to whole
        /// steps.
        #[arg(long)]
        to: String,
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Canonical header walk: auto (cut, switching to anchors when slow), cut or anchor.
        #[arg(long, default_value = "auto", hide = true)]
        header_mode: kdx_ingest::HeaderMode,
    },
    /// Refetch one frozen range or step from the node and swap it in crash-safely (repair
    /// or deep-reorg recovery). Compares record counts and the content digest, logs the
    /// blake3 of every stored and rebuilt file. Takes the data dir lock.
    RebuildRange {
        /// Start height of the 100k range to rebuild.
        #[arg(long, conflicts_with = "step", required_unless_present = "step")]
        range: Option<u32>,
        /// Start height of the step to rebuild.
        #[arg(long)]
        step: Option<u32>,
        /// Build and compare, then remove the rebuilt files (no swap).
        #[arg(long)]
        dry_run: bool,
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Canonical header walk: auto, cut or anchor.
        #[arg(long, default_value = "auto", hide = true)]
        header_mode: kdx_ingest::HeaderMode,
    },
    /// Index the network: backfill what is final, then follow the tip and freeze (until
    /// SIGTERM/SIGINT).
    Run {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Dev: start an empty store at this height (number or `tip-N`, N below the lowest
        /// cut height; aligned down to a step) instead of backfilling history.
        #[arg(long, hide = true)]
        start_height: Option<String>,
        /// Dev: stop each chain at this height and exit when all are there.
        #[arg(long, hide = true)]
        until: Option<u32>,
        #[arg(long, default_value = "auto", hide = true)]
        header_mode: kdx_ingest::HeaderMode,
    },
    /// Serve the APIs read-only over a data dir another process writes (no ingest, no lock).
    Serve {
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// Dev: `run` without the freezer.
    /// Print an OpenAPI document (no config needed): the native API, or with `--compat` the
    /// chainweb-data compatible API.
    #[command(hide = true)]
    Openapi {
        /// The compat API instead of the native one.
        #[arg(long)]
        compat: bool,
    },
    /// GraphQL schema tools (no config needed; default limits).
    Graphql {
        #[command(subcommand)]
        action: GraphqlAction,
    },
    #[command(hide = true)]
    Tail {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long)]
        start_height: Option<String>,
        #[arg(long)]
        until: Option<u32>,
    },
    /// Undo one chain's hot blocks above a height (indexer stopped; the tail re-applies them).
    Unwind {
        #[arg(long)]
        chain: u8,
        /// Undo the chain's hot blocks above this height.
        #[arg(long)]
        to: Option<u32>,
        /// Clear the chain's halted state (after a reorg deeper than the finality depth).
        #[arg(long)]
        clear_halt: bool,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// Hot store maintenance (hidden; development aid).
    #[command(hide = true)]
    Hot {
        #[command(subcommand)]
        action: HotAction,
    },
    /// Read-only checks of stored data.
    Verify {
        #[command(subcommand)]
        what: VerifyWhat,
    },
    /// Write a consistent copy of the data dir (hard-linked segments, compacted hot store).
    /// Reads only; can run beside a live `run`. The result is a data dir for `serve` and `run`.
    Snapshot {
        /// New directory (must not exist or be empty).
        #[arg(long)]
        out: PathBuf,
        /// Source data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Copy the segment files instead of hard-linking (another filesystem).
        #[arg(long)]
        copy: bool,
    },
    /// Build the stored per-key row counts behind GraphQL `totalCount` from every record and
    /// mark them ready (idempotent; takes the data dir lock, so the service is stopped).
    /// `--check` only counts and compares with the stored table (read-only).
    ReconcileCounts {
        /// Worker threads (default `[balances] history_walk_threads`, else the cores less 2).
        #[arg(long)]
        threads: Option<usize>,
        #[arg(long)]
        check: bool,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// Build the module holders table behind `balance(module:)` without `accountName` from
    /// every record and mark it ready (a store built before the table; idempotent; takes the
    /// data dir lock, so the service is stopped). `--check` only compares (read-only).
    ReconcileHolders {
        /// Worker threads (default `[balances] history_walk_threads`, else the cores less 2).
        #[arg(long)]
        threads: Option<usize>,
        #[arg(long)]
        check: bool,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// Balances: rerun the seed, mark every row dirty, or print the reconcile
    /// status. `run` seeds and reconciles by itself; `--seed` and `--all` take the data dir
    /// lock (service stopped), `--status` only reads.
    ReconcileBalances {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Run (or resume) the seed walk: mark every known (account, module, chain) dirty,
        /// then the receivers pass (D1, once per store) for event-less pre-coin-v3 credits.
        #[arg(long, conflicts_with_all = ["all", "status", "nft_fill"])]
        seed: bool,
        /// With `--seed`: only count what the receivers pass (D1) would mark (candidates,
        /// new names, rows skipped because they exist, rows it would mark). Read-only; the
        /// posting seed does not run.
        #[arg(long, requires = "seed")]
        dry_run: bool,
        /// Run the NFT history fill again (ledger events). The dirty rows it
        /// marks are read by the next `run`.
        #[arg(long, conflicts_with_all = ["seed", "all", "status"])]
        nft_fill: bool,
        /// Mark every `Balances` row dirty (the next `run` re-reads them all).
        #[arg(long, conflicts_with_all = ["seed", "status", "nft_fill"])]
        all: bool,
        /// Dirty rows, rate, ETA and seed state.
        #[arg(long, conflicts_with_all = ["seed", "all", "nft_fill", "rewalk"])]
        status: bool,
        /// Re-mark and re-walk these modules now (comma-separated, e.g.
        /// `free.wiza,kaddex.skdx`): marks every row their postings name, and queues their D3
        /// history walk with the daily spacing reset (a walk in progress restarts from 0 with
        /// its own tokens). The service runs the walk; the marks are read by the next `run`.
        /// `coin` is refused (use --seed or --all).
        #[arg(
            long,
            value_delimiter = ',',
            num_args = 1..,
            conflicts_with_all = ["seed", "all", "status", "nft_fill"]
        )]
        rewalk: Vec<String>,
    },
    /// Code search index (`search/`): rebuild it, or query it (dev aid).
    Search {
        #[command(subcommand)]
        action: SearchAction,
    },
    /// Frozen segments: list the manifest, check files and indexes.
    Segments {
        #[command(subcommand)]
        action: SegmentsAction,
    },
    /// Read stored records back (hot store first, then frozen segments).
    Inspect {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long, global = true)]
        data_dir: Option<PathBuf>,
        #[command(subcommand)]
        what: InspectWhat,
    },
    /// Measure record and compression sizes.
    Measure {
        /// Records file from `dump` (recent era).
        #[arg(long)]
        records: PathBuf,
        /// Second records file (historical era) for the cross-era dictionary check.
        #[arg(long)]
        records_b: Option<PathBuf>,
        /// JSON report path.
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Subcommand)]
enum HotAction {
    /// Open (or initialise) the hot store; print Meta, table counts, dict sizes, geometry.
    Stats {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Also print a blake3 digest per table (replay checks).
        #[arg(long)]
        digest: bool,
    },
    /// Remove an optional posting family from the hot store (offline, takes the lock):
    /// its `TailPostings` rows, its undo ops and its readiness key. `sndr` (required before
    /// going back to a binary without it) or `ptok` (the opt-in param-token index; drop it
    /// before going back to a binary that does not know the family).
    DropFamily {
        /// Family name (`sndr` or `ptok`).
        family: String,
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum GraphqlAction {
    /// Print the served schema (SDL) to stdout.
    PrintSchema,
    /// Validate each `*.graphql` operation document in DIR against the served schema and
    /// limits (validation only, no resolver runs): `in-scope`, `invalid: ...` or `limit: ...`.
    CheckOps {
        dir: PathBuf,
        /// One JSON array instead of text lines.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum SearchAction {
    /// Build the code index from the hot store and segments into `search.new/`, then swap it
    /// in for `search/`. Read-only on the store; can run beside `run`.
    Rebuild {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Census and size projection only (distinct bodies, projected size, mode decision).
        /// Nothing durable is written; the trial index in `search.dryrun/` is removed.
        #[arg(long)]
        dry_run: bool,
        /// Index mode: auto, full or fallback (default: `[search] mode`).
        #[arg(long)]
        mode: Option<String>,
        /// Docs of the projection's trial index.
        #[arg(long, default_value_t = 1_000_000)]
        trial_docs: u64,
    },
    /// Print the candidate code bodies of a LIKE pattern (dev aid).
    Query {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Postgres LIKE pattern, matched as `%pattern%`.
        pattern: String,
        /// Matches to print.
        #[arg(long, default_value_t = 20)]
        show: usize,
    },
}

#[derive(Subcommand)]
enum VerifyWhat {
    /// Recompute payload Merkle roots from stored records (leaves re-rendered) and compare
    /// them with the stored roots and the `merkle_verified` bit. Read-only; a fresh read
    /// txn per chunk. Classes ok / ok_unflagged / bad_flagged / bad_legacy / bad_other;
    /// exit 1 on any bad_flagged, bad_other or render error.
    Merkle {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// First height (default: the lowest stored height).
        #[arg(long)]
        from: Option<u32>,
        /// Last height, inclusive (default: the highest stored height).
        #[arg(long)]
        to: Option<u32>,
        /// Restrict to these chains (default: all).
        #[arg(long, value_delimiter = ',')]
        chains: Option<Vec<u8>>,
        /// Check N random (height, chain) blocks (default 1000 when --all is not given).
        #[arg(long, conflicts_with = "all")]
        sample: Option<u64>,
        /// Check every stored block in the range.
        #[arg(long)]
        all: bool,
        /// JSON output.
        #[arg(long)]
        json: bool,
    },
    /// Check the name dictionaries: names held under two ids, `DictFwd`/`DictRev` rows that
    /// disagree, and ids that are not dense; for each account id it lists, the `Balances`,
    /// `BalanceDirty`, `NftBalances` and `NftDetails` holder rows stored under it. Read-only,
    /// no data dir lock (runs beside `run`), short read txns, memory bounded by the problems
    /// found; exit 1 on any problem.
    Dict {
        /// Data directory (default: `data_dir` from the config).
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// JSON output.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum SegmentsAction {
    /// Manifest entries with counts, sizes, index kinds, frontier and next TxNum.
    List {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// JSON output.
        #[arg(long)]
        json: bool,
    },
    /// Check manifest, blake3 of every file and TxNum density; exit 1 on any error.
    Check {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Also decode every record and resolve every rk, bh and posting list.
        #[arg(long)]
        deep: bool,
    },
    /// Digest of each range or step. `--content`: blake3 over the decoded records in
    /// (height, chain, tx index) order with names resolved (equal for the same blocks
    /// whatever the dictionary ids or compression); otherwise blake3 of the files.
    Digest {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long)]
        content: bool,
        /// Only the entry starting at this height.
        #[arg(long)]
        start: Option<u32>,
    },
    /// Add the sender index (`sndr.pst`) and the key filters (`kf.fil`) to every range and
    /// step that lacks them, then backfill the hot store's sender postings. `--only ptok`
    /// adds the param-token postings (`ptok.pst`, hot `Meta ptok_hot`) for the compat
    /// `/txs/events?param=` seek instead. Offline (stop the service), crash-safe and
    /// resumable; prints a JSON report. `--status` prints the coverage and changes nothing.
    AddIndex {
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Entries built in parallel.
        #[arg(long, default_value_t = 4)]
        jobs: usize,
        /// Build only one of the two files: `sndr` or `filter`; or `ptok` (never built
        /// by default).
        #[arg(long)]
        only: Option<String>,
        /// Build and check every entry in a scratch dir, swap nothing, write nothing.
        #[arg(long)]
        dry_run: bool,
        /// Print which entries and whether the hot store have each optional index (JSON);
        /// read-only, takes no lock.
        #[arg(long, conflicts_with_all = ["dry_run", "only"])]
        status: bool,
    },
}

#[derive(Subcommand)]
enum InspectWhat {
    /// A tx by request key (base64url).
    Tx { reqkey: String },
    /// A block by chain and height.
    Block { chain: u8, height: u32 },
    /// A block by hash (base64url).
    BlockHash { hash: String },
    /// Posting list of an entity, newest first: family acct|xfer|pk|evt|code|pact; name is
    /// an account, public key, qualified event name (`coin.TRANSFER`, or `coin.*` for the
    /// module), code-hash hex or pactId (base64url).
    Postings {
        family: String,
        name: String,
        /// Token module for `xfer` (e.g. `coin`).
        #[arg(long)]
        module: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Oldest first: walk the frozen lists from the lowest range up, lazily (stops at
        /// `--limit`), then the hot rows.
        #[arg(long)]
        oldest: bool,
    },
    /// Dev: loop read views (postings walk, request-key lookups, cursors) for N seconds
    /// beside a running indexer; reports duplicates, order breaks, lookup misses, errors.
    #[command(hide = true)]
    ViewCheck {
        #[arg(long, default_value_t = 600)]
        seconds: u64,
    },
    /// Dev: random `NftBalances` rows; with --compare-node, each is re-read with
    /// `get-balance` from the node (rows older than the node's tip by a changed balance are
    /// reported as `skew`, not as mismatches, when the row is stale or its chain moved on).
    #[command(hide = true)]
    NftCheck {
        #[arg(long, default_value_t = 20)]
        count: usize,
        #[arg(long)]
        compare_node: bool,
    },
    /// Random frozen and hot txs; with --compare-node, refetch each block and require
    /// byte-identical rendered tx, output, miner data and an equal header.
    Sample {
        #[arg(long, default_value_t = 20)]
        count: usize,
        #[arg(long)]
        compare_node: bool,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Parse the config and print it back as TOML.
    Check,
}

fn init_logging(log: &LogConfig) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&log.level));
    let b = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if log.format == "json" {
        b.json().init();
    } else {
        b.init();
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    if let Command::Openapi { compat } = cli.command {
        println!(
            "{}",
            if compat {
                kdx_api::openapi::compat_json()
            } else {
                kdx_api::openapi::json()
            }
        );
        return Ok(());
    }
    if let Command::Graphql { action } = &cli.command {
        return match action {
            GraphqlAction::PrintSchema => {
                print!("{}", kda_indexer::cmd::graphql::print_schema());
                Ok(())
            }
            GraphqlAction::CheckOps { dir, json } => {
                kda_indexer::cmd::graphql::check_ops(dir, *json).await
            }
        };
    }
    let cfg = Config::load(&cli.config)?;
    init_logging(&cfg.log);
    kdx_hot::nft::set_ledgers(cfg.nft.ledgers.clone());
    kdx_hot::balances::set_marking(cfg.balances.enabled);
    kdx_metrics::init(&cfg.network, env!("CARGO_PKG_VERSION"), env!("KDX_GIT_SHA"));
    let res = match cli.command {
        Command::Config {
            action: ConfigAction::Check,
        } => {
            print!(
                "{}",
                toml::to_string_pretty(&cfg).context("serialising config")?
            );
            Ok(())
        }
        Command::Openapi { .. } | Command::Graphql { .. } => Ok(()),
        Command::Probe { smoke, out } => kda_indexer::cmd::probe::run(&cfg, smoke, out).await,
        Command::Dump {
            from,
            to,
            chains,
            json,
            records_out,
            summary_out,
            index,
            merkle,
        } => {
            kda_indexer::cmd::dump::run(
                &cfg,
                kda_indexer::cmd::dump::DumpArgs {
                    from,
                    to,
                    chains,
                    json,
                    records_out,
                    summary_out,
                    index,
                    merkle,
                },
            )
            .await
        }
        Command::RebuildRange {
            range,
            step,
            dry_run,
            data_dir,
            header_mode,
        } => {
            let (kind, start) = match (range, step) {
                (Some(s), _) => (kdx_segment::RangeKind::Range, s),
                (None, Some(s)) => (kdx_segment::RangeKind::Step, s),
                (None, None) => anyhow::bail!("--range or --step is required"),
            };
            kda_indexer::cmd::rebuild::run(
                &cfg,
                data_dir.as_deref().unwrap_or(&cfg.data_dir),
                kind,
                start,
                header_mode,
                dry_run,
            )
            .await
        }
        Command::Backfill {
            from,
            to,
            data_dir,
            header_mode,
        } => {
            kda_indexer::cmd::backfill::run(
                &cfg,
                data_dir.as_deref().unwrap_or(&cfg.data_dir),
                &from,
                &to,
                header_mode,
            )
            .await
        }
        Command::Hot {
            action: HotAction::Stats { data_dir, digest },
        } => {
            kda_indexer::cmd::hot::stats(&cfg, data_dir.as_deref().unwrap_or(&cfg.data_dir), digest)
        }
        Command::Hot {
            action: HotAction::DropFamily { family, data_dir },
        } => kda_indexer::cmd::hot::drop_family(
            &cfg,
            data_dir.as_deref().unwrap_or(&cfg.data_dir),
            &family,
        ),
        Command::Run {
            data_dir,
            start_height,
            until,
            header_mode,
        } => {
            kda_indexer::cmd::run::run(
                &cfg,
                kda_indexer::cmd::run::RunArgs {
                    data_dir: data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
                    start_height,
                    until,
                    freeze: true,
                    header_mode,
                },
            )
            .await
        }
        Command::Serve { data_dir } => {
            kda_indexer::cmd::serve::run(&cfg, data_dir.as_deref().unwrap_or(&cfg.data_dir)).await
        }
        Command::Tail {
            data_dir,
            start_height,
            until,
        } => {
            kda_indexer::cmd::run::run(
                &cfg,
                kda_indexer::cmd::run::RunArgs {
                    data_dir: data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
                    start_height,
                    until,
                    freeze: false,
                    header_mode: kdx_ingest::HeaderMode::Auto,
                },
            )
            .await
        }
        Command::Unwind {
            chain,
            to,
            clear_halt,
            data_dir,
        } => kda_indexer::cmd::unwind::run(
            &cfg,
            data_dir.as_deref().unwrap_or(&cfg.data_dir),
            chain,
            to,
            clear_halt,
        ),
        Command::Verify {
            what:
                VerifyWhat::Merkle {
                    data_dir,
                    from,
                    to,
                    chains,
                    sample,
                    all,
                    json,
                },
        } => kda_indexer::cmd::verify::merkle(kda_indexer::cmd::verify::MerkleArgs {
            data_dir: data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
            from,
            to,
            chains,
            sample,
            all,
            json,
        }),
        Command::Verify {
            what: VerifyWhat::Dict { data_dir, json },
        } => {
            kda_indexer::cmd::verify::dict(&data_dir.unwrap_or_else(|| cfg.data_dir.clone()), json)
        }
        Command::Snapshot {
            out,
            data_dir,
            copy,
        } => kda_indexer::cmd::snapshot::run(kda_indexer::cmd::snapshot::SnapshotArgs {
            data_dir: data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
            out,
            copy,
        }),
        Command::ReconcileCounts {
            threads,
            check,
            data_dir,
        } => kda_indexer::cmd::counts::run(
            &cfg,
            data_dir.as_deref().unwrap_or(&cfg.data_dir),
            threads,
            check,
        ),
        Command::ReconcileHolders {
            threads,
            check,
            data_dir,
        } => kda_indexer::cmd::counts::run_holders(
            &cfg,
            data_dir.as_deref().unwrap_or(&cfg.data_dir),
            threads,
            check,
        ),
        Command::ReconcileBalances {
            data_dir,
            seed,
            dry_run,
            nft_fill,
            all,
            status,
            rewalk,
        } => {
            use kda_indexer::cmd::reconcile::Mode;
            let mode = match (seed, all, status, nft_fill) {
                _ if !rewalk.is_empty() => Mode::Rewalk(rewalk),
                (true, _, _, _) if dry_run => Mode::SeedDryRun,
                (true, _, _, _) => Mode::Seed,
                (_, true, _, _) => Mode::All,
                (_, _, true, _) => Mode::Status,
                (_, _, _, true) => Mode::NftFill,
                _ => {
                    anyhow::bail!(
                        "reconcile-balances needs --seed, --all, --status, --nft-fill or --rewalk"
                    )
                }
            };
            kda_indexer::cmd::reconcile::run(
                &cfg,
                data_dir.as_deref().unwrap_or(&cfg.data_dir),
                mode,
            )
            .await
        }
        Command::Search { action } => match action {
            SearchAction::Rebuild {
                data_dir,
                dry_run,
                mode,
                trial_docs,
            } => kda_indexer::cmd::search::rebuild(
                &cfg,
                kda_indexer::cmd::search::RebuildArgs {
                    data_dir: data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
                    dry_run,
                    mode,
                    trial_docs,
                },
            ),
            SearchAction::Query {
                data_dir,
                pattern,
                show,
            } => kda_indexer::cmd::search::query(
                &cfg,
                data_dir.unwrap_or_else(|| cfg.data_dir.clone()),
                &pattern,
                show,
            ),
        },
        Command::Segments { action } => match action {
            SegmentsAction::List { data_dir, json } => {
                kda_indexer::cmd::segments::list(data_dir.as_deref().unwrap_or(&cfg.data_dir), json)
            }
            SegmentsAction::Check { data_dir, deep } => kda_indexer::cmd::segments::check(
                data_dir.as_deref().unwrap_or(&cfg.data_dir),
                deep,
            ),
            SegmentsAction::AddIndex {
                data_dir,
                jobs,
                only,
                dry_run,
                status,
            } => {
                let dd = data_dir.as_deref().unwrap_or(&cfg.data_dir);
                if status {
                    kda_indexer::cmd::segments::add_index_status(dd)
                } else {
                    kda_indexer::cmd::segments::add_index(&cfg, dd, jobs, only.as_deref(), dry_run)
                }
            }
            SegmentsAction::Digest {
                data_dir,
                content,
                start,
            } => kda_indexer::cmd::segments::digest(
                &cfg,
                data_dir.as_deref().unwrap_or(&cfg.data_dir),
                content,
                start,
            ),
        },
        Command::Inspect { data_dir, what } => {
            use kda_indexer::cmd::inspect;
            if let InspectWhat::ViewCheck { seconds } = what {
                return kda_indexer::cmd::viewcheck::run(
                    data_dir.as_deref().unwrap_or(&cfg.data_dir),
                    seconds,
                );
            }
            let s = inspect::Store::open(&cfg, data_dir.as_deref().unwrap_or(&cfg.data_dir))?;
            match what {
                InspectWhat::Tx { reqkey } => inspect::tx(&s, &reqkey),
                InspectWhat::Block { chain, height } => inspect::block(&s, chain, height),
                InspectWhat::BlockHash { hash } => inspect::block_hash(&s, &hash),
                InspectWhat::Postings {
                    family,
                    name,
                    module,
                    limit,
                    oldest,
                } => inspect::postings(&s, &family, &name, module.as_deref(), limit, oldest),
                InspectWhat::Sample {
                    count,
                    compare_node,
                } => inspect::sample(&cfg, &s, count, compare_node).await,
                InspectWhat::NftCheck {
                    count,
                    compare_node,
                } => inspect::nft_check(&cfg, &s, count, compare_node).await,
                InspectWhat::ViewCheck { .. } => unreachable!("handled above"),
            }
        }
        Command::Measure {
            records,
            records_b,
            out,
        } => kda_indexer::cmd::measure::run(kda_indexer::cmd::measure::MeasureArgs {
            records,
            records_b,
            out,
        }),
    };
    // A writer that stopped after a failed dictionary reload (run, backfill, rebuild,
    // reconcile-balances) makes the command fail, never end "ok" with exit 0.
    kdx_ingest::ctx::fail_on_reload_failure(res, kdx_ingest::ctx::reload_failure())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod alloc_tests {
    use tikv_jemalloc_ctl::{epoch, raw, stats};

    /// The running allocator is jemalloc with the embedded configuration, and its counters
    /// follow a large allocation up and down.
    #[test]
    fn jemalloc_is_configured_and_tracks_allocations() {
        // Linux only: jemalloc has no background threads on macOS (the option stays false).
        #[cfg(target_os = "linux")]
        assert!(tikv_jemalloc_ctl::opt::background_thread::read().unwrap());
        // tikv-jemalloc-ctl 0.5 has no typed `opt.*_decay_ms`; both are `ssize_t` (`isize`).
        // SAFETY: the names are NUL-terminated and the value type matches jemalloc's.
        unsafe {
            assert_eq!(raw::read::<isize>(b"opt.dirty_decay_ms\0").unwrap(), 5000);
            assert_eq!(raw::read::<isize>(b"opt.muzzy_decay_ms\0").unwrap(), 5000);
        }

        let allocated = || {
            epoch::advance().unwrap();
            stats::allocated::read().unwrap()
        };
        const MB64: usize = 64 << 20;
        let slack = 16 << 20;
        let before = allocated();
        let big = std::hint::black_box(vec![1u8; MB64]);
        let during = allocated();
        assert!(during >= before + MB64 - slack, "{before} -> {during}");
        drop(std::hint::black_box(big));
        let after = allocated();
        assert!(after + MB64 - slack <= during, "{during} -> {after}");
    }

    /// The registry's encoding carries the five gauges, resident non-zero.
    #[test]
    fn metrics_expose_allocator_gauges() {
        kda_indexer::alloc::refresh().unwrap();
        let text = kdx_metrics::encode();
        for name in [
            "kdx_alloc_allocated_bytes",
            "kdx_alloc_active_bytes",
            "kdx_alloc_resident_bytes",
            "kdx_alloc_retained_bytes",
            "kdx_alloc_mapped_bytes",
        ] {
            assert!(
                text.lines().any(|l| l.starts_with(&format!("{name} "))),
                "{name} missing"
            );
        }
        let resident: i64 = text
            .lines()
            .find_map(|l| l.strip_prefix("kdx_alloc_resident_bytes "))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(resident > 0, "resident {resident}");
    }
}
