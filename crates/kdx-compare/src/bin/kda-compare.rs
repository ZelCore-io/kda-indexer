use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::{Parser, Subcommand};
use kdx_compare::allowlist::Allowlist;
use kdx_compare::config::CompareConfig;
use kdx_compare::diff::{diff_route, follow_pages};
use kdx_compare::gen::random::RandomGen;
use kdx_compare::gen::replay::{self, ReplayGen};
use kdx_compare::gen::seeds::SeedGen;
use kdx_compare::gen::{Generator, Mixer, Tips};
use kdx_compare::normalize::{normalize, RouteKind};
use kdx_compare::target::Target;
use serde_json::Value;

#[derive(Parser)]
#[command(
    name = "kda-compare",
    about = "Compare harness for kda-indexer (spec section 7)"
)]
struct Cli {
    #[arg(long, global = true, default_value = "compare.local.toml")]
    config: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

// Parsed once at start-up: the size of the variants does not matter.
#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum Cmd {
    /// Run continuously.
    Run {
        /// Stop after this many seconds (default: until SIGINT/SIGTERM).
        #[arg(long, hide = true)]
        duration_secs: Option<u64>,
    },
    /// One request through the pipeline.
    Once {
        /// A REST path (compat routes), or with `--graphql` ignored.
        #[arg(long, default_value = "")]
        path: String,
        /// One GraphQL operation (file stem, e.g. `QBlock`) through every GraphQL pair.
        #[arg(long)]
        graphql: Option<String>,
        /// Debug: fetch A twice and diff it against itself.
        #[arg(long, hide = true)]
        against_self: bool,
        /// Debug: change the first occurrence of this key on the B copy.
        #[arg(long, hide = true)]
        mutate: Option<String>,
    },
    /// Hourly validation: replay logged requests (JSON lines on stdin: `{"id", "path"}` for a
    /// REST path, `{"id", "query", "variables"}` for a GraphQL document) through every
    /// configured pair, with the normalisers, allowlist, node oracles and target rate caps of
    /// `run`. Prints one verdict line per item (`{"id", "skip", "outcomes": [{"class",
    /// "allowlist", "record"?}]}`), in completion order.
    ReplayBatch {
        /// Items compared at the same time (each target keeps its own rate cap).
        #[arg(long, default_value_t = 2)]
        concurrency: usize,
    },
    /// Node-forward completeness probes (E1): canonical blocks drawn below the tip margin, each
    /// read from the node and asked of ours on every `[<ours>, "node"]` pair (REST events and
    /// transfer accounts with `minheight=maxheight=h`, GraphQL `block(hash)` transactions and
    /// events). Ours must list exactly the node's rows. One verdict line per block (family
    /// `probe`, `replay-batch`'s outcome shape). See `kdx_compare::probe`.
    ProbeBatch {
        /// Blocks to probe.
        #[arg(long, default_value_t = kdx_compare::probe::DEFAULT_BLOCKS)]
        blocks: usize,
        /// Seed of the block sampler (the hourly check derives it from the hour).
        #[arg(long, default_value_t = 0)]
        seed: u64,
        /// Node reads for the whole run at most (two per draw of a window of blocks).
        #[arg(long, default_value_t = kdx_compare::probe::DEFAULT_NODE_READS)]
        max_node_reads: usize,
        /// Queries to ours for the whole run at most, every pair together.
        #[arg(long, default_value_t = kdx_compare::probe::DEFAULT_QUERIES)]
        max_queries: usize,
        /// Probe this block (`<chain>:<height>`, repeatable) instead of drawing; a height within
        /// the tip margin is skipped (`near-tip`).
        #[arg(long = "block", value_parser = kdx_compare::probe::parse_at)]
        at: Vec<(u8, u64)>,
        /// Re-check one block (JSON `{"chain", "height", "block", "pairs": {"<pair>": [query
        /// keys]}}`, repeatable): ask again exactly the queries that differed, on those pairs
        /// only, nothing capped. Takes precedence over `--block` and drawing.
        #[arg(long = "recheck", value_parser = kdx_compare::probe::parse_recheck)]
        recheck: Vec<kdx_compare::probe::Recheck>,
        /// Milliseconds between heavy REST queries (event names with a LIKE wildcard).
        #[arg(long, default_value_t = kdx_compare::probe::HEAVY_PACE_MS)]
        heavy_pace_ms: u64,
        /// Milliseconds before the one retry of a query ours shed (heavy-pool 503,
        /// search-gate 504).
        #[arg(long, default_value_t = kdx_compare::probe::SHED_RETRY_MS)]
        shed_retry_ms: u64,
    },
    /// Import an HAProxy HTTP log into a replay TSV.
    ReplayImport {
        #[arg(long)]
        haproxy: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// Hold GraphQL subscriptions open (`graphql-transport-ws`) and check `newBlocks` items
    /// against the node: duplicates, misses and delivery delay.
    WsSoak {
        /// `ws://host:port/graphql` of the adapter (a `run` instance).
        #[arg(long)]
        url: String,
        #[arg(long, default_value_t = 1)]
        conns: usize,
        /// Subscriptions per connection, spread over the subscription kinds.
        #[arg(long, default_value_t = 3)]
        subs: usize,
        #[arg(long, default_value_t = 5.0)]
        minutes: f64,
    },
    /// Re-run the node-refereed rules (the window referee, the orderIndex check, the
    /// creationTime-fraction rule, `payload.data`) on the GraphQL oracle-pair records a run left
    /// unexplained, from stored diff logs, with a node read cap and rate. Prints per-class counts
    /// and every record still unexplained with its evidence (JSON). Never asks the oracle. Exit 0
    /// iff none is left unexplained.
    Referee {
        /// A diff log (`<out_dir>/diffs-YYYY-MM-DD.jsonl`); repeat for several days.
        #[arg(long = "log", required = true)]
        logs: Vec<PathBuf>,
        /// Node reads for the whole run at most.
        #[arg(long, default_value_t = kdx_compare::referee::DEFAULT_MAX_READS)]
        max_reads: usize,
        /// Reads per second at most, per target: the node's limiter, and each target's
        /// (a cap per target, not an aggregate).
        #[arg(long, default_value_t = kdx_compare::referee::DEFAULT_RPS)]
        rps: u32,
    },
    /// (the leak line): the FV memory criterion over jemalloc `allocated` samples
    /// (`<YYYY-MM-DDTHH:MM:SSZ> <bytes>` per line). The first hour after `--start` is
    /// warm-up; after it, any rise over 100 MB above the lowest earlier sample fails, and so
    /// does no sample after the warm-up. Each `--restart` begins its own
    /// warm-up and baseline; the samples must cover each run after its warm-up up to the
    /// next start or `--end` with no gap over two `--interval-secs`, else the line was not
    /// measured. Exit 0 iff the line holds.
    Leak {
        /// The process start, `YYYY-MM-DDTHH:MM:SSZ`.
        #[arg(long)]
        start: String,
        /// The close, `YYYY-MM-DDTHH:MM:SSZ`.
        #[arg(long)]
        end: String,
        /// A restart of the process (repeatable), `YYYY-MM-DDTHH:MM:SSZ`.
        #[arg(long)]
        restart: Vec<String>,
        /// The sampler's interval in seconds.
        #[arg(long, default_value_t = 60)]
        interval_secs: u64,
        /// The samples file.
        #[arg(long)]
        samples: PathBuf,
    },
    /// Parse and validate the config, then print it.
    CheckConfig,
    /// The exit gate: per route and pair, requests compared, unexplained diffs, allowlisted hits,
    /// errors and p50/p99 per side over the summary files in `out_dir`. Exit 0 iff green.
    Summary {
        /// Start of the window, `YYYY-MM-DDTHH:MM:SSZ` or `YYYY-MM-DD` (ten-minute buckets
        /// that start at or after it).
        #[arg(long)]
        since: String,
        /// `must` (default), `should` (search, coins, balances), `graphql`, `all` (must,
        /// should and the graphql gate, which always runs) or `rest` (must and should only):
        /// the routes the verdict covers.
        #[arg(long, default_value = "must")]
        routes: String,
        /// `small` (every phase gate) or `full` (500/200/50, the final validation).
        /// Required: the default changed from full to small, so a command line
        /// without it must not pass a weaker gate silently.
        #[arg(long)]
        gate: String,
    },
    /// Golden corpus: capture stock answers for requests whose answers cannot change.
    Golden {
        #[command(subcommand)]
        cmd: GoldenCmd,
    },
    /// Debug: generate requests and print them.
    #[command(hide = true)]
    Gen {
        #[arg(long, default_value_t = 50)]
        count: usize,
        #[arg(long)]
        print: bool,
        /// Only this source: random, seeds, replay or graphql (default: the configured mix).
        #[arg(long)]
        source: Option<String>,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum GoldenCmd {
    /// Replay immutable requests on the stock allowlist (REST `/txs/tx` and `/txs/txs` by one
    /// request key; GraphQL `transaction` by request key, `block` by hash, short
    /// `blocksFromHeight` ranges; plus edge shapes) against ours and stock (chainweb-data for
    /// REST, the stock GraphQL indexer for GraphQL) and store the raw answers in `--out`
    /// (plan.jsonl, families/<family>.jsonl, immature.jsonl, manifest.json, retry.jsonl). The
    /// first stock timeout or 502/503/504 stops the run. Running it again on the same `--out`
    /// resumes and asks again for items whose answer was an error, 429 or a 5xx other than
    /// 502/504; a stock timeout is never asked again. docs/operations.md "Golden capture".
    Capture {
        /// Output directory (private data; keep it outside the repository).
        #[arg(long)]
        out: PathBuf,
        /// A request log (`[api.request_log]` path); its rotations `<log>.1`, ... are read
        /// too. Repeatable.
        #[arg(long = "log")]
        logs: Vec<PathBuf>,
        /// A traffic corpus: a `replay-import` TSV or `replay-batch` JSON lines. Repeatable.
        #[arg(long)]
        corpus: Vec<PathBuf>,
        /// The edge seeds file (`compare/seeds/<network>.toml`).
        #[arg(long)]
        seeds: Option<PathBuf>,
        /// Leave out the built-in edge and error shapes.
        #[arg(long)]
        no_edges: bool,
        /// Depth below the lowest tip read that counts as final.
        #[arg(long, default_value_t = 1000)]
        confirmations: u64,
        /// Use this bound height instead of the tips less the confirmations.
        #[arg(long)]
        bound_height: Option<u64>,
        /// Items planned at most.
        #[arg(long, default_value_t = 30_000)]
        max_items: usize,
        /// Items of one shape (route and parameter names; GraphQL document and variables)
        /// at most.
        #[arg(long, default_value_t = 300)]
        per_shape: usize,
        /// Most heights (`endHeight - startHeight + 1`, 1 to 20) a GraphQL `blocksFromHeight`
        /// may ask stock for; a wider one is left out.
        #[arg(long, default_value_t = kdx_compare::golden::select::DEFAULT_MAX_WINDOW)]
        max_window: u64,
        /// The same for the built-in edge shapes.
        #[arg(long, default_value_t = kdx_compare::golden::select::DEFAULT_EDGE_WINDOW)]
        edge_window: u64,
        /// Requests per second to ours (each of compat and GraphQL).
        #[arg(long, default_value_t = 5.0)]
        rps_ours: f64,
        /// Requests per second to the stock GraphQL indexer (never above 1, the cap of every
        /// compare path; a higher value is lowered to it).
        #[arg(long, default_value_t = 1.0)]
        rps_oracle: f64,
        /// Requests per second to chainweb-data.
        #[arg(long, default_value_t = 1.0)]
        rps_cwd: f64,
        /// Items in progress at the same time (each target keeps one request in flight).
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        /// Stop (status `partial`) after this many failures in a row on one target (a
        /// transport error, a timeout, status 429 or 5xx). A rerun resumes.
        #[arg(long, default_value_t = 10)]
        max_consecutive_failures: u32,
        /// Write the plan and the manifest, print the selected and excluded counts per family
        /// with the reasons, and send nothing but the tip reads.
        #[arg(long)]
        plan_only: bool,
        /// Ours' `/metrics` URL, for the build sha (`kdx_build_info`).
        #[arg(long)]
        ours_metrics: Option<String>,
        /// Target names (default: the first target of each kind in the config).
        #[arg(long)]
        rest_ours: Option<String>,
        #[arg(long)]
        rest_stock: Option<String>,
        #[arg(long)]
        gql_ours: Option<String>,
        #[arg(long)]
        gql_stock: Option<String>,
    },
    /// Drop the planned items that are not on the stock allowlist, or whose stock side timed
    /// out on an earlier run, from `plan.jsonl` and `retry.jsonl` of an existing `--out`, so
    /// it can be resumed. Captured records stay; dropped plan lines go to `pruned.jsonl`.
    /// Sends nothing; needs no config. Not while a capture runs in the directory.
    Prune {
        /// The capture's output directory.
        #[arg(long)]
        out: PathBuf,
        /// Use the same value as the capture's `--max-window`.
        #[arg(long, default_value_t = kdx_compare::golden::select::DEFAULT_MAX_WINDOW)]
        max_window: u64,
        /// Use the same value as the capture's `--edge-window`.
        #[arg(long, default_value_t = kdx_compare::golden::select::DEFAULT_EDGE_WINDOW)]
        edge_window: u64,
        /// Print what would be dropped, change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Classify a capture into the golden corpus: keep only stock-confirmed answers that
    /// cannot change, 2xx ones verified by the config's node pairs (`[<ours>, "node"]`) and
    /// still answered the same by ours. Writes corpus.jsonl, shapes.json (E6), manifest.json
    /// and classify.json into `--out`. docs/comparison.md "Golden corpus".
    Classify {
        /// The capture's output directory (`golden capture --out`).
        #[arg(long)]
        capture: PathBuf,
        /// The corpus directory to write (private data; keep it outside the repository).
        #[arg(long)]
        out: PathBuf,
        /// ours' compat target (default: the only `kda_indexer_compat`; refused when there
        /// are several). Naming only one of --rest-ours / --gql-ours leaves the other API out.
        #[arg(long)]
        rest_ours: Option<String>,
        /// ours' GraphQL target (default: the only `kda_indexer_graphql`).
        #[arg(long)]
        gql_ours: Option<String>,
        /// Requests per second to ours.
        #[arg(long, default_value_t = 5.0)]
        rps_ours: f64,
    },
    /// Replay one hourly slice of the golden corpus against ours: one verdict line per entry
    /// (family `golden`, pair `<ours>/golden`), then summary lines. A corpus or golden-update
    /// manifest error prints one `golden-config` line and replays nothing.
    Replay {
        /// The corpus directory (`golden classify --out`).
        #[arg(long)]
        corpus: PathBuf,
        /// Entries per slot.
        #[arg(long, default_value_t = 100)]
        slice: usize,
        /// The slot (the hourly check passes the hour since the epoch).
        #[arg(long)]
        slot: u64,
        /// ours' `/metrics` URL: its `kdx_build_info` must be this kda-compare's build for a
        /// golden-update manifest entry to apply.
        #[arg(long)]
        ours_metrics: Option<String>,
        #[arg(long)]
        rest_ours: Option<String>,
        #[arg(long)]
        gql_ours: Option<String>,
        /// Requests per second to ours.
        #[arg(long, default_value_t = 5.0)]
        rps_ours: f64,
    },
    /// Carry the deployed build's golden-update manifest into a corpus: each entry the
    /// manifest replaces is re-read from ours and kept with the new answer only when it is the
    /// manifest's new hash, still immutable and verified by the config's node pairs (no stock);
    /// otherwise it is dropped with its reason. Writes a new corpus directory `--out`
    /// atomically and prints its manifest sha256 (the new `golden_manifest_sha256`).
    /// docs/comparison.md "Golden corpus".
    Update {
        /// The corpus in use (must verify and match the config's golden_manifest_sha256).
        #[arg(long)]
        corpus: PathBuf,
        /// The new corpus directory; must not exist.
        #[arg(long)]
        out: PathBuf,
        /// ours' `/metrics` URL: ours must run this kda-compare's clean build.
        #[arg(long)]
        ours_metrics: String,
        #[arg(long)]
        rest_ours: Option<String>,
        #[arg(long)]
        gql_ours: Option<String>,
        /// Requests per second to ours.
        #[arg(long, default_value_t = 5.0)]
        rps_ours: f64,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    // The leak line needs no config.
    if let Cmd::Leak {
        start,
        end,
        restart,
        interval_secs,
        samples,
    } = &cli.cmd
    {
        let mut starts = vec![kdx_compare::summary::parse_since(start)?];
        for r in restart {
            starts.push(kdx_compare::summary::parse_since(r)?);
        }
        let line = kdx_compare::leak::Line {
            starts,
            end: kdx_compare::summary::parse_since(end)?,
            interval: *interval_secs,
        };
        let text = std::fs::read_to_string(samples)?;
        let samples = kdx_compare::leak::parse_samples(&text)?;
        match kdx_compare::leak::verdict_line(&line, &samples) {
            Ok(t) => println!("{t}"),
            Err(t) => {
                println!("{t}");
                std::process::exit(1);
            }
        }
        return Ok(());
    }
    if let Cmd::Golden {
        cmd:
            GoldenCmd::Prune {
                out,
                max_window,
                edge_window,
                dry_run,
            },
    } = &cli.cmd
    {
        let rep = kdx_compare::golden::prune::prune(&kdx_compare::golden::prune::PruneOpts {
            out: out.clone(),
            max_window: *max_window,
            edge_window: *edge_window,
            dry_run: *dry_run,
        })?;
        println!(
            "{}plan {} -> {} ({} dropped, {} captured kept), retry {} -> {}",
            if *dry_run { "dry run: " } else { "" },
            rep.plan_before,
            rep.plan_after,
            rep.dropped_total(),
            rep.captured_kept,
            rep.retry_before,
            rep.retry_after
        );
        for (why, n) in &rep.dropped {
            println!("  {n:>8}  {why}");
        }
        return Ok(());
    }
    let cfg = CompareConfig::load(&cli.config)?;
    match cli.cmd {
        // Handled above, before the config.
        Cmd::Leak { .. } => Ok(()),
        Cmd::CheckConfig => {
            println!("{}", toml::to_string_pretty(&cfg)?);
            Ok(())
        }
        Cmd::Summary {
            since,
            routes,
            gate,
        } => {
            if !kdx_compare::summary::run(&cfg.out_dir, &since, &routes, &gate)? {
                std::process::exit(1);
            }
            Ok(())
        }
        Cmd::Referee {
            logs,
            max_reads,
            rps,
        } => {
            let opts = kdx_compare::referee::Opts {
                logs,
                max_reads,
                rps,
            };
            let rep = kdx_compare::referee::run(cfg, &opts).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            if !rep.passed() {
                std::process::exit(1);
            }
            Ok(())
        }
        Cmd::WsSoak {
            url,
            conns,
            subs,
            minutes,
        } => {
            if !kdx_compare::graphql_ws::soak(&cfg, &url, conns, subs, minutes).await? {
                std::process::exit(1);
            }
            Ok(())
        }
        Cmd::Once {
            graphql: Some(stem),
            ..
        } => {
            for o in kdx_compare::graphql::once(cfg.clone(), &stem).await? {
                println!("{}", o.summary_line());
                if let Some(r) = o.record {
                    println!("{}", serde_json::to_string_pretty(&r)?);
                }
            }
            Ok(())
        }
        Cmd::Once {
            path,
            against_self,
            mutate,
            ..
        } => {
            let targets = Target::all(&cfg)?;
            let name = cfg.primary_target().context("no targets configured")?;
            let t = targets.iter().find(|t| t.name == name).context("target")?;
            if against_self {
                return self_check(&cfg, t, &path, mutate.as_deref()).await;
            }
            let _ = t;
            for o in kdx_compare::run::once(cfg.clone(), &path).await? {
                println!("{}", o.summary_line());
                if let Some(r) = o.record {
                    println!("{}", serde_json::to_string_pretty(&r)?);
                }
            }
            Ok(())
        }
        Cmd::ReplayBatch { concurrency } => {
            let mut items = Vec::new();
            for (n, line) in std::io::stdin().lines().enumerate() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let it: kdx_compare::run::BatchItem =
                    serde_json::from_str(&line).with_context(|| format!("stdin line {}", n + 1))?;
                items.push(it);
            }
            let mut out = std::io::stdout();
            kdx_compare::run::replay_batch(cfg, items, concurrency, &mut out).await
        }
        Cmd::ProbeBatch {
            blocks,
            seed,
            max_node_reads,
            max_queries,
            at,
            recheck,
            heavy_pace_ms,
            shed_retry_ms,
        } => {
            let opts = kdx_compare::probe::ProbeOpts {
                blocks,
                seed,
                max_node_reads,
                max_queries,
                at,
                recheck,
                heavy_pace_ms,
                shed_retry_ms,
            };
            let mut out = std::io::stdout();
            kdx_compare::probe::probe_batch(cfg, opts, &mut out).await
        }
        Cmd::ReplayImport { haproxy, out } => {
            let (lines, kept, distinct) = replay::import(&haproxy, &out)?;
            println!(
                "read {lines} lines, kept {kept} GET requests on compat routes, {distinct} distinct paths -> {}",
                out.display()
            );
            Ok(())
        }
        Cmd::Golden {
            cmd:
                GoldenCmd::Capture {
                    out,
                    logs,
                    corpus,
                    seeds,
                    no_edges,
                    confirmations,
                    bound_height,
                    max_items,
                    per_shape,
                    max_window,
                    edge_window,
                    rps_ours,
                    rps_oracle,
                    rps_cwd,
                    concurrency,
                    max_consecutive_failures,
                    plan_only,
                    ours_metrics,
                    rest_ours,
                    rest_stock,
                    gql_ours,
                    gql_stock,
                },
        } => {
            let o = kdx_compare::golden::capture::Opts {
                out,
                logs,
                corpus,
                seeds,
                edges: !no_edges,
                confirmations,
                bound_height,
                max_items,
                per_shape,
                max_window,
                edge_window,
                rps_ours,
                rps_oracle,
                rps_cwd,
                concurrency,
                max_consecutive_failures,
                plan_only,
                ours_metrics,
                rest_ours,
                rest_stock,
                gql_ours,
                gql_stock,
            };
            kdx_compare::golden::capture::run(&cfg, o).await
        }
        // Handled above, before the config.
        Cmd::Golden {
            cmd: GoldenCmd::Prune { .. },
        } => Ok(()),
        Cmd::Golden {
            cmd:
                GoldenCmd::Classify {
                    capture,
                    out,
                    rest_ours,
                    gql_ours,
                    rps_ours,
                },
        } => {
            let o = kdx_compare::golden::corpus::ClassifyOpts {
                capture,
                out,
                rest: rest_ours,
                gql: gql_ours,
                rps: rps_ours,
            };
            let rep = kdx_compare::golden::corpus::classify(cfg, &o).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            Ok(())
        }
        Cmd::Golden {
            cmd:
                GoldenCmd::Replay {
                    corpus,
                    slice,
                    slot,
                    ours_metrics,
                    rest_ours,
                    gql_ours,
                    rps_ours,
                },
        } => {
            let o = kdx_compare::golden::corpus::ReplayOpts {
                corpus,
                slice,
                slot,
                ours_metrics,
                rest: rest_ours,
                gql: gql_ours,
                rps: rps_ours,
            };
            let mut out = std::io::stdout();
            kdx_compare::golden::corpus::replay(&cfg, &o, &mut out).await
        }
        Cmd::Golden {
            cmd:
                GoldenCmd::Update {
                    corpus,
                    out,
                    ours_metrics,
                    rest_ours,
                    gql_ours,
                    rps_ours,
                },
        } => {
            let o = kdx_compare::golden::corpus::UpdateOpts {
                corpus,
                out,
                ours_metrics,
                rest: rest_ours,
                gql: gql_ours,
                rps: rps_ours,
            };
            let rep = kdx_compare::golden::corpus::update(cfg, &o).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
            Ok(())
        }
        Cmd::Gen {
            count,
            print,
            source,
        } => gen_debug(&cfg, count, print, source.as_deref()).await,
        Cmd::Run { duration_secs } => kdx_compare::run::run(cfg, duration_secs).await,
    }
}

/// Fetches A twice (following pages), normalises, diffs and classifies.
async fn self_check(
    cfg: &CompareConfig,
    t: &Target,
    path: &str,
    mutate: Option<&str>,
) -> anyhow::Result<()> {
    let route = RouteKind::from_path(path);
    let depth = if route.paginated() {
        cfg.follow_depth
    } else {
        0
    };
    let mut a = follow_pages(t, path, depth).await?.items;
    let mut b = follow_pages(t, path, depth).await?.items;
    if let Some(key) = mutate {
        anyhow::ensure!(
            mutate_first(&mut b, key),
            "key {key:?} not found in the response"
        );
    }
    normalize(&route, &mut a);
    normalize(&route, &mut b);
    let d = diff_route(&route, &a, &b);
    let allow = Allowlist::load(&cfg.allowlist)?;
    let (unexplained, ids) = allow.classify_request(&route, path, &[], &d);
    println!(
        "route={} entries={} unexplained={} allowlisted={:?}",
        route.as_str(),
        d.len(),
        unexplained.len(),
        ids
    );
    for e in &unexplained {
        println!("{}", serde_json::to_string(e)?);
    }
    Ok(())
}

/// Changes the first value under `key` (depth first): numbers double, strings get a suffix.
fn mutate_first(v: &mut Value, key: &str) -> bool {
    match v {
        Value::Object(m) => {
            if let Some(x) = m.get_mut(key) {
                *x = match &*x {
                    Value::Number(n) => {
                        let f: f64 = n.to_string().parse().unwrap_or(0.0);
                        serde_json::Number::from_f64(f * 2.0 + 1e-9)
                            .map(Value::Number)
                            .unwrap_or(Value::Null)
                    }
                    Value::String(s) => Value::String(format!("{s}-mutated")),
                    _ => Value::String("mutated".into()),
                };
                return true;
            }
            m.values_mut().any(|x| mutate_first(x, key))
        }
        Value::Array(a) => a.iter_mut().any(|x| mutate_first(x, key)),
        _ => false,
    }
}

async fn gen_debug(
    cfg: &CompareConfig,
    count: usize,
    print: bool,
    source: Option<&str>,
) -> anyhow::Result<()> {
    if source == Some("graphql") {
        return kdx_compare::graphql::gen_debug(cfg, count, print).await;
    }
    let node = cfg.node_client()?;
    let targets = Target::all(cfg)?;
    let a = cfg
        .primary_target()
        .and_then(|n| targets.iter().find(|t| t.name == n));
    let tips = Arc::new(Tips::default());
    tips.refresh(&node, a).await?;
    let graph = node.chain_graph().await?;
    let want = |s: &str| source.is_none_or(|x| x == s);
    let random = want("random")
        .then(|| RandomGen::new(node.clone(), graph.clone(), tips.clone(), cfg.min_depth));
    let seeds = match (&cfg.seeds, want("seeds")) {
        (Some(p), true) => Some(SeedGen::load(p)?.with_node(node.clone(), tips.clone())),
        _ => None,
    };
    let replay = match (&cfg.replay, want("replay")) {
        (Some(p), true) => Some(ReplayGen::load(p)?),
        _ => None,
    };
    let mut mixer = Mixer::new(random, seeds, replay, cfg.mix.clone());
    let mut out = Vec::new();
    while out.len() < count {
        out.extend(mixer.next().await?);
    }
    out.truncate(count);
    let mut by_route = std::collections::BTreeMap::<&str, usize>::new();
    for r in &out {
        *by_route.entry(r.route.as_str()).or_default() += 1;
        if print {
            println!(
                "{:<7} {:<8} {} oracle={}",
                r.origin.as_str(),
                r.route.as_str(),
                r.path_and_query,
                r.oracle
                    .as_ref()
                    .map(|o| serde_json::to_string(o).unwrap_or_default())
                    .unwrap_or_else(|| "-".into())
            );
        }
    }
    println!(
        "{} requests by route {:?}; empty blocks skipped {}; min tip {} (A tip {})",
        out.len(),
        by_route,
        mixer.empty_blocks(),
        tips.min_tip(),
        tips.a_tip()
    );
    Ok(())
}
