//! Golden capture, I/O half: tips, the plan, and the capture itself.
//!
//! Two phases in one output directory (private data, never in the repository):
//!
//! 1. **Plan** (when `<out>/plan.jsonl` does not exist yet): read the tips of every target and
//!    the node, fix the bound (`--bound-height`, or the lowest tip less `--confirmations`), read
//!    the sources, run the immutability filter, dedup and the stratified pick
//!    ([`super::select`]), write `plan.jsonl` and `manifest.json` (status `planned`).
//! 2. **Capture** (unless `--plan-only`): for each planned item not captured yet, ask ours,
//!    check the heights in ours' answer against the bound (an item whose answer is newer than
//!    the bound goes to `immature.jsonl` and stock is not asked), ask stock, and append one
//!    record to `families/<family>.jsonl`. Every target has its own rate (one request in
//!    flight each). A second run on the same directory resumes: it keeps the plan and its
//!    bound, and skips ids already written. At the end (or on SIGINT/SIGTERM) `manifest.json`
//!    gets the counts, the capture window, the tips at the end and the sha256 of every file.
//!
//! Only requests on the stock allowlist are planned or sent ([`super::select`]).
//!
//! A record whose ours or stock side failed (a transport error or timeout, status 429 or 5xx)
//! is not a capture: it goes to `retry.jsonl`, stays "not done", and a rerun asks again. After
//! [`MAX_ATTEMPTS`] failed attempts the last answers are kept as a record marked
//! `persistent_failure`. A stock timeout, or a 502 or 504 from stock, is final at once
//! (`persistent_failure` with `stock_timeout`): the query it started most likely keeps running
//! there. The first stock timeout or 502/503/504 also stops the whole run (`partial`,
//! `stopped_on: stock-timeout`): nothing more is sent to stock, items in progress are left for
//! a later run, and the stock target is paused ([`CWD_TIMEOUT_PAUSE`] for chainweb-data,
//! [`ORACLE_TIMEOUT_PAUSE`] for the stock GraphQL indexer). Any other transport error on a
//! stock target that is not a failed connection (a reset, a connection closed mid-request) is
//! treated the same way: stock may have received the request. A 429 or a refused connection
//! stays retryable on a later run. A run started after such a stop waits out the pause first
//! ([`resume_wait`]): the pause is not kept in memory only. The run also stops as `partial`
//! after `max_consecutive_failures` failures in a row on one target. `complete` means nothing
//! is left to retry.
//!
//! The node verdict for node-checkable fields is not taken here: T8 classifies the captures
//! (stock-confirmed, node-verified) from the stored bodies.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use futures::StreamExt;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::select::{self, Bound, FilterStats, Item, Req, Skips};
use crate::config::{CompareConfig, TargetKind};
use crate::run::{BACKOFF_AFTER, BACKOFF_FIRST, BACKOFF_MAX};
use crate::target::{ClientOpts, HttpCapture, Limiter, Target};

pub const FORMAT: &str = "kdx-golden-capture/1";

/// Failed attempts at one item before its last answers are kept as a record
/// (`persistent_failure`) instead of going to `retry.jsonl` again.
pub const MAX_ATTEMPTS: u32 = 3;
/// No request starts at chainweb-data for this long after one of its requests timed out: its
/// Postgres query keeps running after the harness gives up.
pub const CWD_TIMEOUT_PAUSE: Duration = Duration::from_secs(60);
/// The same for the stock GraphQL indexer, whose server keeps running the abandoned query too.
pub const ORACLE_TIMEOUT_PAUSE: Duration = Duration::from_secs(120);
/// What `stopped_on` says after a stock timeout or 502/503/504 stopped the run.
pub const STOPPED_ON_STOCK_TIMEOUT: &str = "stock-timeout";
/// The most the oracle may be asked per second, whatever `--rps-oracle` says (the cap of every
/// other compare path, `Target::all`).
pub const ORACLE_MAX_RPS: f64 = 1.0;

/// What `kda-compare golden capture` was asked to do.
#[derive(Debug, Clone)]
pub struct Opts {
    pub out: PathBuf,
    pub logs: Vec<PathBuf>,
    pub corpus: Vec<PathBuf>,
    pub seeds: Option<PathBuf>,
    pub edges: bool,
    pub confirmations: u64,
    pub bound_height: Option<u64>,
    pub max_items: usize,
    pub per_shape: usize,
    /// Most heights a `blocksFromHeight` may ask stock for (1 to 20).
    pub max_window: u64,
    /// The same for the built-in edge shapes.
    pub edge_window: u64,
    pub rps_ours: f64,
    pub rps_oracle: f64,
    pub rps_cwd: f64,
    pub concurrency: usize,
    /// Failures in a row on one target that stop the run as `partial`.
    pub max_consecutive_failures: u32,
    pub plan_only: bool,
    pub ours_metrics: Option<String>,
    pub rest_ours: Option<String>,
    pub rest_stock: Option<String>,
    pub gql_ours: Option<String>,
    pub gql_stock: Option<String>,
}

impl Default for Opts {
    fn default() -> Opts {
        Opts {
            out: PathBuf::new(),
            logs: Vec::new(),
            corpus: Vec::new(),
            seeds: None,
            edges: true,
            confirmations: 1000,
            bound_height: None,
            max_items: 30_000,
            per_shape: 300,
            max_window: select::DEFAULT_MAX_WINDOW,
            edge_window: select::DEFAULT_EDGE_WINDOW,
            rps_ours: 5.0,
            rps_oracle: 1.0,
            rps_cwd: 1.0,
            concurrency: 4,
            max_consecutive_failures: 10,
            plan_only: false,
            ours_metrics: None,
            rest_ours: None,
            rest_stock: None,
            gql_ours: None,
            gql_stock: None,
        }
    }
}

/// The ours/stock pair of one API, if both are configured.
#[derive(Clone)]
pub struct Pair {
    pub ours: Target,
    pub stock: Target,
}

/// The two pairs a capture uses: REST (compat vs chainweb-data), GraphQL (ours vs the stock
/// GraphQL indexer).
#[derive(Clone, Default)]
pub struct Pairs {
    pub rest: Option<Pair>,
    pub gql: Option<Pair>,
}

impl Pairs {
    fn for_req(&self, r: &Req) -> Option<&Pair> {
        if r.is_gql() {
            self.gql.as_ref()
        } else {
            self.rest.as_ref()
        }
    }

    fn all(&self) -> Vec<&Target> {
        let mut v = Vec::new();
        for p in [&self.rest, &self.gql].into_iter().flatten() {
            v.push(&p.ours);
            v.push(&p.stock);
        }
        v
    }
}

fn pick_name(cfg: &CompareConfig, want: &Option<String>, kind: TargetKind) -> Option<String> {
    match want {
        Some(n) => Some(n.clone()),
        None => cfg
            .targets
            .iter()
            .find(|(_, t)| t.kind == kind)
            .map(|(n, _)| n.clone()),
    }
}

fn build(cfg: &CompareConfig, name: &str, want: TargetKind, rps: f64) -> anyhow::Result<Target> {
    let t = cfg
        .targets
        .get(name)
        .with_context(|| format!("no target {name} in the config"))?;
    anyhow::ensure!(
        t.kind == want,
        "target {name} is {:?}, expected {want:?}",
        t.kind
    );
    anyhow::ensure!(rps > 0.0, "rate for {name} must be above 0");
    let opts = ClientOpts {
        timeout: cfg.timeout(),
        insecure_tls: t.insecure_tls,
        source_addr: t.source_addr,
    };
    // Each target its own limiter at the capture rate, one request in flight.
    Target::with_opts(
        name,
        t.url.clone(),
        t.kind,
        Limiter::new(rps),
        cfg.max_body_bytes,
        &opts,
    )
}

fn oracle_cap(cfg: &CompareConfig, name: &str) -> f64 {
    cfg.targets
        .get(name)
        .and_then(|t| t.rate_rps)
        .unwrap_or(ORACLE_MAX_RPS)
        .min(ORACLE_MAX_RPS)
}

/// The rate the oracle is asked at: `--rps-oracle`, the config's `rate_rps` for it when set,
/// and never above [`ORACLE_MAX_RPS`].
pub fn oracle_rps(cfg: &CompareConfig, name: &str, asked: f64) -> f64 {
    let cap = oracle_cap(cfg, name);
    if asked > cap {
        tracing::warn!(
            asked,
            used = cap,
            "{name}: --rps-oracle above the oracle's cap, using the cap"
        );
    }
    asked.min(cap)
}

/// The pairs named (or found by kind) in the config, at the capture's rates.
pub fn pairs(cfg: &CompareConfig, o: &Opts) -> anyhow::Result<Pairs> {
    let mut p = Pairs::default();
    let ro = pick_name(cfg, &o.rest_ours, TargetKind::KdaIndexerCompat);
    let rs = pick_name(cfg, &o.rest_stock, TargetKind::ChainwebData);
    if let (Some(a), Some(b)) = (ro, rs) {
        p.rest = Some(Pair {
            ours: build(cfg, &a, TargetKind::KdaIndexerCompat, o.rps_ours)?,
            stock: build(cfg, &b, TargetKind::ChainwebData, o.rps_cwd)?,
        });
    }
    let go = pick_name(cfg, &o.gql_ours, TargetKind::KdaIndexerGraphql);
    let gs = pick_name(cfg, &o.gql_stock, TargetKind::GraphqlOracle);
    if let (Some(a), Some(b)) = (go, gs) {
        p.gql = Some(Pair {
            ours: build(cfg, &a, TargetKind::KdaIndexerGraphql, o.rps_ours)?,
            stock: build(
                cfg,
                &b,
                TargetKind::GraphqlOracle,
                oracle_rps(cfg, &b, o.rps_oracle),
            )?,
        });
    }
    anyhow::ensure!(
        p.rest.is_some() || p.gql.is_some(),
        "no REST pair (kda_indexer_compat + chainweb_data) and no GraphQL pair \
         (kda_indexer_graphql + graphql_oracle) in the config"
    );
    Ok(p)
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Every `height` / `blockHeight` number in an answer.
pub fn max_height(v: &Value) -> Option<u64> {
    fn walk(v: &Value, best: &mut Option<u64>) {
        match v {
            Value::Object(m) => {
                for (k, x) in m {
                    if k == "height" || k == "blockHeight" {
                        let h = match x {
                            Value::Number(n) => n.as_u64(),
                            Value::String(s) => s.parse().ok(),
                            _ => None,
                        };
                        if let Some(h) = h {
                            *best = Some(best.map_or(h, |b| b.max(h)));
                        }
                    }
                    walk(x, best);
                }
            }
            Value::Array(a) => a.iter().for_each(|x| walk(x, best)),
            _ => {}
        }
    }
    let mut best = None;
    walk(v, &mut best);
    best
}

/// The tip a target reports: compat and chainweb-data the highest height of `/txs/recent`,
/// GraphQL `lastBlockHeight`.
pub async fn tip(t: &Target) -> Option<u64> {
    tip_of(t, &tip_request(t).await.ok()?)
}

/// The request [`tip`] sends to `t`.
async fn tip_request(t: &Target) -> anyhow::Result<HttpCapture> {
    if t.kind.is_graphql() {
        t.post_json(&json!({ "query": "{ lastBlockHeight }" }))
            .await
    } else {
        t.get("/txs/recent").await
    }
}

/// The tip in the answer to [`tip_request`].
fn tip_of(t: &Target, cap: &HttpCapture) -> Option<u64> {
    if cap.status != 200 {
        return None;
    }
    let v = cap.json()?;
    if t.kind.is_graphql() {
        let h = v.get("data")?.get("lastBlockHeight")?;
        h.as_u64().or_else(|| h.as_str()?.parse().ok())
    } else {
        max_height(&v)
    }
}

/// Tips of every target and of the node (`node` = the lowest chain height of its cut).
pub async fn tips(cfg: &CompareConfig, p: &Pairs) -> BTreeMap<String, Option<u64>> {
    tips_except(cfg, p, None).await
}

/// [`tips`] for a run in progress. With `health`, a stock target is read only while holding its
/// gate, and only if the run is not halted and the target is not paused when the gate is taken.
/// A target already halted or paused is skipped before the gate, so the read does not queue
/// behind a request that is sleeping out a pause (up to [`BACKOFF_MAX`]), which would delay
/// every later target; the check is made again under the gate, because a request ahead of the
/// read may time out or set a pause meanwhile. No tip read reaches a halted or paused stock
/// target. Such a target is absent from the result. A stock tip read is one more request to
/// stock: a failed answer goes to [`Health::note`], so a timeout (or a 502, 503, 504, or a
/// transport error after the connection) halts or pauses the run as it does for a request. A
/// good tip answer is not noted.
async fn tips_except(
    cfg: &CompareConfig,
    p: &Pairs,
    health: Option<&Health>,
) -> BTreeMap<String, Option<u64>> {
    let mut out = BTreeMap::new();
    for t in p.all() {
        let Some(h) = health.filter(|_| is_stock(t.kind)) else {
            out.insert(t.name.clone(), tip(t).await);
            continue;
        };
        let quiet =
            |h: &Health| h.halted().is_some() || h.pause_left(&t.name, Instant::now()).is_some();
        if quiet(h) {
            continue;
        }
        let gate = h.gate(&t.name);
        let _held = gate.lock().await;
        if quiet(h) {
            continue;
        }
        let t0 = now_ms();
        let res = tip_request(t).await;
        let found = res.as_ref().ok().and_then(|c| tip_of(t, c));
        // Only a failed read is noted: a good tip answer says nothing about the requests'
        // failures in a row, and must not reset their count.
        let a = answer(t, t0, res);
        if failed(&a) {
            h.note(t, &a, Instant::now());
        }
        out.insert(t.name.clone(), found);
    }
    let node = match cfg.node_client() {
        Ok(n) => n
            .cut()
            .await
            .ok()
            .and_then(|c| c.hashes.values().map(|e| e.height).min()),
        Err(_) => None,
    };
    out.insert("node".into(), node);
    out
}

/// Ours' build sha from `kdx_build_info{git_sha="..."}` on a `/metrics` URL.
pub async fn ours_build(url: &str) -> Option<String> {
    let text = reqwest::Client::builder()
        .user_agent(kdx_node::USER_AGENT)
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .ok()?
        .get(url)
        .send()
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    let line = text.lines().find(|l| l.starts_with("kdx_build_info{"))?;
    let i = line.find("git_sha=\"")? + 9;
    let j = line[i..].find('"')?;
    Some(line[i..i + j].to_string())
}

fn body_json(body: &[u8]) -> Value {
    use base64::Engine;
    match std::str::from_utf8(body) {
        Ok(s) => Value::String(s.to_string()),
        Err(_) => json!({ "base64": base64::engine::general_purpose::STANDARD.encode(body) }),
    }
}

/// One answer as stored: raw status, the kept headers, the raw body (text, or `{"base64"}`),
/// its sha256, the heights in it.
pub fn answer(target: &Target, t0: u64, r: anyhow::Result<HttpCapture>) -> Value {
    match r {
        Ok(c) => {
            let heights = serde_json::from_slice::<Value>(&c.body)
                .ok()
                .and_then(|v| max_height(&v));
            let headers: Map<String, Value> = c
                .headers
                .iter()
                .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                .collect();
            json!({
                "target": target.name,
                "t": t0,
                "ms": c.ms,
                "status": c.status,
                "headers": headers,
                "body": body_json(&c.body),
                "body_sha256": hex::encode(Sha256::digest(&c.body)),
                "max_height": heights,
            })
        }
        Err(e) => {
            let timeout = e.chain().any(|c| {
                c.downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_timeout)
            });
            // A failed connection (refused, unreachable) never reached stock's query engine.
            let connect = e.chain().any(|c| {
                c.downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_connect)
            });
            json!({ "target": target.name, "t": t0, "error": format!("{e:#}"), "timeout": timeout, "connect": connect })
        }
    }
}

/// An answer that says nothing about the target's data: a transport error or timeout, status
/// 429 or 5xx. Not a capture; the item is asked again.
pub fn failed(a: &Value) -> bool {
    a.get("error").is_some()
        || a.get("status")
            .and_then(Value::as_u64)
            .is_some_and(|s| s == 429 || s >= 500)
}

fn timed_out(a: &Value) -> bool {
    a.get("timeout").and_then(Value::as_bool) == Some(true)
}

/// A transport error that is not a failed connection (`connect: false`): the request may have
/// reached stock. Answers stored without the flag are not read this way.
fn transport_after_connect(a: &Value) -> bool {
    a.get("error").is_some() && a.get("connect").and_then(Value::as_bool) == Some(false)
}

/// A stock answer treated like a timeout: the client gave up, a proxy in front of stock did
/// (502, 504), or the transport failed after the connection was made. The query most likely
/// keeps running on the server; it is never asked again.
pub fn stock_gave_up(a: &Value) -> bool {
    timed_out(a)
        || transport_after_connect(a)
        || a.get("status")
            .and_then(Value::as_u64)
            .is_some_and(|s| s == 502 || s == 504)
}

/// A stock answer that stops the run at once: [`stock_gave_up`], or a 503.
fn stock_stop(a: &Value) -> bool {
    stock_gave_up(a) || a.get("status").and_then(Value::as_u64) == Some(503)
}

/// The kinds whose load is the point of the stock allowlist.
fn is_stock(kind: TargetKind) -> bool {
    kind.is_stock()
}

/// How much longer a run resuming this manifest must wait: the last run stopped on a stock
/// timeout (or a stock transport error), and its pause ([`ORACLE_TIMEOUT_PAUSE`] or
/// [`CWD_TIMEOUT_PAUSE`], by the target named in `stop_detail`; the longer when that is not
/// known) has not passed since its `ended_ms`.
pub fn resume_wait(manifest: &Value, now_ms: u64, p: &Pairs) -> Option<Duration> {
    let last = manifest.get("runs")?.as_array()?.last()?;
    if last.get("stopped_on")?.as_str()? != STOPPED_ON_STOCK_TIMEOUT {
        return None;
    }
    let ended = last.get("ended_ms")?.as_u64()?;
    let target = last
        .get("stop_detail")
        .and_then(Value::as_str)
        .and_then(|d| d.split_once(": "))
        .map(|x| x.0);
    let pause = match target {
        Some(n) if p.gql.as_ref().is_some_and(|g| g.stock.name == n) => ORACLE_TIMEOUT_PAUSE,
        Some(n) if p.rest.as_ref().is_some_and(|r| r.stock.name == n) => CWD_TIMEOUT_PAUSE,
        _ => ORACLE_TIMEOUT_PAUSE.max(CWD_TIMEOUT_PAUSE),
    };
    let until = ended.saturating_add(pause.as_millis() as u64);
    until
        .checked_sub(now_ms)
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
}

/// Per-target failure tracking shared by every item in progress: a pause after trouble (a
/// stock target after one timeout, 502, 503 or 504: [`CWD_TIMEOUT_PAUSE`] for chainweb-data,
/// [`ORACLE_TIMEOUT_PAUSE`] for the stock GraphQL indexer; any target: the run mode's pause
/// after [`BACKOFF_AFTER`] failures in a row, doubling up to [`BACKOFF_MAX`]), the count of
/// failures in a row that stops the run, and the stop after the first stock timeout.
pub struct Health {
    max_consecutive: u32,
    inner: std::sync::Mutex<HashMap<String, TargetHealth>>,
    /// Set by the first stock timeout or 502/503/504: what happened. Nothing more goes to stock.
    halted: std::sync::Mutex<Option<String>>,
    /// One gate per target: a request holds it from the pause check to its answer, so a
    /// request queued behind a timeout checks the pause that timeout set, not the one before.
    gates: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

struct TargetHealth {
    /// Failures in a row (reset by a good answer): the stop condition.
    consecutive: u32,
    /// Failures since the last pause: the pause trigger.
    since_pause: u32,
    pause_until: Option<Instant>,
    next_pause: Duration,
}

impl TargetHealth {
    fn new() -> TargetHealth {
        TargetHealth {
            consecutive: 0,
            since_pause: 0,
            pause_until: None,
            next_pause: BACKOFF_FIRST,
        }
    }
}

impl Health {
    pub fn new(max_consecutive: u32) -> Health {
        Health {
            max_consecutive,
            inner: std::sync::Mutex::new(HashMap::new()),
            halted: std::sync::Mutex::new(None),
            gates: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// The gate of target `name` (see [`Health::gates`]).
    fn gate(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut g = self.gates.lock().expect("health");
        g.entry(name.to_string()).or_default().clone()
    }

    /// Why the run must stop sending to stock, once a stock target timed out or answered
    /// 502/503/504.
    pub fn halted(&self) -> Option<String> {
        self.halted.lock().expect("health").clone()
    }

    /// How long a request to `name` must still wait.
    pub fn pause_left(&self, name: &str, now: Instant) -> Option<Duration> {
        let g = self.inner.lock().expect("health");
        let until = g.get(name)?.pause_until?;
        until.checked_duration_since(now).filter(|d| !d.is_zero())
    }

    /// Records one answer from `t`.
    pub fn note(&self, t: &Target, a: &Value, now: Instant) {
        if is_stock(t.kind) && stock_stop(a) {
            let what = match a.get("status").and_then(Value::as_u64) {
                _ if timed_out(a) => format!("{}: timeout", t.name),
                Some(s) => format!("{}: status {s}", t.name),
                None => format!("{}: transport error", t.name),
            };
            let mut h = self.halted.lock().expect("health");
            if h.is_none() {
                tracing::error!("{what}: stopping the run, nothing more is sent to stock");
                *h = Some(what);
            }
        }
        let mut g = self.inner.lock().expect("health");
        let h = g.entry(t.name.clone()).or_insert_with(TargetHealth::new);
        if !failed(a) {
            h.consecutive = 0;
            h.since_pause = 0;
            h.next_pause = BACKOFF_FIRST;
            return;
        }
        h.consecutive += 1;
        h.since_pause += 1;
        let mut pause = Duration::ZERO;
        if is_stock(t.kind) && stock_stop(a) {
            pause = if t.kind == TargetKind::GraphqlOracle {
                ORACLE_TIMEOUT_PAUSE
            } else {
                CWD_TIMEOUT_PAUSE
            };
        }
        if h.since_pause >= BACKOFF_AFTER {
            pause = pause.max(h.next_pause);
            h.next_pause = (h.next_pause * 2).min(BACKOFF_MAX);
            h.since_pause = 0;
        }
        if !pause.is_zero() {
            tracing::warn!(
                name = %t.name,
                secs = pause.as_secs(),
                "{} keeps failing or timed out: pausing it",
                t.name
            );
            let until = now + pause;
            h.pause_until = Some(h.pause_until.map_or(until, |u| u.max(until)));
        }
    }

    /// A target with `max_consecutive` failures in a row, and that count.
    pub fn tripped(&self) -> Option<(String, u32)> {
        let g = self.inner.lock().expect("health");
        g.iter()
            .filter(|(_, h)| h.consecutive >= self.max_consecutive)
            .map(|(n, h)| (n.clone(), h.consecutive))
            .next()
    }
}

async fn send(t: &Target, r: &Req, health: &Health) -> Option<Value> {
    // The target takes one request at a time. Taking the gate before the pause check means a
    // request queued behind a failing one reads the pause (and the halt) that failure set, not
    // the state from before it queued. The pause is read again after each sleep.
    let gate = health.gate(&t.name);
    let _gate = gate.lock().await;
    while let Some(d) = health.pause_left(&t.name, Instant::now()) {
        tokio::time::sleep(d).await;
    }
    // After the first stock timeout nothing more is sent to stock (checked after the pause).
    if is_stock(t.kind) && health.halted().is_some() {
        return None;
    }
    let t0 = now_ms();
    let res = match r {
        Req::Rest { path } => t.get(path).await,
        Req::Gql {
            query,
            variables,
            operation_name,
        } => {
            let mut body = json!({ "query": query, "variables": variables });
            if let Some(op) = operation_name {
                body["operationName"] = Value::String(op.clone());
            }
            t.post_json(&body).await
        }
    };
    let a = answer(t, t0, res);
    health.note(t, &a, Instant::now());
    Some(a)
}

/// What became of one item.
pub enum Outcome {
    /// The full record, for `families/<family>.jsonl`.
    Captured(Value),
    /// Ours answered with a height above the bound: `immature.jsonl`, stock not asked.
    Immature(Value),
    /// A side failed (error, 429, 5xx): `retry.jsonl`; the item is asked again on a rerun.
    Failed(Value),
    /// Not asked (the run is stopping after a stock timeout): nothing is written, the item
    /// stays to do.
    Skipped,
}

/// Captures one item: ours first, the maturity check, then stock. `prior_failures` is how many
/// attempts at the item already failed; at the last one the answers are kept whatever they are.
pub async fn capture_one(
    it: &Item,
    pair: &Pair,
    bound: Bound,
    tips: &BTreeMap<String, Option<u64>>,
    ours_build: Option<&str>,
    health: &Health,
    prior_failures: u32,
) -> Outcome {
    if health.halted().is_some() {
        return Outcome::Skipped;
    }
    let Some(ours) = send(&pair.ours, &it.request, health).await else {
        return Outcome::Skipped;
    };
    let mut rec = serde_json::to_value(it).unwrap_or(Value::Null);
    rec["bound_height"] = json!(bound.height);
    rec["confirmations"] = json!(bound.confirmations);
    rec["ours_build"] = json!(ours_build);
    rec["tips"] = json!(tips);
    let attempt = prior_failures + 1;
    let last_try = attempt >= MAX_ATTEMPTS;
    let ours_height = ours.get("max_height").and_then(Value::as_u64);
    if let Some(h) = ours_height {
        if h > bound.height {
            rec["ours"] = ours;
            rec["immature"] = json!(true);
            return Outcome::Immature(rec);
        }
    }
    if failed(&ours) && !last_try {
        // Stock is not asked about an answer that will be asked for again.
        rec["ours"] = ours;
        rec["attempt"] = json!(attempt);
        return Outcome::Failed(rec);
    }
    let Some(stock) = send(&pair.stock, &it.request, health).await else {
        return Outcome::Skipped;
    };
    // The maturity gate reads heights in ours' answer; an answer without one (a key or hash
    // selection with no height field, a "not found" that a later block can fill in) was not
    // checked, and T8 should treat it with `last_seen_ms` in mind.
    rec["maturity"] = json!(if ours_height.is_some() {
        "height-checked"
    } else {
        "unverified"
    });
    let stock_height = stock.get("max_height").and_then(Value::as_u64);
    rec["heights_visible"] = json!(ours_height.is_some() || stock_height.is_some());
    rec["stock_over_bound"] = json!(stock_height.is_some_and(|h| h > bound.height));
    let bad = failed(&ours) || failed(&stock);
    // A timeout on stock (or a 502/504 from a proxy in front of it) most likely means an
    // expensive query that keeps running on its server (the harness giving up does not cancel
    // it): asking again would only start another one.
    let stock_timeout = stock_gave_up(&stock);
    rec["ours"] = ours;
    rec["stock"] = stock;
    if bad {
        rec["attempt"] = json!(attempt);
        if !last_try && !stock_timeout {
            return Outcome::Failed(rec);
        }
        rec["persistent_failure"] = json!(true);
        if stock_timeout {
            rec["stock_timeout"] = json!(true);
        }
    }
    Outcome::Captured(rec)
}

// ---------------------------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------------------------

pub(super) fn open_private(path: &Path, append: bool) -> anyhow::Result<std::fs::File> {
    let mut o = std::fs::OpenOptions::new();
    o.create(true).write(true);
    if append {
        o.append(true);
    } else {
        o.truncate(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o640);
    }
    o.open(path)
        .with_context(|| format!("opening {}", path.display()))
}

pub(super) fn write_private(path: &Path, text: &str) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = open_private(&tmp, false)?;
    f.write_all(text.as_bytes())?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Ids already in a JSONL file (a cut last line is ignored).
pub(super) fn ids_in(path: &Path, ids: &mut HashSet<String>) -> anyhow::Result<()> {
    let Ok(f) = std::fs::File::open(path) else {
        return Ok(());
    };
    for line in BufReader::new(f).lines() {
        let line = line?;
        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            if let Some(id) = v.get("id").and_then(Value::as_str) {
                ids.insert(id.to_string());
            }
        }
    }
    Ok(())
}

/// Drops a cut last line: truncates the file after its last newline (a record is a whole line;
/// the item of a cut one is not "done" and is captured again). Reads from the end in blocks,
/// never the whole file.
fn seal(path: &Path) -> anyhow::Result<()> {
    let Ok(mut f) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
    else {
        return Ok(());
    };
    let len = f.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    let mut last = [0u8; 1];
    f.seek(SeekFrom::Start(len - 1))?;
    f.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(());
    }
    let mut end = len;
    let mut buf = vec![0u8; 64 * 1024];
    let keep = loop {
        if end == 0 {
            break 0;
        }
        let start = end.saturating_sub(buf.len() as u64);
        let n = (end - start) as usize;
        f.seek(SeekFrom::Start(start))?;
        f.read_exact(&mut buf[..n])?;
        if let Some(i) = buf[..n].iter().rposition(|b| *b == b'\n') {
            break start + i as u64 + 1;
        }
        end = start;
    };
    tracing::warn!(
        dropped = len - keep,
        "{}: dropping a cut last line",
        path.display()
    );
    f.set_len(keep)?;
    Ok(())
}

/// Lines, bytes and sha256 of a file, read in blocks.
pub(super) fn file_summary(path: &Path) -> anyhow::Result<Value> {
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let (mut lines, mut bytes) = (0u64, 0u64);
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        lines += buf[..n].iter().filter(|b| **b == b'\n').count() as u64;
        bytes += n as u64;
    }
    Ok(json!({
        "lines": lines,
        "bytes": bytes,
        "sha256": hex::encode(h.finalize()),
    }))
}

/// Ids of `retry.jsonl` lines whose stock side timed out or answered 502/504.
pub(super) fn stock_timeout_ids(path: &Path) -> anyhow::Result<HashSet<String>> {
    let mut out = HashSet::new();
    let Ok(f) = std::fs::File::open(path) else {
        return Ok(out);
    };
    for line in BufReader::new(f).lines() {
        if let Ok(v) = serde_json::from_str::<Value>(&line?) {
            if v.get("stock").is_some_and(stock_gave_up) {
                if let Some(id) = v.get("id").and_then(Value::as_str) {
                    out.insert(id.to_string());
                }
            }
        }
    }
    Ok(out)
}

/// Failed attempts per id in `retry.jsonl`.
fn attempts_in(path: &Path) -> anyhow::Result<HashMap<String, u32>> {
    let mut out = HashMap::new();
    let Ok(f) = std::fs::File::open(path) else {
        return Ok(out);
    };
    for line in BufReader::new(f).lines() {
        if let Ok(v) = serde_json::from_str::<Value>(&line?) {
            if let Some(id) = v.get("id").and_then(Value::as_str) {
                *out.entry(id.to_string()).or_default() += 1;
            }
        }
    }
    Ok(out)
}

/// Creates a directory tree mode 0750 (the files are 0640).
fn create_private_dir(path: &Path) -> anyhow::Result<()> {
    let mut b = std::fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o750);
    }
    b.create(path)
        .with_context(|| format!("creating {}", path.display()))
}

/// The family file name: the family with anything but `[A-Za-z0-9_-]` as `_`.
pub fn family_file(family: &str) -> String {
    let s: String = family
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{s}.jsonl")
}

// ---------------------------------------------------------------------------------------------
// The command
// ---------------------------------------------------------------------------------------------

/// Builds the plan: sources, filter, dedup, stratified pick. Returns the manifest's plan part.
pub fn plan(
    o: &Opts,
    bound: Bound,
    pairs: &Pairs,
) -> anyhow::Result<(Vec<Item>, FilterStats, Value)> {
    let mut skips = Skips::new();
    let mut cands = Vec::new();
    let mut sources = Vec::new();
    let n0 = cands.len();
    let (from_logs, log_lines) = select::read_logs(&o.logs, &mut skips)?;
    cands.extend(from_logs);
    if !o.logs.is_empty() {
        // Merged while reading: `candidates` is the number of unique requests in the logs.
        sources.push(json!({"kind": "log", "paths": o.logs, "lines": log_lines,
                            "candidates": cands.len() - n0}));
    }
    for c in &o.corpus {
        let n0 = cands.len();
        cands.extend(select::read_corpus(c, &mut skips)?);
        sources.push(json!({"kind": "corpus", "path": c, "candidates": cands.len() - n0}));
    }
    if let Some(s) = &o.seeds {
        let n0 = cands.len();
        cands.extend(select::read_seeds(s)?);
        sources.push(json!({"kind": "seeds", "path": s, "candidates": cands.len() - n0}));
    }
    if o.edges {
        let n0 = cands.len();
        cands.extend(select::edges(bound.height));
        sources.push(json!({"kind": "edge", "candidates": cands.len() - n0}));
    }
    // A request with no pair to send it to is left out here, counted.
    let (keep, drop): (Vec<_>, Vec<_>) = cands
        .into_iter()
        .partition(|c| pairs.for_req(&c.req).is_some());
    for c in &drop {
        let k = if c.req.is_gql() {
            "no GraphQL pair configured"
        } else {
            "no REST pair configured"
        };
        *skips.entry(k.into()).or_default() += 1;
    }
    let mut stats = FilterStats::default();
    let items = select::filter(keep, bound, &mut stats);
    let pinned_unique = items.len();
    let picked = select::stratify(items, o.max_items, o.per_shape);
    let mut per_family: BTreeMap<String, u64> = BTreeMap::new();
    let mut shapes: BTreeMap<String, HashSet<String>> = BTreeMap::new();
    for it in &picked {
        *per_family.entry(it.family.clone()).or_default() += 1;
        stats
            .per_family
            .entry(it.family.clone())
            .or_default()
            .selected += 1;
        shapes
            .entry(it.family.clone())
            .or_default()
            .insert(it.shape.clone());
    }
    let shape_counts: BTreeMap<String, usize> =
        shapes.into_iter().map(|(k, v)| (k, v.len())).collect();
    let meta = json!({
        "sources": sources,
        "source_skips": skips,
        "filter": stats,
        "pinned_unique": pinned_unique,
        "selected": picked.len(),
        "selected_per_family": per_family,
        "shapes_per_family": shape_counts,
        "max_items": o.max_items,
        "per_shape": o.per_shape,
        "max_window": bound.window,
        "edge_window": bound.edge_window,
    });
    Ok((picked, stats, meta))
}

/// `kda-compare golden capture`.
pub async fn run(cfg: &CompareConfig, o: Opts) -> anyhow::Result<()> {
    let p = pairs(cfg, &o)?;
    run_with_pairs(cfg, o, p).await
}

async fn run_with_pairs(cfg: &CompareConfig, o: Opts, pairs: Pairs) -> anyhow::Result<()> {
    anyhow::ensure!(o.concurrency >= 1, "concurrency must be at least 1");
    Bound::check_windows(o.max_window, o.edge_window)?;
    anyhow::ensure!(
        o.max_consecutive_failures >= 1,
        "max-consecutive-failures must be at least 1"
    );
    create_private_dir(&o.out.join("families"))?;
    if o.ours_metrics.is_none() {
        tracing::warn!("no --ours-metrics: the records carry no ours_build, and T8 needs it");
    }
    let plan_path = o.out.join("plan.jsonl");
    let manifest_path = o.out.join("manifest.json");
    let ours_build = match &o.ours_metrics {
        Some(u) => ours_build(u).await,
        None => None,
    };

    let mut manifest: Value;
    let bound: Bound;
    if plan_path.exists() {
        let text = std::fs::read_to_string(&manifest_path)
            .with_context(|| format!("{}: plan without manifest", manifest_path.display()))?;
        manifest = serde_json::from_str(&text)?;
        anyhow::ensure!(
            manifest["format"] == FORMAT,
            "{}: not a {FORMAT} manifest",
            manifest_path.display()
        );
        if let Some(left) = resume_wait(&manifest, now_ms(), &pairs) {
            anyhow::bail!(
                "the last run in {} stopped on a stock timeout or transport error; {} s of its pause are left: nothing is sent until it has passed (and the stock systems have been checked)",
                o.out.display(),
                left.as_secs() + 1
            );
        }
        bound = Bound {
            height: manifest["bound_height"]
                .as_u64()
                .context("manifest: bound_height")?,
            confirmations: manifest["confirmations"]
                .as_u64()
                .context("manifest: confirmations")?,
            window: o.max_window,
            edge_window: o.edge_window,
        };
        tracing::info!(
            bound = bound.height,
            "resuming the plan in {}",
            o.out.display()
        );
    } else {
        let t = tips(cfg, &pairs).await;
        if o.bound_height.is_none() {
            // A paired target whose tip cannot be read could lag the bound, and its answers
            // would be cut off below it.
            let unread: Vec<&str> = pairs
                .all()
                .iter()
                .filter(|x| t.get(&x.name).copied().flatten().is_none())
                .map(|x| x.name.as_str())
                .collect();
            anyhow::ensure!(
                unread.is_empty(),
                "tip of {} could not be read: fix it or pass --bound-height",
                unread.join(", ")
            );
        }
        let mut caps: Vec<u64> = t.values().flatten().copied().collect();
        // A stalled stock GraphQL indexer's configured cap counts as its tip.
        if let Some(g) = &pairs.gql {
            if let Some(m) = cfg.targets.get(&g.stock.name).and_then(|x| x.max_height) {
                caps.push(m.saturating_add(o.confirmations));
            }
        }
        let height = match o.bound_height {
            Some(h) => h,
            None => caps
                .iter()
                .min()
                .context("no tip could be read: pass --bound-height")?
                .checked_sub(o.confirmations)
                .context("tip below the confirmations")?,
        };
        bound = Bound {
            height,
            confirmations: o.confirmations,
            window: o.max_window,
            edge_window: o.edge_window,
        };
        let (items, stats, meta) = plan(&o, bound, &pairs)?;
        if o.plan_only {
            // For the operator to check before anything is sent.
            println!(
                "plan: {} items selected (bound {}); per family:\n{}",
                items.len(),
                bound.height,
                stats.per_family_text()
            );
        }
        let mut f = std::io::BufWriter::new(open_private(&plan_path, false)?);
        for it in &items {
            serde_json::to_writer(&mut f, it)?;
            f.write_all(b"\n")?;
        }
        f.flush()?;
        manifest = json!({
            "format": FORMAT,
            "status": "planned",
            "network": cfg.network,
            "harness_sha": env!("KDX_GIT_SHA"),
            "bound_height": bound.height,
            "confirmations": bound.confirmations,
            "bound_from": if o.bound_height.is_some() { "flag" } else { "tips" },
            "tips_at_plan": t,
            "planned_ms": now_ms(),
            "plan": meta,
        });
        write_private(&manifest_path, &serde_json::to_string_pretty(&manifest)?)?;
        tracing::info!(
            bound = bound.height,
            selected = items.len(),
            "plan written to {}",
            plan_path.display()
        );
    }
    let mut targets = Map::new();
    for (k, p) in [("rest", &pairs.rest), ("graphql", &pairs.gql)] {
        if let Some(p) = p {
            targets.insert(
                k.into(),
                json!({"ours": p.ours.name, "stock": p.stock.name,
                "rps_ours": o.rps_ours,
                "rps_stock": if k == "rest" {
                    o.rps_cwd
                } else {
                    // The rate the oracle limiter really runs at (after the cap).
                    o.rps_oracle.min(oracle_cap(cfg, &p.stock.name))
                }}),
            );
        }
    }
    manifest["targets"] = Value::Object(targets);
    if o.plan_only {
        write_private(&manifest_path, &serde_json::to_string_pretty(&manifest)?)?;
        return Ok(());
    }

    // Capture.
    let items: Vec<Item> = {
        let f = std::fs::File::open(&plan_path)?;
        let mut v = Vec::new();
        for (i, line) in BufReader::new(f).lines().enumerate() {
            let line = line?;
            v.push(
                serde_json::from_str::<Item>(&line)
                    .with_context(|| format!("plan.jsonl:{}", i + 1))?,
            );
        }
        v
    };
    let fam_dir = o.out.join("families");
    let immature_path = o.out.join("immature.jsonl");
    let mut done = HashSet::new();
    for e in std::fs::read_dir(&fam_dir)? {
        let p = e?.path();
        seal(&p)?;
        ids_in(&p, &mut done)?;
    }
    seal(&immature_path)?;
    ids_in(&immature_path, &mut done)?;
    let retry_path = o.out.join("retry.jsonl");
    seal(&retry_path)?;
    let prior = Arc::new(attempts_in(&retry_path)?);
    let todo: Vec<Item> = items
        .into_iter()
        .filter(|it| !done.contains(&it.id))
        .collect();
    // A plan written by an older build can hold requests that are not on the stock allowlist:
    // refuse to resume it until `golden prune` has dropped them.
    // An item whose stock side already timed out (a retry line written by an older build) is
    // not asked again either.
    let timed_out_ids = stock_timeout_ids(&retry_path)?;
    let unsafe_items = todo
        .iter()
        .filter(|it| {
            select::unsafe_for_stock(it, bound).is_some() || timed_out_ids.contains(&it.id)
        })
        .count();
    anyhow::ensure!(
        unsafe_items == 0,
        "{unsafe_items} planned items are not on the stock allowlist: run `kda-compare golden prune --out {}` first",
        o.out.display()
    );
    tracing::info!(
        already = done.len(),
        todo = todo.len(),
        "capturing into {}",
        o.out.display()
    );
    let started = now_ms();
    if manifest.get("capture_started_ms").is_none() {
        manifest["capture_started_ms"] = json!(started);
    }
    manifest["status"] = json!("running");
    manifest["ours_build"] = json!(ours_build);
    write_private(&manifest_path, &serde_json::to_string_pretty(&manifest)?)?;

    let health = Arc::new(Health::new(o.max_consecutive_failures));
    // The first tip read of the run, like the refresher's: under the target's gate, after the
    // halt and pause check, and a failed stock answer goes to `health` (a resumed plan, or a
    // fresh one with `--bound-height`, would otherwise send items after a stock timeout here).
    let tip_board = Arc::new(tokio::sync::RwLock::new(
        tips_except(cfg, &pairs, Some(&*health)).await,
    ));
    // Ours' build is read again with every tip refresh: a deploy during the run must not leave
    // later records under the old build.
    let build_board = Arc::new(tokio::sync::RwLock::new(ours_build.clone()));
    let refresher = {
        let tb = tip_board.clone();
        let bb = build_board.clone();
        let cfg = cfg.clone();
        let pairs = pairs.clone();
        let metrics = o.ours_metrics.clone();
        let health = health.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                // Nothing goes to a halted or paused stock target, not even a tip read: each
                // stock target is checked under its gate, just before its read.
                // Ours' build first: a read that waits on a stock target's gate must not hold
                // back the label of the records.
                if let Some(u) = &metrics {
                    if let Some(b) = crate::golden::capture::ours_build(u).await {
                        *bb.write().await = Some(b);
                    }
                }
                let mut t = tb.read().await.clone();
                t.extend(tips_except(&cfg, &pairs, Some(&*health)).await);
                for p in [&pairs.rest, &pairs.gql].into_iter().flatten() {
                    if let Some(Some(h)) = t.get(&p.stock.name) {
                        if *h < bound.height {
                            tracing::warn!(
                                tip = *h,
                                bound = bound.height,
                                "{} is below the capture bound: its answers are cut off",
                                p.stock.name
                            );
                        }
                    }
                }
                *tb.write().await = t;
            }
        })
    };

    let mut writers: BTreeMap<String, std::fs::File> = BTreeMap::new();
    let mut immature = open_private(&immature_path, true)?;
    let mut retry = open_private(&retry_path, true)?;
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let (mut n_imm, mut n_failed, mut n_persistent) = (0u64, 0u64, 0u64);
    let (mut ours_err, mut stock_err) = (0u64, 0u64);
    let stream = futures::stream::iter(todo.into_iter().map(|it| {
        let pairs = pairs.clone();
        let tb = tip_board.clone();
        let bb = build_board.clone();
        let health = health.clone();
        let prior = prior.clone();
        async move {
            let pair = pairs.for_req(&it.request).expect("planned with a pair");
            let t = tb.read().await.clone();
            let ob = bb.read().await.clone();
            let before = prior.get(&it.id).copied().unwrap_or(0);
            capture_one(&it, pair, bound, &t, ob.as_deref(), &health, before).await
        }
    }))
    .buffer_unordered(o.concurrency);
    tokio::pin!(stream);
    let stop = stop_signal();
    tokio::pin!(stop);
    let mut interrupted = false;
    let mut stopped_on: Option<String> = None;
    let mut stop_detail: Option<String> = None;
    loop {
        let next = tokio::select! {
            n = stream.next() => n,
            _ = &mut stop => { interrupted = true; None }
        };
        let Some(out) = next else { break };
        // One write per line, so a kill leaves at most one cut line (sealed on the next run).
        match out {
            Outcome::Captured(rec) => {
                if failed(&rec["ours"]) {
                    ours_err += 1;
                }
                if failed(&rec["stock"]) {
                    stock_err += 1;
                }
                if rec.get("persistent_failure").is_some() {
                    n_persistent += 1;
                }
                let fam = rec["family"].as_str().unwrap_or("unknown").to_string();
                *counts.entry(fam.clone()).or_default() += 1;
                if let Some(id) = rec["id"].as_str() {
                    done.insert(id.to_string());
                }
                let w = match writers.get_mut(&fam) {
                    Some(w) => w,
                    None => {
                        let f = open_private(&fam_dir.join(family_file(&fam)), true)?;
                        writers.entry(fam).or_insert(f)
                    }
                };
                w.write_all(format!("{rec}\n").as_bytes())?;
            }
            Outcome::Immature(rec) => {
                n_imm += 1;
                if let Some(id) = rec["id"].as_str() {
                    done.insert(id.to_string());
                }
                immature.write_all(format!("{rec}\n").as_bytes())?;
            }
            Outcome::Skipped => {}
            Outcome::Failed(rec) => {
                n_failed += 1;
                if failed(&rec["ours"]) {
                    ours_err += 1;
                }
                if rec.get("stock").is_some_and(failed) {
                    stock_err += 1;
                }
                retry.write_all(format!("{rec}\n").as_bytes())?;
            }
        }
        let n: u64 = counts.values().sum::<u64>() + n_imm;
        if n.is_multiple_of(500) {
            tracing::info!(captured = n, "progress");
        }
        if let Some(what) = health.halted() {
            tracing::error!(
                "{what}: stopped on the first stock timeout or 502/503/504 (partial); check \
                 stock's health before a rerun"
            );
            stopped_on = Some(STOPPED_ON_STOCK_TIMEOUT.to_string());
            stop_detail = Some(what);
            break;
        }
        if let Some((name, n)) = health.tripped() {
            tracing::error!(
                failures = n,
                "{name} failed {n} times in a row: stopping (partial); rerun to resume"
            );
            stopped_on = Some(format!("{name}: {n} consecutive failures"));
            break;
        }
    }
    refresher.abort();
    drop(writers);
    drop(immature);
    drop(retry);

    // Manifest: this run's counts, every file's lines and hash.
    let mut files = Map::new();
    let mut per_family = Map::new();
    for e in std::fs::read_dir(&fam_dir)? {
        let p = e?.path();
        let s = file_summary(&p)?;
        let name = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("?")
            .to_string();
        per_family.insert(name.clone(), s["lines"].clone());
        files.insert(format!("families/{name}"), s);
    }
    for name in ["plan.jsonl", "immature.jsonl", "retry.jsonl"] {
        let p = o.out.join(name);
        if p.exists() {
            files.insert(name.into(), file_summary(&p)?);
        }
    }
    let planned = files
        .get("plan.jsonl")
        .and_then(|s| s["lines"].as_u64())
        .unwrap_or(0);
    let done_total: u64 = per_family.values().filter_map(Value::as_u64).sum::<u64>()
        + files
            .get("immature.jsonl")
            .and_then(|s| s["lines"].as_u64())
            .unwrap_or(0);
    // Items that failed and were not asked again with a good (or final) answer.
    let retry_pending = attempts_in(&retry_path)?
        .keys()
        .filter(|id| !done.contains(*id))
        .count();
    manifest["status"] =
        json!(
            if !interrupted && stopped_on.is_none() && retry_pending == 0 && done_total >= planned {
                "complete"
            } else {
                "partial"
            }
        );
    manifest["retry_pending"] = json!(retry_pending);
    manifest["capture_ended_ms"] = json!(now_ms());
    manifest["tips_at_end"] = json!(*tip_board.read().await);
    manifest["records_per_family"] = Value::Object(per_family);
    manifest["files"] = Value::Object(files);
    let runs = manifest["runs"].as_array().cloned().unwrap_or_default();
    let mut runs = runs;
    runs.push(json!({
        "started_ms": started,
        "ended_ms": now_ms(),
        "captured": counts,
        "immature": n_imm,
        "ours_errors": ours_err,
        "stock_errors": stock_err,
        "failed_to_retry": n_failed,
        "persistent_failures": n_persistent,
        "stopped_on": stopped_on,
        "stop_detail": stop_detail,
        "interrupted": interrupted,
    }));
    manifest["runs"] = Value::Array(runs);
    write_private(&manifest_path, &serde_json::to_string_pretty(&manifest)?)?;
    tracing::info!(
        status = manifest["status"].as_str().unwrap_or(""),
        records = done_total,
        "manifest written to {}",
        manifest_path.display()
    );
    Ok(())
}

async fn stop_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}

#[cfg(test)]
mod tests;
