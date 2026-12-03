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
//! The node verdict for node-checkable fields is not taken here: T8 classifies the captures
//! (stock-confirmed, node-verified) from the stored bodies.

use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use futures::StreamExt;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::select::{self, Bound, FilterStats, Item, Req, Skips};
use crate::config::{CompareConfig, TargetKind};
use crate::target::{ClientOpts, HttpCapture, Limiter, Target};

pub const FORMAT: &str = "kdx-golden-capture/1";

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
    pub rps_ours: f64,
    pub rps_oracle: f64,
    pub rps_cwd: f64,
    pub concurrency: usize,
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
            rps_ours: 5.0,
            rps_oracle: 5.0,
            rps_cwd: 2.0,
            concurrency: 4,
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
            stock: build(cfg, &b, TargetKind::GraphqlOracle, o.rps_oracle)?,
        });
    }
    anyhow::ensure!(
        p.rest.is_some() || p.gql.is_some(),
        "no REST pair (kda_indexer_compat + chainweb_data) and no GraphQL pair \
         (kda_indexer_graphql + graphql_oracle) in the config"
    );
    Ok(p)
}

fn now_ms() -> u64 {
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
    let cap = if t.kind.is_graphql() {
        t.post_json(&json!({ "query": "{ lastBlockHeight }" }))
            .await
            .ok()?
    } else {
        t.get("/txs/recent").await.ok()?
    };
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
    let mut out = BTreeMap::new();
    for t in p.all() {
        out.insert(t.name.clone(), tip(t).await);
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
        Err(e) => json!({ "target": target.name, "t": t0, "error": format!("{e:#}") }),
    }
}

async fn send(t: &Target, r: &Req) -> Value {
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
    answer(t, t0, res)
}

/// What became of one item.
pub enum Outcome {
    /// The full record, for `families/<family>.jsonl`.
    Captured(Value),
    /// Ours answered with a height above the bound: `immature.jsonl`, stock not asked.
    Immature(Value),
}

/// Captures one item: ours first, the maturity check, then stock.
pub async fn capture_one(
    it: &Item,
    pair: &Pair,
    bound: Bound,
    tips: &BTreeMap<String, Option<u64>>,
    ours_build: Option<&str>,
) -> Outcome {
    let ours = send(&pair.ours, &it.request).await;
    let mut rec = serde_json::to_value(it).unwrap_or(Value::Null);
    rec["bound_height"] = json!(bound.height);
    rec["confirmations"] = json!(bound.confirmations);
    rec["ours_build"] = json!(ours_build);
    rec["tips"] = json!(tips);
    if let Some(h) = ours.get("max_height").and_then(Value::as_u64) {
        if h > bound.height {
            rec["ours"] = ours;
            rec["immature"] = json!(true);
            return Outcome::Immature(rec);
        }
    }
    let stock = send(&pair.stock, &it.request).await;
    rec["ours"] = ours;
    rec["stock"] = stock;
    Outcome::Captured(rec)
}

// ---------------------------------------------------------------------------------------------
// Files
// ---------------------------------------------------------------------------------------------

fn open_private(path: &Path, append: bool) -> anyhow::Result<std::fs::File> {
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

fn write_private(path: &Path, text: &str) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = open_private(&tmp, false)?;
    f.write_all(text.as_bytes())?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Ids already in a JSONL file (a cut last line is ignored).
fn ids_in(path: &Path, ids: &mut HashSet<String>) -> anyhow::Result<()> {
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

/// Makes a file end in a newline, so an append after a cut line starts a fresh one.
fn seal(path: &Path) -> anyhow::Result<()> {
    let Ok(bytes) = std::fs::read(path) else {
        return Ok(());
    };
    if !bytes.is_empty() && bytes.last() != Some(&b'\n') {
        open_private(path, true)?.write_all(b"\n")?;
    }
    Ok(())
}

fn file_summary(path: &Path) -> anyhow::Result<Value> {
    let bytes = std::fs::read(path)?;
    let lines = bytes.iter().filter(|b| **b == b'\n').count();
    Ok(json!({
        "lines": lines,
        "bytes": bytes.len(),
        "sha256": hex::encode(Sha256::digest(&bytes)),
    }))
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
    cands.extend(select::read_logs(&o.logs, &mut skips)?);
    if !o.logs.is_empty() {
        sources.push(json!({"kind": "log", "paths": o.logs, "candidates": cands.len() - n0}));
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
    });
    Ok((picked, stats, meta))
}

/// `kda-compare golden capture`.
pub async fn run(cfg: &CompareConfig, o: Opts) -> anyhow::Result<()> {
    anyhow::ensure!(o.concurrency >= 1, "concurrency must be at least 1");
    std::fs::create_dir_all(o.out.join("families"))
        .with_context(|| format!("creating {}", o.out.display()))?;
    let pairs = pairs(cfg, &o)?;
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
        bound = Bound {
            height: manifest["bound_height"]
                .as_u64()
                .context("manifest: bound_height")?,
            confirmations: manifest["confirmations"]
                .as_u64()
                .context("manifest: confirmations")?,
        };
        tracing::info!(
            bound = bound.height,
            "resuming the plan in {}",
            o.out.display()
        );
    } else {
        let t = tips(cfg, &pairs).await;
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
        };
        let (items, _stats, meta) = plan(&o, bound, &pairs)?;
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
                       "rps_stock": if k == "rest" { o.rps_cwd } else { o.rps_oracle }}),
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
    let todo: Vec<Item> = items
        .into_iter()
        .filter(|it| !done.contains(&it.id))
        .collect();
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

    let tip_board = Arc::new(tokio::sync::RwLock::new(tips(cfg, &pairs).await));
    let refresher = {
        let tb = tip_board.clone();
        let cfg = cfg.clone();
        let pairs = pairs.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                let t = tips(&cfg, &pairs).await;
                *tb.write().await = t;
            }
        })
    };

    let mut writers: BTreeMap<String, std::fs::File> = BTreeMap::new();
    let mut immature = open_private(&immature_path, true)?;
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let (mut n_imm, mut ours_err, mut stock_err) = (0u64, 0u64, 0u64);
    let ob = ours_build.clone();
    let stream = futures::stream::iter(todo.into_iter().map(|it| {
        let pairs = pairs.clone();
        let tb = tip_board.clone();
        let ob = ob.clone();
        async move {
            let pair = pairs.for_req(&it.request).expect("planned with a pair");
            let t = tb.read().await.clone();
            capture_one(&it, pair, bound, &t, ob.as_deref()).await
        }
    }))
    .buffer_unordered(o.concurrency);
    tokio::pin!(stream);
    let stop = stop_signal();
    tokio::pin!(stop);
    let mut interrupted = false;
    loop {
        let next = tokio::select! {
            n = stream.next() => n,
            _ = &mut stop => { interrupted = true; None }
        };
        let Some(out) = next else { break };
        match out {
            Outcome::Captured(rec) => {
                if rec["ours"].get("error").is_some() {
                    ours_err += 1;
                }
                if rec["stock"].get("error").is_some() {
                    stock_err += 1;
                }
                let fam = rec["family"].as_str().unwrap_or("unknown").to_string();
                *counts.entry(fam.clone()).or_default() += 1;
                let w = match writers.get_mut(&fam) {
                    Some(w) => w,
                    None => {
                        let f = open_private(&fam_dir.join(family_file(&fam)), true)?;
                        writers.entry(fam).or_insert(f)
                    }
                };
                writeln!(w, "{rec}")?;
            }
            Outcome::Immature(rec) => {
                n_imm += 1;
                writeln!(immature, "{rec}")?;
            }
        }
        let n: u64 = counts.values().sum::<u64>() + n_imm;
        if n.is_multiple_of(500) {
            tracing::info!(captured = n, "progress");
        }
    }
    refresher.abort();
    drop(writers);
    drop(immature);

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
    for name in ["plan.jsonl", "immature.jsonl"] {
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
    manifest["status"] = json!(if !interrupted && done_total >= planned {
        "complete"
    } else {
        "partial"
    });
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
