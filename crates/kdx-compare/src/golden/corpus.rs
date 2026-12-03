//! Golden corpus, replay side (checker-after-oracles design, D and E6; task T8):
//! `kda-compare golden classify` and `kda-compare golden replay`.
//!
//! **Classify** reads a capture directory ([`super::capture`]: `families/*.jsonl`) and keeps
//! an item only when every rule below holds; anything else is rejected with its reason
//! (counted in `classify.json`):
//! - the capture is whole: neither side failed, no `persistent_failure`;
//! - the answer is immutable: T1's filter still accepts the request at the record's bound
//!   ([`select::classify`]), the item has a pin from [`IMMUTABLE_PINS`] and no caveat, the
//!   bound was at least [`MIN_SAFE_DEPTH`] below the tip, no height in either answer is above
//!   the bound, the request names nothing tip-relative or account-state ([`TIME_VARYING_REQ`])
//!   and the answer has no such key ([`TIME_VARYING_KEYS`]); a 2xx answer must have been
//!   height-checked at capture (`maturity`) and must not be empty; a 404 is never golden (a
//!   later block can fill it in);
//! - **stock-confirmed**: ours and stock answered the same status and the same canonical body
//!   (keys sorted, numbers as written);
//! - **node-verified** (2xx answers): the request run through the compare config's node pairs
//!   (`[<ours>, "node"]`: the REST row and `/poll` checks, the GraphQL node checks, the same
//!   code as the hourly replay) gave `match` on at least one node pair and nothing else on any
//!   node pair, and ours' live answer at classify time is still the captured one, so the node
//!   judged the answer that becomes golden. A 4xx edge answer (bad key, short string) has no
//!   fact the node can prove: it is kept on stock confirmation and the live check alone.
//!
//! The corpus directory gets `corpus.jsonl` (one [`Entry`] per line, sorted by id),
//! `shapes.json` (the E6 [`Catalogue`] learned from every whole stock answer of the capture)
//! and `manifest.json` (format, the sha256 of both files, every entry's id and answer hash).
//! It holds captured client requests: it lives on the hosts only (mode 0640, a private
//! directory), never in the repository.
//!
//! **Replay** loads the corpus and verifies it first (manifest format, file hashes, each
//! entry's answer hash, no duplicate id): any error is one `golden-config` line (a config
//! FAIL in the hourly check) and nothing is replayed. It then asks ours for an hourly
//! rotating slice ([`slice`]: `--slice` entries, slot `--slot`, every entry once per
//! `ceil(entries / slice)` slots) and judges each answer ([`judge`]):
//! `match` (same answer hash), `allowlisted` (a [`Updates`] entry of the golden-update
//! manifest names this id, the corpus hash and the new hash, and ours runs the build this
//! kda-compare was built from), `golden-diff` or `shape-diff` (unexplained: the answer
//! changed; `shape-diff` when it also breaks the E6 catalogue), `a-error` (ours failed:
//! transport, 5xx, a GraphQL error), `golden-shed` (ours' designed load shedding: not
//! compared), `golden-config` (an update would apply but the builds differ, or the manifest is
//! malformed).

use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::capture::{failed, open_private, write_private};
use super::select::{self, Bound, Req, MAX_HEIGHT_SPAN};
use super::shape::Catalogue;
use crate::config::{CompareConfig, TargetKind};
use crate::run::Outcome;
use crate::target::{ClientOpts, HttpCapture, Limiter, Target};

pub const CORPUS_FORMAT: &str = "kdx-golden-corpus/1";
pub const UPDATE_FORMAT: &str = "kdx-golden-update/1";
/// The golden-update manifest of this build (`compare/golden/manifest.toml`).
pub const EMBEDDED_UPDATES: &str = include_str!("../../../../compare/golden/manifest.toml");
/// The build this kda-compare was built from (`kdx_build_info`'s git sha format).
pub const COMPARE_BUILD: &str = env!("KDX_GIT_SHA");
/// The least depth below the tip a capture's bound must have had.
pub const MIN_SAFE_DEPTH: u64 = 1000;
/// Pins that fix an answer: a request key, a block hash, a closed height window.
pub const IMMUTABLE_PINS: &[&str] = &[
    "requestkey",
    "requestKey",
    "hash",
    "blockhash",
    "startHeight",
    "endHeight",
    "maxheight",
    "maxheight+",
];
/// Words (case ignored) in a request that make its answer move with the tip or with account
/// state.
pub const TIME_VARYING_REQ: &[&str] = &[
    "/txs/recent",
    "/stats",
    "/coins",
    "balance",
    "lastblockheight",
    "networkinfo",
    "completedblockheights",
    "chainaccount",
    "fungibleaccount",
    "pactquery",
    "gaslimitestimate",
    "newblocks",
];
/// Answer keys whose values move with the tip or with account state.
pub const TIME_VARYING_KEYS: &[&str] = &[
    "balance",
    "balances",
    "confirmations",
    "confirmationDepth",
    "lastBlockHeight",
    "currentHeight",
    "tip",
];
/// Shape violations kept per answer.
const SHAPE_MAX: usize = 5;

// ---------------------------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------------------------

/// An answer as the corpus keeps it: the status and the body, parsed JSON (keys sorted when
/// hashed, numbers as written) or, when it is not JSON, the text (`raw`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    pub status: u16,
    pub body: Value,
    #[serde(default)]
    pub raw: bool,
}

impl Answer {
    pub fn new(status: u16, body: &[u8]) -> Answer {
        match serde_json::from_slice::<Value>(body) {
            Ok(v) => Answer {
                status,
                body: v,
                raw: false,
            },
            Err(_) => Answer {
                status,
                body: Value::String(String::from_utf8_lossy(body).into_owned()),
                raw: true,
            },
        }
    }

    /// sha256 of the canonical form (status, body with keys sorted, raw flag).
    pub fn sha256(&self) -> String {
        let c =
            select::canonical(&json!({"status": self.status, "body": self.body, "raw": self.raw}));
        hex::encode(Sha256::digest(c.as_bytes()))
    }

    fn json(&self) -> Option<&Value> {
        (!self.raw).then_some(&self.body)
    }
}

/// The answer a capture record stored for one side (`ours` or `stock`).
fn stored(side: &Value) -> Option<Answer> {
    use base64::Engine;
    let status = u16::try_from(side.get("status")?.as_u64()?).ok()?;
    let body = match side.get("body")? {
        Value::String(s) => s.as_bytes().to_vec(),
        Value::Object(o) => base64::engine::general_purpose::STANDARD
            .decode(o.get("base64")?.as_str()?)
            .ok()?,
        _ => return None,
    };
    Some(Answer::new(status, &body))
}

fn is_empty(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::Array(a) => a.is_empty(),
        Value::Object(m) => m.is_empty() || m.values().all(is_empty),
        Value::String(s) => s.is_empty(),
        _ => false,
    }
}

fn time_varying_key(v: &Value) -> Option<String> {
    match v {
        Value::Object(m) => m.iter().find_map(|(k, x)| {
            if TIME_VARYING_KEYS.contains(&k.as_str()) {
                Some(k.clone())
            } else {
                time_varying_key(x)
            }
        }),
        Value::Array(a) => a.iter().find_map(time_varying_key),
        _ => None,
    }
}

fn req_text(r: &Req) -> String {
    match r {
        Req::Rest { path } => path.to_ascii_lowercase(),
        Req::Gql { query, .. } => query.to_ascii_lowercase(),
    }
}

// ---------------------------------------------------------------------------------------------
// Classification
// ---------------------------------------------------------------------------------------------

/// One golden item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    pub id: String,
    pub family: String,
    pub shape: String,
    pub request: Req,
    pub answer: Answer,
    pub sha256: String,
    pub bound_height: u64,
    /// `node-verified` (2xx) or `edge` (4xx, stock-confirmed only).
    pub kind: String,
    /// ours' build at capture, when the capture read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captured_build: Option<String>,
}

/// A record that passed every rule that needs no node: the entry it would become.
#[derive(Debug, Clone)]
pub struct Pre {
    pub entry: Entry,
    /// 2xx: the node must verify it.
    pub needs_node: bool,
}

/// The node pairs' word on an item.
#[derive(Debug, Clone, PartialEq)]
pub enum NodeVerdict {
    /// Every node pair `match`, at least one.
    Verified,
    /// No node pair ran for the request.
    NoPair,
    /// A node pair said anything but `match` (its class).
    Not(String),
}

/// The node pairs' verdict from tagged outcomes (`a/b`): only pairs whose B is the node count.
pub fn node_verdict(out: &[(String, Outcome)]) -> NodeVerdict {
    let node: Vec<&Outcome> = out
        .iter()
        .filter(|(p, _)| p.ends_with("/node"))
        .map(|(_, o)| o)
        .collect();
    if node.is_empty() {
        return NodeVerdict::NoPair;
    }
    match node.iter().find(|o| o.class != "match") {
        Some(o) => NodeVerdict::Not(o.class.clone()),
        None => NodeVerdict::Verified,
    }
}

fn s<'a>(r: &'a Value, k: &str) -> Option<&'a str> {
    r.get(k).and_then(Value::as_str)
}

/// The rules that need no node (module docs), on one capture record.
pub fn assess(rec: &Value) -> Result<Pre, String> {
    let (Some(id), Some(family), Some(shape)) = (s(rec, "id"), s(rec, "family"), s(rec, "shape"))
    else {
        return Err("malformed: id, family or shape missing".into());
    };
    let req: Req = rec
        .get("request")
        .and_then(|r| serde_json::from_value(r.clone()).ok())
        .ok_or("malformed: request")?;
    if rec.get("immature").and_then(Value::as_bool) == Some(true) {
        return Err("immature".into());
    }
    let (Some(ours_side), Some(stock_side)) = (rec.get("ours"), rec.get("stock")) else {
        return Err("capture-failed: a side is missing".into());
    };
    if rec.get("persistent_failure").and_then(Value::as_bool) == Some(true)
        || failed(ours_side)
        || failed(stock_side)
    {
        return Err("capture-failed".into());
    }
    if let Some(c) = rec
        .get("caveats")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
    {
        return Err(format!("caveat: {}", c.as_str().unwrap_or("?")));
    }
    let pins: Vec<&str> = rec
        .get("pins")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if !pins.iter().any(|p| IMMUTABLE_PINS.contains(p)) {
        return Err("unpinned".into());
    }
    let text = req_text(&req);
    if let Some(w) = TIME_VARYING_REQ.iter().find(|w| text.contains(*w)) {
        return Err(format!("time-varying request: {w}"));
    }
    let Some(bound) = rec.get("bound_height").and_then(Value::as_u64) else {
        return Err("malformed: bound_height".into());
    };
    let confirmations = rec
        .get("confirmations")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if confirmations < MIN_SAFE_DEPTH {
        return Err(format!(
            "shallow: bound {confirmations} below the tip, under {MIN_SAFE_DEPTH}"
        ));
    }
    let b = Bound {
        window: MAX_HEIGHT_SPAN,
        edge_window: MAX_HEIGHT_SPAN,
        ..Bound::new(bound, confirmations)
    };
    if let Err(e) = select::classify(&req, b) {
        return Err(format!("not-immutable: {e}"));
    }
    for side in [ours_side, stock_side] {
        if let Some(h) = side.get("max_height").and_then(Value::as_u64) {
            if h > bound {
                return Err(format!("above-bound: height {h} > {bound}"));
            }
        }
    }
    let (Some(ours), Some(stock)) = (stored(ours_side), stored(stock_side)) else {
        return Err("malformed: answer".into());
    };
    if ours.status != stock.status {
        return Err(format!(
            "stock-differs: status {} vs {}",
            ours.status, stock.status
        ));
    }
    if ours.sha256() != stock.sha256() {
        return Err("stock-differs: body".into());
    }
    if let Some(k) = ours.json().and_then(time_varying_key) {
        return Err(format!("time-varying field: {k}"));
    }
    let needs_node = match ours.status {
        200..=299 => true,
        404 => return Err("not-found".into()),
        400..=499 => false,
        s => return Err(format!("status {s}")),
    };
    if needs_node {
        if s(rec, "maturity") != Some("height-checked") {
            return Err("unverified-maturity".into());
        }
        if ours.raw || is_empty(&ours.body) {
            return Err("empty-answer".into());
        }
    }
    let sha256 = ours.sha256();
    Ok(Pre {
        entry: Entry {
            id: id.to_string(),
            family: family.to_string(),
            shape: shape.to_string(),
            request: req,
            answer: ours,
            sha256,
            bound_height: bound,
            kind: if needs_node { "node-verified" } else { "edge" }.into(),
            captured_build: s(rec, "ours_build").map(str::to_string),
        },
        needs_node,
    })
}

/// The node verdict and ours' live answer on a [`Pre`]: the entry, or why it is rejected.
pub fn decide(pre: Pre, node: &NodeVerdict, live: Option<&Answer>) -> Result<Entry, String> {
    if pre.needs_node {
        match node {
            NodeVerdict::Verified => {}
            NodeVerdict::NoPair => return Err("node-unverified: no node pair".into()),
            NodeVerdict::Not(c) => return Err(format!("node-unverified: {c}")),
        }
    }
    match live {
        None => Err("live-unread".into()),
        Some(a) if a.sha256() != pre.entry.sha256 => Err("ours-changed-since-capture".into()),
        Some(_) => Ok(pre.entry),
    }
}

/// `reason` without its detail (`stock-differs: body` -> `stock-differs`), for the counts.
pub fn reason_code(why: &str) -> &str {
    why.split(':').next().unwrap_or(why)
}

// ---------------------------------------------------------------------------------------------
// Corpus files
// ---------------------------------------------------------------------------------------------

/// A loaded, verified corpus.
#[derive(Debug, Clone, Default)]
pub struct Corpus {
    pub entries: Vec<Entry>,
    pub shapes: Catalogue,
}

fn sha_hex(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

/// Writes `corpus.jsonl`, `shapes.json` and `manifest.json` (last) into `dir`.
pub fn write_corpus(dir: &Path, entries: &[Entry], shapes: &Catalogue) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o750))?;
    }
    let mut sorted: Vec<&Entry> = entries.iter().collect();
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    let mut text = String::new();
    for e in &sorted {
        text += &serde_json::to_string(e)?;
        text.push('\n');
    }
    let shapes_text = serde_json::to_string(shapes)?;
    write_private(&dir.join("corpus.jsonl"), &text)?;
    write_private(&dir.join("shapes.json"), &shapes_text)?;
    let items: Map<String, Value> = sorted
        .iter()
        .map(|e| (e.id.clone(), Value::String(e.sha256.clone())))
        .collect();
    let manifest = json!({
        "format": CORPUS_FORMAT,
        "entries": sorted.len(),
        "corpus_sha256": sha_hex(text.as_bytes()),
        "shapes_sha256": sha_hex(shapes_text.as_bytes()),
        "items": items,
    });
    write_private(
        &dir.join("manifest.json"),
        &serde_json::to_string_pretty(&manifest)?,
    )
}

/// Loads and verifies a corpus: every problem found, or the corpus.
pub fn load_corpus(dir: &Path) -> Result<Corpus, Vec<String>> {
    let read = |n: &str| std::fs::read(dir.join(n)).map_err(|e| vec![format!("{n}: {e}")]);
    let manifest: Value = serde_json::from_slice(&read("manifest.json")?)
        .map_err(|e| vec![format!("manifest.json: {e}")])?;
    let text = read("corpus.jsonl")?;
    let shapes_text = read("shapes.json")?;
    let mut errs = Vec::new();
    if manifest.get("format").and_then(Value::as_str) != Some(CORPUS_FORMAT) {
        errs.push(format!("manifest.json: format is not {CORPUS_FORMAT}"));
    }
    if manifest.get("corpus_sha256").and_then(Value::as_str) != Some(&sha_hex(&text)) {
        errs.push("corpus.jsonl: sha256 differs from the manifest".into());
    }
    if manifest.get("shapes_sha256").and_then(Value::as_str) != Some(&sha_hex(&shapes_text)) {
        errs.push("shapes.json: sha256 differs from the manifest".into());
    }
    let shapes: Catalogue = serde_json::from_slice(&shapes_text).unwrap_or_else(|e| {
        errs.push(format!("shapes.json: {e}"));
        Catalogue::new()
    });
    let items = manifest
        .get("items")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for (i, line) in String::from_utf8_lossy(&text).lines().enumerate() {
        let e: Entry = match serde_json::from_str(line) {
            Ok(e) => e,
            Err(err) => {
                errs.push(format!("corpus.jsonl line {}: {err}", i + 1));
                continue;
            }
        };
        if !seen.insert(e.id.clone()) {
            errs.push(format!("{}: duplicate id", e.id));
        }
        if e.answer.sha256() != e.sha256 {
            errs.push(format!("{}: answer does not hash to its sha256", e.id));
        }
        if items.get(&e.id).and_then(Value::as_str) != Some(e.sha256.as_str()) {
            errs.push(format!("{}: sha256 differs from the manifest", e.id));
        }
        entries.push(e);
    }
    if manifest.get("entries").and_then(Value::as_u64) != Some(entries.len() as u64)
        || items.len() != entries.len()
    {
        errs.push(format!(
            "manifest lists {} entries, corpus.jsonl has {}",
            items.len(),
            entries.len()
        ));
    }
    if errs.is_empty() {
        entries.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(Corpus { entries, shapes })
    } else {
        Err(errs)
    }
}

// ---------------------------------------------------------------------------------------------
// Golden-update manifest
// ---------------------------------------------------------------------------------------------

/// One reviewed change of a golden answer.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub id: String,
    pub old_sha256: String,
    pub new_sha256: String,
    pub reason: String,
    pub pr: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateFile {
    format: String,
    #[serde(default)]
    update: Vec<Update>,
}

/// The golden-update manifest, validated.
#[derive(Debug, Clone, Default)]
pub struct Updates(pub Vec<Update>);

fn is_sha(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

impl Updates {
    pub fn parse(text: &str) -> Result<Updates, Vec<String>> {
        let f: UpdateFile =
            toml::from_str(text).map_err(|e| vec![format!("golden-update manifest: {e}")])?;
        let mut errs = Vec::new();
        if f.format != UPDATE_FORMAT {
            errs.push(format!(
                "golden-update manifest: format is not {UPDATE_FORMAT}"
            ));
        }
        let mut seen = HashSet::new();
        for u in &f.update {
            let who = format!("golden-update {}", u.id);
            if u.id.is_empty() {
                errs.push("golden-update: empty id".into());
            }
            if !is_sha(&u.old_sha256) || !is_sha(&u.new_sha256) {
                errs.push(format!(
                    "{who}: a sha256 is not 64 lowercase hex characters"
                ));
            }
            if u.old_sha256 == u.new_sha256 {
                errs.push(format!("{who}: old and new sha256 are the same"));
            }
            if u.reason.trim().is_empty() || u.pr == 0 {
                errs.push(format!("{who}: reason and pr are required"));
            }
            if !seen.insert((u.id.clone(), u.old_sha256.clone())) {
                errs.push(format!("{who}: two entries for the same old answer"));
            }
        }
        if errs.is_empty() {
            Ok(Updates(f.update))
        } else {
            Err(errs)
        }
    }

    fn find(&self, id: &str, old: &str, new: &str) -> Option<&Update> {
        self.0
            .iter()
            .find(|u| u.id == id && u.old_sha256 == old && u.new_sha256 == new)
    }
}

/// Whether the updates of this kda-compare may vouch for ours: both run the same clean build.
pub fn build_check(compare: &str, ours: Option<&str>) -> Result<(), String> {
    if compare == "unknown" || compare.is_empty() || compare.ends_with("-dirty") {
        return Err(format!(
            "kda-compare build {compare:?} is not a clean build"
        ));
    }
    match ours {
        None => Err("ours' build is unknown (no --ours-metrics, or no kdx_build_info)".into()),
        Some(o) if o != compare => Err(format!(
            "the golden-update manifest is build {compare}'s, ours runs {o}"
        )),
        Some(_) => Ok(()),
    }
}

// ---------------------------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------------------------

/// The entries of slot `slot`: `n` entries from `(slot mod slices) * n`, wrapping to the start
/// so every slice has `n` entries (all of them when the corpus is smaller); every entry is in
/// one of `ceil(len / n)` consecutive slots.
pub fn slice(entries: &[Entry], slot: u64, n: usize) -> (Vec<&Entry>, u64, u64) {
    if entries.is_empty() || n == 0 {
        return (Vec::new(), 0, 0);
    }
    if n >= entries.len() {
        return (entries.iter().collect(), 0, 1);
    }
    let slices = entries.len().div_ceil(n) as u64;
    let k = slot % slices;
    let start = k as usize * n;
    let out = (0..n)
        .map(|i| &entries[(start + i) % entries.len()])
        .collect();
    (out, k, slices)
}

/// ours' live answer to a golden request.
#[derive(Debug, Clone)]
pub enum Live {
    Answer(Answer, Vec<u8>),
    Error(String),
}

/// A replayed entry's class and its detail (module docs).
#[derive(Debug, Clone, PartialEq)]
pub struct Judged {
    pub class: &'static str,
    pub allowlist: Vec<String>,
    pub note: Option<String>,
    pub new_sha256: Option<String>,
    pub shape: Vec<String>,
}

pub fn judge(
    e: &Entry,
    live: &Live,
    updates: &Updates,
    build: &Result<(), String>,
    shapes: &Catalogue,
) -> Judged {
    let j = |class, note: Option<String>| Judged {
        class,
        allowlist: Vec::new(),
        note,
        new_sha256: None,
        shape: Vec::new(),
    };
    let (a, raw) = match live {
        Live::Error(err) => return j("a-error", Some(err.clone())),
        Live::Answer(a, raw) => (a, raw),
    };
    if a.status == 429 || crate::probe::is_shed(a.status, raw) {
        return j("golden-shed", Some(format!("status {}", a.status)));
    }
    if let Some(errs) = a.json().and_then(|b| b.get("errors")) {
        if crate::probe::is_gql_limit(errs) {
            return j("golden-shed", Some("GraphQL limit".into()));
        }
    }
    let has_errors = |b: Option<&Value>| {
        b.and_then(|b| b.get("errors"))
            .and_then(Value::as_array)
            .is_some_and(|e| !e.is_empty())
    };
    if a.status >= 500 || (has_errors(a.json()) && !has_errors(e.answer.json())) {
        return j("a-error", Some(format!("status {}", a.status)));
    }
    let now = a.sha256();
    if now == e.sha256 {
        return j("match", None);
    }
    if let Some(u) = updates.find(&e.id, &e.sha256, &now) {
        return match build {
            Ok(()) => Judged {
                class: "allowlisted",
                allowlist: vec![format!("golden-update:pr{}", u.pr)],
                note: Some(u.reason.clone()),
                new_sha256: Some(now),
                shape: Vec::new(),
            },
            Err(why) => Judged {
                new_sha256: Some(now),
                ..j(
                    "golden-config",
                    Some(format!("golden-update for pr{} not applied: {why}", u.pr)),
                )
            },
        };
    }
    let shape = shapes
        .get(&e.shape)
        .map(|s| s.check(a.status, a.json(), SHAPE_MAX))
        .unwrap_or_else(|| vec![format!("shape {} not in the catalogue", e.shape)]);
    let note = if a.status != e.answer.status {
        format!("status {} -> {}", e.answer.status, a.status)
    } else {
        let d = crate::diff::diff(&e.answer.body, &a.body);
        serde_json::to_string(&d.iter().take(5).collect::<Vec<_>>()).unwrap_or_default()
    };
    Judged {
        class: if shape.is_empty() {
            "golden-diff"
        } else {
            "shape-diff"
        },
        allowlist: Vec::new(),
        note: Some(note),
        new_sha256: Some(now),
        shape,
    }
}

/// The verdict line of one replayed entry (`replay-batch`'s shape, family `golden`).
pub fn line(e: &Entry, a_target: &str, j: &Judged) -> Value {
    let mut o =
        json!({"pair": format!("{a_target}/golden"), "class": j.class, "allowlist": j.allowlist});
    if j.class != "match" {
        o["record"] = json!({"a_target": a_target, "b_target": "golden", "class": j.class,
            "note": j.note, "golden_sha256": e.sha256, "new_sha256": j.new_sha256,
            "shape": j.shape, "kind": e.kind, "golden_shape": e.shape});
    }
    json!({"id": format!("golden:{}", e.id), "family": "golden", "skip": null, "outcomes": [o]})
}

/// The one line of a corpus or manifest error: a config error, nothing replayed.
pub fn config_line(errs: &[String]) -> Value {
    let note: Vec<&String> = errs.iter().take(20).collect();
    json!({"id": "golden", "family": "golden", "skip": null, "outcomes": [{
        "pair": "golden/config", "class": "golden-config", "allowlist": [],
        "record": {"a_target": "golden", "b_target": "config", "class": "golden-config",
                   "note": note, "errors": errs.len()}}]})
}

fn build_target(
    cfg: &CompareConfig,
    kind: TargetKind,
    name: Option<&str>,
    rps: f64,
) -> anyhow::Result<Option<Target>> {
    let found = match name {
        Some(n) => Some((
            n.to_string(),
            cfg.targets
                .get(n)
                .with_context(|| format!("no target {n} in the config"))?,
        )),
        None => cfg
            .targets
            .iter()
            .find(|(_, t)| t.kind == kind)
            .map(|(n, t)| (n.clone(), t)),
    };
    let Some((n, t)) = found else {
        return Ok(None);
    };
    anyhow::ensure!(
        t.kind == kind,
        "target {n} is {:?}, expected {kind:?}",
        t.kind
    );
    let opts = ClientOpts {
        timeout: cfg.timeout(),
        insecure_tls: t.insecure_tls,
        source_addr: t.source_addr,
    };
    Ok(Some(Target::with_opts(
        &n,
        t.url.clone(),
        t.kind,
        Limiter::new(rps.max(0.1)),
        cfg.max_body_bytes,
        &opts,
    )?))
}

/// ours' REST (compat) and GraphQL targets.
pub struct Ours {
    pub rest: Option<Target>,
    pub gql: Option<Target>,
}

impl Ours {
    pub fn new(
        cfg: &CompareConfig,
        rest: Option<&str>,
        gql: Option<&str>,
        rps: f64,
    ) -> anyhow::Result<Ours> {
        let o = Ours {
            rest: build_target(cfg, TargetKind::KdaIndexerCompat, rest, rps)?,
            gql: build_target(cfg, TargetKind::KdaIndexerGraphql, gql, rps)?,
        };
        anyhow::ensure!(
            o.rest.is_some() || o.gql.is_some(),
            "no kda_indexer_compat and no kda_indexer_graphql target in the config"
        );
        Ok(o)
    }

    fn for_req(&self, r: &Req) -> Option<&Target> {
        if r.is_gql() {
            self.gql.as_ref()
        } else {
            self.rest.as_ref()
        }
    }

    /// ours' answer to `r`, or why there is none.
    pub async fn ask(&self, r: &Req) -> (String, Live) {
        let Some(t) = self.for_req(r) else {
            return (
                "none".into(),
                Live::Error("no ours target for this API".into()),
            );
        };
        let res: anyhow::Result<HttpCapture> = match r {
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
        let live = match res {
            Ok(c) => Live::Answer(Answer::new(c.status, &c.body), c.body.to_vec()),
            Err(e) => Live::Error(format!("{e:#}")),
        };
        (t.name.clone(), live)
    }
}

/// What `kda-compare golden replay` was asked.
#[derive(Debug, Clone)]
pub struct ReplayOpts {
    pub corpus: PathBuf,
    pub slice: usize,
    pub slot: u64,
    pub ours_metrics: Option<String>,
    pub rest: Option<String>,
    pub gql: Option<String>,
    pub rps: f64,
}

/// `golden replay`: one line per replayed entry, then a `golden:slice` summary line. A corpus
/// or manifest error prints only [`config_line`].
pub async fn replay(
    cfg: &CompareConfig,
    o: &ReplayOpts,
    out: &mut (dyn Write + Send),
) -> anyhow::Result<()> {
    let updates = Updates::parse(EMBEDDED_UPDATES);
    let corpus = load_corpus(&o.corpus);
    let (updates, corpus) = match (updates, corpus) {
        (Ok(u), Ok(c)) => (u, c),
        (u, c) => {
            let mut errs = u.err().unwrap_or_default();
            errs.extend(c.err().unwrap_or_default());
            writeln!(out, "{}", config_line(&errs))?;
            return Ok(());
        }
    };
    let ours_build = match &o.ours_metrics {
        Some(url) => super::capture::ours_build(url).await,
        None => None,
    };
    let build = build_check(COMPARE_BUILD, ours_build.as_deref());
    replay_corpus(cfg, o, &corpus, &updates, &build, out).await?;
    writeln!(
        out,
        "{}",
        json!({"id": "golden:build", "family": "golden", "skip": "summary",
               "build": {"compare": COMPARE_BUILD, "ours": ours_build, "updates": updates.0.len(),
                         "updates_usable": build.is_ok(), "why": build.err()}})
    )?;
    Ok(())
}

/// The replay of a loaded corpus (no file or network reads but ours).
pub async fn replay_corpus(
    cfg: &CompareConfig,
    o: &ReplayOpts,
    corpus: &Corpus,
    updates: &Updates,
    build: &Result<(), String>,
    out: &mut (dyn Write + Send),
) -> anyhow::Result<()> {
    let ours = Ours::new(cfg, o.rest.as_deref(), o.gql.as_deref(), o.rps)?;
    let (picked, k, slices) = slice(&corpus.entries, o.slot, o.slice);
    for e in &picked {
        let (name, live) = ours.ask(&e.request).await;
        // An entry of an API the config has no ours target for is the config's fault, not ours'.
        let j = match &live {
            Live::Error(err) if ours.for_req(&e.request).is_none() => Judged {
                class: "golden-config",
                allowlist: Vec::new(),
                note: Some(err.clone()),
                new_sha256: None,
                shape: Vec::new(),
            },
            _ => judge(e, &live, updates, build, &corpus.shapes),
        };
        writeln!(out, "{}", line(e, &name, &j))?;
        out.flush()?;
    }
    writeln!(
        out,
        "{}",
        json!({"id": "golden:slice", "family": "golden", "skip": "summary",
               "slice": {"index": k, "slices": slices, "size": picked.len(), "corpus": corpus.entries.len()}})
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Classify command
// ---------------------------------------------------------------------------------------------

/// What `kda-compare golden classify` was asked.
#[derive(Debug, Clone)]
pub struct ClassifyOpts {
    pub capture: PathBuf,
    pub out: PathBuf,
    pub rest: Option<String>,
    pub gql: Option<String>,
    pub rps: f64,
}

/// Every record of a capture's `families/*.jsonl`, files in name order (a cut line skipped).
pub fn capture_records(dir: &Path) -> anyhow::Result<Vec<Value>> {
    let fam = dir.join("families");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&fam)
        .with_context(|| format!("reading {}", fam.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "jsonl"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    for f in files {
        for line in BufReader::new(std::fs::File::open(&f)?).lines() {
            if let Ok(v) = serde_json::from_str::<Value>(&line?) {
                out.push(v);
            }
        }
    }
    Ok(out)
}

/// The E6 catalogue from every whole stock answer of a capture.
pub fn learn_shapes(records: &[Value]) -> Catalogue {
    let mut cat = Catalogue::new();
    for r in records {
        let (Some(shape), Some(st)) = (s(r, "shape"), r.get("stock")) else {
            continue;
        };
        if failed(st) || r.get("persistent_failure").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        if let Some(a) = stored(st) {
            cat.entry(shape.to_string())
                .or_default()
                .learn(a.status, a.json());
        }
    }
    cat
}

/// `golden classify`: the corpus, `classify.json` (counts per reason) beside it.
pub async fn classify(cfg: CompareConfig, o: &ClassifyOpts) -> anyhow::Result<Value> {
    let records = capture_records(&o.capture)?;
    let shapes = learn_shapes(&records);
    let ours = Ours::new(&cfg, o.rest.as_deref(), o.gql.as_deref(), o.rps)?;
    // Without a node pair nothing 2xx can be verified: no context (and no node read) at all.
    let ctx = if cfg.pairs.iter().any(|(_, b)| b == "node") {
        Some(crate::run::Ctx::new(cfg).await?)
    } else {
        tracing::warn!("no [<ours>, \"node\"] pair in the config: no 2xx answer can become golden");
        None
    };
    let mut entries = Vec::new();
    let mut reasons: BTreeMap<String, u64> = BTreeMap::new();
    let mut ids = HashSet::new();
    for rec in &records {
        let pre = match assess(rec) {
            Ok(p) => p,
            Err(why) => {
                *reasons.entry(reason_code(&why).to_string()).or_default() += 1;
                continue;
            }
        };
        if ids.contains(&pre.entry.id) {
            *reasons.entry("duplicate".into()).or_default() += 1;
            continue;
        }
        let node = match &ctx {
            Some(ctx) if pre.needs_node => {
                node_verdict(&node_outcomes(ctx, &pre.entry.request).await)
            }
            _ => NodeVerdict::NoPair,
        };
        let (_, live) = ours.ask(&pre.entry.request).await;
        let live = match &live {
            Live::Answer(a, _) => Some(a),
            Live::Error(_) => None,
        };
        match decide(pre, &node, live) {
            Ok(e) => {
                ids.insert(e.id.clone());
                entries.push(e);
            }
            Err(why) => *reasons.entry(reason_code(&why).to_string()).or_default() += 1,
        }
    }
    write_corpus(&o.out, &entries, &shapes)?;
    let report = json!({"records": records.len(), "accepted": entries.len(),
                        "shapes": shapes.len(), "rejected": reasons});
    let mut f = open_private(&o.out.join("classify.json"), false)?;
    f.write_all(serde_json::to_string_pretty(&report)?.as_bytes())?;
    Ok(report)
}

/// The compare config's pairs run on one golden request (the hourly replay's code path).
async fn node_outcomes(ctx: &crate::run::Ctx, r: &Req) -> Vec<(String, Outcome)> {
    match r {
        Req::Rest { path } => {
            let req = crate::gen::Request::new(
                path.clone(),
                crate::gen::Origin::Seed,
                crate::run::poll_oracle(path),
            );
            ctx.process_tagged(&req).await
        }
        Req::Gql {
            query,
            variables,
            operation_name,
        } => {
            crate::graphql::replay_one_tagged(
                ctx,
                query,
                operation_name.as_deref(),
                variables.clone(),
            )
            .await
            .1
        }
    }
}

#[cfg(test)]
#[path = "corpus/tests.rs"]
mod tests;
