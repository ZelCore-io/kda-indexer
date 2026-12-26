//! GraphQL targets of the harness: operation documents (captured client
//! operations loaded by path, our own written from the schema), variable sampling from random
//! canonical blocks, the GraphQL normaliser and the compare of the GraphQL adapter (A) with
//! the reference server (B), the node (`/poll`, `/header`, `/local` details) or the native
//! balances API.
//!
//! Routes are named `graphql:<operation file stem>` (captured stems carry the document hash,
//! because clients reuse operation names for different documents).
//!
//! Known gap of the malformed-input check ([`malformed_hash_root_keys`], allowlist
//! `graphql-malformed-input-both-refuse`): it reads only the operation's top-level field
//! roots. A root inside a fragment spread or an inline fragment (`{ ...F lastBlockHeight }`
//! with `F` holding `block(hash: "k:x")`) is not looked into, so ours answering data there is
//! not singled out: the record goes to `oracle-fault`, as it did before the class. It never
//! accepts such an operation (a fragment root is not a [`HASH_ARGS`] field, so
//! [`malformed_hash_roots`] is `None`).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::{json, Map, Value};

use crate::config::{CompareConfig, FieldRule, FieldRuleKind, TargetKind};
use crate::diff::{decimal_canon, diff, diff_explained};
use crate::gen::random::RandomGen;
use crate::gen::Tips;
use crate::normalize::{iso_eq_coarse, iso_micros, parse_iso, RouteKind};
use crate::report::{iso_secs, now_secs, sh_quote, trim_body, DiffEntry, DiffKind, DiffRecord};
use crate::run::{Ctx, Outcome};
use crate::target::Target;

/// Root fields the adapter answers with `NOT_SUPPORTED` (spec section 5.3). None
/// since the Pact compare: `pactQuery` and `gasLimitEstimate` are served and compared
/// ([`PACT_ROOTS`]).
pub const NOT_SUPPORTED_ROOTS: &[&str] = &[];
/// Root fields run through the node's `/local`: compared with stock on state-stable
/// input only ([`vars_for`]), after [`normalize_pact`].
pub const PACT_ROOTS: &[&str] = &["pactQuery", "gasLimitEstimate"];
/// `pactQuery` code whose answer does not depend on chain state (added after the review of PR #52):
/// arithmetic, a string builtin, a Pact error, and a constant of the coin contract.
pub const PACT_STABLE_CODE: &[&str] = &[
    "(+ 1 2)",
    "(format \"{}-{}\" [1 \"a\"])",
    "(enforce false \"kdx-compare\")",
    "(coin.precision)",
];
/// Root fields whose answer depends on the current tip: never sent to the oracle.
const TIP_ROOTS: &[&str] = &[
    "lastBlockHeight",
    // The newest swap so far (served since 2026-11-24).
    "lastTokenPriceInKda",
    "networkInfo",
    "completedBlockHeights",
    "blocksFromDepth",
    "graphConfiguration",
    "newBlocks",
    "newBlocksFromDepth",
    "balance",
];
/// Visible allowlist hits (`compare/allowlist.toml`).
pub const PAGE_CUT_PATH: &str = "/~graphql-page-cut";
pub const TOTALCOUNT_CAP_PATH: &str = "/~graphql-totalcount-cap";
pub const ORACLE_STALL_PATH: &str = "/~graphql-oracle-stall";
/// A follow page of ours that answered but is no page. No allowlist entry
/// matches it.
pub const FOLLOW_PAGE_FAULT_PATH: &str = "/~graphql-follow-page-fault";
/// Ours' first page answered HTTP 200 with a body that is not JSON, or a 4xx
/// other than 408/429. No allowlist entry matches it.
pub const FIRST_PAGE_FAULT_PATH: &str = "/~graphql-first-page-fault";
/// Visible hit (allowlist id `graphql-stock-invalid-query`): ours' first page is a 4xx whose
/// errors are all `GRAPHQL_VALIDATION_FAILED`, and the document is invalid against the
/// vendored stock schema and against our own ([`stock_invalid_query`]).
pub const STOCK_INVALID_QUERY_PATH: &str = "/~graphql-stock-invalid-query";
/// Visible hit (allowlist id `graphql-stock-complexity-refusal`): ours refused a document over
/// stock's complexity limit exactly as stock does ([`Ctx::gql_refused_as_stock`]).
pub const STOCK_COMPLEXITY_PATH: &str = "/~graphql-stock-complexity-refusal";
/// One side's merged pages passed [`MERGED_BYTES_CAP`]. No allowlist entry
/// matches it.
pub const MERGED_BYTES_PATH: &str = "/~harness-limit/graphql-merged-bytes";
/// The merged bytes of one side's pages at most.
pub const MERGED_BYTES_CAP: usize = 32 << 20;
/// Pause after this many consecutive oracle timeouts, and for how long.
const ORACLE_TIMEOUTS_BEFORE_PAUSE: u32 = 3;
const ORACLE_PAUSE: Duration = Duration::from_secs(600);
/// Pause before the one retry of a tip-relative node balance diff.
const BALANCE_RETRY: Duration = Duration::from_secs(15);
/// Samples taken per drawn block window.
const SAMPLES_PER_BLOCK: usize = 3;
/// Rows one row rule checks per compare (each costs one read of ours and one of
/// the node).
const ROW_RULE_CHECKS: usize = 3;
/// Summary route of the row rules' and the skew check's own reads.
pub(crate) const ROW_RULE_ROUTE: &str = "graphql-row-rule";
/// Summary route of the harness's own nested-list reads (the bounded-list set compare).
const SCOPED_LIST_ROUTE: &str = "graphql-scoped-list";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    /// Compared with the oracle at heights up to `max_height`.
    Oracle,
    /// Depends on the tip: not compared with the oracle.
    Tip,
    /// Node pairs (and, for balances, the native API pair).
    NodeTx,
    NodeBlock,
    NodeBalance,
    /// Expected to answer `NOT_SUPPORTED` (checked on A alone).
    NotSupported,
    /// `pactQuery` / `gasLimitEstimate`: A and the oracle on the same stable input.
    Pact,
    /// Subscription document (only `ws-soak` uses subscriptions).
    Subscription,
}

#[derive(Debug, Clone)]
pub struct VarDef {
    pub name: String,
    pub required: bool,
    /// The definition's default value (`$x: T = value`), applied when the variable is not sent.
    pub default: VarDefault,
}

/// A variable definition's default value.
#[derive(Debug, Clone, PartialEq)]
pub enum VarDefault {
    None,
    Value(Value),
    /// Declared, but not read as JSON (`parse_op`'s text scan, or a value JSON cannot hold).
    Unresolved,
}

#[derive(Debug, Clone)]
pub struct GqlOp {
    /// File stem; the route is `graphql:<stem>`.
    pub stem: String,
    pub query: String,
    pub vars: Vec<VarDef>,
    /// Example variables from the capture (`null`s and page sizes are kept as they are).
    pub example: Map<String, Value>,
    pub kind: OpKind,
    pub roots: Vec<String>,
    pub captured: bool,
    /// `operationName` sent with the document (a replayed multi-operation document).
    pub operation_name: Option<String>,
    /// A replayed document bounded only by inline literal root arguments (`publicKey: "..."`),
    /// none of its variables: it is compared on the peer and node pairs, never against the
    /// stock oracle, whose account guard and settle rules read only the variables.
    pub bounded_by_literal: bool,
}

impl GqlOp {
    pub fn route(&self) -> String {
        format!("graphql:{}", self.stem)
    }

    fn has_var(&self, n: &str) -> bool {
        self.vars.iter().any(|v| v.name == n)
    }
}

/// Parses an operation document into variables and root fields. Comments (`#`) are removed.
pub fn parse_op(stem: &str, text: &str, captured: bool) -> anyhow::Result<GqlOp> {
    let mut directive = None;
    let mut query = String::new();
    for line in text.lines() {
        let t = line.trim_start();
        if let Some(c) = t.strip_prefix('#') {
            if let Some(k) = c.trim().strip_prefix("kdx:") {
                directive = Some(k.trim().to_string());
            }
            continue;
        }
        query.push_str(line);
        query.push('\n');
    }
    let query = query.trim().to_string();
    anyhow::ensure!(!query.is_empty(), "{stem}: empty document");
    let is_sub = query.trim_start().starts_with("subscription");
    // Variable definitions: the first `(` before the first `{`.
    let brace = query.find('{').context("no selection set")?;
    let mut vars = Vec::new();
    if let Some(open) = query[..brace].find('(') {
        let mut depth = 0;
        let mut end = None;
        for (i, ch) in query[open..].char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(open + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let end = end.context("unbalanced variable definitions")?;
        for part in query[open + 1..end].split(',') {
            let part = part.trim();
            let Some(rest) = part.strip_prefix('$') else {
                continue;
            };
            let (name, ty) = rest.split_once(':').context("variable without a type")?;
            let (ty, default) = match ty.split_once('=') {
                Some((t, _)) => (t.trim(), VarDefault::Unresolved),
                None => (ty.trim(), VarDefault::None),
            };
            vars.push(VarDef {
                name: name.trim().to_string(),
                required: ty.ends_with('!'),
                default,
            });
        }
    }
    let roots = root_fields(&query);
    let kind = op_kind(stem, directive.as_deref(), is_sub, &roots, &vars, &[])?;
    Ok(GqlOp {
        stem: stem.to_string(),
        query,
        vars,
        example: Map::new(),
        kind,
        roots,
        captured,
        operation_name: None,
        bounded_by_literal: false,
    })
}

/// The kind of an operation from its `# kdx:` directive (captured documents only), whether it
/// is a subscription, its root fields, its variables and the names of the root-field arguments
/// written inline as literal values (`publicKey: "..."`; [`replay_op`] only). An inline argument
/// bounds the answer as a variable of that name does.
fn op_kind(
    stem: &str,
    directive: Option<&str>,
    is_sub: bool,
    roots: &[String],
    vars: &[VarDef],
    literal_args: &[String],
) -> anyhow::Result<OpKind> {
    Ok(match directive {
        Some("oracle") => OpKind::Oracle,
        Some("tip") => OpKind::Tip,
        Some("node-tx") => OpKind::NodeTx,
        Some("node-block") => OpKind::NodeBlock,
        Some("node-balance") => OpKind::NodeBalance,
        Some("pact") => OpKind::Pact,
        Some(other) => anyhow::bail!("{stem}: unknown directive {other:?}"),
        None if is_sub => OpKind::Subscription,
        None if roots
            .iter()
            .any(|r| NOT_SUPPORTED_ROOTS.contains(&r.as_str())) =>
        {
            OpKind::NotSupported
        }
        None if roots.iter().any(|r| PACT_ROOTS.contains(&r.as_str())) => OpKind::Pact,
        None => {
            let bounded = vars.iter().map(|v| &v.name).chain(literal_args).any(|n| {
                let n = n.to_ascii_lowercase();
                [
                    "height",
                    "hash",
                    "requestkey",
                    "accountname",
                    "publickey",
                    "tokenid",
                ]
                .iter()
                .any(|k| n.contains(k))
            });
            if bounded && !roots.iter().any(|r| TIP_ROOTS.contains(&r.as_str())) {
                OpKind::Oracle
            } else {
                OpKind::Tip
            }
        }
    })
}

/// Why a logged client document is not replayed (`replay_op`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplayReject {
    /// Not a valid executable document, or `operationName` does not select one operation.
    NotParsed,
    /// The document holds a mutation or a subscription (anywhere, in any operation).
    NotQuery,
}

impl ReplayReject {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::NotParsed => "not-parsed",
            Self::NotQuery => "not-query",
        }
    }
}

/// The operation a logged client document runs, for `replay-batch`. The document is parsed as
/// GraphQL: comments, and with them any `# kdx:` directive, are ignored, so a client cannot
/// steer how its request is classified. Every operation in the document must be a query;
/// `operation_name` selects one of several and is sent along with the document.
pub(crate) fn replay_op(query: &str, operation_name: Option<&str>) -> Result<GqlOp, ReplayReject> {
    use async_graphql_parser::types::{DocumentOperations, OperationType, Selection};
    let doc = async_graphql_parser::parse_query(query).map_err(|_| ReplayReject::NotParsed)?;
    if doc
        .operations
        .iter()
        .any(|(_, op)| op.node.ty != OperationType::Query)
    {
        return Err(ReplayReject::NotQuery);
    }
    // The parser keeps an anonymous operation as `Single` and named ones in `Multiple`.
    let op = match (&doc.operations, operation_name) {
        (DocumentOperations::Single(op), _) => op,
        (DocumentOperations::Multiple(ops), Some(n)) => ops
            .iter()
            .find(|(k, _)| k.as_str() == n)
            .map(|(_, op)| op)
            .ok_or(ReplayReject::NotParsed)?,
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => {
            ops.values().next().ok_or(ReplayReject::NotParsed)?
        }
        (DocumentOperations::Multiple(_), None) => return Err(ReplayReject::NotParsed),
    };
    let vars: Vec<VarDef> = op
        .node
        .variable_definitions
        .iter()
        .map(|v| VarDef {
            name: v.node.name.node.to_string(),
            required: !v.node.var_type.node.nullable,
            default: match &v.node.default_value {
                None => VarDefault::None,
                Some(d) => d
                    .node
                    .clone()
                    .into_json()
                    .map_or(VarDefault::Unresolved, VarDefault::Value),
            },
        })
        .collect();
    let roots: Vec<String> = op
        .node
        .selection_set
        .node
        .items
        .iter()
        .filter_map(|s| match &s.node {
            Selection::Field(f) => Some(f.node.name.node.to_string()),
            _ => None,
        })
        .collect();
    // Root-field arguments given as literals (not `$variables`, not `null`): a client that
    // writes `{ a0: fungibleAccountsByPublicKey(publicKey: "...") ... }` asks a bounded question.
    let literal_args: Vec<String> = op
        .node
        .selection_set
        .node
        .items
        .iter()
        .filter_map(|s| match &s.node {
            Selection::Field(f) => Some(&f.node.arguments),
            _ => None,
        })
        .flatten()
        .filter(|(_, v)| {
            v.node
                .clone()
                .into_const()
                .and_then(|c| c.into_json().ok())
                .is_some_and(|j| !j.is_null())
        })
        .map(|(n, _)| n.node.to_string())
        .collect();
    let kind_of = |lits: &[String]| {
        op_kind("replay", None, false, &roots, &vars, lits).map_err(|_| ReplayReject::NotParsed)
    };
    let kind = kind_of(&literal_args)?;
    let bounded_by_literal =
        !literal_args.is_empty() && kind != OpKind::Tip && kind_of(&[])? == OpKind::Tip;
    Ok(GqlOp {
        stem: "replay".to_string(),
        query: query.trim().to_string(),
        vars,
        example: Map::new(),
        kind,
        roots,
        captured: true,
        operation_name: operation_name.map(str::to_string),
        bounded_by_literal,
    })
}

/// Names of the fields selected directly under the operation's selection set.
fn root_fields(query: &str) -> Vec<String> {
    let mut out = Vec::new();
    let (mut depth, mut paren) = (0i32, 0i32);
    let mut chars = query.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        match c {
            '{' => depth += 1,
            '}' => depth -= 1,
            '(' => paren += 1,
            ')' => paren -= 1,
            c if (c.is_ascii_alphabetic() || c == '_') && depth == 1 && paren == 0 => {
                let mut j = i + c.len_utf8();
                while let Some(&(k, d)) = chars.peek() {
                    if d.is_ascii_alphanumeric() || d == '_' {
                        j = k + d.len_utf8();
                        chars.next();
                    } else {
                        break;
                    }
                }
                let word = &query[i..j];
                // `alias: field`: the word after the colon is the field.
                let after = query[j..].trim_start();
                if !after.starts_with(':') {
                    out.push(word.to_string());
                }
            }
            _ => {}
        }
    }
    out
}

/// The `## example variables` JSON object of a capture's `.txt` file.
fn example_vars(txt: &str) -> Map<String, Value> {
    let Some(i) = txt.find("## example variables") else {
        return Map::new();
    };
    let rest = &txt[i..];
    let Some(start) = rest.find('{') else {
        return Map::new();
    };
    let mut de = serde_json::Deserializer::from_str(&rest[start..]).into_iter::<Value>();
    match de.next() {
        Some(Ok(Value::Object(m))) => m,
        _ => Map::new(),
    }
}

/// Loads every `*.graphql` of `dir`. Captured documents (`dir` = `ops_dir`) read their example
/// variables from the sibling `*.txt`.
pub fn load_dir(dir: &Path, captured: bool, skip: &[String]) -> anyhow::Result<Vec<GqlOp>> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "graphql"))
        .collect();
    names.sort();
    let mut out = Vec::new();
    for p in names {
        let stem = p
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        let display = stem
            .rsplit_once('-')
            .filter(|(_, h)| h.len() == 8 && h.bytes().all(|b| b.is_ascii_hexdigit()))
            .map_or(stem.as_str(), |(n, _)| n);
        if skip.iter().any(|s| s == display || *s == stem) {
            continue;
        }
        let text =
            std::fs::read_to_string(&p).with_context(|| format!("reading {}", p.display()))?;
        let mut op = parse_op(&stem, &text, captured).with_context(|| p.display().to_string())?;
        if captured {
            if let Ok(t) = std::fs::read_to_string(p.with_extension("txt")) {
                op.example = example_vars(&t);
            }
        }
        out.push(op);
    }
    Ok(out)
}

/// Our `transaction` (`t`) and the node's poll answer `p` for the sampled `s`, as the two
/// documents the `NodeTx` pair diffs. `signers` carries the scheme per signer: the node's
/// command is the referee of `signers.scheme`, so a scheme present there must match.
/// An absent (or null) node scheme stands for the ruled form `""` (rule (b)),
/// so ours must be exactly `""`: ours null or a value against it, and ours `""` against
/// a present scheme, stay diffs.
fn node_tx_views(t: &Value, p: &Value, s: &Sample) -> (Value, Value) {
    let ok = p.pointer("/result/status").and_then(Value::as_str) == Some("success");
    let mut got = json!({
        "hash": t["hash"],
        "chain": t.pointer("/cmd/meta/chainId"),
        "sender": t.pointer("/cmd/meta/sender"),
        "gas": text_decimal(t.pointer("/result/gas")),
        "height": t.pointer("/result/height"),
        "blockHash": t.pointer("/result/block/hash"),
        "blockChain": t.pointer("/result/block/chainId"),
        "failed": t.pointer("/result/badResult").map(|b| !b.is_null()),
    });
    let mut want = json!({
        "hash": s.request_key,
        "chain": s.chain,
        "sender": s.meta.get("sender"),
        "gas": text_decimal(p.get("gas")),
        "height": p.pointer("/metaData/blockHeight"),
        "blockHash": p.pointer("/metaData/blockHash"),
        "blockChain": s.chain,
        "failed": !ok,
    });
    if let Some(node) = s.signers.as_array() {
        let ours = t
            .pointer("/cmd/signers")
            .and_then(Value::as_array)
            .map_or(Value::Null, |v| {
                v.iter()
                    .map(|x| x.get("scheme").cloned().unwrap_or(Value::Null))
                    .collect()
            });
        got["signers"] = ours;
        want["signers"] = node
            .iter()
            .map(|x| match x.get("scheme") {
                Some(v) if !v.is_null() => v.clone(),
                _ => json!(""),
            })
            .collect();
    }
    (got, want)
}

/// What a sampled canonical transaction offers to the variables of an operation.
#[derive(Debug, Clone)]
pub struct Sample {
    pub chain: u8,
    pub height: u64,
    pub block_hash: String,
    pub request_key: String,
    pub accounts: Vec<String>,
    /// The canonical header as the node served it.
    pub header: Value,
    /// `meta` of the command (sender, gas, ttl, creation time).
    pub meta: Value,
    /// `signers` of the command as the node served it: the referee of `signers.scheme`.
    pub signers: Value,
}

impl Sample {
    fn public_key(&self) -> Option<String> {
        self.accounts.iter().find_map(|a| {
            a.strip_prefix("k:")
                .filter(|k| k.len() == 64)
                .map(str::to_string)
        })
    }
}

/// `gasLimitEstimate` inputs for chain `chain` whose answers do not depend on chain state
/// (added after the review of PR #52): a `code` input (we and stock build the command, so its time,
/// nonce and hash differ: [`normalize_pact`]) and a `stringified-command` (the same text on both
/// sides, so the whole answer must match).
pub fn pact_gas_inputs(chain: u8) -> Value {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let cmd = json!({
        "networkId": "mainnet01",
        "payload": {"exec": {"code": "(+ 1 2)", "data": {}}},
        "signers": [],
        "meta": {"chainId": chain.to_string(), "sender": "", "gasLimit": 2500,
                 "gasPrice": 1e-8, "ttl": 600, "creationTime": now.saturating_sub(60)},
        "nonce": "kdx-compare",
    })
    .to_string();
    json!([
        json!({"code": "(+ 1 2)", "chainId": chain.to_string()}).to_string(),
        json!({"cmd": cmd}).to_string(),
    ])
}

/// The parts of a Pact answer that differ per call (added after the review of PR #52): for a
/// `gasLimitEstimate` item whose command the server built (any `inputType` but the client's
/// own `stringified-command` / `full-transaction`), the `transaction` keeps its structure
/// with `hash`, `meta.creationTime` and `nonce` blanked. Everything else is compared as is.
pub fn normalize_pact(body: &mut Value) {
    let Some(items) = body
        .pointer_mut("/data/gasLimitEstimate")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for it in items {
        let own = matches!(
            it.get("inputType").and_then(Value::as_str),
            Some("stringified-command" | "full-transaction")
        );
        if own {
            continue;
        }
        let Some(Value::String(t)) = it.get_mut("transaction") else {
            continue;
        };
        let Ok(mut tx) = serde_json::from_str::<Value>(t) else {
            continue;
        };
        if let Some(h) = tx.get_mut("hash") {
            *h = json!("~");
        }
        let cmd = tx.get("cmd").and_then(Value::as_str).map(str::to_owned);
        if let Some(Ok(mut c)) = cmd.map(|c| serde_json::from_str::<Value>(&c)) {
            if let Some(n) = c.get_mut("nonce") {
                *n = json!("~");
            }
            if let Some(ct) = c.pointer_mut("/meta/creationTime") {
                *ct = json!(0);
            }
            tx["cmd"] = c;
        }
        *t = tx.to_string();
    }
}

/// Builds the variables of `op` for `sample`; `None` when a required one has no value.
pub fn vars_for(op: &GqlOp, s: &Sample, rng: &mut StdRng) -> Option<Map<String, Value>> {
    // Pact is compared on the stable input below only; a document with its own code
    // (inline, or a captured example variable) could read chain state, so it is skipped.
    if op.kind == OpKind::Pact
        && (op.vars.is_empty()
            || op
                .vars
                .iter()
                .any(|v| v.name != "pactQuery" && v.name != "input"))
    {
        return None;
    }
    let mut m = op.example.clone();
    let acct = s
        .accounts
        .get(rng.random_range(0..s.accounts.len().max(1)))
        .cloned();
    let page_default = |name: &str, m: &Map<String, Value>| -> Value {
        match name {
            "first" => m.get("first").cloned().unwrap_or(json!(10)),
            _ => m.get(name).cloned().unwrap_or(Value::Null),
        }
    };
    for v in &op.vars {
        let n = v.name.as_str();
        let val: Option<Value> = match n {
            "startHeight" | "minHeight" | "height" | "blockHeight" => Some(json!(s.height)),
            "endHeight" | "maxHeight" => Some(json!(s.height + rng.random_range(0..4u64))),
            "chainId" => Some(json!(s.chain.to_string())),
            "chainIds" => Some(json!([s.chain.to_string()])),
            "hash" | "blockHash" => Some(json!(s.block_hash)),
            "requestKey" => Some(json!(s.request_key)),
            "accountName" | "account" => acct.as_ref().map(|a| json!(a)),
            "publicKey" => s.public_key().map(|k| json!(k)),
            "fungibleName" | "moduleName" | "module" => Some(json!("coin")),
            "qualifiedEventName" => Some(json!("coin.TRANSFER")),
            "minimumDepth" => Some(json!(0)),
            "pactQuery" => Some(Value::Array(
                PACT_STABLE_CODE
                    .iter()
                    .map(|c| json!({"chainId": s.chain.to_string(), "code": c}))
                    .collect(),
            )),
            "input" => Some(pact_gas_inputs(s.chain)),
            "blockId" => Some(json!(base64_std(
                format!("Block:{}", s.block_hash).as_bytes()
            ))),
            "first" | "last" | "after" | "before" => Some(page_default(n, &m)),
            _ => m.get(n).cloned(),
        };
        match val {
            Some(x) => {
                m.insert(n.to_string(), x);
            }
            None if v.required => return None,
            None => {
                m.insert(n.to_string(), Value::Null);
            }
        }
    }
    m.retain(|k, _| op.has_var(k));
    Some(m)
}

pub(crate) fn base64_std(b: &[u8]) -> String {
    use std::fmt::Write as _;
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for c in b.chunks(3) {
        let n = (u32::from(c[0]) << 16)
            | (u32::from(*c.get(1).unwrap_or(&0)) << 8)
            | u32::from(*c.get(2).unwrap_or(&0));
        let _ = write!(
            out,
            "{}{}",
            T[(n >> 18) as usize & 63] as char,
            T[(n >> 12) as usize & 63] as char
        );
        out.push(if c.len() > 1 {
            T[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if c.len() > 2 {
            T[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Draws random canonical blocks and turns their user txs into [`Sample`]s.
pub struct Sampler {
    gen: RandomGen,
    cache: Vec<Sample>,
    cap: Option<u64>,
    rng: StdRng,
}

impl Sampler {
    pub fn new(gen: RandomGen, cap: Option<u64>) -> Sampler {
        Sampler {
            gen,
            cache: Vec::new(),
            cap,
            rng: StdRng::from_rng(&mut rand::rng()),
        }
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<Sample>> {
        if self.cache.len() < 2 {
            for (header, b) in self.gen.draw_blocks(self.cap).await? {
                let hash = header
                    .get("hash")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                for _ in 0..SAMPLES_PER_BLOCK.min(b.txs.len()) {
                    let tx = &b.txs[self.rng.random_range(0..b.txs.len())];
                    let mut accounts = Vec::new();
                    if let Some(s) = tx.cmd_parsed.as_ref().and_then(crate::gen::cmd_sender) {
                        accounts.push(s.to_string());
                    }
                    for ev in tx
                        .output
                        .get("events")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                    {
                        for p in ev
                            .get("params")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .take(2)
                        {
                            if let Some(a) = p.as_str().filter(|a| a.len() >= 3) {
                                if !accounts.iter().any(|x| x == a) {
                                    accounts.push(a.to_string());
                                }
                            }
                        }
                    }
                    self.cache.push(Sample {
                        chain: b.header.chain_id,
                        height: b.header.height,
                        block_hash: hash.to_string(),
                        request_key: tx.hash.to_b64url(),
                        accounts,
                        header: header.clone(),
                        meta: tx
                            .cmd_parsed
                            .as_ref()
                            .and_then(|c| c.get("meta").cloned())
                            .unwrap_or(Value::Null),
                        signers: tx
                            .cmd_parsed
                            .as_ref()
                            .and_then(|c| c.get("signers").cloned())
                            .unwrap_or(Value::Null),
                    });
                }
            }
        }
        if self.cache.is_empty() {
            return Ok(None);
        }
        let i = self.rng.random_range(0..self.cache.len());
        Ok(Some(self.cache.swap_remove(i)))
    }
}

/// GraphQL state of a [`Ctx`]: the loaded operations, the sampler and the oracle guard.
pub struct GqlState {
    pub ops: Vec<Arc<GqlOp>>,
    pub sampler: tokio::sync::Mutex<Option<Sampler>>,
    rng: Mutex<StdRng>,
    cursor: AtomicUsize,
    node_cursor: AtomicUsize,
    /// Captured documents no pair compares, by kind (`tip`, `subscription`, `unsupported`):
    /// the coverage list of the summary.
    pub unpaired: BTreeMap<String, String>,
    acct_ok: Mutex<HashMap<String, bool>>,
    oracle_timeouts: AtomicU32,
    oracle_pause_until: Mutex<Option<Instant>>,
    /// One `/local` client for every GraphQL read of the node (NodeBalance, the by-key guard
    /// check): one limiter at `node_max_rps`, one call in flight.
    local: std::sync::OnceLock<kdx_node::LocalClient>,
    /// Node reads the node-refereed rules may still make in this process (the
    /// referee's run cap; unbounded in a live run, where each compare has its own cap).
    pub node_budget: AtomicUsize,
    /// Rows a side the count walk reads at most: live
    /// [`crate::graphql_window::COUNT_WALK_ROWS`]; the referee raises it to
    /// [`crate::graphql_window::REFEREE_COUNT_WALK_ROWS`] (the oracle is frozen and offline).
    pub walk_rows: AtomicUsize,
    /// Ours' rows above the oracle's tip that the count walk polls at
    /// most: live [`crate::graphql_window::ABOVE_TIP_ROWS`]; the referee raises it to
    /// [`crate::graphql_window::REFEREE_ABOVE_TIP_ROWS`].
    pub above_tip_rows: AtomicUsize,
    /// Oracle-only rows at ours' floor height that
    /// the REST compose polls at most: live [`crate::graphql_window::FLOOR_CHECKS`]; the referee
    /// raises it to [`crate::graphql_window::REFEREE_FLOOR_CHECKS`].
    pub floor_checks: AtomicUsize,
    /// Node reads one compare's the window referee may make: live
    /// [`crate::graphql_window::NODE_READS`]; the referee raises it to
    /// [`crate::graphql_window::REFEREE_NODE_READS`].
    pub compare_reads: AtomicUsize,
    /// The client and limiter of the window referee's header-by-hash reads.
    header: std::sync::OnceLock<(reqwest::Client, Arc<crate::target::Limiter>)>,
    /// Unknown-hash node checks this run may still make
    /// ([`crate::graphql_window::UNKNOWN_HASH_CHECKS`]).
    pub unknown_hash_checks: AtomicUsize,
    /// Node `/local` reads the balance check may still make in this run
    /// ([`crate::graphql_balance::BALANCE_NODE_READS`]).
    pub balance_reads: AtomicUsize,
    /// The run's unknown-hash state (the node's cut, the hashes proven absent).
    unknown_hash: Mutex<crate::graphql_window::UnknownHash>,
}

impl GqlState {
    pub fn new(cfg: &CompareConfig) -> anyhow::Result<GqlState> {
        let mut ops = Vec::new();
        let mut unpaired = BTreeMap::new();
        if cfg.has_graphql_pairs() {
            let g = &cfg.graphql;
            if g.own_ops_dir.is_dir() {
                ops.extend(load_dir(&g.own_ops_dir, false, &g.skip_ops)?);
            }
            if let Some(d) = &g.ops_dir {
                ops.extend(load_dir(d, true, &g.skip_ops)?);
            }
            unpaired = unpaired_kinds(&ops);
            ops.retain(|o| o.kind != OpKind::Subscription);
        }
        Ok(GqlState {
            ops: ops.into_iter().map(Arc::new).collect(),
            sampler: tokio::sync::Mutex::new(None),
            rng: Mutex::new(StdRng::from_rng(&mut rand::rng())),
            cursor: AtomicUsize::new(0),
            node_cursor: AtomicUsize::new(0),
            unpaired,
            acct_ok: Mutex::new(HashMap::new()),
            oracle_timeouts: AtomicU32::new(0),
            oracle_pause_until: Mutex::new(None),
            local: std::sync::OnceLock::new(),
            node_budget: AtomicUsize::new(usize::MAX),
            walk_rows: AtomicUsize::new(crate::graphql_window::COUNT_WALK_ROWS),
            above_tip_rows: AtomicUsize::new(crate::graphql_window::ABOVE_TIP_ROWS),
            floor_checks: AtomicUsize::new(crate::graphql_window::FLOOR_CHECKS),
            compare_reads: AtomicUsize::new(crate::graphql_window::NODE_READS),
            header: std::sync::OnceLock::new(),
            unknown_hash_checks: AtomicUsize::new(crate::graphql_window::UNKNOWN_HASH_CHECKS),
            balance_reads: AtomicUsize::new(crate::graphql_balance::BALANCE_NODE_READS),
            unknown_hash: Mutex::new(crate::graphql_window::UnknownHash::default()),
        })
    }

    /// Takes one unknown-hash node check from the run's cap; false once it is spent.
    pub(crate) fn take_unknown_hash_check(&self) -> bool {
        self.unknown_hash_checks
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
    }

    /// Takes `k` balance-check node reads from the run's cap at once; false (nothing taken)
    /// when fewer are left.
    pub(crate) fn take_balance_reads(&self, k: usize) -> bool {
        self.balance_reads
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(k))
            .is_ok()
    }

    /// Takes `k` node reads from the run's budget at once; false (nothing taken) when fewer
    /// are left.
    pub(crate) fn take_node_reads(&self, k: usize) -> bool {
        self.node_budget
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(k))
            .is_ok()
    }

    /// Gives back `k` reads taken by [`Self::take_balance_reads`] and
    /// [`Self::take_node_reads`] and not made.
    pub(crate) fn refund_balance_reads(&self, k: usize) {
        for a in [&self.balance_reads, &self.node_budget] {
            let _ = a.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_add(k))
            });
        }
    }

    /// The run's unknown-hash state (held only between awaits).
    pub(crate) fn unknown_hash_state(
        &self,
    ) -> std::sync::MutexGuard<'_, crate::graphql_window::UnknownHash> {
        self.unknown_hash.lock().expect("unknown hash")
    }

    /// The client and limiter (at [`crate::config::HEADER_RPS`], one read in flight) of the
    /// node's header-by-hash reads, which the node client does not offer; the
    /// node client runs at `node_max_rps` less that.
    pub(crate) fn header_reader(
        &self,
        timeout_ms: u64,
    ) -> &(reqwest::Client, Arc<crate::target::Limiter>) {
        let rps = crate::config::HEADER_RPS;
        self.header.get_or_init(|| {
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_millis(timeout_ms))
                .pool_idle_timeout(crate::target::POOL_IDLE)
                .build()
                .unwrap_or_default();
            (client, crate::target::Limiter::new(f64::from(rps.max(1))))
        })
    }

    /// Takes one node read from the run's budget; false once it is spent.
    pub fn take_node_read(&self) -> bool {
        self.node_budget
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
    }

    fn oracle_paused(&self) -> bool {
        let mut g = self.oracle_pause_until.lock().expect("pause");
        match *g {
            Some(t) if t > Instant::now() => true,
            Some(_) => {
                *g = None;
                false
            }
            None => false,
        }
    }

    fn note_oracle(&self, timed_out: bool) {
        if timed_out {
            let n = self.oracle_timeouts.fetch_add(1, Ordering::Relaxed) + 1;
            if n >= ORACLE_TIMEOUTS_BEFORE_PAUSE {
                tracing::warn!("oracle timed out {n} times in a row: pausing it for 10 minutes");
                *self.oracle_pause_until.lock().expect("pause") =
                    Some(Instant::now() + ORACLE_PAUSE);
                self.oracle_timeouts.store(0, Ordering::Relaxed);
            }
        } else {
            self.oracle_timeouts.store(0, Ordering::Relaxed);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Normalisation

/// Whole numbers at or above this magnitude may be a number on one side and a string on the
/// other (BigInt); below it a number/string difference is a real format diff.
const BIG: u128 = 1 << 53;

/// The canonical form `#<digits>e<exp>` of a number's text; `None` when it is not canonical
/// (an exponent past [`crate::diff::MAX_DECIMAL_EXP`]).
fn canon_number(t: &str) -> Option<Value> {
    decimal_canon(t)
        .map(|(neg, d, e)| Value::String(format!("#{}{d}e{e}", if neg { "-" } else { "" })))
}

fn sort_key(node: &Value) -> Vec<String> {
    let get = |p: &[&str]| -> String {
        p.iter()
            .find_map(|x| node.pointer(x))
            .map(|v| v.to_string())
            .unwrap_or_default()
    };
    vec![
        get(&["/creationTime", "/cmd/meta/creationTime"]),
        get(&["/height", "/result/height"]),
        get(&["/orderIndex"]),
    ]
}

/// Normalises one GraphQL response body in place: cursors dropped,
/// `edges` equal in sort-key ties compared as sets, numbers by exact decimal value, `totalCount`
/// capped, errors reduced to their codes.
pub fn normalize_gql(v: &mut Value, count_cap: u64) {
    match v {
        Value::Object(m) => {
            for k in [
                "cursor",
                "startCursor",
                "endCursor",
                "extensions",
                "stacktrace",
            ] {
                m.remove(k);
            }
            if let Some(Value::Array(errs)) = m.get_mut("errors") {
                let mut codes: Vec<Value> = errs
                    .iter()
                    .map(|e| {
                        let code = e
                            .pointer("/extensions/code")
                            .or_else(|| e.get("code"))
                            .cloned()
                            .unwrap_or(Value::Null);
                        json!({ "code": code })
                    })
                    .collect();
                codes.sort_by_key(|c| c.to_string());
                *errs = codes;
            }
            for (k, x) in m.iter_mut() {
                if k == "totalCount" {
                    if let Some(n) = x.as_u64() {
                        *x = json!(n.min(count_cap));
                        continue;
                    }
                }
                normalize_gql(x, count_cap);
            }
            if let Some(Value::Array(edges)) = m.get_mut("edges") {
                sort_ties(edges);
            }
        }
        Value::Array(a) => {
            for x in a.iter_mut() {
                normalize_gql(x, count_cap);
            }
        }
        // A number that is not canonical stays a number: equal only to the same number text,
        // never to a string or to another value.
        Value::Number(n) => {
            if let Some(c) = canon_number(&n.to_string()) {
                *v = c;
            }
        }
        Value::String(s)
            if s.len() >= 16
                && s.bytes().all(|b| b.is_ascii_digit())
                && s.parse::<u128>().is_ok_and(|n| n >= BIG) =>
        {
            if let Some(c) = canon_number(s) {
                *v = c;
            }
        }
        _ => {}
    }
}

/// Within runs of equal sort keys, orders edges by their canonical text. Rows that carry a
/// height tie on the height alone: rows within one height compare as a set
/// (the order within a height is a contract choice). Rows across heights keep
/// their order, so a list in another height order is still a diff.
fn sort_ties(edges: &mut [Value]) {
    let keys: Vec<Vec<String>> = edges
        .iter()
        .map(|e| match crate::graphql_norm::edge_height_key(e) {
            Some(h) => vec![h],
            None => e.get("node").map(sort_key).unwrap_or_default(),
        })
        .collect();
    let mut i = 0;
    while i < edges.len() {
        let mut j = i + 1;
        while j < edges.len() && keys[j] == keys[i] {
            j += 1;
        }
        if j - i > 1 {
            edges[i..j].sort_by_key(|e| e.to_string());
        }
        i = j;
    }
}

// ---------------------------------------------------------------------------------------------
// Pages

/// The first root field of `data` that is a connection (`edges` and `pageInfo`).
pub(crate) fn root_connection(data: &mut Value) -> Option<&mut Value> {
    data.as_object_mut()?
        .values_mut()
        .find(|v| v.get("edges").is_some_and(Value::is_array) && v.get("pageInfo").is_some())
}

fn edge_height(e: &Value) -> Option<u64> {
    e.pointer("/node/height")
        .or_else(|| e.pointer("/node/result/height"))
        .and_then(Value::as_u64)
}

/// Drops rows above `cap` from the root connection; returns how many.
pub(crate) fn drop_above(data: &mut Value, cap: u64) -> usize {
    let Some(c) = root_connection(data) else {
        return 0;
    };
    let Some(edges) = c.get_mut("edges").and_then(Value::as_array_mut) else {
        return 0;
    };
    let n = edges.len();
    edges.retain(|e| edge_height(e).is_none_or(|h| h <= cap));
    n - edges.len()
}

pub(crate) fn edges_len(data: &mut Value) -> usize {
    root_connection(data)
        .and_then(|c| c.get("edges").and_then(Value::as_array).map(Vec::len))
        .unwrap_or(0)
}

pub(crate) fn has_next(data: &mut Value) -> bool {
    root_connection(data)
        .and_then(|c| c.pointer("/pageInfo/hasNextPage").and_then(Value::as_bool))
        .unwrap_or(false)
}

pub(crate) fn truncate_edges(data: &mut Value, n: usize) {
    if let Some(c) = root_connection(data) {
        if let Some(e) = c.get_mut("edges").and_then(Value::as_array_mut) {
            e.truncate(n);
        }
        if let Some(p) = c.get_mut("pageInfo").and_then(Value::as_object_mut) {
            p.insert("hasNextPage".into(), json!(false));
        }
    }
}

/// Where the harness-limit rule (finishing cut nested lists) comes from in [`Ctx::gql_rules`].
pub(crate) enum H6<'a> {
    /// The live compare reads the lists on both sides (B: the oracle).
    Live(&'a Target),
    /// The referee, which never asks the oracle, carries the stored record's the harness-limit rule
    /// entries (its unexplained diff): a list the live run did not finish stays unexplained.
    Stored(&'a [DiffEntry]),
}

/// Why a nested list read stopped before its end (the harness-limit rule).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListStop {
    /// An error, or a row key missing or seen twice: why.
    Failed(&'static str),
    /// The compare's page budget for that side ran out: a harness limit.
    Budget,
    /// More than `MAX_PAGES` pages (or a `totalCount` above `MAX_PAGES` × `PAGE_SIZE` for the
    /// one-page retry): a harness limit.
    MaxPages,
    /// That side's nested page bytes in this compare passed [`MERGED_BYTES_CAP`]: a harness
    /// limit.
    Bytes,
}

/// An answer: the response (pages merged), the HTTP statuses and a verdict on transport.
#[derive(Clone)]
pub struct Answer {
    pub body: Value,
    pub status: u16,
    pub raw: String,
    pub ms: Vec<u64>,
}

/// Visible diff of an oracle fault where ours did not answer well either (no allowlist entry).
pub const ORACLE_FAULT_OURS_UNCHECKED_PATH: &str = "/~oracle-fault-ours-unchecked";

/// Ours answered well: a 2xx whose body is a JSON object with a `data` object holding every
/// requested root's response key (its alias or its name) with a non-null value, and no
/// `errors` (an empty `errors` list counts as none). The condition for counting an oracle
/// fault as the oracle's alone (`oracle-fault`, or `b-error` where the oracle did not answer).
/// A document whose root response keys cannot be read (a fragment at the root, or a document
/// that does not parse) never answers well, so the fault stays a visible diff.
pub(crate) fn answered_well(a: &Answer, op: &GqlOp) -> bool {
    let Some(keys) = root_response_keys(op) else {
        return false;
    };
    (200..300).contains(&a.status)
        && a.body
            .get("data")
            .and_then(Value::as_object)
            .is_some_and(|d| {
                !keys.is_empty() && keys.iter().all(|k| d.get(k).is_some_and(|v| !v.is_null()))
            })
        && a.body
            .get("errors")
            .is_none_or(|e| e.is_null() || e.as_array().is_some_and(Vec::is_empty))
}

/// The response keys (alias, else name) of the operation's root fields, in document order.
/// `None` where they cannot be read: the document does not parse, the operation is not found,
/// or the root selection holds a fragment.
pub(crate) fn root_response_keys(op: &GqlOp) -> Option<Vec<String>> {
    use async_graphql_parser::types::{DocumentOperations, Selection};
    let doc = async_graphql_parser::parse_query(&op.query).ok()?;
    let o = match (&doc.operations, op.operation_name.as_deref()) {
        (DocumentOperations::Single(o), _) => o,
        (DocumentOperations::Multiple(ops), Some(n)) => {
            ops.iter().find(|(k, _)| k.as_str() == n).map(|(_, o)| o)?
        }
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => ops.values().next()?,
        (DocumentOperations::Multiple(_), None) => return None,
    };
    o.node
        .selection_set
        .node
        .items
        .iter()
        .map(|s| match &s.node {
            Selection::Field(f) => Some(f.node.response_key().node.to_string()),
            _ => None,
        })
        .collect()
}

/// The oracle gave no data: no `data`, a null `data`, or a `data` object whose every value
/// is null (every key it holds, requested root or not: any extra non-null key counts as
/// data). Any non-null value is data, and
/// an answer with data is compared as usual even beside an `INTERNAL_SERVER_ERROR`.
fn oracle_gave_no_data(b: &Answer) -> bool {
    match b.body.get("data") {
        None | Some(Value::Null) => true,
        Some(Value::Object(m)) => m.values().all(Value::is_null),
        Some(_) => false,
    }
}

/// Visible hit of a malformed hash argument both sides refuse (allowlist
/// `graphql-malformed-input-both-refuse`).
pub const MALFORMED_INPUT_PATH: &str = "/~graphql-malformed-input";

/// Root fields whose argument must be a 32-byte hash: (field, argument).
const HASH_ARGS: &[(&str, &str)] = &[("block", "hash"), ("transaction", "requestKey")];

/// A 32-byte hash as Chainweb writes it: 43 characters of unpadded base64url.
pub(crate) fn hash_shaped(s: &str) -> bool {
    s.len() == 43
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The response keys of the operation's roots when every root is a [`HASH_ARGS`] field whose
/// hash argument is provably malformed: a string (literal, or a variable's value in `vars`)
/// that is not [`hash_shaped`]. `None` otherwise: another root, the argument absent, not a
/// plain string, or hash-shaped, or a document that does not parse.
pub(crate) fn malformed_hash_roots(op: &GqlOp, vars: &Map<String, Value>) -> Option<Vec<String>> {
    malformed_hash_root_each(op, vars)?.into_iter().collect()
}

/// The response keys of the operation's roots that are a [`HASH_ARGS`] field with a provably
/// malformed hash argument (as in [`malformed_hash_roots`]), whatever its other roots are.
/// Empty when the document does not parse or no root is one. Top-level field roots only: a
/// root inside a fragment is not looked into (module docs).
pub(crate) fn malformed_hash_root_keys(op: &GqlOp, vars: &Map<String, Value>) -> Vec<String> {
    malformed_hash_root_each(op, vars)
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .collect()
}

/// Per root of the operation, in order: its response key when it is a [`HASH_ARGS`] field
/// whose hash argument is provably malformed, else `None`. `None` overall when the document
/// does not parse, the operation is not found, or it has no root.
fn malformed_hash_root_each(op: &GqlOp, vars: &Map<String, Value>) -> Option<Vec<Option<String>>> {
    use async_graphql_parser::types::{DocumentOperations, Selection};
    let doc = async_graphql_parser::parse_query(&op.query).ok()?;
    let o = match (&doc.operations, op.operation_name.as_deref()) {
        (DocumentOperations::Single(o), _) => o,
        (DocumentOperations::Multiple(ops), Some(n)) => {
            ops.iter().find(|(k, _)| k.as_str() == n).map(|(_, o)| o)?
        }
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => ops.values().next()?,
        (DocumentOperations::Multiple(_), None) => return None,
    };
    let items = &o.node.selection_set.node.items;
    if items.is_empty() {
        return None;
    }
    let each = items
        .iter()
        .map(|s| {
            let Selection::Field(f) = &s.node else {
                return None;
            };
            let name = f.node.name.node.as_str();
            let (_, arg) = HASH_ARGS.iter().find(|(field, _)| *field == name)?;
            let value = string_arg(&f.node, arg, vars)?;
            (!hash_shaped(&value)).then(|| f.node.response_key().node.to_string())
        })
        .collect();
    Some(each)
}

/// A field's argument `arg` as a plain string: `$v` names a variable (its string value in
/// `vars`), `"..."` is a string literal (read as JSON; a block string or an escape JSON does
/// not share is not read). `None` for anything else, or the argument absent.
pub(crate) fn string_arg(
    f: &async_graphql_parser::types::Field,
    arg: &str,
    vars: &Map<String, Value>,
) -> Option<String> {
    let text = f.get_argument(arg)?.node.to_string();
    match text.strip_prefix('$') {
        Some(v) => Some(vars.get(v)?.as_str()?.to_string()),
        None if text.starts_with('"') && !text.starts_with("\"\"\"") => {
            serde_json::from_str::<String>(&text).ok()
        }
        None => None,
    }
}

/// The operation's only root field, when its root selection is exactly one field (no
/// fragment). `None` when the document does not parse, the operation is not found, or the
/// root holds anything else.
fn only_root_field(op: &GqlOp) -> Option<async_graphql_parser::types::Field> {
    use async_graphql_parser::types::{DocumentOperations, Selection};
    let doc = async_graphql_parser::parse_query(&op.query).ok()?;
    let o = match (&doc.operations, op.operation_name.as_deref()) {
        (DocumentOperations::Single(o), _) => o,
        (DocumentOperations::Multiple(ops), Some(n)) => {
            ops.iter().find(|(k, _)| k.as_str() == n).map(|(_, o)| o)?
        }
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => ops.values().next()?,
        (DocumentOperations::Multiple(_), None) => return None,
    };
    match &o.node.selection_set.node.items[..] {
        [s] => match &s.node {
            Selection::Field(f) => Some(f.node.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// Visible hit of a well-formed block hash that no chain of the node holds, where ours
/// answers `block: null` and the oracle a server error with no data (allowlist
/// `graphql-unknown-block-hash`).
pub const UNKNOWN_BLOCK_HASH_PATH: &str = "/~graphql-unknown-block-hash";

/// The hash of a `block(hash:)` lookup both sides found nothing for, before the node is
/// asked: the operation's only root is `block` with a [`hash_shaped`] string `hash` argument
/// (literal or variable) and no other argument; ours answered a 2xx whose `data` holds that
/// root's response key, null, and nothing else, with no `errors` (absent, null or empty);
/// the oracle gave no data with at least one error. `None` otherwise. The node must then
/// show no chain holds the hash ([`Ctx::node_lacks_block`]).
pub(crate) fn unknown_block_candidate(
    a: &Answer,
    b: &Answer,
    op: &GqlOp,
    vars: &Map<String, Value>,
) -> Option<String> {
    let f = only_root_field(op)?;
    if f.name.node.as_str() != "block" || f.arguments.len() != 1 {
        return None;
    }
    let hash = string_arg(&f, "hash", vars).filter(|h| hash_shaped(h))?;
    let key = f.response_key().node.to_string();
    let ours_null = a
        .body
        .get("data")
        .and_then(Value::as_object)
        .is_some_and(|d| d.len() == 1 && d.get(&key).is_some_and(Value::is_null));
    let ours_no_error = a
        .body
        .get("errors")
        .is_none_or(|e| e.is_null() || e.as_array().is_some_and(Vec::is_empty));
    let oracle_error = b
        .body
        .get("errors")
        .and_then(Value::as_array)
        .is_some_and(|e| !e.is_empty());
    ((200..300).contains(&a.status)
        && ours_null
        && ours_no_error
        && oracle_gave_no_data(b)
        && oracle_error)
        .then_some(hash)
}

/// The arguments a `transfers` root may pass for the stock self-transfer count class
/// (`graphql-stock-self-transfer-count`): the account, the filters both sides apply to both
/// halves of stock's count alike, and the walk's paging.
const SELF_TRANSFER_ARGS: &[&str] = &["accountName", "chainId", "fungibleName", "first", "after"];

/// The account of a `transfers(accountName: ...)` operation the stock self-transfer count
/// class may settle: the operation's only root is `transfers`, its `accountName` is a plain
/// string (literal or variable), and it passes no argument outside [`SELF_TRANSFER_ARGS`]
/// (no `blockHash`, `requestKey`, `isNFT`, `last` or `before`). `Err`: why not.
pub(crate) fn self_transfer_account(
    op: &GqlOp,
    vars: &Map<String, Value>,
) -> Result<String, String> {
    let f = only_root_field(op).ok_or("the operation's root is not one field")?;
    if f.name.node.as_str() != "transfers" {
        return Err("the operation's root is not transfers".into());
    }
    if let Some((n, _)) = f
        .arguments
        .iter()
        .find(|(n, _)| !SELF_TRANSFER_ARGS.contains(&n.node.as_str()))
    {
        return Err(format!("the root passes the argument {}", n.node));
    }
    string_arg(&f, "accountName", vars)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| "the root passes no accountName string".into())
}

/// The `chainId` and `fungibleName` strings a `transfers(accountName: ...)` operation passes
/// (each `None` when not passed or null), for the orphan transfer count class's per-chain
/// reads. `Err` when [`self_transfer_account`] refuses the operation, or a passed argument is
/// not a string.
pub(crate) fn transfer_filter_args(
    op: &GqlOp,
    vars: &Map<String, Value>,
) -> Result<(String, Option<String>, Option<String>), String> {
    let account = self_transfer_account(op, vars)?;
    let f = only_root_field(op).ok_or("the operation's root is not one field")?;
    let arg = |n: &str| -> Result<Option<String>, String> {
        let Some(v) = f.get_argument(n) else {
            return Ok(None);
        };
        let text = v.node.to_string();
        let null = match text.strip_prefix('$') {
            Some(x) => vars.get(x).is_none_or(Value::is_null),
            None => text == "null",
        };
        match string_arg(&f, n, vars) {
            Some(s) => Ok(Some(s)),
            None if null => Ok(None),
            None => Err(format!("the root's {n} is not a string")),
        }
    };
    Ok((account, arg("chainId")?, arg("fungibleName")?))
}

/// Both sides refused a malformed hash argument ([`malformed_hash_roots`]): ours answered a 2xx
/// whose `data` is null or null at every key, with errors all coded `BAD_USER_INPUT`, and the
/// oracle gave no data with at least one error. Ours answering any data, any other error
/// code, or no error is not this.
pub(crate) fn malformed_input_both_refuse(
    a: &Answer,
    b: &Answer,
    op: &GqlOp,
    vars: &Map<String, Value>,
) -> bool {
    if malformed_hash_roots(op, vars).is_none() {
        return false;
    }
    let ours_null = match a.body.get("data") {
        None | Some(Value::Null) => true,
        Some(Value::Object(m)) => m.values().all(Value::is_null),
        Some(_) => false,
    };
    let codes = a.error_codes();
    let ours_errors = a
        .body
        .get("errors")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    (200..300).contains(&a.status)
        && ours_null
        && ours_errors > 0
        && codes.len() == ours_errors
        && codes.iter().all(|c| c == "BAD_USER_INPUT")
        && oracle_gave_no_data(b)
        && b.body
            .get("errors")
            .and_then(Value::as_array)
            .is_some_and(|e| !e.is_empty())
}

/// Ours' own "not ready" error codes (`kdx-graphql` `error.rs`): the failing field is nulled in
/// place and the rest of `data` kept. Only these make an error answer "ours' own error" in a
/// node lane; every other code is a fault of ours (`a-error`).
pub(crate) const OWN_ERROR_CODES: &[&str] = &["NOT_AVAILABLE", "TIMEOUT"];

/// Ours' designed refusals of one client that a later retry can pass (`extensions.limit`,
/// docs/graphql.md "Errors"): the per-client Pact rate bucket and the Pact passthrough's busy
/// slot. A replay sends many Pact items from one client, so it can drain the bucket. Every
/// other limit is a fixed cap that a retry answers the same way.
pub(crate) const THROTTLE_LIMITS: &[&str] = &["pact_rate", "pact_busy"];

/// The class of an answer of ours that was still throttled ([`Answer::throttled`]) after the
/// retries of [`Ctx::gql_fetch`]: not compared, and not a pass of the request.
pub const A_THROTTLED: &str = "a-throttled";

/// The class of an answer of ours refused by its search gate (`kdx-api` `search.rs`: every
/// search route, and GraphQL's `transactionsByPactCode`, takes one of `search.concurrency`
/// slots and one of the client's `search.per_client`), on GraphQL after the retries of
/// [`Ctx::gql_fetch`] ([`Answer::search_busy`]) and on REST at once
/// ([`crate::run::is_search_gate_refusal`]). Designed load shedding while other clients (or
/// the replay's own concurrent requests from one address) hold the slots: not compared, not a
/// pass, and not ours-error (the hourly check's `throttled`). Any other error stays `a-error`.
pub const A_SEARCH_BUSY: &str = "a-search-busy";

/// The search gate's refusal texts as GraphQL answers them (`kdx-graphql` `search_permit`):
/// (`extensions.code`, message). They must match `kdx-api` `search.rs` (`CLIENT_BUSY`,
/// `WAIT_TIMEOUT`) and `search_permit`'s own text for a full gate. They are copied here:
/// kdx-compare has no direct dependency on `kdx-api`, and `search_permit`'s text is no constant.
pub(crate) const GQL_SEARCH_REFUSALS: &[(&str, &str)] = &[
    (
        "LIMIT",
        "this client already runs searches and has others waiting: retry when they are done",
    ),
    ("LIMIT", "too many searches in flight: try again shortly"),
    (
        "TIMEOUT",
        "request deadline exceeded while waiting for this client's earlier searches",
    ),
];

/// Pauses before each retry of a throttled answer (doubling; ours' Pact bucket refills
/// `per_ip_rps` = 5 items a second, so a 20-item request fits again after 4 s).
const THROTTLE_BACKOFF_MS: &[u64] = if cfg!(test) {
    &[5, 10, 20]
} else {
    &[2_000, 4_000, 8_000]
};

/// The pause before retry `attempt` of a throttled answer: `base_ms` plus a jitter of up to
/// half of it. Workers throttled together would otherwise retry in lockstep and drain ours'
/// bucket again each time. The jitter is a hash of the target, the operation, its variables
/// and the attempt, so it differs between requests but the same request always waits the
/// same (a seeded or repeated run stays reproducible: no generator state).
pub(crate) fn throttle_pause(
    base_ms: u64,
    target: &str,
    op: &GqlOp,
    vars: &Map<String, Value>,
    attempt: usize,
) -> u64 {
    use std::hash::{Hash, Hasher};
    // DefaultHasher::new() has fixed keys: the same input hashes the same in every run.
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (target, &op.stem, attempt).hash(&mut h);
    serde_json::to_string(vars).unwrap_or_default().hash(&mut h);
    base_ms + h.finish() % (base_ms / 2 + 1)
}

/// An answer's own errors ([`Answer::only_own_errors`]): why, and the errors (their `path`s name
/// the nulled fields).
pub(crate) struct OwnErrors {
    pub note: String,
    pub errors: Vec<Value>,
}

impl Answer {
    /// HTTP 200 with a non-empty `errors` list, every error coded with one of
    /// [`OWN_ERROR_CODES`].
    pub(crate) fn only_own_errors(&self) -> bool {
        let n = self
            .body
            .get("errors")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let codes = self.error_codes();
        self.status == 200
            && n > 0
            && codes.len() == n
            && codes.iter().all(|c| OWN_ERROR_CODES.contains(&c.as_str()))
    }

    /// A 2xx with a non-empty `errors` list where every error names one of
    /// [`THROTTLE_LIMITS`] in `extensions.limit`. Any other error in the answer makes it not
    /// throttled (ours failing stays `a-error`).
    pub(crate) fn throttled(&self) -> bool {
        let errors = self
            .body
            .get("errors")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        (200..300).contains(&self.status)
            && !errors.is_empty()
            && errors.iter().all(|e| {
                e.pointer("/extensions/limit")
                    .and_then(Value::as_str)
                    .is_some_and(|l| THROTTLE_LIMITS.contains(&l))
                    || search_refusal(e)
            })
    }

    /// Exactly stock's refusal of a document over its complexity limit: HTTP 500, no data, and
    /// one error with stock's message, coded `INTERNAL_SERVER_ERROR` wherever it carries a code
    /// (stock at the top level; `extensions.code` is read too). It says what the server
    /// claimed, not that the claim is right ([`Ctx::gql_refused_as_stock`]).
    pub(crate) fn complexity_refusal(&self) -> bool {
        let Some([e]) = self
            .body
            .get("errors")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
        else {
            return false;
        };
        let codes: Vec<&Value> = [e.get("code"), e.pointer("/extensions/code")]
            .into_iter()
            .flatten()
            .collect();
        self.status == 500
            && self.body.get("data").is_none_or(Value::is_null)
            && e.get("message").and_then(Value::as_str)
                == Some(kdx_graphql::stock_limits::COMPLEXITY_MESSAGE)
            && !codes.is_empty()
            && codes.iter().all(|c| *c == "INTERNAL_SERVER_ERROR")
    }

    /// A 2xx with a non-empty `errors` list where every error is ours' search gate refusing
    /// this client ([`GQL_SEARCH_REFUSALS`], code and exact message). Also
    /// [`Answer::throttled`], so it is retried; still so after the retries it is
    /// [`A_SEARCH_BUSY`], not [`A_THROTTLED`].
    pub(crate) fn search_busy(&self) -> bool {
        let errors = self
            .body
            .get("errors")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        (200..300).contains(&self.status) && !errors.is_empty() && errors.iter().all(search_refusal)
    }

    pub(crate) fn error_codes(&self) -> Vec<String> {
        self.body
            .get("errors")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|e| {
                e.pointer("/extensions/code")
                    .or_else(|| e.get("code"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect()
    }
}

/// One GraphQL error that is ours' search gate refusing the client ([`GQL_SEARCH_REFUSALS`]).
fn search_refusal(e: &Value) -> bool {
    let code = e
        .pointer("/extensions/code")
        .or_else(|| e.get("code"))
        .and_then(Value::as_str);
    let msg = e.get("message").and_then(Value::as_str);
    GQL_SEARCH_REFUSALS
        .iter()
        .any(|(c, m)| code == Some(*c) && msg == Some(*m))
}

fn body_of(op: &GqlOp, vars: &Map<String, Value>) -> Value {
    match &op.operation_name {
        Some(n) => json!({ "query": op.query, "variables": vars, "operationName": n }),
        None => json!({ "query": op.query, "variables": vars }),
    }
}

fn curl_of(op: &GqlOp, vars: &Map<String, Value>, var: &str) -> String {
    format!(
        "curl -sk -H 'content-type: application/json' -d {} \"${var}\"",
        sh_quote(&body_of(op, vars).to_string())
    )
}

/// Prepares and diffs the two answers of an oracle pair: rows above `max` dropped, pages cut to
/// their common prefix, `totalCount` capped, the normalisers applied (`rules`: the
/// per-field ones); the visible allowlist hits are added to the diff.
pub fn compare_answers(
    a: &mut Answer,
    b: &mut Answer,
    max: u64,
    cap: u64,
    rules: &[FieldRule],
) -> Vec<DiffEntry> {
    compare_answers_with(a, b, max, cap, rules, false)
}

/// [`compare_answers`]; `root_scoped`: the root list is bounded by one block or one tx
/// (the bounded-list set compare, [`crate::graphql_scope::root_scoped`]), so it compares as a set
/// and is never cut to a common prefix (a list still cut after paging stays a diff). Nested block
/// and tx lists always compare as sets.
pub fn compare_answers_with(
    a: &mut Answer,
    b: &mut Answer,
    max: u64,
    cap: u64,
    rules: &[FieldRule],
    root_scoped: bool,
) -> Vec<DiffEntry> {
    let mut hits: Vec<DiffEntry> = Vec::new();
    let hit = |p: &str| DiffEntry {
        path: p.into(),
        kind: DiffKind::Changed,
        a: None,
        b: None,
    };
    // Rows above the oracle's stall height exist only on A.
    let dropped = a.body.get_mut("data").map_or(0, |d| drop_above(d, max))
        + b.body.get_mut("data").map_or(0, |d| drop_above(d, max));
    if dropped > 0 {
        hits.push(hit(ORACLE_STALL_PATH));
    }
    // Pages cut at a different size: compare the common prefix.
    if let (Some(da), Some(db)) = (a.body.get_mut("data"), b.body.get_mut("data")) {
        let (la, lb) = (edges_len(da), edges_len(db));
        if la != lb && !root_scoped {
            let (more_a, more_b) = (has_next(da), has_next(db));
            if (la < lb && more_a) || (lb < la && more_b) {
                truncate_edges(da, la.min(lb));
                truncate_edges(db, la.min(lb));
                hits.push(hit(PAGE_CUT_PATH));
            }
        }
    }
    if let (Some(x), Some(y)) = (total_count(&a.body), total_count(&b.body)) {
        if x != y && x.min(y) >= cap {
            hits.push(hit(TOTALCOUNT_CAP_PATH));
        }
    }
    let (mut na, mut nb) = (a.body.clone(), b.body.clone());
    normalize_gql(&mut na, cap);
    normalize_gql(&mut nb, cap);
    // The window referee paired the root rows: keep them paired through the tie sort.
    let mut aligned = false;
    // A root list without `pageInfo` that the window referee read as a connection too.
    for v in [&mut na, &mut nb] {
        let bare = v.pointer("/data").and_then(|d| {
            d.as_object()?
                .iter()
                .find(|(_, x)| x.get("edges").is_some_and(Value::is_array))
                .map(|(k, _)| format!("/data/{}", crate::graphql_scope::esc(k)))
        });
        let c = match v.get_mut("data").and_then(root_connection) {
            Some(c) => Some(c),
            None => bare.and_then(|p| v.pointer_mut(&p)),
        };
        if let Some(c) = c {
            aligned |= crate::graphql_window::realign(c);
        }
    }
    // The bounded-list set compare: lists bounded by one block or one tx compare as sets.
    for v in [&mut na, &mut nb] {
        for l in crate::graphql_scope::scoped_lists(v) {
            if let Some(c) = v.pointer_mut(&l.pointer) {
                crate::graphql_scope::sort_as_set(c);
            }
        }
        if root_scoped {
            if let Some(c) = v.get_mut("data").and_then(root_connection) {
                crate::graphql_scope::sort_as_set(c);
            }
        }
    }
    // Root rows at one height pair by block, unless the window referee paired them.
    if !aligned && !root_scoped {
        crate::graphql_scope::align_block_parents(&mut na, &mut nb);
    }
    // Nested lists without a key compare as multisets when complete.
    let (sorted, left) = crate::graphql_scope::unkeyed_nested_with(
        &mut na,
        &mut nb,
        Some((&a.body, &b.body)),
        rules,
    );
    if sorted {
        hits.push(hit(crate::graphql_scope::NESTED_MULTISET_PATH));
    }
    if !left.is_empty() {
        hits.push(DiffEntry {
            path: crate::graphql_scope::UNFINISHED_PATH.into(),
            kind: DiffKind::Changed,
            a: Some(json!({ "lists": left })),
            b: None,
        });
    }
    if crate::graphql_norm::oracle_row_order(rules, &na, &mut nb) {
        hits.push(hit(crate::graphql_norm::ROW_ORDER_PATH));
    }
    if crate::graphql_norm::align_nft_balances(&na, &mut nb) {
        hits.push(hit(crate::graphql_norm::NFT_BALANCE_ORDER_PATH));
    }
    if crate::graphql_norm::count_self_consistent(rules, &na, &mut nb) {
        hits.push(hit(crate::graphql_norm::COUNT_SELF_CONSISTENT_PATH));
    }
    // Ours' missing chain rows become one marker, which only the KNOWN-GAP entry
    // (four account operations) matches, and never explains.
    for (list, missing) in crate::graphql_norm::missing_chain_rows(&na, &mut nb) {
        hits.push(DiffEntry {
            path: crate::graphql_norm::MISSING_CHAIN_ROWS_PATH.into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(json!({ "list": list, "missing": missing })),
        });
    }
    // Replaces I's "oracle below ours" condition: a root totalCount
    // difference stays here, and the count walk ([`Ctx::gql_count_walk`]) settles it with
    // the node, the oracle above or below ours.
    if let (Some(da), Some(db)) = (na.get_mut("data"), nb.get_mut("data")) {
        if let (Some(ca), Some(cb)) = (root_connection(da), root_connection(db)) {
            if !aligned && crate::graphql_norm::cut_trailing_ties(ca, cb) {
                hits.push(hit(crate::graphql_norm::TIE_CUT_PATH));
            }
        }
    }
    // Our response's count flag, read before `normalize_gql` drops `extensions`.
    // The flag explains only the sole `totalCount` outside `edges`.
    let lower_bound = crate::graphql_norm::count_flag_applies(&a.body);
    let explain = crate::graphql_norm::explain(rules, lower_bound);
    let (mut d, fired) = diff_explained(&na, &nb, &explain);
    // An oracle amount with trailing zeros, checked on the node after.
    crate::graphql_norm::decimal_zeros_candidates(&mut d, &na);
    // A balance within the f64 tolerance, settled on the node after.
    crate::graphql_norm::balance_candidates(&mut d, &na);
    d.extend(hits);
    d.extend(fired.into_iter().map(hit));
    d
}

/// Ours' GraphQL balance against ours' native one differs by miner skew: live,
/// a re-read in the other order agrees; stored, the gap is 1 to 3 of the chain's coinbase
/// rewards and the node shows the account receiving that many in the record's height window.
pub const NATIVE_SKEW_PATH: &str = "/~graphql-native-miner-skew";
/// The native pair's live re-read still differs (the re-read's values); no
/// allowlist entry, and the referee refuses a stored record that carries it.
pub const NATIVE_REREAD_DIFFERS_PATH: &str = "/~graphql-native-reread-differs";

/// Why a follow page fails the whole fetch: a status other than 200,
/// GraphQL `errors`, no `data` or no root connection. Such a page is never read as a cut page.
pub fn follow_page_fault(status: u16, page: &Value) -> Option<String> {
    if status != 200 {
        return Some(format!("HTTP {status}"));
    }
    if let Some(e) = page
        .get("errors")
        .and_then(Value::as_array)
        .filter(|e| !e.is_empty())
    {
        return Some(format!(
            "errors: {}",
            crate::report::trim_escaped(&Value::Array(e.clone()).to_string(), 300)
        ));
    }
    let Some(d) = page.get("data").filter(|d| !d.is_null()) else {
        return Some("no data".into());
    };
    let root = d.as_object().and_then(|o| {
        o.values()
            .find(|v| v.get("edges").is_some_and(Value::is_array) && v.get("pageInfo").is_some())
    });
    root.is_none().then(|| "no root connection".into())
}

/// A follow page that answered, but not as a page: GraphQL `errors`, no
/// `data`, no root connection or no JSON, at a status that is no transport or server fault
/// (not 5xx, 408 or 429). On ours it is a diff, not an error.
#[derive(Debug)]
pub struct FollowPageFault {
    pub target: String,
    pub page: u32,
    pub status: u16,
    pub why: String,
}

impl std::fmt::Display for FollowPageFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: follow page {} failed: HTTP {}, {}",
            self.target, self.page, self.status, self.why
        )
    }
}

impl std::error::Error for FollowPageFault {}

/// Ours' first page answered, but not as a page: a body that is not JSON, or
/// a 4xx, at a status that is no transport or server fault (not 5xx, 408 or 429). It is a
/// diff, not an error, in the oracle pair, the NOT_SUPPORTED lane and the node lanes;
/// the oracle's first page is not checked this way.
#[derive(Debug)]
pub struct FirstPageFault {
    pub target: String,
    pub status: u16,
    pub why: String,
    /// The body, when it is JSON.
    pub body: Option<Value>,
}

impl std::fmt::Display for FirstPageFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: first page failed: HTTP {}, {}",
            self.target, self.status, self.why
        )
    }
}

impl std::error::Error for FirstPageFault {}

/// One side's merged pages passed [`MERGED_BYTES_CAP`].
#[derive(Debug)]
pub struct MergedBytes {
    pub target: String,
    pub bytes: usize,
    pub pages: u32,
}

impl std::fmt::Display for MergedBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: harness limit: {} bytes in {} pages, past the cap of {MERGED_BYTES_CAP} merged \
             bytes per side",
            self.target, self.bytes, self.pages
        )
    }
}

impl std::error::Error for MergedBytes {}

/// A status at which a follow page that is no page is ours' fault, not the transport's or the
/// server's load (5xx, timeouts and rate limits stay errors).
fn page_fault_is_ours(status: u16) -> bool {
    status < 500 && status != 408 && status != 429
}

/// Ours' first page that answered (status 200, or another status
/// [`page_fault_is_ours`]) with `errors` and no `data`, where the oracle answered without
/// errors, is the first-page fault the fetch path marks: the diff's `/data` and `/errors`
/// entries become one [`FIRST_PAGE_FAULT_PATH`] entry whose `why` is ours' errors' text
/// (the follow-page fault's shape), so KNOWN-GAP P reads it as it reads a fetch fault. Any
/// other difference is kept, and the marker is never explained by itself.
pub fn first_page_error_fault(a: &Value, status: u16, b: &Value, d: &mut Vec<DiffEntry>) {
    let errs = a.get("errors").and_then(Value::as_array);
    let ours_failed = errs.is_some_and(|e| !e.is_empty())
        && a.get("data").is_none_or(Value::is_null)
        && page_fault_is_ours(status);
    let oracle_ok = b
        .get("errors")
        .is_none_or(|e| e.as_array().is_some_and(Vec::is_empty))
        && b.get("data").is_some_and(|x| !x.is_null());
    let ours_part = |p: &str| p == "/data" || p == "/errors" || p.starts_with("/errors/");
    if !ours_failed || !oracle_ok || !d.iter().any(|e| ours_part(&e.path)) {
        return;
    }
    d.retain(|e| !ours_part(&e.path));
    let why = format!(
        "errors: {}",
        Value::Array(errs.cloned().unwrap_or_default())
    );
    d.push(DiffEntry {
        path: FIRST_PAGE_FAULT_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!({"page": 1, "status": status, "why": why})),
        b: None,
    });
}

/// Ours' first-page fault that is a refusal stock makes too: a 4xx whose JSON body has
/// `errors`, every one coded `GRAPHQL_VALIDATION_FAILED`, and no data, for a document that
/// [`crate::stock_schema::stock_violation`] proves invalid against the vendored stock schema
/// and [`crate::stock_schema::own_violation`] against our own (a refused document of one of
/// our extensions is a broken build, though stock refuses it too).
/// Returns the [`STOCK_INVALID_QUERY_PATH`] hit, with ours' messages and the stock rule
/// broken. Any other 4xx, a mixed or missing code, or a document valid against either
/// schema returns `None` (the fault stays [`FIRST_PAGE_FAULT_PATH`]).
pub fn stock_invalid_query(op: &GqlOp, e: &anyhow::Error) -> Option<DiffEntry> {
    let f = e.downcast_ref::<FirstPageFault>()?;
    if !(400..500).contains(&f.status) {
        return None;
    }
    let body = f.body.as_ref()?;
    if body.get("data").is_some_and(|d| !d.is_null()) {
        return None;
    }
    let errs = body.get("errors")?.as_array()?;
    let validation = |e: &Value| {
        e.pointer("/extensions/code")
            .or_else(|| e.get("code"))
            .and_then(Value::as_str)
            == Some("GRAPHQL_VALIDATION_FAILED")
    };
    if errs.is_empty() || !errs.iter().all(validation) {
        return None;
    }
    let stock = crate::stock_schema::stock_violation(&op.query)?;
    crate::stock_schema::own_violation(&op.query)?;
    let ours: Vec<Value> = errs
        .iter()
        .filter_map(|e| e.get("message").cloned())
        .collect();
    Some(DiffEntry {
        path: STOCK_INVALID_QUERY_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!({"page": 1, "status": f.status, "ours": ours, "stock": stock})),
        b: None,
    })
}

/// The diff entry of a fetch that stopped at a first- or follow-page fault of ours or the
/// merged-bytes cap; `ours`: the side is ours (a follow-page fault
/// of the oracle's stays `b-error`; its first page is never a [`FirstPageFault`]).
pub fn fetch_stop_entry(e: &anyhow::Error, ours: bool) -> Option<DiffEntry> {
    let (path, ev) = if let Some(f) = e.downcast_ref::<FollowPageFault>() {
        if !ours {
            return None;
        }
        let ev = json!({"page": f.page, "status": f.status, "why": f.why});
        (FOLLOW_PAGE_FAULT_PATH, ev)
    } else if let Some(f) = e.downcast_ref::<FirstPageFault>() {
        if !ours {
            return None;
        }
        let ev = json!({"page": 1, "status": f.status, "why": f.why});
        (FIRST_PAGE_FAULT_PATH, ev)
    } else if let Some(m) = e.downcast_ref::<MergedBytes>() {
        let ev = json!({"bytes": m.bytes, "pages": m.pages, "cap": MERGED_BYTES_CAP});
        (MERGED_BYTES_PATH, ev)
    } else {
        return None;
    };
    let (a, b) = if ours {
        (Some(ev), None)
    } else {
        (None, Some(ev))
    };
    Some(DiffEntry {
        path: path.into(),
        kind: DiffKind::Changed,
        a,
        b,
    })
}

/// Sends `op` and follows `hasNextPage`/`after` up to `depth` more pages (the root
/// connection's edges are concatenated; the last page's `pageInfo` is kept). A follow page
/// that fails ([`follow_page_fault`]) fails the fetch, as a [`FollowPageFault`] when it
/// answered at a status that is ours' fault; past [`MERGED_BYTES_CAP`] bytes the fetch stops
/// with [`MergedBytes`]. `ours`: the target is ours, whose first page that is no page fails
/// the fetch as a [`FirstPageFault`] (the oracle's keeps the plain parse).
pub async fn fetch_pages(
    t: &Target,
    op: &GqlOp,
    vars: &Map<String, Value>,
    depth: u32,
    ours: bool,
) -> anyhow::Result<Answer> {
    let mut vars = vars.clone();
    let mut ms: Vec<u64> = Vec::new();
    let cap = t.post_json(&body_of(op, &vars)).await?;
    ms.push(cap.ms);
    let mut bytes = cap.body.len();
    if bytes > MERGED_BYTES_CAP {
        let pages = 1;
        let target = t.name.clone();
        return Err(MergedBytes {
            target,
            bytes,
            pages,
        }
        .into());
    }
    let status = cap.status;
    let raw = trim_body(&cap.body);
    // Ours' first page that is not JSON, or a 4xx, at a status that is
    // ours' fault (not 5xx, 408 or 429).
    let parsed = serde_json::from_slice::<Value>(&cap.body);
    if ours && page_fault_is_ours(status) && (parsed.is_err() || (400..500).contains(&status)) {
        let head = crate::report::trim_escaped(&raw, crate::report::SHORT_TRIM);
        let why = match &parsed {
            Err(e) => format!("not JSON: {e}: {head}"),
            Ok(_) => format!("a client error: {head}"),
        };
        let target = t.name.clone();
        return Err(FirstPageFault {
            target,
            status,
            why,
            body: parsed.ok(),
        }
        .into());
    }
    let mut merged: Value = parsed.with_context(|| {
        let head = crate::report::trim_escaped(&raw, crate::report::SHORT_TRIM);
        format!("{}: HTTP {status}, body is not JSON: {head}", t.name)
    })?;
    let can_page = op.has_var("after") && vars.get("first").is_some_and(|f| !f.is_null());
    let mut pages = 1;
    while can_page && pages <= depth && merged.get("data").is_some_and(|d| !d.is_null()) {
        let data = merged.get_mut("data").expect("data");
        if !has_next(data) {
            break;
        }
        let Some(end) = root_connection(data)
            .and_then(|c| c.pointer("/pageInfo/endCursor").and_then(Value::as_str))
            .map(str::to_string)
        else {
            break;
        };
        vars.insert("after".into(), json!(end));
        let c = t.post_json(&body_of(op, &vars)).await?;
        ms.push(c.ms);
        bytes += c.body.len();
        if bytes > MERGED_BYTES_CAP {
            let target = t.name.clone();
            let pages = pages + 1;
            return Err(MergedBytes {
                target,
                bytes,
                pages,
            }
            .into());
        }
        let fault = |why: String| FollowPageFault {
            target: t.name.clone(),
            page: pages + 1,
            status: c.status,
            why,
        };
        let mut next: Value = match serde_json::from_slice(&c.body) {
            Ok(v) => v,
            Err(e) if page_fault_is_ours(c.status) => {
                return Err(fault(format!("not JSON: {e}")).into());
            }
            Err(e) => return Err(anyhow::Error::new(e).context("page is not JSON")),
        };
        if let Some(why) = follow_page_fault(c.status, &next) {
            if page_fault_is_ours(c.status) {
                return Err(fault(why).into());
            }
            anyhow::bail!("{}: follow page {} failed: {why}", t.name, pages + 1);
        }
        let Some(nd) = next.get_mut("data").filter(|d| !d.is_null()) else {
            break;
        };
        let page_info = root_connection(nd).and_then(|c| c.get("pageInfo").cloned());
        let more = root_connection(nd)
            .and_then(|c| c.get_mut("edges"))
            .map(Value::take);
        let (Some(Value::Array(more)), Some(pi)) = (more, page_info) else {
            break;
        };
        let data = merged.get_mut("data").expect("data");
        if let Some(c) = root_connection(data) {
            if let Some(e) = c.get_mut("edges").and_then(Value::as_array_mut) {
                e.extend(more);
            }
            c["pageInfo"] = pi;
        }
        pages += 1;
    }
    // A paged answer is recorded as merged: the diff paths index into it.
    let raw = if pages > 1 {
        trim_body(merged.to_string().as_bytes())
    } else {
        raw
    };
    Ok(Answer {
        body: merged,
        status,
        raw,
        ms,
    })
}

/// Whether a fetch failed on a timeout.
fn timed_out(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)
    })
}

impl Ctx {
    pub(crate) fn gql_count(&self, route: &str, target: &str, ms: &[u64]) {
        let mut s = self.summary.lock().expect("summary");
        for m in ms {
            self.metrics.request(route, target);
            s.request(route, target);
            s.latency(route, target, *m);
        }
    }

    /// [`fetch_pages`] with the request and latency counts of the summary.
    pub async fn gql_fetch(
        &self,
        t: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        depth: u32,
        ours: bool,
    ) -> anyhow::Result<Answer> {
        let mut a = fetch_pages(t, op, vars, depth, ours).await?;
        self.gql_count(&op.route(), &t.name, &a.ms);
        // Ours' per-client throttle (or a peer's, our build): back off and ask again. Still
        // throttled after the last retry, the caller classes it `a-throttled`.
        for (i, ms) in THROTTLE_BACKOFF_MS.iter().enumerate() {
            if !a.throttled() {
                break;
            }
            let pause = throttle_pause(*ms, &t.name, op, vars, i);
            tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
            a = fetch_pages(t, op, vars, depth, ours).await?;
            self.gql_count(&op.route(), &t.name, &a.ms);
        }
        Ok(a)
    }

    /// The outcome of an answer of ours still throttled after [`Ctx::gql_fetch`]'s retries.
    pub(crate) fn gql_a_throttled(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &Target,
        b: &str,
        ans: &Answer,
    ) -> Outcome {
        let (class, what) = if ans.search_busy() {
            (A_SEARCH_BUSY, "ours' search gate refused this client")
        } else {
            (A_THROTTLED, "ours throttled this client")
        };
        self.gql_record(
            op,
            vars,
            a,
            b,
            Some(ans),
            None,
            "",
            Vec::new(),
            class,
            &[],
            Some(format!(
                "{what} after {} retries: not compared",
                THROTTLE_BACKOFF_MS.len()
            )),
        )
    }

    /// Whether the newest posting of `account` on A is at or below `max_height` (an
    /// account whose newest rows are above the oracle's stall height is not comparable).
    async fn account_below(&self, a: &Target, account: &str, max_height: u64) -> bool {
        if let Some(r) = self.gql.acct_ok.lock().expect("acct").get(account) {
            return *r;
        }
        let q = "query($a: String) { transactions(accountName: $a, first: 1) { edges { node { result { ... on TransactionResult { height } } } } } }";
        let body = json!({ "query": q, "variables": { "a": account } });
        let ok = match a.post_json(&body).await {
            Ok(c) => serde_json::from_slice::<Value>(&c.body)
                .ok()
                .and_then(|v| {
                    v.pointer("/data/transactions/edges/0/node/result/height")
                        .and_then(Value::as_u64)
                })
                .is_some_and(|h| h <= max_height),
            Err(_) => false,
        };
        self.gql
            .acct_ok
            .lock()
            .expect("acct")
            .insert(account.to_string(), ok);
        ok
    }

    async fn gql_sample(&self) -> anyhow::Result<Option<Sample>> {
        let mut g = self.gql.sampler.lock().await;
        if g.is_none() {
            let cap = self
                .cfg
                .targets
                .values()
                .filter(|t| t.kind == TargetKind::GraphqlOracle)
                .filter_map(|t| t.max_height)
                .min();
            let gen = RandomGen::new(
                self.node.clone(),
                self.graph.clone(),
                self.tips.clone(),
                self.cfg.min_depth,
            );
            *g = Some(Sampler::new(gen, cap));
        }
        g.as_mut().expect("sampler").next().await
    }

    fn gql_vars(&self, op: &GqlOp, s: &Sample) -> Option<Map<String, Value>> {
        let mut rng = self.gql.rng.lock().expect("rng");
        vars_for(op, s, &mut rng)
    }

    /// The (pair index, operation) combinations the configured pairs can compare.
    pub fn gql_jobs(&self) -> Vec<(usize, Arc<GqlOp>)> {
        let mut jobs: Vec<(usize, Arc<GqlOp>)> = Vec::new();
        for (pi, (a, b)) in self.cfg.pairs.iter().enumerate() {
            let (Some(ta), bk) = (self.targets.get(a), self.targets.get(b).map(|t| t.kind)) else {
                continue;
            };
            if ta.kind != TargetKind::KdaIndexerGraphql {
                continue;
            }
            for op in &self.gql.ops {
                let fit = matches!(
                    (b.as_str(), bk, op.kind),
                    (
                        _,
                        Some(TargetKind::GraphqlOracle),
                        OpKind::Oracle | OpKind::NotSupported | OpKind::Pact
                    ) | (
                        "node",
                        _,
                        OpKind::NodeTx | OpKind::NodeBlock | OpKind::NodeBalance
                    ) | (_, Some(TargetKind::KdaIndexerNative), OpKind::NodeBalance)
                );
                if fit {
                    jobs.push((pi, op.clone()));
                }
            }
        }
        jobs
    }

    /// The jobs of one lane: the oracle pairs (`oracle`), or the node and native pairs, which
    /// run in their own loop so the oracle limiter does not pace them (cadence).
    pub(crate) fn lane_jobs(&self, oracle: bool) -> Vec<(usize, Arc<GqlOp>)> {
        self.gql_jobs()
            .into_iter()
            .filter(|(pi, _)| {
                let b = &self.cfg.pairs[*pi].1;
                let is_oracle = self
                    .targets
                    .get(b)
                    .is_some_and(|t| t.kind == TargetKind::GraphqlOracle);
                is_oracle == oracle
            })
            .collect()
    }

    /// One compare round of a lane: the next (pair, operation) in turn, with a fresh sample.
    /// A draw without usable variables, or with an account newer than the oracle's ceiling,
    /// is redrawn up to `graphql.redraws` times for the same operation (no oracle request is
    /// made for a skipped draw).
    pub async fn gql_step(&self, oracle_lane: bool) -> anyhow::Result<()> {
        let jobs = self.lane_jobs(oracle_lane);
        if jobs.is_empty() {
            tokio::time::sleep(Duration::from_secs(1)).await;
            return Ok(());
        }
        let cursor = if oracle_lane {
            &self.gql.cursor
        } else {
            &self.gql.node_cursor
        };
        let i = cursor.fetch_add(1, Ordering::Relaxed) % jobs.len();
        let (pi, op) = &jobs[i];
        let (a, b) = &self.cfg.pairs[*pi];
        let ta = &self.targets[a];
        let tb = self.targets.get(b);
        if tb.is_some_and(|t| t.kind == TargetKind::GraphqlOracle) && self.gql.oracle_paused() {
            tokio::time::sleep(Duration::from_secs(5)).await;
            return Ok(());
        }
        let route = op.route();
        let max = tb
            .and_then(|t| self.cfg.targets.get(&t.name))
            .and_then(|t| t.max_height)
            .unwrap_or(u64::MAX);
        let mut draws = 0;
        let (sample, vars) = loop {
            draws += 1;
            let Some(sample) = self.gql_sample().await? else {
                self.count_class("graphql", "gen-error");
                return Ok(());
            };
            let skip = match self.gql_vars(op, &sample) {
                None => "skipped-vars",
                Some(vars) => {
                    let acct = vars.get("accountName").and_then(Value::as_str);
                    let newer = match (op.kind, tb, acct) {
                        (OpKind::Oracle, Some(_), Some(acct)) => {
                            !self.account_below(ta, acct, max).await
                        }
                        _ => false,
                    };
                    if !newer {
                        break (sample, vars);
                    }
                    "skipped-account-newer"
                }
            };
            self.count_class(&route, skip);
            if draws > self.cfg.graphql.redraws {
                return Ok(());
            }
        };
        let o = match (op.kind, tb) {
            (OpKind::NotSupported, _) => self.gql_not_supported(ta, op, &vars).await,
            (OpKind::Pact, Some(tb)) => self.gql_pact(ta, tb, op, &vars).await,
            (OpKind::Oracle, Some(tb)) => self.gql_vs_oracle(ta, tb, op, &vars, max).await,
            (OpKind::NodeTx, None) => self.gql_node_tx(ta, op, &vars, &sample).await,
            (OpKind::NodeBlock, None) => self.gql_node_block(ta, op, &vars, &sample).await,
            (OpKind::NodeBalance, None) => self.gql_node_balance(ta, op, &vars, &sample).await,
            (OpKind::NodeBalance, Some(tb)) => self.gql_native_balance(ta, tb, op, &vars).await,
            _ => return Ok(()),
        };
        let pair_b = b.as_str();
        {
            let mut s = self.summary.lock().expect("summary");
            s.pair(&route, a, pair_b, &o.class);
            if let Some(rec) = &o.record {
                s.record_hits(rec, &self.allow);
                if crate::run::replica_referee::unexplained_class(&rec.class) {
                    s.unexplained(&route, &rec.diff);
                }
            }
        }
        self.count_class(&route, &o.class);
        if let Some(rec) = &o.record {
            if let Err(e) = self.log.append(rec) {
                tracing::warn!(error = %e, "diff log append");
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn gql_record(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &Target,
        b_name: &str,
        a_ans: Option<&Answer>,
        b_status: Option<u16>,
        b_body: &str,
        diff: Vec<DiffEntry>,
        class: &str,
        allowlisted: &[String],
        note: Option<String>,
    ) -> Outcome {
        let rec = DiffRecord {
            ts: iso_secs(now_secs()),
            route: op.route(),
            request: format!("{} {}", op.stem, Value::Object(vars.clone())),
            a_target: a.name.clone(),
            b_target: b_name.to_string(),
            a_status: a_ans.map(|x| x.status),
            b_status,
            a_body_trimmed: a_ans.map(|x| x.raw.clone()).unwrap_or_default(),
            b_body_trimmed: trim_body(b_body.as_bytes()),
            diff,
            class: class.to_string(),
            allowlisted: (!allowlisted.is_empty()).then(|| allowlisted.join(",")),
            known_gap: None,
            curl: format!("{} ; {}", curl_of(op, vars, "A"), curl_of(op, vars, "B")),
            note,
            body_cap: None,
            a_pages: a_ans.map(|x| x.ms.len()),
            a_tip_height: None,
            a_lowest_height: None,
        };
        Outcome {
            allowlist_ids: allowlisted.to_vec(),
            class: class.to_string(),
            record: Some(rec),
        }
    }

    pub(crate) fn gql_a_error(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &Target,
        b: &str,
        msg: &str,
    ) -> Outcome {
        self.gql_record(
            op,
            vars,
            a,
            b,
            None,
            None,
            "",
            Vec::new(),
            "a-error",
            &[],
            Some(msg.into()),
        )
    }

    /// Ours answered a server error `a`. The allowlisted hit [`STOCK_COMPLEXITY_PATH`] when it
    /// is stock's complexity refusal ([`Answer::complexity_refusal`]) and right: the checker
    /// prices the document with its variables ([`crate::stock_cost`]) above stock's limit, and
    /// the other side `b`, where there is one that answered, refuses it the same way. Else
    /// `Err` with why, for the caller's `a-error`. Nothing was compared, so the hourly check
    /// counts the hit as `refused-as-stock`, outside its coverage floors.
    pub(crate) fn gql_refused_as_stock(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        a: &Answer,
        b: Option<&Answer>,
    ) -> Result<Outcome, String> {
        if !a.complexity_refusal() {
            return Err(format!("HTTP {}", a.status));
        }
        let max = crate::stock_cost::MAX;
        let cost = match crate::stock_cost::stock_cost(op, vars) {
            Some(c) if c > max => c,
            Some(c) => {
                return Err(format!(
                    "HTTP {}: refused as too complex, but the document costs {c} (limit {max})",
                    a.status
                ))
            }
            None => {
                return Err(format!(
                    "HTTP {}: refused as too complex, but stock's cost of the document cannot be \
                     told",
                    a.status
                ))
            }
        };
        if let Some(b) = b.filter(|b| !b.complexity_refusal()) {
            return Err(format!(
                "HTTP {}: refused as too complex (cost {cost}, limit {max}), but {b_name} \
                 answered HTTP {} without that refusal",
                a.status, b.status
            ));
        }
        let other = if b.is_some() {
            "refused it the same way"
        } else {
            "gave no answer to hold against it"
        };
        Ok(self.gql_one_entry(
            STOCK_COMPLEXITY_PATH,
            op,
            vars,
            ta,
            b_name,
            a,
            b.map(|b| b.status),
            b.map_or("", |b| b.raw.as_str()),
            format!(
                "refused as stock refuses it: the document costs {cost}, over the limit {max}; \
                 {b_name} {other}; not compared"
            ),
        ))
    }

    /// Ours answered a server error on a stock pair (`gql_vs_oracle`, `gql_pact`). Stock is
    /// asked only when ours' answer is a complexity refusal the checker's cost confirms. Stock
    /// answering anything else contradicts it (`a-error`); stock not answering (a transport
    /// error, or a body that is not JSON) says nothing, and the cost stands alone.
    async fn gql_a_5xx_vs_stock(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &Answer,
    ) -> Outcome {
        let alone = match self.gql_refused_as_stock(op, vars, ta, &tb.name, a, None) {
            Ok(o) => o,
            Err(why) => return self.gql_a_error(op, vars, ta, &tb.name, &why),
        };
        match self.gql_fetch(tb, op, vars, 0, false).await {
            Ok(b) => {
                self.gql.note_oracle(false);
                self.gql_refused_as_stock(op, vars, ta, &tb.name, a, Some(&b))
                    .unwrap_or_else(|why| self.gql_a_error(op, vars, ta, &tb.name, &why))
            }
            // Stock answered more than the harness reads: it did not refuse.
            Err(e) if fetch_stop_entry(&e, false).is_some() => {
                self.gql.note_oracle(false);
                self.gql_a_error(op, vars, ta, &tb.name, &format!("stock served it: {e:#}"))
            }
            Err(e) => {
                self.gql.note_oracle(timed_out(&e));
                alone
            }
        }
    }

    /// GraphQL vs the reference server (oracle) at heights up to `max`.
    pub(crate) async fn gql_vs_oracle(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        max: u64,
    ) -> Outcome {
        // The bounded-list set compare: a root list of one block or one tx is paged to its end (at
        // most `MAX_PAGES` pages per side, each at its own target's rate).
        let root_scoped = crate::graphql_scope::root_scoped(&op.roots, vars);
        let depth = if root_scoped {
            self.cfg
                .follow_depth
                .max(crate::graphql_scope::MAX_PAGES as u32 - 1)
        } else {
            self.cfg.follow_depth
        };
        let mut a = match self.gql_fetch(ta, op, vars, depth, true).await {
            Ok(a) => a,
            // A follow-page fault of ours, or the merged-bytes cap, is
            // a diff; transport errors, timeouts and 5xx stay `a-error`.
            Err(e) => match fetch_stop_entry(&e, true) {
                Some(d) => return self.gql_fetch_stop(op, vars, ta, &tb.name, None, d, &e),
                None => return self.gql_a_error(op, vars, ta, &tb.name, &format!("{e:#}")),
            },
        };
        if a.status >= 500 {
            return self.gql_a_5xx_vs_stock(ta, tb, op, vars, &a).await;
        }
        if a.throttled() {
            return self.gql_a_throttled(op, vars, ta, &tb.name, &a);
        }
        let mut b = match self.gql_fetch(tb, op, vars, depth, false).await {
            Ok(b) => {
                self.gql.note_oracle(false);
                b
            }
            Err(e) if fetch_stop_entry(&e, false).is_some() => {
                self.gql.note_oracle(false);
                let d = fetch_stop_entry(&e, false).expect("entry");
                return self.gql_fetch_stop(op, vars, ta, &tb.name, Some(&a), d, &e);
            }
            Err(e) => {
                self.gql.note_oracle(timed_out(&e));
                // The oracle did not answer (transport error, timeout, or a 5xx that is not
                // JSON): `b-error` (the hourly check's stock-unavailable) only where ours
                // answered well, as for `oracle-fault` below; else the visible diff.
                if !answered_well(&a, op) {
                    return self.gql_oracle_fault_unchecked(
                        op,
                        vars,
                        ta,
                        &tb.name,
                        &a,
                        None,
                        "",
                        format!("oracle did not answer ({e:#}); ours did not answer well"),
                    );
                }
                return self.gql_record(
                    op,
                    vars,
                    ta,
                    &tb.name,
                    Some(&a),
                    None,
                    "",
                    Vec::new(),
                    "b-error",
                    &[],
                    Some(format!("{e:#}")),
                );
            }
        };
        // Oracle server faults with no data are its own, not a compare. Class
        // `oracle-fault` (shown in errB; the hourly check's stock-unavailable, never equal):
        // a node pair that covers the operation stands in for it at the gate. Only where the
        // oracle gave no data ([`oracle_gave_no_data`]): a partial answer, some data beside an
        // `INTERNAL_SERVER_ERROR`, is compared as usual. And only where ours answered well
        // ([`answered_well`]): ours failing too, or answering errors, no data or a missing
        // root, is the visible diff `/~oracle-fault-ours-unchecked`, which no allowlist entry
        // explains, so the fault never hides ours' own answer.
        if (b.status >= 500 || b.error_codes().iter().any(|c| c == "INTERNAL_SERVER_ERROR"))
            && oracle_gave_no_data(&b)
        {
            // A malformed hash argument both sides refuse (ours with BAD_USER_INPUT): the
            // visible hit /~graphql-malformed-input (allowlist
            // `graphql-malformed-input-both-refuse`), checked locally on the argument.
            if malformed_input_both_refuse(&a, &b, op, vars) {
                return self.gql_one_entry(
                    MALFORMED_INPUT_PATH,
                    op,
                    vars,
                    ta,
                    &tb.name,
                    &a,
                    Some(b.status),
                    &b.raw,
                    "malformed hash argument; ours BAD_USER_INPUT, oracle server error".into(),
                );
            }
            // A well-formed block hash both sides found nothing for (ours `block: null` with no
            // error, the oracle a server error): the visible hit /~graphql-unknown-block-hash
            // (allowlist `graphql-unknown-block-hash`) only when the node's header-by-hash
            // route answers 404 on every chain. A chain that holds it, or any failed read,
            // is the unchecked diff: ours' null is then not shown right.
            if let Some(hash) = unknown_block_candidate(&a, &b, op, vars) {
                let mut st = crate::graphql_window::Reads::default();
                let (path, note) = match self.node_lacks_block(ta, &hash, &mut st).await {
                    Ok(why) => (
                        UNKNOWN_BLOCK_HASH_PATH,
                        format!(
                            "block hash no chain holds: ours block null, oracle server error, \
                             {why}"
                        ),
                    ),
                    Err(w) => (
                        ORACLE_FAULT_OURS_UNCHECKED_PATH,
                        format!(
                            "oracle server error; ours answered block null; not settled on \
                             the node: {w}"
                        ),
                    ),
                };
                return self.gql_one_entry(
                    path,
                    op,
                    vars,
                    ta,
                    &tb.name,
                    &a,
                    Some(b.status),
                    &b.raw,
                    note,
                );
            }
            // Ours answering anything else to a malformed hash argument is never the oracle's
            // fault alone: another error, or data for a key no block or tx can have. That is
            // checked per root: any root with a malformed hash argument that ours answers with
            // non-null data, whatever the operation's other roots.
            let data_for_malformed = malformed_hash_root_keys(op, vars).iter().any(|k| {
                a.body
                    .get("data")
                    .and_then(|d| d.get(k))
                    .is_some_and(|v| !v.is_null())
            });
            if !answered_well(&a, op) || data_for_malformed {
                let note = if data_for_malformed {
                    "oracle server error; ours answered data for a malformed hash argument"
                } else {
                    "oracle server error; ours did not answer well"
                };
                return self.gql_oracle_fault_unchecked(
                    op,
                    vars,
                    ta,
                    &tb.name,
                    &a,
                    Some(b.status),
                    &b.raw,
                    note.into(),
                );
            }
            return self.gql_record(
                op,
                vars,
                ta,
                &tb.name,
                Some(&a),
                Some(b.status),
                &b.raw,
                Vec::new(),
                "oracle-fault",
                &[],
                Some("oracle server error".into()),
            );
        }
        let (d, note) = self
            .gql_rules(ta, H6::Live(tb), op, vars, &mut a, &mut b, max)
            .await;
        self.gql_classify(op, vars, ta, &tb.name, &a, b.status, &b.raw, d, note)
    }

    /// The oracle did not answer, or answered a server fault with no data, and ours did not
    /// answer well either: the one entry `/~oracle-fault-ours-unchecked`, which no allowlist
    /// entry matches, so the record stays a visible diff.
    #[allow(clippy::too_many_arguments)]
    fn gql_oracle_fault_unchecked(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        a: &Answer,
        b_status: Option<u16>,
        b_raw: &str,
        note: String,
    ) -> Outcome {
        self.gql_one_entry(
            ORACLE_FAULT_OURS_UNCHECKED_PATH,
            op,
            vars,
            ta,
            b_name,
            a,
            b_status,
            b_raw,
            note,
        )
    }

    /// A record of the one entry `path` (ours' and the oracle's statuses), classified by the
    /// allowlist.
    #[allow(clippy::too_many_arguments)]
    fn gql_one_entry(
        &self,
        path: &str,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        a: &Answer,
        b_status: Option<u16>,
        b_raw: &str,
        note: String,
    ) -> Outcome {
        let d = vec![DiffEntry {
            path: path.into(),
            kind: DiffKind::Changed,
            a: Some(json!(a.status)),
            b: Some(json!(b_status)),
        }];
        let c = self
            .allow
            .classify_known(&RouteKind::Other, &Self::gql_request(op, vars), &[], &d);
        let (class, _) = c.class(&d);
        let ids = c.ids.clone();
        let o = self.gql_record(
            op,
            vars,
            ta,
            b_name,
            Some(a),
            b_status,
            b_raw,
            d,
            class,
            &ids,
            Some(note),
        );
        Self::with_known_gap(o, &c)
    }

    /// A fetch that stopped at a follow-page fault of ours or the merged-bytes cap:
    /// a record with its one entry, which no allowlist entry matches.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn gql_fetch_stop(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        a: Option<&Answer>,
        entry: DiffEntry,
        e: &anyhow::Error,
    ) -> Outcome {
        // A client document stock refuses too is that hit, not ours' fault.
        let entry = stock_invalid_query(op, e).unwrap_or(entry);
        let d = vec![entry];
        let c = self
            .allow
            .classify_known(&RouteKind::Other, &Self::gql_request(op, vars), &[], &d);
        let (class, _) = c.class(&d);
        let ids = c.ids.clone();
        let note = Some(format!("{e:#}"));
        let o = self.gql_record(op, vars, ta, b_name, a, None, "", d, class, &ids, note);
        Self::with_known_gap(o, &c)
    }

    /// Every rule on an oracle pair's two answers after the fetch, in one place for the live
    /// compare and `kda-compare referee`: the row rules, the harness-limit rule
    /// (live, or the stored record's the harness-limit rule entries), then [`Ctx::gql_settle_op`]
    /// with the document. Returns the diff entries to classify and the window referee's note.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn gql_rules(
        &self,
        ta: &Target,
        h6: H6<'_>,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        max: u64,
    ) -> (Vec<DiffEntry>, Option<String>) {
        let mut st = crate::graphql_window::Reads::default();
        self.gql_rules_st(ta, h6, op, vars, a, b, max, &mut st)
            .await
    }

    /// [`Ctx::gql_rules`] on the compare's reads `st` (the referee's count
    /// walk takes the same reads).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn gql_rules_st(
        &self,
        ta: &Target,
        h6: H6<'_>,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        max: u64,
        st: &mut crate::graphql_window::Reads,
    ) -> (Vec<DiffEntry>, Option<String>) {
        let root_scoped = crate::graphql_scope::root_scoped(&op.roots, vars);
        // Stock's orphan rows shifting a one-height `blocksFromHeight` page, proven on the
        // node first (allowlist `graphql-orphan-page-shift`): the row rules then see no copies.
        // Live, a shifted row the node's header cannot prove is read from stock (B) alone.
        let shift_tb = match &h6 {
            H6::Live(tb) => Some(*tb),
            H6::Stored(_) => None,
        };
        let orphan_shift = self
            .gql_orphan_page_shift(shift_tb, op, vars, a, b, st)
            .await;
        // Ours' resolved keyset reference against stock's guard under a `KeysetGuard`
        // fragment, proven on the node (allowlist `graphql-keysetref-guard`).
        let keysetref = self.gql_keysetref_guard(op, vars, a, b).await;
        let mut row_hits = self.gql_row_rules(ta, vars, a, b).await;
        // The oracle's copies of a chain row ours lists once.
        let (chain_dupes, cap_note) = self.gql_oracle_chain_dupes(ta, a, b).await;
        if chain_dupes {
            row_hits.push(crate::graphql_norm::ORACLE_CHAIN_DUPES_PATH);
        }
        let live_tb = match &h6 {
            H6::Live(tb) => Some(*tb),
            H6::Stored(_) => None,
        };
        let h6 = match h6 {
            H6::Live(tb) => {
                let (finished, entries) = self.gql_finish_lists(op, vars, ta, tb, a, b).await;
                if finished > 0 {
                    row_hits.push(crate::graphql_scope::SCOPED_FINISHED_PATH);
                }
                entries
            }
            // The compare's own unfinished entry (no `b`) is made again from
            // the stored bodies, so only the harness-limit rule's list reads' entries are carried.
            H6::Stored(diff) => diff
                .iter()
                .filter(|e| crate::graphql_scope::is_h6_entry(&e.path))
                .filter(|e| !(e.path == crate::graphql_scope::UNFINISHED_PATH && e.b.is_none()))
                .cloned()
                .collect(),
        };
        // Stored, a root-scoped list gets N's arm (the harness-limit rule does not finish it
        // again).
        let n_hit = if live_tb.is_none() && root_scoped {
            self.gql_n_stored(ta, op, vars, a, b, st).await
        } else {
            None
        };
        // The window referee and the diff.
        // One compare, one node read cap: the count walk shares the window referee's reads.
        let (mut d, mut note) = self
            .gql_settle_op_st(ta, Some(op), vars, a, b, max, root_scoped, st)
            .await;
        note = note.or(cap_note);
        // The oracle's count 1 on a one-block coinbase list, against the node's block.
        self.gql_coinbase_count_one(op, vars, &mut d, &mut note, st)
            .await;
        // Ours' all-history count above stock's, within the pinned missing-blocks gap.
        self.gql_missing_blocks(op, vars, &mut d, &mut note);
        d.extend(h6);
        d.extend(n_hit);
        d.extend(orphan_shift);
        d.extend(keysetref);
        d.extend(row_hits.into_iter().map(|p| DiffEntry {
            path: p.into(),
            kind: DiffKind::Changed,
            a: None,
            b: None,
        }));
        // Live, both lists are walked to the end (the referee walks ours
        // bounded).
        if let Some(tb) = live_tb {
            self.gql_count_walk(ta, tb, op, vars, &mut d, &mut note, max, u64::MAX, st)
                .await;
        }
        // Ours' first page answered with errors and no data.
        first_page_error_fault(&a.body, a.status, &b.body, &mut d);
        (d, note)
    }

    /// The refereed rules on an oracle pair's two answers after the fetch and the
    /// row rules: the orderIndex check (`Transfer.orderIndex`), the `payload.data` matcher, the
    /// window referee and the diff with the ruled matchers (the
    /// creationTime-fraction rule among them). Returns the diff entries and the window referee's
    /// note. Without the document: the tests' entry point; the live compare and `kda-compare
    /// referee` go through [`Ctx::gql_rules`].
    #[cfg(test)]
    pub(crate) async fn gql_settle(
        &self,
        ta: &Target,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        max: u64,
        root_scoped: bool,
    ) -> (Vec<DiffEntry>, Option<String>) {
        self.gql_settle_op(ta, None, vars, a, b, max, root_scoped)
            .await
    }

    /// [`Ctx::gql_settle`] with the operation's document, which the window referee needs for our
    /// longer read and the filter's variables. Without it an oracle-only
    /// row at our boundary height is not excused. The orderIndex check, the `payload.data` matcher
    /// and the window referee share one node read cap.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn gql_settle_op(
        &self,
        ta: &Target,
        op: Option<&GqlOp>,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        max: u64,
        root_scoped: bool,
    ) -> (Vec<DiffEntry>, Option<String>) {
        let mut st = crate::graphql_window::Reads::default();
        self.gql_settle_op_st(ta, op, vars, a, b, max, root_scoped, &mut st)
            .await
    }

    /// [`Ctx::gql_settle_op`] on the compare's reads `st`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn gql_settle_op_st(
        &self,
        ta: &Target,
        op: Option<&GqlOp>,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        max: u64,
        root_scoped: bool,
        st: &mut crate::graphql_window::Reads,
    ) -> (Vec<DiffEntry>, Option<String>) {
        // The orderIndex check first: the oracle's transfer rows take the node's indexes, so the
        // window referee matches them.
        let mut h8: Vec<DiffEntry> = self
            .gql_transfer_order(ta, a, b, st)
            .await
            .into_iter()
            .collect();
        // (the orderIndex check in the window referee): the window referee's window pass takes the
        // orderIndex check's mapping for every oracle row, not only the keys the first pass read;
        // rows mapped already are held and not read.
        h8.extend(self.gql_transfer_order_keys(ta, a, b, st, usize::MAX).await);
        let data = self.gql_payload_data(vars, a, b, st).await;
        // The orderIndex check on nested transfer lists; J, K, L: tx fields against the node's
        // command.
        let nested = self.gql_nested_transfer_order(vars, a, b, st).await;
        let cmd_fields = self.gql_node_cmd_fields(vars, a, b, st).await;
        let (h7, note) = self
            .gql_window_referee(ta, op, vars, a, b, max, root_scoped, st)
            .await;
        let mut d = compare_answers_with(
            a,
            b,
            max,
            self.cfg.graphql.total_count_cap,
            &self.cfg.graphql.field_rules,
            root_scoped,
        );
        // Ours' amount text against the node's TRANSFER event.
        self.gql_decimal_zeros(&mut d, vars, &a.body, st).await;
        // A balance difference within the f64 tolerance: ours exact against the node.
        self.gql_balance_exact(ta, op, &mut d, vars, st).await;
        // Cut nested lists by prefix, ours' rows against the node's payload.
        self.gql_h6_prefix(&mut d, st).await;
        d.extend(h8);
        d.extend(data);
        d.extend(nested);
        d.extend(cmd_fields);
        d.extend(h7);
        (d, note)
    }

    /// The bounded-list set compare and the harness-limit rule: the nested block and tx lists of an
    /// oracle pair whose page is cut on either side are read to their end on both sides (the
    /// harness's own list query, at each target's own rate, at most `MAX_PAGES` pages per list and
    /// `list_page_budget` pages per side and compare) and stand in for the page when each
    /// side's page is a part of its own full list and no row key comes twice; the full sets
    /// then compare with their `totalCount`. A list not finished is left as it was (its
    /// diff stays). Returns how many lists were finished, and the harness-limit rule's entries for
    /// the cut lists it did not finish: the budget, `MAX_PAGES`, or any other reason.
    pub(crate) async fn gql_finish_lists(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        tb: &Target,
        a: &mut Answer,
        b: &mut Answer,
    ) -> (usize, Vec<DiffEntry>) {
        use crate::graphql_scope::{
            finish_ok, hash_query, is_cut, list_query, put_hashes, scoped_lists, take_hashes,
            HARNESS_LIMIT_PATH, MAX_PAGES, MAX_PAGES_PATH, PAGE_SIZE, UNFINISHED_PATH,
        };
        // A cut list under a root block list that selects no hash: one read of the root's
        // block hashes per side, put in for the lists' parents and taken out after.
        let unknown = |v: &Value| {
            scoped_lists(v).into_iter().find_map(|l| {
                let cut = v.pointer(&l.pointer).is_some_and(is_cut);
                (cut && l.parent.is_none() && l.doc_path.len() == 4).then(|| l.doc_path[0].clone())
            })
        };
        let mut put: [Vec<String>; 2] = Default::default();
        if let Some(root) = unknown(&a.body).or_else(|| unknown(&b.body)) {
            if let Some(q) = hash_query(&op.query, &root) {
                let vars = Value::Object(vars.clone());
                if let (Some(ha), Some(hb)) = (
                    self.gql_read(ta, &q, vars.clone()).await,
                    self.gql_read(tb, &q, vars).await,
                ) {
                    let wrap = |d: Value| json!({ "data": d });
                    put = [
                        put_hashes(&mut a.body, &root, &wrap(ha)),
                        put_hashes(&mut b.body, &root, &wrap(hb)),
                    ];
                }
            }
        }
        let (la, lb) = (scoped_lists(&a.body), scoped_lists(&b.body));
        let mut budget = [self.cfg.graphql.list_page_budget; 2];
        // Each side's nested page bytes, against MERGED_BYTES_CAP.
        let mut bytes = [0usize; 2];
        let mut heavy = Vec::new();
        let (mut done, mut limited, mut long) = (0, Vec::new(), Vec::new());
        // A cut list left unfinished, per side, with why.
        let mut unfinished: [Vec<Value>; 2] = Default::default();
        for l in la.iter().filter(|l| lb.contains(l)) {
            let (Some(ca), Some(cb)) = (a.body.pointer(&l.pointer), b.body.pointer(&l.pointer))
            else {
                continue;
            };
            if !is_cut(ca) && !is_cut(cb) {
                continue;
            }
            let Some((q, vars, at)) = list_query(&op.query, l) else {
                unfinished[0].push(json!({"list": l.pointer,
                    "why": "the selection cannot be re-issued alone"}));
                continue;
            };
            let total = |c: &Value| c.get("totalCount").and_then(Value::as_u64);
            let (ta_total, tb_total) = (total(ca), total(cb));
            // The one-page retry is the oracle's only (its `Block.events`); a
            // cursor-page failure of ours leaves the list unfinished.
            let fa = self
                .gql_read_list(
                    ta,
                    &q,
                    &vars,
                    at,
                    (&mut budget[0], &mut bytes[0]),
                    ta_total,
                    false,
                )
                .await;
            let fb = match &fa {
                Ok(_) => {
                    self.gql_read_list(
                        tb,
                        &q,
                        &vars,
                        at,
                        (&mut budget[1], &mut bytes[1]),
                        tb_total,
                        true,
                    )
                    .await
                }
                Err(e) => Err(*e),
            };
            let (fa, fb) = match (fa, fb) {
                (Ok(fa), Ok(fb)) => (fa, fb),
                (Err(ListStop::Bytes), _) | (_, Err(ListStop::Bytes)) => {
                    heavy.push(json!(l.pointer));
                    continue;
                }
                (Err(ListStop::Budget), _) | (_, Err(ListStop::Budget)) => {
                    limited.push(json!(l.pointer));
                    continue;
                }
                (Err(ListStop::MaxPages), _) | (_, Err(ListStop::MaxPages)) => {
                    long.push(json!(l.pointer));
                    continue;
                }
                (Err(ListStop::Failed(why)), _) => {
                    unfinished[0].push(json!({"list": l.pointer, "why": why}));
                    continue;
                }
                (_, Err(ListStop::Failed(why))) => {
                    unfinished[1].push(json!({"list": l.pointer, "why": why}));
                    continue;
                }
            };
            // Unequal lengths are not a reason to leave the cut pages: the full sets (and each
            // side's totalCount) then compare, so a row one side lacks shows as a diff.
            let (oka, okb) = (finish_ok(ca, &fa), finish_ok(cb, &fb));
            if !oka || !okb {
                let why = json!({"list": l.pointer,
                    "why": "the page is not a part of that side's full list"});
                unfinished[usize::from(oka)].push(why);
                continue;
            }
            for (ans, full) in [(&mut *a, fa), (&mut *b, fb)] {
                if let Some(c) = ans.body.pointer_mut(&l.pointer) {
                    c["edges"] = Value::Array(full);
                }
            }
            done += 1;
        }
        take_hashes(&mut a.body, &put[0]);
        take_hashes(&mut b.body, &put[1]);
        // The record shows the finished lists: the diff paths index into them.
        if done > 0 {
            for ans in [&mut *a, &mut *b] {
                ans.raw = trim_body(ans.body.to_string().as_bytes());
            }
        }
        let mut out = Vec::new();
        if !limited.is_empty() {
            tracing::warn!(
                op = %op.stem,
                lists = limited.len(),
                budget = self.cfg.graphql.list_page_budget,
                "harness limit: cut nested lists left unread (list_page_budget)"
            );
            out.push(DiffEntry {
                path: HARNESS_LIMIT_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({"budget": self.cfg.graphql.list_page_budget,
                    "left_a": budget[0], "left_b": budget[1]})),
                b: Some(json!({"lists": limited})),
            });
        }
        if !heavy.is_empty() {
            tracing::warn!(op = %op.stem, lists = heavy.len(),
                "harness limit: cut nested lists past the merged-bytes cap");
            out.push(DiffEntry {
                path: MERGED_BYTES_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({"bytes_a": bytes[0], "bytes_b": bytes[1],
                    "cap": MERGED_BYTES_CAP})),
                b: Some(json!({"lists": heavy})),
            });
        }
        if !long.is_empty() {
            tracing::warn!(op = %op.stem, lists = long.len(),
                "harness limit: cut nested lists past MAX_PAGES pages");
            out.push(DiffEntry {
                path: MAX_PAGES_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({"maxPages": MAX_PAGES, "pageSize": PAGE_SIZE})),
                b: Some(json!({"lists": long})),
            });
        }
        if unfinished.iter().any(|u| !u.is_empty()) {
            let [ua, ub] = unfinished;
            out.push(DiffEntry {
                path: UNFINISHED_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({ "lists": ua })),
                b: Some(json!({ "lists": ub })),
            });
        }
        (done, out)
    }

    /// One side's whole nested list through the harness's list query (`at`: the list in its
    /// answer), as edges `{node}`. Each page takes one from `budget`. Fails on any error or a
    /// row key (the query's key alias) missing or seen twice; past `MAX_PAGES` pages it is a
    /// harness limit. With `retry` (the oracle's side only), a
    /// failure on a cursor page (any page after the first) is retried once in one page of
    /// `first` = `total` (that side's `totalCount`), with the same key checks; a `total` above
    /// `MAX_PAGES` × `PAGE_SIZE` is a harness limit.
    #[allow(clippy::too_many_arguments)]
    async fn gql_read_list(
        &self,
        t: &Target,
        query: &str,
        vars: &Value,
        at: &str,
        (budget, bytes): (&mut usize, &mut usize),
        total: Option<u64>,
        retry: bool,
    ) -> Result<Vec<Value>, ListStop> {
        use crate::graphql_scope::{one_page, MAX_PAGES, PAGE_SIZE};
        let mut v = vars.clone();
        let mut out = Vec::new();
        let mut keys = std::collections::HashSet::new();
        for page in 0..MAX_PAGES {
            match self
                .gql_list_page(
                    t,
                    query,
                    &v,
                    at,
                    (&mut *budget, &mut *bytes),
                    &mut keys,
                    &mut out,
                )
                .await
            {
                Ok(None) => return Ok(out),
                Ok(Some(after)) => v["after"] = after,
                Err(ListStop::Failed(why)) if retry && page > 0 => {
                    let Some(n) = total.filter(|n| *n > 0) else {
                        return Err(ListStop::Failed(why));
                    };
                    if n > (MAX_PAGES as u64) * u64::from(PAGE_SIZE) {
                        return Err(ListStop::MaxPages);
                    }
                    let (mut keys, mut out) = (std::collections::HashSet::new(), Vec::new());
                    let q = one_page(query, n);
                    return match self
                        .gql_list_page(t, &q, vars, at, (budget, bytes), &mut keys, &mut out)
                        .await?
                    {
                        None => Ok(out),
                        Some(_) => {
                            Err(ListStop::Failed("the one-page retry still has a next page"))
                        }
                    };
                }
                Err(e) => return Err(e),
            }
        }
        Err(ListStop::MaxPages)
    }

    /// One page of [`Ctx::gql_read_list`]: its rows into `out` (keys checked), and the
    /// cursor of the next page, `None` at the end.
    #[allow(clippy::too_many_arguments)]
    async fn gql_list_page(
        &self,
        t: &Target,
        query: &str,
        vars: &Value,
        at: &str,
        (budget, bytes): (&mut usize, &mut usize),
        keys: &mut std::collections::HashSet<String>,
        out: &mut Vec<Value>,
    ) -> Result<Option<Value>, ListStop> {
        use crate::graphql_scope::KEY_ALIAS;
        if *bytes > MERGED_BYTES_CAP {
            return Err(ListStop::Bytes);
        }
        if *budget == 0 {
            return Err(ListStop::Budget);
        }
        *budget -= 1;
        let c = t
            .post_json(&json!({ "query": query, "variables": vars }))
            .await
            .map_err(|_| ListStop::Failed("a page read failed"))?;
        self.gql_count(SCOPED_LIST_ROUTE, &t.name, &[c.ms]);
        if c.status != 200 {
            return Err(ListStop::Failed("a page answered a status other than 200"));
        }
        // The page counts before it is parsed.
        *bytes += c.body.len();
        if *bytes > MERGED_BYTES_CAP {
            return Err(ListStop::Bytes);
        }
        let bad = ListStop::Failed("a page is not a list answer");
        let v: Value = serde_json::from_slice(&c.body).map_err(|_| bad)?;
        if v.get("errors")
            .and_then(Value::as_array)
            .is_some_and(|e| !e.is_empty())
        {
            return Err(ListStop::Failed("a page answered errors"));
        }
        let conn = v.pointer(at).ok_or(bad)?;
        let edges = conn.get("edges").and_then(Value::as_array).ok_or(bad)?;
        for e in edges {
            let key = e
                .get(KEY_ALIAS)
                .filter(|k| !k.is_null())
                .ok_or(ListStop::Failed("a row has no key"))?;
            if !keys.insert(key.to_string()) {
                return Err(ListStop::Failed("a row key came twice"));
            }
            out.push(json!({ "node": e.get("node").ok_or(bad)? }));
        }
        match conn
            .pointer("/pageInfo/hasNextPage")
            .and_then(Value::as_bool)
        {
            Some(false) => Ok(None),
            Some(true) => conn
                .pointer("/pageInfo/endCursor")
                .cloned()
                .map(Some)
                .ok_or(bad),
            None => Err(bad),
        }
    }

    /// The shared `/local` client of the GraphQL node reads.
    pub(crate) fn gql_local(&self) -> &kdx_node::LocalClient {
        self.gql.local.get_or_init(|| {
            kdx_node::LocalClient::new(
                self.node.clone(),
                kdx_node::LocalOpts {
                    rps: self.cfg.node_max_rps.max(1),
                    concurrency: 1,
                },
            )
        })
    }

    /// One small read of ours (A) for a row rule; `data` or `None`.
    pub(crate) async fn gql_read(&self, ta: &Target, query: &str, vars: Value) -> Option<Value> {
        self.gql_read_why(ta, query, vars).await.ok()
    }

    /// [`Ctx::gql_read`] that keeps why there is no `data` (the count-walk fix): the transport or
    /// parse failure, or the answer's `errors` ([`page_data`]).
    pub(crate) async fn gql_read_why(
        &self,
        ta: &Target,
        query: &str,
        vars: Value,
    ) -> Result<Value, PageError> {
        let c = ta
            .post_json(&json!({ "query": query, "variables": vars }))
            .await
            .map_err(|e| PageError {
                complexity: false,
                text: format!("the read failed: {e}"),
            })?;
        self.gql_count(ROW_RULE_ROUTE, &ta.name, &[c.ms]);
        let v: Value = serde_json::from_slice(&c.body).map_err(|e| PageError {
            complexity: false,
            text: format!("the answer is not JSON: {e}"),
        })?;
        page_data(&v)
    }

    /// When the oracle repeats non-fungible chain rows that ours lists once
    /// ([`crate::graphql_norm::oracle_chain_dupes`]), each repeated row is confirmed on the
    /// node: of the tokens ours lists for the account on that chain (at most 3), marmalade-v2's
    /// `get-balance` on the node, or else marmalade v1's, is above zero for one.
    /// When every one is confirmed, the oracle's list keeps one copy of each row, in its
    /// order. Any failed read leaves it.
    /// Each node read is one of the run's budget (the referee's `--max-reads`;
    /// unbounded live); spent, the rows stay and the note names the cap.
    /// Returns whether the copies left, and the cap's note when it was reached.
    pub(crate) async fn gql_oracle_chain_dupes(
        &self,
        ta: &Target,
        a: &Answer,
        b: &mut Answer,
    ) -> (bool, Option<String>) {
        let rows = crate::graphql_norm::oracle_chain_dupes(&a.body, &b.body);
        if rows.is_empty() {
            return (false, None);
        }
        let q = "query($a: String!, $c: String!) { nonFungibleChainAccount(accountName: $a, \
                 chainId: $c) { nonFungibleTokenBalances { tokenId } } }";
        for r in &rows {
            let (Some(acct), Some(c)) = (
                r.get("accountName").and_then(Value::as_str),
                r.get("chainId").and_then(Value::as_str),
            ) else {
                return (false, None);
            };
            let Ok(chain) = c.parse::<u8>() else {
                return (false, None);
            };
            let Some(d) = self.gql_read(ta, q, json!({"a": acct, "c": c})).await else {
                return (false, None);
            };
            let tokens: Vec<String> = d
                .pointer("/nonFungibleChainAccount/nonFungibleTokenBalances")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|t| t.get("tokenId").and_then(Value::as_str).map(str::to_string))
                .take(3)
                .collect();
            let mut held = false;
            // Marmalade v2's ledger first, then v1's (`marmalade.ledger`).
            let mut reads: Vec<(&str, &str)> = Vec::new();
            for t in &tokens {
                reads.push((t.as_str(), "marmalade-v2.ledger"));
                reads.push((t.as_str(), "marmalade.ledger"));
            }
            for (t, module) in reads {
                if !self.gql.take_node_read() {
                    return (
                        false,
                        Some(
                            "Q #37 oracle chain duplicates: the run's node read cap is \
                             reached before the repeated rows were confirmed"
                                .into(),
                        ),
                    );
                }
                if let Ok(kdx_node::local::Local::Found { value, .. }) =
                    self.gql_local().get_balance(chain, module, t, acct).await
                {
                    if !value.starts_with('-') && value.chars().any(|ch| ('1'..='9').contains(&ch))
                    {
                        held = true;
                        break;
                    }
                }
            }
            if !held {
                return (false, None);
            }
        }
        let Some(Value::Array(rb)) = b.body.pointer_mut("/data/nonFungibleAccount/chainAccounts")
        else {
            return (false, None);
        };
        let mut kept: Vec<Value> = Vec::new();
        for r in rb.drain(..) {
            if !kept.contains(&r) {
                kept.push(r);
            }
        }
        *rb = kept;
        (true, None)
    }

    /// Row rules of an oracle pair (`[graphql] field_rules`), applied before the
    /// diff; returns their visible hits.
    pub(crate) async fn gql_row_rules(
        &self,
        ta: &Target,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
    ) -> Vec<&'static str> {
        use crate::graphql_norm::{BY_KEY_EXTRA_PATH, ORPHAN_DUPES_PATH};
        let mut hits = Vec::new();
        for r in &self.cfg.graphql.field_rules {
            let (dropped, path) = match r.rule {
                FieldRuleKind::OracleOrphanDupes => (
                    self.oracle_orphan_dupes(ta, &r.field, a, b).await,
                    ORPHAN_DUPES_PATH,
                ),
                FieldRuleKind::ByKeyExtraRow => (
                    self.by_key_extra_rows(ta, &r.field, vars, a, b).await,
                    BY_KEY_EXTRA_PATH,
                ),
                _ => continue,
            };
            if dropped > 0 {
                hits.push(path);
            }
        }
        hits.dedup();
        hits
    }

    /// `oracle_orphan_dupes` on the root connection `root`: for each request key the oracle
    /// lists twice (at most [`ROW_RULE_CHECKS`]), our copy's block is located on ours and the
    /// node's canonical header at that (chain, height) is asked through `oracle_orphans`
    /// (REST rule, `header/branch`, its cache and budget). Only the oracle's copies
    /// in another block than a node-canonical one of ours leave. Returns the rows dropped.
    async fn oracle_orphan_dupes(
        &self,
        ta: &Target,
        root: &str,
        a: &mut Answer,
        b: &mut Answer,
    ) -> usize {
        use crate::graphql_norm::{conn_block_of, drop_copies, dupe_copies};
        let ptr = format!("/data/{root}");
        let (Some(ca), Some(cb)) = (a.body.pointer(&ptr), b.body.pointer(&ptr)) else {
            return 0;
        };
        // A block connection (`blocksFromHeight`): repeated blocks at one (chain, height).
        let blocks = crate::graphql_norm::block_dupes(root, ca, cb);
        if !blocks.is_empty() {
            return self.oracle_orphan_blocks(&ptr, blocks, b).await;
        }
        let mut va = Vec::new();
        let mut vb = Vec::new();
        for (rk, copies) in dupe_copies(cb).into_iter().take(ROW_RULE_CHECKS) {
            let Some(abh) = conn_block_of(ca, &rk) else {
                continue;
            };
            let q = "query($h: String!) { block(hash: $h) { chainId height } }";
            let Some(blk) = self.gql_read(ta, q, json!({ "h": abh })).await else {
                continue;
            };
            let at = |k: &str| text_decimal(blk.pointer(&format!("/block/{k}")));
            let (Some(c), Some(h)) = (
                at("chainId").and_then(|c| c.parse::<u8>().ok()),
                at("height").and_then(|h| h.parse::<u64>().ok()),
            ) else {
                continue;
            };
            // Genesis request keys repeat across chains, so "our copy is canonical" says
            // nothing about the oracle's other copy at height 0.
            if h == 0 {
                continue;
            }
            va.push(json!({"requestKey": rk, "blockHash": abh, "chain": c, "height": h}));
            vb.extend(
                copies
                    .into_iter()
                    .map(|bh| json!({"requestKey": rk, "blockHash": bh})),
            );
        }
        if va.is_empty() {
            return 0;
        }
        let (mut va, mut vb) = (Value::Array(va), Value::Array(vb));
        let moved = self.oracle_orphans(&mut va, &mut vb).await;
        let drop: Vec<(String, String)> = moved
            .iter()
            .filter_map(|r| {
                Some((
                    r.get("requestKey")?.as_str()?.to_string(),
                    r.get("blockHash")?.as_str()?.to_string(),
                ))
            })
            .collect();
        let cap = self.cfg.graphql.total_count_cap;
        b.body
            .pointer_mut(&ptr)
            .map_or(0, |cb| drop_copies(cb, &drop, cap))
    }

    /// `oracle_orphan_dupes` on a block connection: each (chain, height) the oracle repeats
    /// ([`crate::graphql_norm::block_dupes`], at most [`ROW_RULE_CHECKS`]) asks the node's
    /// canonical header there, on its cut's branch (`header/branch`, the REST orphan rule's
    /// cache and budget). Seen live: chain 16 height 6286451, the oracle's `Gq11q2J4...`
    /// (its own `canonical: false`) beside the canonical `7Mbp-rsy5...`, ours' only block; chain 4
    /// height 7416212, `UUwdbvhm...` beside `FTUVn0EE...`. The copies leave only when the node
    /// has a canonical block there and, with hashes selected, it is ours'. Returns the rows
    /// dropped.
    async fn oracle_orphan_blocks(
        &self,
        ptr: &str,
        blocks: Vec<crate::graphql_norm::BlockDupe>,
        b: &mut Answer,
    ) -> usize {
        let mut cache = crate::run::CanonCache::default();
        let mut checks = 0usize;
        let mut drop = Vec::new();
        for d in blocks.into_iter().take(ROW_RULE_CHECKS) {
            let canon = self
                .canon_cached(&mut cache, &mut checks, d.chain, d.height)
                .await;
            let ok = match (&canon, &d.ours_hash) {
                (Some(Some(c)), Some(ours)) => c == ours,
                (Some(Some(_)), None) => true,
                _ => false,
            };
            if ok {
                drop.extend(d.drop);
            }
        }
        let cap = self.cfg.graphql.total_count_cap;
        b.body
            .pointer_mut(ptr)
            .map_or(0, |cb| crate::graphql_norm::drop_edges(cb, &drop, cap))
    }

    /// `by_key_extra_row` on the root list `root`: a row only ours lists (at most
    /// [`ROW_RULE_CHECKS`]) leaves when the node's `/local` `(coin.details "<account>")`
    /// guard holds the key `publicKey`, on the chain the row names or else the first chain
    /// whose guard holds the key on ours. One single-row read per row, through the shared
    /// `/local` limiter; never a scan. Returns the rows dropped.
    async fn by_key_extra_rows(
        &self,
        ta: &Target,
        root: &str,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &Answer,
    ) -> usize {
        use crate::graphql_norm::{extra_rows, guard_holds};
        let ptr = format!("/data/{root}");
        let Some(pk) = vars.get("publicKey").and_then(Value::as_str) else {
            return 0;
        };
        let coin = |v: Option<&Value>| v.is_none_or(|f| f.is_null() || f.as_str() == Some("coin"));
        if !coin(vars.get("fungibleName")) {
            return 0;
        }
        let (Some(Value::Array(ra)), Some(Value::Array(rb))) =
            (a.body.pointer(&ptr), b.body.pointer(&ptr))
        else {
            return 0;
        };
        let mut accepted = Vec::new();
        for i in extra_rows(ra, rb).into_iter().take(ROW_RULE_CHECKS) {
            let row = &ra[i];
            let Some(account) = row.get("accountName").and_then(Value::as_str) else {
                continue;
            };
            // The node read proves the account exists with the key in its guard, nothing
            // else: a row with any other field (a balance, a guard, chain accounts) stays.
            let proven = |k: &str| matches!(k, "accountName" | "fungibleName");
            if row.as_object().is_none_or(|m| m.keys().any(|k| !proven(k))) {
                continue;
            }
            if !coin(row.get("fungibleName")) {
                continue;
            }
            // The chain ours lists the key's account on (a row naming its own `chainId`
            // refused above: that field is not proven).
            let Some(chain) = self.gql_key_chain(ta, account, pk).await else {
                continue;
            };
            // The referee's run cap counts this read; spent, the row stays.
            if !self.gql.take_node_read() {
                break;
            }
            let (r, secs) = self.gql_local().details_timed(chain, "coin", account).await;
            self.gql_count(ROW_RULE_ROUTE, "node", &[(secs * 1000.0) as u64]);
            if let Ok(kdx_node::Local::Found { value, .. }) = r {
                if guard_holds(&value.guard, pk) {
                    accepted.push(i);
                }
            }
        }
        let n = accepted.len();
        if let Some(Value::Array(ra)) = a.body.pointer_mut(&ptr) {
            for i in accepted.into_iter().rev() {
                ra.remove(i);
            }
        }
        n
    }

    /// The first chain (by id) where our guard of `account` holds `key`: the chain the node
    /// is asked on.
    async fn gql_key_chain(&self, ta: &Target, account: &str, key: &str) -> Option<u8> {
        let q = "query($a: String!) { fungibleAccount(accountName: $a, fungibleName: \"coin\") { chainAccounts { chainId guard { ... on KeysetGuard { keys } } } } }";
        let d = self.gql_read(ta, q, json!({ "a": account })).await?;
        d.pointer("/fungibleAccount/chainAccounts")?
            .as_array()?
            .iter()
            .filter(|r| {
                r.get("guard")
                    .is_some_and(|g| crate::graphql_norm::guard_holds(g, key))
            })
            .filter_map(|r| text_decimal(r.get("chainId"))?.parse::<u8>().ok())
            .min()
    }

    /// Whether the node's canonical block at `(chain, h)` carries a coinbase that paid
    /// `account` (the one-block skew needs the balance to have changed at `h`).
    /// The canonical block comes from the node's cut branch, through the window referee's
    /// helper, never the `/header` range by height, which also holds
    /// orphans. One cut read per compare (`st`), then one branch read and one payload read,
    /// all within the compare's node read cap. A height above the cached cut
    /// (the tip moved since it was read) drops the cut and that height's entry once and reads
    /// again; above the new cut too, a failed read or the cap leaves the diff.
    /// Took over the skew check; this stays for the tests of the cut-branch
    /// read ([`Ctx::canonical_reread`]), which S uses.
    #[cfg(test)]
    pub(crate) async fn mined_at(
        &self,
        chain: u8,
        h: u64,
        account: &str,
        st: &mut crate::graphql_window::Reads,
    ) -> bool {
        let Some(hd) = self.canonical_reread(chain, h, st).await else {
            return false;
        };
        let Some(ph) = hd.get("payloadHash").and_then(Value::as_str) else {
            return false;
        };
        match self.h7_payload(chain, ph, st).await {
            Ok(p) => crate::graphql_norm::coinbase_pays(&p, account),
            Err(_) => false,
        }
    }

    /// The node's canonical header at `(chain, h)` on the cut's branch (the window referee's
    /// helper). A height above the cached cut (the tip moved since it
    /// was read) drops the cut and that height's entry once and reads again; above the new
    /// cut too, a failed read or the cap gives `None`.
    pub(crate) async fn canonical_reread(
        &self,
        chain: u8,
        h: u64,
        st: &mut crate::graphql_window::Reads,
    ) -> Option<Value> {
        match self.h7_canonical(chain, h, st).await {
            Ok(Some(hd)) => Some(hd),
            Ok(None) => {
                st.forget_cut(chain, h);
                self.h7_canonical(chain, h, st).await.ok().flatten()
            }
            Err(_) => None,
        }
    }

    /// (it replaces the earlier coinbase-only check): the NodeBalance
    /// skew on `chain`. Allowed when ours' tip is 1 or 2 blocks below `node_h` (one read of
    /// ours: its blocks from `node_h - 2` on that chain, one per height, with no next page),
    /// every height above ours' tip holds exactly one header and it is the cut branch's
    /// ([`Ctx::canonical_reread`]), and the node's balance `node` less ours (`ours`, our
    /// `Float`) is exactly the net of the coin TRANSFER events touching `account` in those
    /// blocks, coinbase and gas fees included ([`crate::graphql_norm::transfer_net`]; the
    /// node's balance less the net, rounded once to f64, is ours). One cached payload read
    /// per block, within the compare's node read cap. `Ok`: the evidence; `Err`: why not.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn s_skew(
        &self,
        ta: &Target,
        chain: u8,
        node_h: u64,
        account: &str,
        ours: f64,
        node: &str,
        st: &mut crate::graphql_window::Reads,
    ) -> Result<String, String> {
        let lo = node_h
            .checked_sub(2)
            .ok_or_else(|| format!("node_h {node_h} is below 2"))?;
        const TIP: &str = "query STip($c: [String!], $h: Int!) { blocksFromHeight(startHeight: \
                           $h, chainIds: $c, first: 2) { pageInfo { hasNextPage } edges { node \
                           { height chainId hash } } } }";
        st.ours += 1;
        let vars = json!({"c": [chain.to_string()], "h": lo});
        let data = self
            .gql_read(ta, TIP, vars)
            .await
            .ok_or("ours' tip read failed")?;
        let conn = &data["blocksFromHeight"];
        if conn.pointer("/pageInfo/hasNextPage") != Some(&json!(false)) {
            return Err(format!(
                "ours is not 1 or 2 blocks below node_h {node_h} on chain {chain} (a next page \
                 from {lo}, or no word on one)"
            ));
        }
        let mut hs = Vec::new();
        let mut hashes = std::collections::HashMap::new();
        for e in conn["edges"].as_array().into_iter().flatten() {
            let c = text_decimal(e.pointer("/node/chainId"));
            let h = text_decimal(e.pointer("/node/height")).and_then(|h| h.parse::<u64>().ok());
            match h {
                Some(h) if c.as_deref() == Some(chain.to_string().as_str()) => {
                    hs.push(h);
                    hashes.insert(h, e.pointer("/node/hash").cloned());
                }
                _ => return Err(format!("ours' tip read holds a row off chain {chain}: {e}")),
            }
        }
        hs.sort_unstable();
        let tip = *hs.last().ok_or_else(|| {
            format!("ours holds no block from {lo} on chain {chain}: 3 or more below node_h")
        })?;
        // Ours' own block at its tip is the cut branch's header there (a
        // fork of ours at `tip` whose net equals the canonical block's would pass otherwise).
        let mine = hashes.get(&tip).cloned().flatten().filter(Value::is_string);
        let at_tip = self.canonical_reread(chain, tip, st).await;
        if mine.is_none() || at_tip.as_ref().and_then(|hd| hd.get("hash")) != mine.as_ref() {
            return Err(format!(
                "ours' block at its tip {tip} on chain {chain} ({}) is not the cut branch's \
                 header there",
                mine.as_ref()
                    .map_or_else(|| "no hash".to_string(), Value::to_string)
            ));
        }
        if hs != (lo..=tip).collect::<Vec<u64>>() || !(tip + 1 == node_h || tip + 2 == node_h) {
            return Err(format!(
                "ours' blocks from {lo} on chain {chain} are {hs:?}: not one per height up to \
                 1 or 2 below node_h {node_h}"
            ));
        }
        let mut net: i128 = 0;
        for h in tip + 1..=node_h {
            let one = match self.h7_headers(chain, h, st).await? {
                hs if hs.len() == 1 => hs[0].get("hash").cloned(),
                hs => {
                    return Err(format!(
                        "{} headers at height {h} on chain {chain}: not one per height",
                        hs.len()
                    ))
                }
            };
            let hd = self
                .canonical_reread(chain, h, st)
                .await
                .ok_or_else(|| format!("no canonical header at height {h} on chain {chain}"))?;
            if one.is_none() || hd.get("hash") != one.as_ref() {
                return Err(format!(
                    "the header at height {h} on chain {chain} is not the cut branch's"
                ));
            }
            let ph = hd
                .get("payloadHash")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("the header at height {h} has no payload hash"))?;
            let p = self.h7_payload(chain, ph, st).await?;
            net += crate::graphql_norm::transfer_net(&p, account)
                .map_err(|w| format!("height {h} on chain {chain}: {w}"))?;
        }
        let net_text = crate::graphql_norm::fixed12_text(net);
        if !crate::graphql_norm::skew_net_holds(ours, node, net) {
            return Err(format!(
                "chain {chain}: the node's {node} less the net {net_text} of heights {}..={node_h} \
                 is not ours {ours}",
                tip + 1
            ));
        }
        Ok(format!(
            "chain {chain}: ours' tip {tip}, node_h {node_h}, the node's {node} less ours {ours} \
             = the TRANSFER net {net_text} of {} block(s)",
            node_h - tip
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn gql_classify(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        a: &Answer,
        b_status: u16,
        b_raw: &str,
        d: Vec<DiffEntry>,
        note: Option<String>,
    ) -> Outcome {
        if d.is_empty() {
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "match".into(),
                record: None,
            };
        }
        let c = self
            .allow
            .classify_known(&RouteKind::Other, &Self::gql_request(op, vars), &[], &d);
        let (class, shown) = c.class(&d);
        let o = self.gql_record(
            op,
            vars,
            ta,
            b_name,
            Some(a),
            Some(b_status),
            b_raw,
            shown,
            class,
            &c.ids,
            note,
        );
        Self::with_known_gap(o, &c)
    }

    /// The request text the allowlist reads for a GraphQL compare: `graphql:<operation>
    /// <variables as JSON>` (a KNOWN-GAP entry is scoped to accounts by
    /// `request_any`).
    pub fn gql_request(op: &GqlOp, vars: &Map<String, Value>) -> String {
        format!("graphql:{} {}", op.stem, Value::Object(vars.clone()))
    }

    /// The KNOWN-GAP entries a classified record hit go on its record.
    fn with_known_gap(mut o: Outcome, c: &crate::allowlist::Classified) -> Outcome {
        if let Some(r) = o.record.as_mut() {
            r.known_gap = (!c.known_ids.is_empty()).then(|| c.known_ids.join(","));
        }
        o
    }

    /// `pactQuery` and friends answer `NOT_SUPPORTED` (checked on A alone).
    /// A `pactQuery` / `gasLimitEstimate` document on A and on the
    /// oracle with the same variables, both answers through [`normalize_pact`].
    pub(crate) async fn gql_pact(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Outcome {
        let mut a = match self.gql_fetch(ta, op, vars, 0, true).await {
            Ok(a) => a,
            Err(e) => return self.gql_a_error(op, vars, ta, &tb.name, &format!("{e:#}")),
        };
        if a.status >= 500 {
            return self.gql_a_5xx_vs_stock(ta, tb, op, vars, &a).await;
        }
        if a.throttled() {
            return self.gql_a_throttled(op, vars, ta, &tb.name, &a);
        }
        let mut b = match self.gql_fetch(tb, op, vars, 0, false).await {
            Ok(b) => b,
            Err(e) => {
                // `b-error` (the hourly check's stock-unavailable) only where ours answered
                // well, as in [`Ctx::gql_vs_oracle`]; else the visible diff.
                if !answered_well(&a, op) {
                    return self.gql_oracle_fault_unchecked(
                        op,
                        vars,
                        ta,
                        &tb.name,
                        &a,
                        None,
                        "",
                        format!("oracle did not answer ({e:#}); ours did not answer well"),
                    );
                }
                return self.gql_record(
                    op,
                    vars,
                    ta,
                    &tb.name,
                    Some(&a),
                    None,
                    "",
                    Vec::new(),
                    "b-error",
                    &[],
                    Some(format!("{e:#}")),
                );
            }
        };
        normalize_pact(&mut a.body);
        normalize_pact(&mut b.body);
        let d = diff(&a.body, &b.body);
        self.gql_classify(op, vars, ta, &tb.name, &a, b.status, &b.raw, d, None)
    }

    pub(crate) async fn gql_not_supported(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Outcome {
        let a = match self.gql_fetch(ta, op, vars, 0, true).await {
            Ok(a) => a,
            // Ours' first-page fault is a diff here too.
            Err(e) if e.downcast_ref::<FirstPageFault>().is_some() => {
                let d = fetch_stop_entry(&e, true).expect("entry");
                return self.gql_fetch_stop(op, vars, ta, "expected", None, d, &e);
            }
            Err(e) => return self.gql_a_error(op, vars, ta, "expected", &format!("{e:#}")),
        };
        if a.error_codes().iter().any(|c| c == "NOT_SUPPORTED") {
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "match".into(),
                record: None,
            };
        }
        let d = vec![DiffEntry {
            path: "/errors/0/code".into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(json!("NOT_SUPPORTED")),
        }];
        self.gql_record(
            op,
            vars,
            ta,
            "expected",
            Some(&a),
            None,
            "",
            d,
            "diff",
            &[],
            None,
        )
    }

    pub(crate) async fn gql_a_data(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Result<Value, Outcome> {
        self.gql_a_data_as(ta, op, vars, false)
            .await
            .map(|(data, _)| data)
    }

    /// [`Ctx::gql_a_data`]; with `own_errors` set, an HTTP 200 answer whose `errors` all carry a
    /// code of [`OWN_ERROR_CODES`] (ours' own "not ready", which nulls the failing fields in
    /// place) is returned with its data and those errors, for the caller to prove what it can.
    /// Any other error answer (another or a missing code, any status but 200, 5xx, transport)
    /// stays `a-error`.
    pub(crate) async fn gql_a_data_as(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        own_errors: bool,
    ) -> Result<(Value, Option<OwnErrors>), Outcome> {
        match self.gql_fetch(ta, op, vars, 0, true).await {
            Ok(a) if a.status < 500 && a.body.get("errors").is_none() => {
                Ok((a.body["data"].clone(), None))
            }
            Ok(a) if own_errors && a.only_own_errors() => {
                let errors = a.body["errors"].as_array().cloned().unwrap_or_default();
                let note = format!(
                    "ours' own error (HTTP {} errors {:?})",
                    a.status,
                    a.error_codes()
                );
                Ok((a.body["data"].clone(), Some(OwnErrors { note, errors })))
            }
            Ok(a) if a.throttled() => Err(self.gql_a_throttled(op, vars, ta, "node", &a)),
            Ok(a) => {
                // The node answers no GraphQL, so the checker's cost alone judges a refusal.
                let refused = self.gql_refused_as_stock(op, vars, ta, "node", &a, None);
                Err(refused.unwrap_or_else(|why| {
                    self.gql_record(
                        op,
                        vars,
                        ta,
                        "node",
                        Some(&a),
                        None,
                        "",
                        Vec::new(),
                        "a-error",
                        &[],
                        Some(format!("{why} errors {:?}", a.error_codes())),
                    )
                }))
            }
            // Ours' first-page fault is a diff in every node lane.
            Err(e) if e.downcast_ref::<FirstPageFault>().is_some() => {
                let d = fetch_stop_entry(&e, true).expect("entry");
                Err(self.gql_fetch_stop(op, vars, ta, "node", None, d, &e))
            }
            Err(e) => Err(self.gql_a_error(op, vars, ta, "node", &format!("{e:#}"))),
        }
    }

    /// GraphQL transaction fields against `/poll` and the command the node served in the block.
    async fn gql_node_tx(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        s: &Sample,
    ) -> Outcome {
        let data = match self.gql_a_data(ta, op, vars).await {
            Ok(d) => d,
            Err(o) => return o,
        };
        let polled = match self
            .node
            .poll(s.chain, std::slice::from_ref(&s.request_key))
            .await
        {
            Ok(p) => p,
            Err(e) => {
                return self.gql_record(
                    op,
                    vars,
                    ta,
                    "node",
                    None,
                    None,
                    "",
                    Vec::new(),
                    "b-error",
                    &[],
                    Some(e.to_string()),
                )
            }
        };
        let Some(p) = polled.get(&s.request_key) else {
            return self.gql_record(
                op,
                vars,
                ta,
                "node",
                None,
                None,
                "",
                Vec::new(),
                "b-error",
                &[],
                Some("poll: not found".into()),
            );
        };
        let (mut got, mut want) = node_tx_views(&data["transaction"], p, s);
        for v in [&mut got, &mut want] {
            normalize_gql(v, u64::MAX);
        }
        let d = diff(&got, &want);
        self.gql_node_outcome(op, vars, ta, "node", d, &want)
    }

    #[allow(clippy::too_many_arguments)]
    fn gql_node_outcome(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        b_name: &str,
        d: Vec<DiffEntry>,
        want: &Value,
    ) -> Outcome {
        if d.is_empty() {
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "match".into(),
                record: None,
            };
        }
        let dummy = Answer {
            body: Value::Null,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let c = self
            .allow
            .classify_known(&RouteKind::Other, &Self::gql_request(op, vars), &[], &d);
        let (class, shown) = c.class(&d);
        let ids = c.ids.clone();
        let o = self.gql_record(
            op,
            vars,
            ta,
            b_name,
            Some(&dummy),
            Some(200),
            &want.to_string(),
            shown,
            class,
            &ids,
            None,
        );
        Self::with_known_gap(o, &c)
    }

    /// GraphQL block fields against the canonical header the node served.
    async fn gql_node_block(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        s: &Sample,
    ) -> Outcome {
        let data = match self.gql_a_data(ta, op, vars).await {
            Ok(d) => d,
            Err(o) => return o,
        };
        let b = &data["block"];
        let h = &s.header;
        let time_ok = |actual: Option<&Value>, micros: Option<&Value>| -> bool {
            let (Some(a), Some(m)) = (
                actual.and_then(Value::as_str),
                micros.and_then(Value::as_u64),
            ) else {
                return false;
            };
            match (parse_iso(a), parse_iso(&iso_micros(m))) {
                (Some(x), Some(y)) => iso_eq_coarse(&x, &y),
                _ => false,
            }
        };
        let mut got = json!({
            "hash": b["hash"], "height": b["height"], "chainId": text_decimal(b.get("chainId")),
            "payloadHash": b["payloadHash"], "parent": b.pointer("/parent/hash"),
            "nonce": b["nonce"], "weight": b["weight"], "target": b["target"],
            "creationTime": time_ok(b.get("creationTime"), h.get("creationTime")),
            "epoch": time_ok(b.get("epoch"), h.get("epochStart")),
        });
        let mut want = json!({
            "hash": h["hash"], "height": h["height"], "chainId": text_decimal(h.get("chainId")),
            "payloadHash": h["payloadHash"], "parent": h["parent"],
            "nonce": h["nonce"], "weight": h["weight"], "target": h["target"],
            "creationTime": true, "epoch": true,
        });
        for v in [&mut got, &mut want] {
            normalize_gql(v, u64::MAX);
        }
        let d = diff(&got, &want);
        self.gql_node_outcome(op, vars, ta, "node", d, &want)
    }

    /// GraphQL chain balances and guards against `/local` `details`, retried once after a
    /// pause because both sides read a moving tip. Our `Float` balance compares
    /// with the node's decimal at f64 precision (a visible hit), and a balance that is
    /// still one coinbase below the node's after the retry is a one-block skew (class `skew`)
    /// when the node's block at its read height paid that coinbase to the account.
    /// The f64 rule here is exact f64 equality, and a record with real diffs keeps its skew
    /// entries.
    pub(crate) async fn gql_node_balance(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        _s: &Sample,
    ) -> Outcome {
        let local = self.gql_local();
        let account = vars
            .get("accountName")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let mut last: Vec<DiffEntry> = Vec::new();
        let mut skews: Vec<DiffEntry> = Vec::new();
        let mut s_ev: Vec<String> = Vec::new();
        let mut floats = false;
        for attempt in 0..2 {
            // The node reads of `mined_at`: one cut per attempt (the
            // retry reads the moved tip), capped like the window referee's.
            let mut n2_reads = crate::graphql_window::Reads::default();
            skews.clear();
            s_ev.clear();
            floats = false;
            let data = match self.gql_a_data(ta, op, vars).await {
                Ok(d) => d,
                Err(o) => return o,
            };
            let rows = data
                .pointer("/fungibleAccount/chainAccounts")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let mut d = Vec::new();
            for r in rows.iter().take(3) {
                let Some(chain) = text_decimal(r.get("chainId")).and_then(|c| c.parse::<u8>().ok())
                else {
                    continue;
                };
                let (det, node_h) = match local.details(chain, "coin", &account).await {
                    Ok(kdx_node::Local::Found { value, height, .. }) => (value, height),
                    Ok(kdx_node::Local::Absent) => {
                        d.push(DiffEntry {
                            path: format!("/chain{chain}"),
                            kind: DiffKind::Extra,
                            a: Some(r.clone()),
                            b: None,
                        });
                        continue;
                    }
                    Err(e) => {
                        return self.gql_record(
                            op,
                            vars,
                            ta,
                            "node",
                            None,
                            None,
                            "",
                            Vec::new(),
                            "b-error",
                            &[],
                            Some(e.to_string()),
                        );
                    }
                };
                if !same_decimal(
                    &text_decimal(r.get("balance")).unwrap_or_default(),
                    &det.balance,
                ) {
                    let entry = DiffEntry {
                        path: format!("/chain{chain}/balance"),
                        kind: DiffKind::Changed,
                        a: r.get("balance").cloned(),
                        b: Some(json!(det.balance)),
                    };
                    // The f64 rule on this pair is exact f64 equality: our Float is the node's
                    // decimal rounded once.
                    let ours = r.get("balance").and_then(crate::graphql_norm::num_f64);
                    let theirs = det.balance.trim().parse::<f64>().ok();
                    if ours.is_some() && ours == theirs {
                        floats = true;
                    } else {
                        // Ours 1 or 2 blocks behind, by the exact event net.
                        let s = match ours {
                            Some(x) => {
                                self.s_skew(
                                    ta,
                                    chain,
                                    node_h,
                                    &account,
                                    x,
                                    &det.balance,
                                    &mut n2_reads,
                                )
                                .await
                            }
                            None => Err("ours' balance is not a number".into()),
                        };
                        match s {
                            Ok(ev) => {
                                s_ev.push(ev);
                                skews.push(DiffEntry {
                                    path: format!("/chain{chain}/balance~skew"),
                                    ..entry
                                });
                            }
                            Err(_) => d.push(entry),
                        }
                    }
                }
                if let Some(g) = r.get("guard").filter(|g| g.get("keys").is_some()) {
                    let keys = |v: &Value| {
                        let mut k: Vec<String> = v
                            .get("keys")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter_map(|x| x.as_str().map(str::to_string))
                            .collect();
                        k.sort();
                        k
                    };
                    let pred = |v: &Value| v.get("predicate").or_else(|| v.get("pred")).cloned();
                    // Ours renders a keyset reference resolved on the row's chain as a
                    // `KeysetGuard`; the node's `details` keeps the reference, so it is
                    // resolved with `describe-keyset` on the same chain.
                    let node_guard = match keysetref_name(&det.guard) {
                        Some(name) => match local.describe_keyset(chain, &name).await {
                            Ok(kdx_node::Local::Found { value, .. }) => value,
                            _ => det.guard.clone(),
                        },
                        None => det.guard.clone(),
                    };
                    if keys(g) != keys(&node_guard) || pred(g) != pred(&node_guard) {
                        d.push(DiffEntry {
                            path: format!("/chain{chain}/guard"),
                            kind: DiffKind::Changed,
                            a: Some(g.clone()),
                            b: Some(det.guard.clone()),
                        });
                    }
                }
            }
            last = d;
            if last.is_empty() && skews.is_empty() {
                break;
            }
            if attempt == 0 {
                tokio::time::sleep(BALANCE_RETRY).await;
            }
        }
        if last.is_empty() && !skews.is_empty() {
            return self.gql_record(
                op,
                vars,
                ta,
                "node",
                None,
                Some(200),
                "",
                skews,
                "skew",
                &[],
                Some(format!(
                    "1 or 2 blocks behind /local after the retry, by the exact net of the \
                     node's TRANSFER events above ours' tip: {}",
                    s_ev.join("; ")
                )),
            );
        }
        if floats {
            last.push(DiffEntry {
                path: crate::graphql_norm::F2_PATH.into(),
                kind: DiffKind::Changed,
                a: None,
                b: None,
            });
        }
        // A record with real diffs keeps its skew entries too.
        last.extend(skews);
        self.gql_node_outcome(op, vars, ta, "node", last, &Value::Null)
    }

    /// The internal pair: GraphQL chain balances against the native balances API.
    pub(crate) async fn gql_native_balance(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Outcome {
        let data = match self.gql_a_data(ta, op, vars).await {
            Ok(d) => d,
            Err(o) => return o,
        };
        let account = vars
            .get("accountName")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut d = Vec::new();
        for r in data
            .pointer("/fungibleAccount/chainAccounts")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .take(3)
        {
            let Some(chain) = text_decimal(r.get("chainId")) else {
                continue;
            };
            let path = format!(
                "/api/v1/accounts/{}/balances?token=coin&chain={chain}",
                crate::gen::enc_segment(account)
            );
            let cap = match tb.get(&path).await {
                Ok(c) if c.status == 200 => c,
                Ok(c) => {
                    return self.gql_record(
                        op,
                        vars,
                        ta,
                        &tb.name,
                        None,
                        Some(c.status),
                        &trim_body(&c.body),
                        Vec::new(),
                        "b-error",
                        &[],
                        None,
                    )
                }
                Err(e) => {
                    return self.gql_record(
                        op,
                        vars,
                        ta,
                        &tb.name,
                        None,
                        None,
                        "",
                        Vec::new(),
                        "b-error",
                        &[],
                        Some(format!("{e:#}")),
                    )
                }
            };
            self.gql_count(&op.route(), &tb.name, &[cap.ms]);
            let row = cap
                .json()
                .and_then(|v| v.get("items").and_then(Value::as_array).cloned())
                .and_then(|rows| {
                    rows.into_iter().find(|x| {
                        x.get("module").and_then(Value::as_str) == Some("coin")
                            && x.get("chain")
                                .and_then(Value::as_u64)
                                .map(|c| c.to_string())
                                == Some(chain.clone())
                    })
                });
            let want = row
                .as_ref()
                .and_then(|x| text_decimal(x.get("balance")))
                .unwrap_or_default();
            if !same_decimal(&text_decimal(r.get("balance")).unwrap_or_default(), &want) {
                // Our `Float` against the native decimal, exact f64 equality
                // (one rounding).
                let float = matches!(
                    (
                        r.get("balance").and_then(crate::graphql_norm::num_f64),
                        want.parse::<f64>().ok(),
                    ),
                    (Some(x), Some(y)) if x == y
                );
                d.push(DiffEntry {
                    path: if float {
                        crate::graphql_norm::F2_PATH.into()
                    } else {
                        format!("/chain{chain}/balance")
                    },
                    kind: DiffKind::Changed,
                    a: (!float).then(|| r.get("balance").cloned()).flatten(),
                    b: (!float).then(|| json!(want)),
                });
            }
        }
        d.dedup_by(|x, y| x.path == y.path && x.a.is_none() && y.a.is_none());
        // On a gap, one re-read in the other order (native, then GraphQL,
        // within 1 s). Miner skew only when the re-read agrees on every chain with a gap.
        let gaps: Vec<String> = d
            .iter()
            .filter_map(|e| e.path.strip_prefix("/chain")?.strip_suffix("/balance"))
            .map(str::to_string)
            .collect();
        if !gaps.is_empty() && gaps.len() == d.len() {
            let mut native = Vec::new();
            for c in &gaps {
                native.push(self.native_coin_balance(tb, account, c).await);
            }
            let again = self.gql_a_data(ta, op, vars).await.ok();
            let ours = |c: &str| {
                again
                    .as_ref()?
                    .pointer("/fungibleAccount/chainAccounts")?
                    .as_array()?
                    .iter()
                    .find(|r| text_decimal(r.get("chainId")).as_deref() == Some(c))
                    .and_then(|r| text_decimal(r.get("balance")))
            };
            let agree = gaps.iter().zip(&native).all(|(c, n)| {
                n.as_ref()
                    .zip(ours(c))
                    .is_some_and(|(n, o)| reread_agrees(&o, n))
            });
            if agree {
                let first: Vec<Value> = d.iter().map(|e| json!([e.path, e.a, e.b])).collect();
                d = vec![DiffEntry {
                    path: NATIVE_SKEW_PATH.into(),
                    kind: DiffKind::Changed,
                    a: Some(json!({"first": first, "reread": "agrees", "chains": gaps})),
                    b: None,
                }];
            } else {
                // The re-read that still differs is the record's evidence (no
                // allowlist entry); the referee refuses a record that carries it.
                let reread: Vec<Value> = gaps
                    .iter()
                    .zip(&native)
                    .map(|(c, n)| json!({"chain": c, "native": n, "graphql": ours(c)}))
                    .collect();
                d.push(DiffEntry {
                    path: NATIVE_REREAD_DIFFERS_PATH.into(),
                    kind: DiffKind::Changed,
                    a: Some(json!({ "reread": reread })),
                    b: None,
                });
            }
        }
        // The pair's B is the native target, not the node.
        self.gql_node_outcome(op, vars, ta, &tb.name, d, &Value::Null)
    }

    /// Ours' native coin balance of `account` on `chain` (′'s re-read); `None`
    /// when it does not read.
    async fn native_coin_balance(&self, tb: &Target, account: &str, chain: &str) -> Option<String> {
        let path = format!(
            "/api/v1/accounts/{}/balances?token=coin&chain={chain}",
            crate::gen::enc_segment(account)
        );
        let cap = tb.get(&path).await.ok().filter(|c| c.status == 200)?;
        let rows = cap.json()?.get("items")?.as_array()?.clone();
        rows.into_iter()
            .find(|x| {
                x.get("module").and_then(Value::as_str) == Some("coin")
                    && x.get("chain")
                        .and_then(Value::as_u64)
                        .map(|c| c.to_string())
                        == Some(chain.to_string())
            })
            .and_then(|x| text_decimal(x.get("balance")))
    }
}

fn total_count(v: &Value) -> Option<u64> {
    match v {
        Value::Object(m) => m
            .get("totalCount")
            .and_then(Value::as_u64)
            .or_else(|| m.values().find_map(total_count)),
        _ => None,
    }
}

/// A scalar's text: a string as is, a number by its shortest decimal text.
fn text_decimal(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// The keyset name a `{"keysetref": {"ns", "ksn"}}` guard refers to (`ns.ksn`, or `ksn`
/// without a namespace).
pub(crate) fn keysetref_name(g: &Value) -> Option<String> {
    let r = g.get("keysetref")?;
    let ksn = r.get("ksn")?.as_str().filter(|s| !s.is_empty())?;
    match r
        .get("ns")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        Some(ns) => Some(format!("{ns}.{ksn}")),
        None => Some(ksn.to_owned()),
    }
}

/// The native pair's re-read agrees: equal decimals, or ours' GraphQL `Float`
/// is the native decimal rounded once to f64 (FV day 1).
pub(crate) fn reread_agrees(graphql: &str, native: &str) -> bool {
    if same_decimal(graphql, native) {
        return true;
    }
    // Canonical values only, finite and nonzero when the value is
    // ([`crate::diff::canonical_f64`]): never an out-of-range exponent or an f64 under- or
    // overflow.
    let cf = crate::diff::canonical_f64;
    matches!((cf(graphql.trim()), cf(native.trim())), (Some(x), Some(y)) if x == y)
}

fn same_decimal(a: &str, b: &str) -> bool {
    match (decimal_canon(a), decimal_canon(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a == b,
    }
}

/// Captured documents that no pair compares, by kind: `tip` (answers depend on the tip; the
/// soak and the node pairs cover them), `subscription` (the soak) and `unsupported` (answered
/// `NOT_SUPPORTED`, checked on A alone; gap list).
pub fn unpaired_kinds(ops: &[GqlOp]) -> BTreeMap<String, String> {
    ops.iter()
        .filter(|o| o.captured)
        .filter_map(|o| {
            let kind = match o.kind {
                OpKind::Tip => "tip",
                OpKind::Subscription => "subscription",
                OpKind::NotSupported => "unsupported",
                _ => return None,
            };
            Some((o.stem.clone(), kind.to_string()))
        })
        .collect()
}

/// `run` loops: the oracle lane takes GraphQL steps back to back (paced by the oracle's
/// limiter), the node lane one step every `graphql.node_step_ms`, both until `stopping`.
/// Returns once both lanes finished their last step, so `run` flushes the final summary
/// after them.
pub async fn run_loop(ctx: Arc<Ctx>) {
    // Every (pair, operation) shows in the summary from the start, so a gate sees an operation
    // that never got a compare as "0 compared" instead of not at all.
    {
        let mut s = ctx.summary.lock().expect("summary");
        for (pi, op) in ctx.gql_jobs() {
            let (a, b) = &ctx.cfg.pairs[pi];
            s.pair(&op.route(), a, b, "planned");
        }
        s.graphql_unpaired.clone_from(&ctx.gql.unpaired);
    }
    let node = ctx.clone();
    let node_lane = tokio::spawn(async move {
        let every = Duration::from_millis(node.cfg.graphql.node_step_ms);
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if node.stopping.load(Ordering::Relaxed) {
                break;
            }
            if let Err(e) = node.gql_step(false).await {
                tracing::warn!(error = %format!("{e:#}"), "graphql node step");
                node.count_class("graphql", "gen-error");
            }
        }
    });
    while !ctx.stopping.load(Ordering::Relaxed) {
        if let Err(e) = ctx.gql_step(true).await {
            tracing::warn!(error = %format!("{e:#}"), "graphql step");
            ctx.count_class("graphql", "gen-error");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    let _ = node_lane.await;
}

/// `once --graphql <stem>`: one compare of that operation per configured pair.
pub async fn once(cfg: CompareConfig, stem: &str) -> anyhow::Result<Vec<Outcome>> {
    let ctx = Ctx::new(cfg).await?;
    let op = ctx
        .gql
        .ops
        .iter()
        .find(|o| o.stem == stem)
        .cloned()
        .with_context(|| format!("no operation {stem:?} among {} loaded", ctx.gql.ops.len()))?;
    let mut out = Vec::new();
    for (a, b) in &ctx.cfg.pairs {
        let Some(ta) = ctx
            .targets
            .get(a)
            .filter(|t| t.kind == TargetKind::KdaIndexerGraphql)
        else {
            continue;
        };
        let tb = ctx.targets.get(b);
        let sample = ctx.gql_sample().await?.context("no sample")?;
        let vars = ctx
            .gql_vars(&op, &sample)
            .context("variables unavailable")?;
        let o = match (once_route(op.kind, tb.map(|t| t.kind)), tb) {
            (OnceRoute::Replica, Some(tb)) => ctx.gql_vs_replica(ta, tb, &op, &vars).await,
            (OnceRoute::NotSupported, _) => ctx.gql_not_supported(ta, &op, &vars).await,
            (OnceRoute::Pact, Some(tb)) => ctx.gql_pact(ta, tb, &op, &vars).await,
            (OnceRoute::Oracle, Some(tb)) => {
                let max = ctx.cfg.targets[&tb.name].max_height.unwrap_or(u64::MAX);
                ctx.gql_vs_oracle(ta, tb, &op, &vars, max).await
            }
            (OnceRoute::NodeTx, _) => ctx.gql_node_tx(ta, &op, &vars, &sample).await,
            (OnceRoute::NodeBlock, _) => ctx.gql_node_block(ta, &op, &vars, &sample).await,
            (OnceRoute::NodeBalance, _) => ctx.gql_node_balance(ta, &op, &vars, &sample).await,
            (OnceRoute::NativeBalance, Some(tb)) => {
                ctx.gql_native_balance(ta, tb, &op, &vars).await
            }
            _ => continue,
        };
        out.push(o);
    }
    Ok(out)
}

/// Where `once` sends one operation of a GraphQL pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnceRoute {
    Skip,
    /// A peer of our build as B ([`Ctx::gql_vs_replica`]), for every kind but tip and
    /// subscription.
    Replica,
    NotSupported,
    Pact,
    Oracle,
    NodeTx,
    NodeBlock,
    NodeBalance,
    NativeBalance,
}

/// `once`'s dispatch by the operation's kind and B's kind (`None`: B is the node).
pub(crate) fn once_route(kind: OpKind, b: Option<TargetKind>) -> OnceRoute {
    match (kind, b) {
        (OpKind::Tip | OpKind::Subscription, _) => OnceRoute::Skip,
        (_, Some(TargetKind::KdaIndexerGraphql)) => OnceRoute::Replica,
        (OpKind::NotSupported, _) => OnceRoute::NotSupported,
        (OpKind::Pact, Some(_)) => OnceRoute::Pact,
        (OpKind::Oracle, Some(_)) => OnceRoute::Oracle,
        (OpKind::NodeTx, None) => OnceRoute::NodeTx,
        (OpKind::NodeBlock, None) => OnceRoute::NodeBlock,
        (OpKind::NodeBalance, None) => OnceRoute::NodeBalance,
        (OpKind::NodeBalance, Some(_)) => OnceRoute::NativeBalance,
        _ => OnceRoute::Skip,
    }
}

/// `replay-batch`: one logged GraphQL request (document, `operationName` and variables as the
/// client sent them; [`replay_op`] rejects anything but queries and ignores `# kdx:` comments)
/// through every GraphQL pair whose B is a GraphQL server, dispatched by B's kind: the oracle
/// ([`Ctx::gql_vs_oracle`] and its rules) or a peer of our own build ([`Ctx::gql_vs_replica`]:
/// exact, tip clamp and re-check, no allowlist); B `node` runs the node checks of the shapes
/// [`crate::graphql_node`] knows (tip-only ones included); other kinds of B are not replayed. An account
/// newer than the oracle's ceiling skips only the oracle pair, as does a document bounded only
/// by inline literals ([`GqlOp::bounded_by_literal`], `literal-peer-only`). The operation keeps the stem of
/// the captured document with the same root fields, so the allowlist entries scoped to that
/// document apply; other documents get the stem `replay`. Returns `(class, outcomes)`:
/// `class` is set (and `outcomes` empty) when the request is not compared, with the reason.
#[cfg(test)]
pub(crate) async fn replay_one(
    ctx: &Ctx,
    query: &str,
    operation_name: Option<&str>,
    vars: Map<String, Value>,
) -> (Option<&'static str>, Vec<Outcome>) {
    let (skip, out) = replay_one_tagged(ctx, query, operation_name, vars).await;
    (skip, out.into_iter().map(|(_, o)| o).collect())
}

/// `replay_one` with each outcome's pair (`a/b`), for the `replay-batch` verdict line.
pub(crate) async fn replay_one_tagged(
    ctx: &Ctx,
    query: &str,
    operation_name: Option<&str>,
    vars: Map<String, Value>,
) -> (Option<&'static str>, Vec<(String, Outcome)>) {
    let parsed = match replay_op(query, operation_name) {
        Ok(p) => p,
        Err(e) => return (Some(e.reason()), Vec::new()),
    };
    let stem = ctx
        .gql
        .ops
        .iter()
        .find(|o| o.roots == parsed.roots && o.kind == parsed.kind)
        .map_or_else(|| "replay".to_string(), |o| o.stem.clone());
    let op = GqlOp { stem, ..parsed };
    if op.kind == OpKind::Subscription {
        return (Some("subscription"), Vec::new());
    }
    let mut out = Vec::new();
    let mut skipped: Option<&'static str> = None;
    for (a, b) in &ctx.cfg.pairs {
        let Some(ta) = ctx
            .targets
            .get(a)
            .filter(|t| t.kind == TargetKind::KdaIndexerGraphql)
        else {
            continue;
        };
        // The node pair: the shapes the node can check (`graphql_node`), tip ones included.
        if b == "node" {
            if let Some(o) = ctx.gql_node_replay(ta, &op, &vars).await {
                out.push((format!("{a}/{b}"), o));
            }
            continue;
        }
        let Some(tb) = ctx.targets.get(b) else {
            continue;
        };
        let o = match (tb.kind, op.kind) {
            (_, OpKind::Tip | OpKind::Subscription) => continue,
            // Bounded only by inline literals: the oracle's account guard and settle rules key
            // on the variables, and stock may sit at another tip, so only peers compare it.
            (TargetKind::GraphqlOracle, _) if op.bounded_by_literal => {
                skipped = Some("literal-peer-only");
                continue;
            }
            // A peer: our build on another host, compared exactly at a common tip.
            (TargetKind::KdaIndexerGraphql, _) => ctx.gql_vs_replica(ta, tb, &op, &vars).await,
            (TargetKind::GraphqlOracle, OpKind::NotSupported) => {
                ctx.gql_not_supported(ta, &op, &vars).await
            }
            (TargetKind::GraphqlOracle, OpKind::Pact) => ctx.gql_pact(ta, tb, &op, &vars).await,
            (TargetKind::GraphqlOracle, _) => {
                let max = ctx.cfg.targets[&tb.name].max_height.unwrap_or(u64::MAX);
                if let Some(acct) = vars.get("accountName").and_then(Value::as_str) {
                    if !ctx.account_below(ta, acct, max).await {
                        // Only this pair skips the item; a peer pair still compares it.
                        skipped = Some("skipped-account-newer");
                        continue;
                    }
                }
                ctx.gql_vs_oracle(ta, tb, &op, &vars, max).await
            }
            // Not a GraphQL server (the native API, REST kinds): no replay compare.
            _ => continue,
        };
        out.push((format!("{a}/{b}"), o));
    }
    // Every non-match record in full, to the day's diff log as the REST replay writes its
    // pairs' (`Ctx::process_tagged`): the window referee's reason, which the hourly report
    // trims, stays checkable afterwards. The log's own caps bound each line
    // ([`crate::report::DiffRecord::bounded`]).
    for (_, o) in &out {
        if let Some(rec) = o.record.as_ref().filter(|_| o.class != "match") {
            if let Err(e) = ctx.log.append(rec) {
                tracing::warn!(error = %e, "diff log append");
            }
        }
    }
    if out.is_empty() {
        let why = if op.kind == OpKind::Tip {
            "tip-only"
        } else {
            skipped.unwrap_or("no-pair")
        };
        return (Some(why), out);
    }
    (None, out)
}

/// `gen --source graphql`: prints `count` sampled (operation, variables) draws.
pub async fn gen_debug(cfg: &CompareConfig, count: usize, print: bool) -> anyhow::Result<()> {
    let node = cfg.node_client()?;
    let graph = node.chain_graph().await?;
    let tips = Arc::new(Tips::default());
    tips.refresh(&node, None).await?;
    let state = GqlState::new(cfg)?;
    anyhow::ensure!(
        !state.ops.is_empty(),
        "no GraphQL operations loaded (graphql pairs configured?)"
    );
    let cap = cfg
        .targets
        .values()
        .filter(|t| t.kind == TargetKind::GraphqlOracle)
        .filter_map(|t| t.max_height)
        .min();
    let mut sampler = Sampler::new(RandomGen::new(node, graph, tips, cfg.min_depth), cap);
    let mut rng = StdRng::from_rng(&mut rand::rng());
    let mut by_op: BTreeMap<String, usize> = BTreeMap::new();
    let mut n = 0;
    while n < count {
        let Some(s) = sampler.next().await? else {
            continue;
        };
        let op = &state.ops[n % state.ops.len()];
        n += 1;
        let Some(v) = vars_for(op, &s, &mut rng) else {
            *by_op
                .entry(format!("{} (no variables)", op.route()))
                .or_default() += 1;
            continue;
        };
        *by_op.entry(op.route()).or_default() += 1;
        if print {
            println!("{:<44} {:?} {}", op.route(), op.kind, Value::Object(v));
        }
    }
    println!("{n} draws by operation {by_op:?}");
    Ok(())
}

/// Why a GraphQL answer has no `data` ([`page_data`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageError {
    /// The answer is a `LIMIT` refusal on query complexity (ours: `extensions.code = "LIMIT"`,
    /// `extensions.limit = "complexity"`; also read at the error's top level): a smaller
    /// `first` may pass.
    pub complexity: bool,
    /// What the answer said (its `errors` as JSON text, or the transport failure).
    pub text: String,
}

/// An answer's `data`, or why it has none: its `errors` (the count-walk fix: a count walk names the
/// error instead of "no data", and halves `first` on a complexity `LIMIT`).
pub fn page_data(v: &Value) -> Result<Value, PageError> {
    if let Some(d) = v.get("data").filter(|d| !d.is_null()) {
        return Ok(d.clone());
    }
    let errors = v.get("errors").and_then(Value::as_array);
    let field = |e: &Value, k: &str| {
        e.pointer(&format!("/extensions/{k}"))
            .or_else(|| e.get(k))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    // Since the count-walk fix, ours refuses with stock's text (`limit` still names it); stock's
    // own refusal carries the same text and no `limit`.
    let complexity = errors.is_some_and(|es| {
        es.iter().any(|e| {
            (field(e, "code").as_deref() == Some("LIMIT")
                && field(e, "limit").as_deref() == Some("complexity"))
                || e.get("message")
                    .and_then(Value::as_str)
                    .is_some_and(|m| m.contains("Exceeded the maximum allowed complexity"))
        })
    });
    let text = match errors {
        Some(es) if !es.is_empty() => Value::Array(es.clone()).to_string(),
        _ => "no data and no errors".to_string(),
    };
    Err(PageError { complexity, text })
}

#[cfg(test)]
mod tests {
    /// The malformed-input rule's argument check: only `block(hash:)` and
    /// `transaction(requestKey:)` roots, every root, a string that is not 43 base64url chars.
    /// M2: a number whose exponent is past MAX_DECIMAL_EXP stays a number in the normalised
    /// body (equal only to the same text, never to a string or another value), and the native
    /// re-read never agrees with it at f64.
    #[test]
    fn m2_out_of_range_numbers_stay_unequal() {
        let norm = |t: &str| {
            let mut v: Value = serde_json::from_str(t).unwrap();
            normalize_gql(&mut v, u64::MAX);
            v
        };
        let a = norm(r#"{"x": 1e999999999999}"#);
        assert!(a["x"].is_number(), "{a}");
        assert_ne!(a, norm(r#"{"x": 10e999999999998}"#));
        assert_ne!(a, norm(r#"{"x": "1e999999999999"}"#));
        assert_eq!(a, norm(r#"{"x": 1e999999999999}"#));
        assert_eq!(norm(r#"{"x": 1.50}"#), norm(r#"{"x": 15e-1}"#));
        assert!(!reread_agrees("1e-999999999999", "0"));
        assert!(!reread_agrees("0", "1e-999999999999"));
        assert!(!reread_agrees("1e-400", "0"));
        assert!(!reread_agrees("1e999999999999", "1e999999999998"));
        assert!(reread_agrees("0.1", "0.1000000000000000000001"));
    }

    #[test]
    fn malformed_hash_roots_need_every_root_and_a_provably_bad_string() {
        use serde_json::json;
        let op = |q: &str| super::parse_op("Q", q, false).unwrap();
        let vars = |h: &str| -> serde_json::Map<String, serde_json::Value> {
            [("h".to_string(), json!(h))].into_iter().collect()
        };
        let good = "QCOhs8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert!(super::hash_shaped(good));
        for bad in [
            "k:22fbc926",
            "",
            "QCOhs8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa=",
            "a b",
        ] {
            assert!(!super::hash_shaped(bad), "{bad}");
        }
        let blk = op("query Q($h: String!) { block(hash: $h) { height } }");
        assert_eq!(
            super::malformed_hash_roots(&blk, &vars("k:22fbc926")),
            Some(vec!["block".to_string()])
        );
        assert_eq!(super::malformed_hash_roots(&blk, &vars(good)), None);
        // A missing variable, or one that is not a string: not provable.
        assert_eq!(
            super::malformed_hash_roots(&blk, &serde_json::Map::new()),
            None
        );
        let lit = op(r#"query Q { b: block(hash: "k:22fbc926") { height } }"#);
        assert_eq!(
            super::malformed_hash_roots(&lit, &serde_json::Map::new()),
            Some(vec!["b".to_string()])
        );
        let tx = op("query Q($h: String!) { transaction(requestKey: $h) { hash } }");
        assert!(super::malformed_hash_roots(&tx, &vars("not-a-key")).is_some());
        // Another root beside it, or another field's argument: not this rule.
        let two = op("query Q($h: String!) { block(hash: $h) { height } lastBlockHeight }");
        assert_eq!(super::malformed_hash_roots(&two, &vars("k:x")), None);
        let other = op("query Q($h: String!) { account(accountName: $h) { balance } }");
        assert_eq!(super::malformed_hash_roots(&other, &vars("k:x")), None);
        // Per root: the malformed root's key in a mixed operation, none for a well-formed hash
        // or another field.
        assert_eq!(
            super::malformed_hash_root_keys(&two, &vars("k:x")),
            vec!["block".to_string()]
        );
        assert!(super::malformed_hash_root_keys(&two, &vars(good)).is_empty());
        assert!(super::malformed_hash_root_keys(&other, &vars("k:x")).is_empty());
        let mixed = op(
            r#"query Q($h: String!) { a: block(hash: $h) { height } t: transaction(requestKey: "QCOhs8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa") { hash } }"#,
        );
        assert_eq!(
            super::malformed_hash_root_keys(&mixed, &vars("k:x")),
            vec!["a".to_string()]
        );
    }

    /// Ours must refuse with `BAD_USER_INPUT` only and null data; the oracle must give no data
    /// and an error.
    #[test]
    fn malformed_input_both_refuse_needs_ours_bad_user_input_and_no_data() {
        use serde_json::json;
        let op = super::parse_op(
            "Q",
            "query Q($h: String!) { block(hash: $h) { height } }",
            false,
        )
        .unwrap();
        let vars: serde_json::Map<String, serde_json::Value> =
            [("h".to_string(), json!("k:22fbc926"))]
                .into_iter()
                .collect();
        let ans = |status: u16, body: serde_json::Value| super::Answer {
            body,
            status,
            raw: String::new(),
            ms: Vec::new(),
        };
        let err = |code: &str| json!([{"message": "m", "extensions": {"code": code}}]);
        let stock = ans(
            200,
            json!({"data": {"block": null}, "errors": err("INTERNAL_SERVER_ERROR")}),
        );
        let ours = ans(
            200,
            json!({"data": {"block": null}, "errors": err("BAD_USER_INPUT")}),
        );
        assert!(super::malformed_input_both_refuse(
            &ours, &stock, &op, &vars
        ));
        // Ours answering data, another code, a mixed list, no error, or a 4xx.
        for bad in [
            ans(200, json!({"data": {"block": {"height": 1}}})),
            ans(
                200,
                json!({"data": {"block": null}, "errors": err("INTERNAL_SERVER_ERROR")}),
            ),
            ans(
                200,
                json!({"data": null, "errors": [{"message": "m", "extensions":
                {"code": "BAD_USER_INPUT"}}, {"message": "x"}]}),
            ),
            ans(200, json!({"data": {"block": null}})),
            ans(
                400,
                json!({"data": {"block": null}, "errors": err("BAD_USER_INPUT")}),
            ),
        ] {
            assert!(
                !super::malformed_input_both_refuse(&bad, &stock, &op, &vars),
                "{}",
                bad.body
            );
        }
        // The oracle giving data, or no error.
        let with_data = ans(
            200,
            json!({"data": {"block": {"height": 1}}, "errors": err("X")}),
        );
        assert!(!super::malformed_input_both_refuse(
            &ours, &with_data, &op, &vars
        ));
        let no_err = ans(500, json!({"data": null}));
        assert!(!super::malformed_input_both_refuse(
            &ours, &no_err, &op, &vars
        ));
        // A hash-shaped argument.
        let shaped: serde_json::Map<String, serde_json::Value> = [(
            "h".to_string(),
            json!("QCOhs8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        )]
        .into_iter()
        .collect();
        assert!(!super::malformed_input_both_refuse(
            &ours, &stock, &op, &shaped
        ));
    }

    /// A replayed client document is parsed as GraphQL, so a `# kdx:`
    /// comment does not change its kind; a mutation or subscription anywhere in the document
    /// is not replayed; `operationName` selects one of several queries and is sent along.
    /// `once` sends every compared kind to the replica compare when B is a peer of our build,
    /// and keeps the oracle's, the node's and the native API's routes for the others.
    #[test]
    fn once_routes_a_peer_b_to_the_replica_compare() {
        use TargetKind::{GraphqlOracle, KdaIndexerGraphql, KdaIndexerNative};
        for k in [
            OpKind::Oracle,
            OpKind::Pact,
            OpKind::NotSupported,
            OpKind::NodeTx,
            OpKind::NodeBlock,
            OpKind::NodeBalance,
        ] {
            assert_eq!(
                once_route(k, Some(KdaIndexerGraphql)),
                OnceRoute::Replica,
                "{k:?}"
            );
        }
        for k in [OpKind::Tip, OpKind::Subscription] {
            assert_eq!(
                once_route(k, Some(KdaIndexerGraphql)),
                OnceRoute::Skip,
                "{k:?}"
            );
        }
        assert_eq!(
            once_route(OpKind::Oracle, Some(GraphqlOracle)),
            OnceRoute::Oracle
        );
        assert_eq!(
            once_route(OpKind::Pact, Some(GraphqlOracle)),
            OnceRoute::Pact
        );
        assert_eq!(once_route(OpKind::NodeTx, None), OnceRoute::NodeTx);
        assert_eq!(
            once_route(OpKind::NodeBalance, Some(KdaIndexerNative)),
            OnceRoute::NativeBalance
        );
    }

    #[test]
    fn replay_op_ignores_directives_and_rejects_non_queries() {
        use super::{body_of, replay_op, OpKind, ReplayReject};
        let bounded = "query Q($height: Int!) { block(height: $height) { hash } }";
        let plain = replay_op(bounded, None).unwrap();
        assert_eq!(plain.kind, OpKind::Oracle);
        assert_eq!(plain.roots, ["block"]);
        assert!(plain.vars[0].required);
        for d in ["tip", "pact", "node-tx", "oracle", "bogus"] {
            let doc = format!("# kdx:{d}\n{bounded}");
            let op = replay_op(&doc, None).unwrap();
            assert_eq!(op.kind, OpKind::Oracle, "# kdx:{d} was obeyed");
        }
        let tip = replay_op("# kdx:oracle\n{ lastBlockHeight }", None).unwrap();
        assert_eq!(
            tip.kind,
            OpKind::Tip,
            "a directive cannot turn a tip query into a compared one"
        );
        for doc in [
            "mutation M { x }",
            "subscription S { newBlocks { hash } }",
            "query A { lastBlockHeight } mutation B { x }",
            "query A { lastBlockHeight } subscription B { events { name } }",
            "query A { lastBlockHeight }\n# kdx:oracle\nmutation B { x }",
        ] {
            for name in [None, Some("A"), Some("B")] {
                assert_eq!(
                    replay_op(doc, name).unwrap_err(),
                    ReplayReject::NotQuery,
                    "{doc} / {name:?}"
                );
            }
        }
        assert_eq!(
            replay_op("query {", None).unwrap_err(),
            ReplayReject::NotParsed
        );
        let multi = "query A { lastBlockHeight } query B($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }";
        assert_eq!(replay_op(multi, None).unwrap_err(), ReplayReject::NotParsed);
        assert_eq!(
            replay_op(multi, Some("C")).unwrap_err(),
            ReplayReject::NotParsed
        );
        let b = replay_op(multi, Some("B")).unwrap();
        assert_eq!(
            (b.kind, b.roots.clone()),
            (OpKind::Oracle, vec!["transaction".to_string()])
        );
        let body = body_of(&b, &serde_json::Map::new());
        assert_eq!(body["operationName"], "B");
        assert_eq!(body["query"], multi);
        assert_eq!(replay_op(multi, Some("A")).unwrap().kind, OpKind::Tip);
        assert_eq!(
            replay_op(bounded, Some("Other")).unwrap_err(),
            ReplayReject::NotParsed
        );
        assert!(body_of(&plain, &serde_json::Map::new())
            .get("operationName")
            .is_none());
        // Inline literal arguments bound the answer as variables do, through aliases too.
        let aliased = r#"{ a0: fungibleAccountsByPublicKey(publicKey:"00aa", fungibleName:"coin"){ accountName } a1: fungibleAccountsByPublicKey(publicKey:"00ab", fungibleName:"coin"){ accountName } }"#;
        let op = replay_op(aliased, None).unwrap();
        assert_eq!(op.kind, OpKind::Oracle);
        assert_eq!(op.roots, ["fungibleAccountsByPublicKey"; 2]);
        assert!(op.vars.is_empty());
        assert_eq!(
            replay_op(r#"{ block(height: 5) { hash } }"#, None)
                .unwrap()
                .kind,
            OpKind::Oracle
        );
        for doc in [
            // A null literal bounds nothing; an unbounded argument name neither.
            "{ fungibleAccountsByPublicKey(publicKey: null) { accountName } }",
            r#"{ transactions(first: 5) { totalCount } }"#,
            // A tip root stays tip-only with a bounding literal.
            r#"{ a: block(height: 5) { hash } lastBlockHeight }"#,
        ] {
            assert_eq!(replay_op(doc, None).unwrap().kind, OpKind::Tip, "{doc}");
        }
        // Bounded only by literals: marked, so the stock oracle pair skips it.
        assert!(op.bounded_by_literal);
        assert!(!plain.bounded_by_literal);
        // Variables mixed with literals: a bounding variable makes it a variable-bounded
        // document; a non-bounding variable next to a bounding literal does not.
        let mixed = |doc: &str| {
            let op = replay_op(doc, None).unwrap();
            (op.kind, op.bounded_by_literal)
        };
        assert_eq!(
            mixed(
                r#"query($height: Int!) { block(height: $height) { hash } b: block(hash: "x") { height } }"#
            ),
            (OpKind::Oracle, false)
        );
        assert_eq!(
            mixed(
                r#"query($fungibleName: String) { fungibleAccountsByPublicKey(publicKey: "00aa", fungibleName: $fungibleName) { accountName } }"#
            ),
            (OpKind::Oracle, true)
        );
        assert_eq!(
            mixed("query($first: Int) { transactions(first: $first) { totalCount } }"),
            (OpKind::Tip, false)
        );
        // A named operation of a multi-operation document, chosen by `operationName`: only its
        // own literals count.
        let multi_lit = r#"query A { lastBlockHeight } query B { block(height: 5) { hash } }"#;
        let b = replay_op(multi_lit, Some("B")).unwrap();
        assert_eq!((b.kind, b.bounded_by_literal), (OpKind::Oracle, true));
        assert_eq!(b.operation_name.as_deref(), Some("B"));
        let a = replay_op(multi_lit, Some("A")).unwrap();
        assert_eq!((a.kind, a.bounded_by_literal), (OpKind::Tip, false));
        // Literals behind a root fragment spread or an inline fragment are not counted (tip).
        for doc in [
            r#"{ ...F } fragment F on Query { block(height: 5) { hash } }"#,
            r#"{ ... on Query { block(height: 5) { hash } } }"#,
        ] {
            let op = replay_op(doc, None).unwrap();
            assert_eq!(
                (op.kind, op.bounded_by_literal),
                (OpKind::Tip, false),
                "{doc}"
            );
        }
    }

    /// The count-walk fix: `data` when there is some; else the `errors` text, and whether one is a
    /// complexity `LIMIT` (in `extensions`, as ours sends it, or at the error's top level).
    #[test]
    fn fix3_page_data_keeps_the_error_and_spots_a_complexity_limit() {
        use serde_json::json;
        assert_eq!(
            super::page_data(&json!({"data": {"x": 1}})),
            Ok(json!({"x": 1}))
        );
        let ext = json!({"data": null, "errors": [{"message": "query complexity 2006 exceeds 2000",
            "extensions": {"code": "LIMIT", "limit": "complexity"}}]});
        let e = super::page_data(&ext).unwrap_err();
        assert!(e.complexity);
        assert!(
            e.text.contains("query complexity 2006 exceeds 2000"),
            "{}",
            e.text
        );
        let top = json!({"data": null, "errors": [{"message": "m", "code": "LIMIT",
            "limit": "complexity"}]});
        assert!(super::page_data(&top).unwrap_err().complexity);
        // Stock's refusal text (stock's own answer, and ours since the count-walk fix).
        let stock = json!({"errors": [{"message": "[ERROR][GRAPHQL][VALID_RANGE] Sorry, too complicated query! Exceeded the maximum allowed complexity.",
            "code": "INTERNAL_SERVER_ERROR"}]});
        assert!(super::page_data(&stock).unwrap_err().complexity);
        // Another limit, or another code: not a complexity refusal.
        let depth = json!({"errors": [{"message": "m",
            "extensions": {"code": "LIMIT", "limit": "depth"}}]});
        assert!(!super::page_data(&depth).unwrap_err().complexity);
        // The count-walk fix: ours' count-walk bound is named `counts`, and a smaller page does
        // not get past it, so the walk does not halve on it.
        let counts = json!({"errors": [{"message": "more than 2 list totalCounts in one operation",
            "extensions": {"code": "LIMIT", "limit": "counts"}}]});
        assert!(!super::page_data(&counts).unwrap_err().complexity);
        let e = super::page_data(&json!({"data": null})).unwrap_err();
        assert_eq!(
            (e.complexity, e.text.as_str()),
            (false, "no data and no errors")
        );
    }

    #[test]
    fn keysetref_names_and_f64_rereads() {
        use serde_json::json;
        assert_eq!(
            super::keysetref_name(&json!({"keysetref": {"ns": "n_e4", "ksn": "gas"}})),
            Some("n_e4.gas".into())
        );
        assert_eq!(
            super::keysetref_name(&json!({"keysetref": {"ns": null, "ksn": "ks"}})),
            Some("ks".into())
        );
        assert_eq!(
            super::keysetref_name(&json!({"keys": [], "pred": "keys-all"})),
            None
        );
        assert!(super::reread_agrees(
            "78366.18873465271",
            "78366.188734652711000000000000000000"
        ));
        assert!(!super::reread_agrees(
            "78366.1887346527",
            "78366.188734652711"
        ));
    }

    use super::*;

    fn norm(v: Value) -> Value {
        let mut v = v;
        normalize_gql(&mut v, 10_000);
        v
    }

    /// The capture-style stems (`"<Name>-<8 lowercase hex>"`) in `text`.
    fn capture_stems(text: &str) -> Vec<&str> {
        let b = text.as_bytes();
        let mut out = Vec::new();
        for (i, _) in text.match_indices('-') {
            let Some(hex) = b.get(i + 1..i + 9) else {
                continue;
            };
            let hex_ok = hex
                .iter()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(c));
            if !hex_ok || b.get(i + 9) != Some(&b'"') {
                continue;
            }
            let start = b[..i]
                .iter()
                .rposition(|c| !c.is_ascii_alphabetic())
                .map_or(0, |p| p + 1);
            if start > 0 && start < i && b[start - 1] == b'"' {
                out.push(&text[start..i + 9]);
            }
        }
        out
    }

    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                rust_files(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }

    /// No committed source names a captured operation by its capture stem (operation
    /// name plus capture sha); the capture set stays out of the public repo.
    #[test]
    fn no_capture_stems_in_sources() {
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut files = Vec::new();
        rust_files(&crates, &mut files);
        assert!(files.len() > 10);
        for f in files {
            let text = std::fs::read_to_string(&f).unwrap();
            let hits = capture_stems(&text);
            assert!(hits.is_empty(), "{}: {hits:?}", f.display());
        }
    }

    #[test]
    fn parse_variables_and_roots() {
        let op = parse_op(
            "QBlocks-test",
            "# kdx-compare note\nquery X($startHeight: Int!, $chainIds: [String!], $first: Int = 5) {\n blocksFromHeight(startHeight: $startHeight, chainIds: $chainIds, first: $first) { edges { node { hash } } }\n lastBlockHeight\n}",
            true,
        )
        .unwrap();
        let names: Vec<_> = op
            .vars
            .iter()
            .map(|v| (v.name.as_str(), v.required))
            .collect();
        assert_eq!(
            names,
            [("startHeight", true), ("chainIds", false), ("first", false)]
        );
        assert_eq!(op.roots, ["blocksFromHeight", "lastBlockHeight"]);
        // The tip root makes the document tip-relative even though it has a height variable.
        assert_eq!(op.kind, OpKind::Tip);
        let ok = parse_op(
            "a",
            "query($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }",
            false,
        )
        .unwrap();
        assert_eq!(ok.kind, OpKind::Oracle);
        let ns = parse_op(
            "p",
            "query($q: [String!]!) { pactQuery(pactQuery: $q) { chainId } }",
            true,
        )
        .unwrap();
        assert_eq!(ns.kind, OpKind::Pact, "served since the Pact compare");
        let gas = parse_op(
            "g",
            "query($input: [String!]!) { gasLimitEstimate(input: $input) { amount } }",
            true,
        )
        .unwrap();
        assert_eq!(gas.kind, OpKind::Pact);
        let sub = parse_op("s", "subscription { newBlocks { hash } }", true).unwrap();
        assert_eq!(sub.kind, OpKind::Subscription);
    }

    #[test]
    fn cursors_dropped_and_ties_are_sets() {
        let a = json!({"edges": [
            {"cursor": "x", "node": {"height": 5, "hash": "b"}},
            {"cursor": "y", "node": {"height": 5, "hash": "a"}},
            {"cursor": "z", "node": {"height": 4, "hash": "c"}}],
            "pageInfo": {"startCursor": "1", "endCursor": "2", "hasNextPage": false}});
        let b = json!({"edges": [
            {"cursor": "p", "node": {"height": 5, "hash": "a"}},
            {"cursor": "q", "node": {"height": 5, "hash": "b"}},
            {"cursor": "r", "node": {"height": 4, "hash": "c"}}],
            "pageInfo": {"startCursor": "7", "endCursor": "8", "hasNextPage": false}});
        assert!(diff(&norm(a), &norm(b)).is_empty());
        // Different sort keys are not a tie: the order matters.
        let c = json!({"edges": [{"node": {"height": 4, "hash": "c"}}, {"node": {"height": 5, "hash": "a"}}]});
        let d = json!({"edges": [{"node": {"height": 5, "hash": "a"}}, {"node": {"height": 4, "hash": "c"}}]});
        assert!(!diff(&norm(c), &norm(d)).is_empty());
    }

    #[test]
    fn rows_within_a_height_are_a_set_but_heights_keep_their_order() {
        // A transaction list seen live: one height, another creationTime order.
        let tx = |t: &str, h: u64, k: &str| json!({"node": {"hash": k, "cmd": {"meta": {"creationTime": t}}, "result": {"block": {"height": h}}}});
        let a = json!({"edges": [tx("12:55:15", 9, "q"), tx("12:55:33", 9, "l"), tx("12:55:01", 8, "z")]});
        let b = json!({"edges": [tx("12:55:33", 9, "l"), tx("12:55:15", 9, "q"), tx("12:55:01", 8, "z")]});
        assert!(diff(&norm(a), &norm(b)).is_empty());
        // A block list seen live: blocks of one height in another chain order.
        let blk = |h: u64, c: u64| json!({"node": {"height": h, "chainId": c, "creationTime": c}});
        let a = json!({"edges": [blk(5, 0), blk(5, 1), blk(5, 2)]});
        let b = json!({"edges": [blk(5, 2), blk(5, 0), blk(5, 1)]});
        assert!(diff(&norm(a), &norm(b)).is_empty());
        // Heights descending against ascending is still a diff.
        let a = json!({"edges": [blk(6, 0), blk(5, 0)]});
        let b = json!({"edges": [blk(5, 0), blk(6, 0)]});
        assert!(!diff(&norm(a), &norm(b)).is_empty());
        // A row present on one side only, within a height, is still a diff.
        let a = json!({"edges": [blk(5, 0), blk(5, 1)]});
        let b = json!({"edges": [blk(5, 0), blk(5, 3)]});
        assert!(!diff(&norm(a), &norm(b)).is_empty());
    }

    #[test]
    fn oracle_pairs_apply_the_r57_normalisers_as_visible_hits() {
        use crate::config::{FieldRule, FieldRuleKind};
        use crate::graphql_norm::{F2_PATH, F7_PATH, FIELD_PATH, TIE_CUT_PATH};
        let ans = |body: Value| Answer {
            body,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        // 60 blocks whose difficulty only differs by the oracle's float rounding, and one real
        // difference at the end: the explained leaves do not use up the 50-entry cap.
        let blocks = |last: &str| {
            let mut e: Vec<Value> = (0..60u64)
                .map(|i| json!({"node": {"height": 1000 - i, "difficulty": "1308071046363245969"}}))
                .collect();
            e.push(json!({"node": {"height": 1, "hash": last}}));
            json!({"data": {"blocksFromHeight": {"edges": e, "pageInfo": {"hasNextPage": false}}}})
        };
        let mut a = ans(blocks("x"));
        let mut b = ans(blocks("y"));
        let rounded = b
            .body
            .to_string()
            .replace("1308071046363245969", "1308071046363246000");
        b.body = serde_json::from_str(&rounded).unwrap();
        let d = compare_answers(&mut a, &mut b, u64::MAX, 10_000, &[]);
        let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            ["/data/blocksFromHeight/edges/60/node/hash", F2_PATH]
        );
        // The JSON-object rule and a per-field rule on a transaction; a double-encoded
        // nonce without its rule stays a diff.
        let tx = |nonce: &str, data: &str| json!({"data": {"transaction": {"cmd": {"nonce": nonce, "payload": {"data": data}}}}});
        let ours = tx(
            "\"2025-07-15\"",
            r#"{"k":{"pred":"keys-all","keys":["a"]}}"#,
        );
        let theirs = tx("2025-07-15", r#"{"k":{"keys":["a"],"pred":"keys-all"}}"#);
        let d = compare_answers(
            &mut ans(ours.clone()),
            &mut ans(theirs.clone()),
            u64::MAX,
            10_000,
            &[],
        );
        let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["/data/transaction/cmd/nonce", F7_PATH]);
        let rules = [FieldRule::new("cmd.nonce", FieldRuleKind::JsonUnquote)];
        let d = compare_answers(&mut ans(ours), &mut ans(theirs), u64::MAX, 10_000, &rules);
        let mut paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        paths.sort_unstable();
        assert_eq!(paths, [FIELD_PATH, F7_PATH]);
        // Both pages continue and the last height's rows were cut at different members.
        let page = |cs: &[u64]| {
            let e: Vec<Value> = cs
                .iter()
                .enumerate()
                .map(|(i, c)| json!({"node": {"height": if i == 0 { 9 } else { 8 }, "chainId": c}}))
                .collect();
            json!({"data": {"blocksFromHeight": {"edges": e, "pageInfo": {"hasNextPage": true}}}})
        };
        let d = compare_answers(
            &mut ans(page(&[0, 1, 2])),
            &mut ans(page(&[0, 3, 4])),
            u64::MAX,
            10_000,
            &[],
        );
        assert_eq!(
            d.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            [TIE_CUT_PATH]
        );
    }

    /// Important 3: a page whose rows all share one height (a block's transactions)
    /// is compared in full as a set even when both sides continue; one missing row stays a
    /// diff, and the same rows in another order match.
    #[test]
    fn a_single_height_page_with_a_missing_row_stays_a_diff() {
        let ans = |body: Value| Answer {
            body,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let page = |keys: &[&str], n: usize| {
            let e: Vec<Value> = keys
                .iter()
                .map(|k| json!({"node": {"hash": k, "result": {"height": 7}}}))
                .collect();
            json!({"data": {"transactions": {"edges": e[..n].to_vec(), "pageInfo": {"hasNextPage": true}}}})
        };
        // Ours lists r1 r2 r3; the oracle has r1 r3 r4 (r2 missing), both pages continue.
        let d = compare_answers(
            &mut ans(page(&["r1", "r2", "r3"], 3)),
            &mut ans(page(&["r1", "r3", "r4"], 3)),
            u64::MAX,
            10_000,
            &[],
        );
        assert!(!d.is_empty());
        assert!(d
            .iter()
            .all(|e| e.path.starts_with("/data/transactions/edges/")));
        // The same rows in another order: a match.
        let d = compare_answers(
            &mut ans(page(&["r1", "r2", "r3"], 3)),
            &mut ans(page(&["r3", "r1", "r2"], 3)),
            u64::MAX,
            10_000,
            &[],
        );
        assert!(d.is_empty(), "{d:?}");
    }

    /// `count_lower_bound` reads our raw `extensions` (dropped later by
    /// `normalize_gql`) and accepts only our flagged count at or below the oracle's.
    #[test]
    fn a_flagged_lower_count_is_a_visible_hit_and_unflagged_stays_a_diff() {
        use crate::graphql_norm::COUNT_LOWER_BOUND_PATH;
        let rules = [FieldRule::new("totalCount", FieldRuleKind::CountLowerBound)];
        let body = |n: u64, flag: bool| {
            let mut v = json!({"data": {"transfers": {"totalCount": n, "edges": [],
                "pageInfo": {"hasNextPage": false}}}});
            if flag {
                v["extensions"] = json!({"totalCountLowerBound": true});
            }
            Answer {
                body: v,
                status: 200,
                raw: String::new(),
                ms: Vec::new(),
            }
        };
        let paths = |d: Vec<DiffEntry>| d.into_iter().map(|e| e.path).collect::<Vec<_>>();
        let d = compare_answers(
            &mut body(1663, true),
            &mut body(4590, false),
            u64::MAX,
            10_000,
            &rules,
        );
        assert_eq!(paths(d), [COUNT_LOWER_BOUND_PATH]);
        let d = compare_answers(
            &mut body(1663, false),
            &mut body(4590, false),
            u64::MAX,
            10_000,
            &rules,
        );
        assert_eq!(paths(d), ["/data/transfers/totalCount"]);
        let d = compare_answers(
            &mut body(4600, true),
            &mut body(4590, false),
            u64::MAX,
            10_000,
            &rules,
        );
        assert_eq!(paths(d), ["/data/transfers/totalCount"]);
    }

    /// The flag explains only the sole `totalCount` outside `edges`. A lower nested count
    /// under `edges`, or one of two root-object counts, stays a diff.
    #[test]
    fn the_count_flag_never_explains_nested_or_ambiguous_counts() {
        use crate::graphql_norm::COUNT_LOWER_BOUND_PATH;
        let rules = [
            FieldRule::new("transfers.totalCount", FieldRuleKind::CountLowerBound),
            FieldRule::new("transactions.totalCount", FieldRuleKind::CountLowerBound),
        ];
        let ans = |data: Value| {
            let mut v = json!({"data": data, "extensions": {"totalCountLowerBound": true}});
            v["data"]["pageInfoPad"] = Value::Null;
            Answer {
                body: v,
                status: 200,
                raw: String::new(),
                ms: Vec::new(),
            }
        };
        let paths = |d: Vec<DiffEntry>| d.into_iter().map(|e| e.path).collect::<Vec<_>>();
        // A lower nested count under `edges`, with the flagged root count equal.
        let root = |n: u64, nested: u64| {
            json!({"txs": {"totalCount": n, "edges": [{"node": {"result":
                {"transfers": {"totalCount": nested}}}}], "pageInfo": {"hasNextPage": false}}})
        };
        let d = compare_answers(
            &mut ans(root(10, 1)),
            &mut ans(root(10, 5)),
            u64::MAX,
            10_000,
            &rules,
        );
        assert_eq!(
            paths(d),
            ["/data/txs/edges/0/node/result/transfers/totalCount"]
        );
        // Two root-object counts, one of them lower: both stay as they are.
        let two = |t: u64, x: u64| {
            json!({"fungibleAccount": {"transactions": {"totalCount": t},
                "transfers": {"totalCount": x}}})
        };
        let d = compare_answers(
            &mut ans(two(5, 1)),
            &mut ans(two(5, 9)),
            u64::MAX,
            10_000,
            &rules,
        );
        assert_eq!(paths(d), ["/data/fungibleAccount/transfers/totalCount"]);
        // The single flagged root count is still explained.
        let one = |x: u64| json!({"fungibleAccount": {"transfers": {"totalCount": x}}});
        let d = compare_answers(&mut ans(one(1)), &mut ans(one(9)), u64::MAX, 10_000, &rules);
        assert_eq!(paths(d), [COUNT_LOWER_BOUND_PATH]);
    }

    #[test]
    fn unpaired_captured_documents_by_kind() {
        let doc = |stem: &str, text: &str| parse_op(stem, text, true).unwrap();
        let ops = vec![
            doc("TipDoc", "query Query { lastBlockHeight }"),
            doc("SubDoc", "subscription NewBlocks($quantity: Int) { newBlocks(quantity: $quantity) { hash } }"),
            doc("PriceDoc", "query Query($moduleName: String!) { lastTokenPriceInKda(moduleName: $moduleName) }"),
            doc("PactDoc", "query PactQuery($code: String!) { pactQuery(pactQuery: {code: $code}) { result } }"),
            doc("BlockDoc", "query Block($hash: String!) { block(hash: $hash) { hash } }"),
            parse_op("QLastBlockHeight", "query { lastBlockHeight }", false).unwrap(),
        ];
        let u = unpaired_kinds(&ops);
        assert_eq!(
            u.iter()
                .map(|(s, k)| format!("{s}={k}"))
                .collect::<Vec<_>>(),
            // PactDoc is compared since the Pact compare (OpKind::Pact), so it is paired.
            ["PriceDoc=tip", "SubDoc=subscription", "TipDoc=tip"]
        );
        let text = crate::summary::render_unpaired(&u);
        assert!(text.contains("never paired: 3"), "{text}");
        assert!(text.contains("  tip (2): PriceDoc TipDoc\n"), "{text}");
        assert!(text.contains("  subscription (1): SubDoc\n"), "{text}");
        assert!(!text.contains("PactDoc"), "{text}");
    }

    #[test]
    fn h_p_a_first_page_error_answer_is_the_fault_marker() {
        use crate::report::{DiffEntry, DiffKind};
        let a = json!({"data": null, "errors": [{"message": "request deadline exceeded",
            "extensions": {"code": "TIMEOUT"}}]});
        let b = json!({"data": {"transactions": {"edges": []}}});
        let e = |p: &str, k: DiffKind| DiffEntry {
            path: p.into(),
            kind: k,
            a: None,
            b: None,
        };
        let stored = || vec![e("/data", DiffKind::Type), e("/errors", DiffKind::Extra)];
        let mut d = stored();
        first_page_error_fault(&a, 200, &b, &mut d);
        assert_eq!(d.len(), 1, "{d:?}");
        assert_eq!(d[0].path, FIRST_PAGE_FAULT_PATH);
        let why = d[0].a.as_ref().unwrap()["why"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(why.contains("request deadline exceeded"), "{why}");
        // Another difference stays; a 5xx is not ours' fault; an oracle error too.
        let mut d = stored();
        d.push(e("/extensions", DiffKind::Extra));
        first_page_error_fault(&a, 200, &b, &mut d);
        assert!(d.iter().any(|x| x.path == "/extensions"), "{d:?}");
        for (st, bb) in [
            (503, b.clone()),
            (200, json!({"data": null, "errors": [{}]})),
        ] {
            let mut d = stored();
            first_page_error_fault(&a, st, &bb, &mut d);
            assert!(d.iter().all(|x| x.path != FIRST_PAGE_FAULT_PATH), "{d:?}");
        }
    }

    #[test]
    fn numbers_by_decimal_value_and_big_ints_either_way() {
        assert!(diff(&norm(json!({"x": 9.99})), &norm(json!({"x": 9.990}))).is_empty());
        assert!(diff(
            &norm(json!({"d": 32876630560156508u64})),
            &norm(json!({"d": "32876630560156508"}))
        )
        .is_empty());
        // A small number against a string is a format difference.
        assert!(!diff(&norm(json!({"g": 600})), &norm(json!({"g": "600"}))).is_empty());
        assert!(!diff(&norm(json!({"g": 600})), &norm(json!({"g": 601}))).is_empty());
    }

    #[test]
    fn total_count_is_capped_and_errors_reduce_to_codes() {
        assert!(diff(
            &norm(json!({"totalCount": 15000})),
            &norm(json!({"totalCount": 10000}))
        )
        .is_empty());
        assert!(!diff(
            &norm(json!({"totalCount": 9})),
            &norm(json!({"totalCount": 10}))
        )
        .is_empty());
        let a = json!({"errors": [{"message": "x", "extensions": {"code": "BAD_USER_INPUT"}}]});
        let b = json!({"errors": [{"message": "y", "code": "BAD_USER_INPUT"}]});
        assert!(diff(&norm(a), &norm(b)).is_empty());
    }

    #[test]
    fn rows_above_the_cap_are_dropped() {
        let mut d = json!({"c": {"edges": [{"node": {"height": 9}}, {"node": {"result": {"height": 3}}}], "pageInfo": {"hasNextPage": true}}});
        assert_eq!(drop_above(&mut d, 5), 1);
        assert_eq!(edges_len(&mut d), 1);
    }

    /// The node's command is the referee of `signers.scheme`: a present scheme must match
    /// and an absent one must be null in ours.
    #[test]
    fn node_tx_pair_checks_the_signer_scheme_against_the_nodes_command() {
        let s = |signers: Value| Sample {
            chain: 3,
            height: 100,
            block_hash: "H".into(),
            request_key: "R".into(),
            accounts: vec![],
            header: Value::Null,
            meta: json!({"sender": "k:a"}),
            signers,
        };
        let poll = json!({"result": {"status": "success"}, "gas": 5,
            "metaData": {"blockHeight": 100, "blockHash": "H"}});
        let ours = |signers: Value| {
            json!({"hash": "R", "cmd": {"meta": {"chainId": 3, "sender": "k:a"},
                "signers": signers},
                "result": {"gas": 5, "height": 100, "badResult": null,
                    "block": {"hash": "H", "chainId": 3}}})
        };
        let d = |sample: &Sample, t: Value| {
            let (mut a, mut b) = node_tx_views(&t, &poll, sample);
            normalize_gql(&mut a, u64::MAX);
            normalize_gql(&mut b, u64::MAX);
            diff(&a, &b)
        };
        // The node's scheme present: ours must carry it.
        let present = s(json!([{"pubKey": "ab", "scheme": "WebAuthn"}]));
        let x = d(&present, ours(json!([{"scheme": "WebAuthn"}])));
        assert!(x.is_empty(), "{x:?}");
        assert!(!d(&present, ours(json!([{"scheme": "ED25519"}]))).is_empty());
        assert!(!d(&present, ours(json!([{"scheme": null}]))).is_empty());
        // The node's scheme absent (or null) equals ours "" (the ruled form)...
        let absent = s(json!([{"pubKey": "ab"}]));
        let x = d(&absent, ours(json!([{"scheme": ""}])));
        assert!(x.is_empty(), "{x:?}");
        let null = s(json!([{"pubKey": "ab", "scheme": null}]));
        assert!(d(&null, ours(json!([{"scheme": ""}]))).is_empty());
        // ... and no other pair: ours non-empty or null against absent, ours "" against a
        // present scheme.
        assert!(!d(&absent, ours(json!([{"scheme": "ED25519"}]))).is_empty());
        assert!(!d(&absent, ours(json!([{"scheme": null}]))).is_empty());
        assert!(!d(&absent, ours(json!([{}]))).is_empty());
        assert!(!d(&present, ours(json!([{"scheme": ""}]))).is_empty());
        let ed = s(json!([{"pubKey": "ab", "scheme": "ED25519"}]));
        assert!(!d(&ed, ours(json!([{"scheme": ""}]))).is_empty());
        // One signer of two off is still a diff.
        let two = s(json!([{"pubKey": "ab"}, {"pubKey": "cd", "scheme": "WebAuthn"}]));
        assert!(d(&two, ours(json!([{"scheme": ""}, {"scheme": "WebAuthn"}]))).is_empty());
        assert!(!d(&two, ours(json!([{"scheme": ""}, {"scheme": ""}]))).is_empty());
    }

    #[test]
    fn variables_follow_the_sample() {
        let op = parse_op(
            "t",
            "query($accountName: String, $startHeight: Int!, $chainIds: [String!], $first: Int, $after: String) { transactions(accountName: $accountName) { totalCount } }",
            false,
        )
        .unwrap();
        let s = Sample {
            chain: 3,
            height: 100,
            block_hash: "H".into(),
            request_key: "R".into(),
            accounts: vec!["k:a".into()],
            header: Value::Null,
            meta: Value::Null,
            signers: Value::Null,
        };
        let mut rng = StdRng::seed_from_u64(1);
        let v = vars_for(&op, &s, &mut rng).unwrap();
        assert_eq!(v["accountName"], "k:a");
        assert_eq!(v["startHeight"], 100);
        assert_eq!(v["chainIds"], json!(["3"]));
        assert_eq!(v["first"], 10);
        assert!(v["after"].is_null());
        let none = Sample {
            accounts: vec![],
            ..s
        };
        let strict = parse_op(
            "u",
            "query($accountName: String!) { fungibleAccount(accountName: $accountName) { id } }",
            false,
        )
        .unwrap();
        assert!(vars_for(&strict, &none, &mut rng).is_none());
    }

    #[test]
    fn our_own_operations_load_with_the_right_kinds() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
        let ops = load_dir(&dir, false, &[]).unwrap();
        let kind = |s: &str| ops.iter().find(|o| o.stem == s).map(|o| o.kind);
        assert_eq!(kind("NodeTx"), Some(OpKind::NodeTx));
        assert_eq!(kind("NodeBlock"), Some(OpKind::NodeBlock));
        assert_eq!(kind("NodeBalance"), Some(OpKind::NodeBalance));
        assert_eq!(kind("QLastBlockHeight"), Some(OpKind::Tip));
        assert_eq!(kind("QPactQuery"), Some(OpKind::Pact));
        assert_eq!(kind("QGasLimitEstimate"), Some(OpKind::Pact));
        // One per v1 root field with inputs: all of them are height-bounded oracle documents.
        let roots: std::collections::BTreeSet<_> = ops
            .iter()
            .filter(|o| o.kind == OpKind::Oracle)
            .flat_map(|o| o.roots.clone())
            .collect();
        for r in [
            "block",
            "blocksFromHeight",
            "transaction",
            "transactions",
            "transactionsByPublicKey",
            "transfers",
            "events",
            "fungibleAccount",
            "fungibleChainAccount",
            "fungibleChainAccounts",
            "fungibleAccountsByPublicKey",
            "nonFungibleAccount",
            "node",
        ] {
            assert!(roots.contains(r), "no own operation for {r}");
        }
        assert!(ops.iter().all(|o| o.kind != OpKind::Subscription));
    }

    #[test]
    fn captured_example_variables_and_names() {
        let t = "# x\n\n## query\nquery A { a }\n\n## example variables\n{\"accountName\":\"k:<account>\",\"first\":10,\"last\":null}\n\n## response shape\n{ \"data\": {} }";
        let m = example_vars(t);
        assert_eq!(m["first"], 10);
        assert!(m["last"].is_null());
        assert_eq!(m.len(), 3);
    }

    /// A mock GraphQL server whose `blocksFromHeight` connection has 7 rows served 3 at a time,
    /// with opaque cursors; `skew` makes it answer 2 rows per page and hides the last one.
    async fn mock(skew: bool) -> String {
        use axum::{routing::post, Json, Router};
        let app = Router::new().route(
            "/graphql",
            post(move |Json(req): Json<Value>| async move {
                let after = req["variables"]["after"]
                    .as_str()
                    .and_then(|c| c.strip_prefix("c"))
                    .and_then(|n| n.parse::<usize>().ok())
                    .unwrap_or(0);
                let size = if skew { 2 } else { 3 };
                let total = 7;
                let end = (after + size).min(total);
                let edges: Vec<Value> = (after..end)
                    .map(|i| json!({"cursor": format!("c{}", i + 1), "node": {"height": 100 + i, "hash": format!("h{i}")}}))
                    .collect();
                Json(json!({"data": {"blocksFromHeight": {"edges": edges,
                    "pageInfo": {"hasNextPage": end < total, "endCursor": format!("c{end}")}}}}))
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        format!("http://{addr}/graphql")
    }

    fn target(url: &str, name: &str) -> Target {
        Target::new(
            name,
            url.parse().unwrap(),
            TargetKind::KdaIndexerGraphql,
            Duration::from_secs(5),
            crate::target::Limiter::new(1000.0),
            1 << 20,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn pages_are_followed_and_a_page_size_cut_is_an_allowlisted_hit() {
        let op = parse_op(
            "QBlocksFromHeight",
            "query($startHeight: Int!, $first: Int, $after: String) { blocksFromHeight(startHeight: $startHeight, first: $first, after: $after) { edges { cursor node { height hash } } pageInfo { hasNextPage endCursor } } }",
            false,
        )
        .unwrap();
        let mut vars = Map::new();
        vars.insert("startHeight".into(), json!(100));
        vars.insert("first".into(), json!(3));
        vars.insert("after".into(), Value::Null);
        let (ta, tb) = (
            target(&mock(false).await, "a"),
            target(&mock(true).await, "b"),
        );
        // Depth 1 follows one more page: 3 + 3 rows on A, 2 + 2 on B.
        let mut a = fetch_pages(&ta, &op, &vars, 1, true).await.unwrap();
        let mut b = fetch_pages(&tb, &op, &vars, 1, false).await.unwrap();
        assert_eq!(edges_len(&mut a.body["data"]), 6);
        assert_eq!(edges_len(&mut b.body["data"]), 4);
        assert_eq!(a.ms.len(), 2);
        // The longer side is cut to the shorter one; the only entry is the visible hit.
        let d = compare_answers(&mut a, &mut b, u64::MAX, 10_000, &[]);
        assert_eq!(
            d.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            [PAGE_CUT_PATH]
        );
        // Everything followed: both have all 7 rows and match without any hit.
        let mut a = fetch_pages(&ta, &op, &vars, 5, true).await.unwrap();
        let mut b = fetch_pages(&tb, &op, &vars, 5, false).await.unwrap();
        assert!(compare_answers(&mut a, &mut b, u64::MAX, 10_000, &[]).is_empty());
        // Rows above the oracle's ceiling are dropped from both sides and recorded.
        let mut a = fetch_pages(&ta, &op, &vars, 5, true).await.unwrap();
        let mut b = fetch_pages(&tb, &op, &vars, 5, false).await.unwrap();
        let d = compare_answers(&mut a, &mut b, 103, 10_000, &[]);
        assert_eq!(
            d.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
            [ORACLE_STALL_PATH]
        );
        assert_eq!(edges_len(&mut a.body["data"]), 4);
    }

    #[test]
    fn the_shipped_allowlist_covers_exactly_the_visible_graphql_hits() {
        let allow = crate::allowlist::Allowlist::load(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../compare/allowlist.toml")
                .as_path(),
        )
        .unwrap();
        let entry = |path: &str, kind| DiffEntry {
            path: path.into(),
            kind,
            a: None,
            b: None,
        };
        use crate::graphql_norm::{
            BY_KEY_EXTRA_PATH, COUNT_LOWER_BOUND_PATH, COUNT_SELF_CONSISTENT_PATH, F2_PATH,
            F7_PATH, FIELD_PATH, ORACLE_EMPTY_PATH, ORPHAN_DUPES_PATH, STRIPS_QUOTES_PATH,
            TIE_CUT_PATH,
        };
        use crate::graphql_scope::SCOPED_FINISHED_PATH;
        let hits = [
            PAGE_CUT_PATH,
            ORACLE_STALL_PATH,
            F2_PATH,
            F7_PATH,
            FIELD_PATH,
            TIE_CUT_PATH,
            ORACLE_EMPTY_PATH,
            ORPHAN_DUPES_PATH,
            BY_KEY_EXTRA_PATH,
            STRIPS_QUOTES_PATH,
            COUNT_SELF_CONSISTENT_PATH,
            SCOPED_FINISHED_PATH,
            crate::graphql_window::WINDOW_PATH,
            crate::graphql_window::ORDER_INDEX_PATH,
            crate::graphql_window::PAYLOAD_DATA_PATH,
            crate::graphql_norm::H9_PATH,
        ]
        .map(|p| entry(p, DiffKind::Changed));
        let (un, ids) = allow.classify_request(&RouteKind::Other, "graphql:QBlock", &[], &hits);
        assert!(un.is_empty(), "{un:?}");
        assert_eq!(ids.len(), 16);
        // Decided 2026-11-26: `totalCount` is exact, so a capped or lower-bound
        // count is no longer explained by any entry.
        for p in [TOTALCOUNT_CAP_PATH, COUNT_LOWER_BOUND_PATH] {
            let (un, _) = allow.classify_request(
                &RouteKind::Other,
                "graphql:QBlock",
                &[],
                &[entry(p, DiffKind::Changed)],
            );
            assert_eq!(un.len(), 1, "{p} is unexplained");
        }
        // One entry per new rule, PROPOSED until the FV preconditions flip it.
        for id in [
            "graphql-h7-window-referee",
            "graphql-h8-transfer-order-index",
            "graphql-h9-creation-time-fraction",
            "graphql-r62-payload-data",
        ] {
            assert!(ids.iter().any(|i| i == id), "{id} not hit: {ids:?}");
            let e = allow.entries.iter().find(|e| e.id == id).unwrap();
            assert!(
                (e.owner_note.starts_with("PROPOSED")
                    || e.owner_note.starts_with("ACCEPTED after a sampled review"))
                    && e.ruling.starts_with("Accepted after a sampled review"),
                "{id}: {e:?}"
            );
        }
        // The newer harness entries are each PROPOSED with a reason and a
        // ruling, and each matches only its own visible hit (no wildcard), which only its
        // rule emits.
        for id in [
            "search-tie-order",
            "graphql-r60-scoped-list",
            "graphql-h7-window-referee",
            "graphql-h8-transfer-order-index",
            "graphql-h9-creation-time-fraction",
            "graphql-r62-payload-data",
        ] {
            let e = allow.entries.iter().find(|e| e.id == id).unwrap();
            let ruled = ["after a sampled review", "the full-store comparison"]
                .iter()
                .any(|r| e.owner_note.contains(r) || e.reason.contains(r) || e.ruling.contains(r));
            assert!(
                (e.owner_note.starts_with("PROPOSED")
                    || e.owner_note.starts_with("ACCEPTED after a sampled review"))
                    && ruled
                    && !e.reason.is_empty(),
                "{id}: {e:?}"
            );
            assert!(
                e.json_path_glob.starts_with("/~") && !e.json_path_glob.contains('*'),
                "{id}: {e:?}"
            );
        }
        let tie = [entry("/~search-tie-order", DiffKind::Changed)];
        let (un, _) = allow.classify_request(&RouteKind::Other, "graphql:QBlock", &[], &tie);
        assert_eq!(un.len(), 1, "search-tie-order matches /txs/search only");
        // The harness-limit rule's unfinished lists and harness limits are never allowlisted.
        // Nor a short page of ours, a follow-page fault of ours, the merged-bytes
        // cap or rows the window referee left undecided.
        for p in [
            crate::graphql_scope::UNFINISHED_PATH,
            crate::graphql_scope::MAX_PAGES_PATH,
            crate::graphql_scope::HARNESS_LIMIT_PATH,
            crate::graphql_window::SHORT_PAGE_PATH,
            crate::graphql_window::UNDECIDED_PATH,
            FOLLOW_PAGE_FAULT_PATH,
            FIRST_PAGE_FAULT_PATH,
            MERGED_BYTES_PATH,
        ] {
            let (un, _) = allow.classify_request(
                &RouteKind::Other,
                "graphql:QBlock",
                &[],
                &[entry(p, DiffKind::Changed)],
            );
            assert_eq!(un.len(), 1, "{p}");
        }
        // The window referee replaces the earlier page-cut rule; a row it cannot explain is
        // never allowlisted.
        assert!(!allow
            .entries
            .iter()
            .any(|e| e.id == "graphql-h5-boundary-cut"));
        let row = [entry(crate::graphql_window::ROW_PATH, DiffKind::Changed)];
        let (un, _) = allow.classify_request(&RouteKind::Other, "graphql:QBlock", &[], &row);
        assert_eq!(un.len(), 1);
        for id in [
            "graphql-r60-oracle-strips-quotes",
            "graphql-r60-count-self-consistent",
            "graphql-r60-scoped-list",
            "graphql-r58-oracle-empty",
            "graphql-r58-oracle-orphan-dupes",
            "graphql-r58-by-key-extra-row",
        ] {
            assert!(ids.iter().any(|i| i == id), "{id} not hit: {ids:?}");
        }
        // A real difference on a GraphQL request is not allowlisted.
        let real = [entry("/data/block/hash", DiffKind::Changed)];
        let (un, _) = allow.classify_request(&RouteKind::Other, "graphql:QBlock", &[], &real);
        assert_eq!(un.len(), 1);
    }

    /// The 2026-12-01 known classes through the whole compare (`compare_answers_with`):
    /// the live transfers pair (`last: 4`) is the row-order hit alone, the `last: 1` pair
    /// stays a diff; the live `isCoinbase` pair (same rows, `badResult` key order, the
    /// oracle's count 1) is the count hit and the JSON-object hit alone, and with one row
    /// changed the count stays a diff.
    #[test]
    fn known_classes_through_the_compare() {
        use crate::config::{FieldRule, FieldRuleKind};
        let ans = |body: Value| Answer {
            body,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let rules = [
            FieldRule::new("transfers", FieldRuleKind::OracleRowOrder),
            FieldRule::new(
                "transactions.totalCount",
                FieldRuleKind::CountSelfConsistent,
            ),
        ];
        let paths = |a: Value, b: Value| -> Vec<String> {
            compare_answers_with(&mut ans(a), &mut ans(b), u64::MAX, 10_000, &rules, false)
                .into_iter()
                .map(|d| d.path)
                .collect()
        };
        let t = |h: u64, rk: &str, amt: &str| {
            json!({"cursor": "x", "node": {"amount": amt, "requestKey": rk,
                "creationTime": "2021-07-30T15:58:19.000Z", "block": {"height": h, "chainId": "0"}}})
        };
        let xfers = |rows: Vec<Value>| {
            json!({"data": {"transfers": {"totalCount": 47, "edges": rows,
                "pageInfo": {"hasNextPage": false, "hasPreviousPage": true}}}})
        };
        let p = paths(
            xfers(vec![
                t(1842054, "YM", "5"),
                t(1842008, "QZ", "150000"),
                t(1841997, "Rt", "1"),
            ]),
            xfers(vec![
                t(1842054, "YM", "5"),
                t(1841997, "Rt", "1"),
                t(1842008, "QZ", "150000"),
            ]),
        );
        assert_eq!(p, [crate::graphql_norm::ROW_ORDER_PATH], "{p:?}");
        let p = paths(
            xfers(vec![t(1841997, "Rt", "1")]),
            xfers(vec![t(1842008, "QZ", "150000")]),
        );
        assert!(p.iter().any(|x| !x.starts_with("/~")), "{p:?}");
        let tx = |h: &str, bad: &str| {
            json!({"cursor": "c", "node": {"hash": h, "cmd": {"meta": {"chainId": 2}},
                "result": {"badResult": bad, "gas": "800", "block": {"height": 3474957, "canonical": true}}}})
        };
        let txs = |n: u64, rows: Vec<Value>| {
            json!({"data": {"transactions": {"totalCount": n, "edges": rows,
                "pageInfo": {"hasNextPage": false, "hasPreviousPage": false}}}})
        };
        let ours = || {
            txs(
                3,
                vec![
                    tx("ImtWNHl4", "null"),
                    tx("bp0-5rbQ", r#"{"callStack":[],"type":"EvalError"}"#),
                    tx("TsfyhGLX", r#"{"callStack":[],"type":"EvalError"}"#),
                ],
            )
        };
        let theirs = |third: &str| {
            txs(
                1,
                vec![
                    tx("ImtWNHl4", "null"),
                    tx("bp0-5rbQ", r#"{"type":"EvalError","callStack":[]}"#),
                    tx(third, r#"{"type":"EvalError","callStack":[]}"#),
                ],
            )
        };
        let p = paths(ours(), theirs("TsfyhGLX"));
        assert!(p.iter().all(|x| x.starts_with("/~")), "{p:?}");
        assert!(
            p.iter()
                .any(|x| x == crate::graphql_norm::COUNT_SELF_CONSISTENT_PATH),
            "{p:?}"
        );
        let p = paths(ours(), theirs("OTHERrow"));
        assert!(
            p.iter().any(|x| x == "/data/transactions/totalCount"),
            "{p:?}"
        );
    }

    /// The bounded-list set compare in the compare: nested block and tx lists, and a root list of
    /// one block or tx, compare as sets; a root list of one block is never cut to a common prefix,
    /// so a page still cut after paging stays a diff; an account list keeps its order.
    #[test]
    fn h2_block_and_tx_lists_compare_as_sets() {
        let ans = |body: Value| Answer {
            body,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let rows = |ids: &[&str]| -> Vec<Value> {
            ids.iter().map(|i| json!({"node": {"id": i}})).collect()
        };
        let cmp = |a: Value, b: Value, scoped: bool| {
            compare_answers_with(&mut ans(a), &mut ans(b), u64::MAX, 10_000, &[], scoped)
        };
        // QBlock events in another order (seen live: ours orderIndex 3,2,1,0, the oracle 0..3).
        let block = |ids: &[&str]| {
            json!({"data": {"block": {"hash": "B",
            "events": {"totalCount": 4, "edges": rows(ids)}}}})
        };
        assert!(cmp(
            block(&["3", "2", "1", "0"]),
            block(&["0", "1", "2", "3"]),
            false
        )
        .is_empty());
        // ... but a row of another id is a diff.
        assert!(!cmp(
            block(&["3", "2", "1", "0"]),
            block(&["0", "1", "2", "4"]),
            false
        )
        .is_empty());
        // A tx's transfers (QTransactionByKey, nested under result).
        let tx = |ids: &[&str]| {
            json!({"data": {"transaction": {"hash": "R",
            "result": {"transfers": {"edges": rows(ids)}}}}})
        };
        assert!(cmp(tx(&["4", "0"]), tx(&["0", "4"]), false).is_empty());
        // A root list of one block (QTransactionsByBlock): a set when scoped ...
        let root = |ids: &[&str], next: bool| {
            json!({"data": {"transactions": {
            "edges": rows(ids), "pageInfo": {"hasNextPage": next}}}})
        };
        assert!(cmp(root(&["b", "a"], false), root(&["a", "b"], false), true).is_empty());
        // ... and a page still cut after paging is not cut to the common prefix.
        let d = cmp(root(&["a", "b", "c"], false), root(&["a", "b"], true), true);
        assert!(
            d.iter().any(|e| e.path.starts_with("/data/transactions")),
            "{d:?}"
        );
        assert!(d.iter().all(|e| e.path != PAGE_CUT_PATH));
        // An account-scoped root list is not scoped: order differences across rows stay.
        let acct = |ids: &[(&str, u32)]| {
            json!({"data": {"transfers": {"edges": ids.iter()
            .map(|(i, h)| json!({"node": {"id": i, "height": h}})).collect::<Vec<_>>(),
            "pageInfo": {"hasNextPage": false}}}})
        };
        // The same (id, height) rows in two orders: a set compare would call them equal.
        assert!(!cmp(
            acct(&[("a", 1), ("b", 0)]),
            acct(&[("b", 0), ("a", 1)]),
            false
        )
        .is_empty());
        // The count rule's visible hit through the compare.
        let r = [FieldRule::new(
            "transactions.totalCount",
            FieldRuleKind::CountSelfConsistent,
        )];
        let counted = |n: u64, ids: &[&str]| {
            json!({"data": {"transactions": {"totalCount": n,
            "edges": rows(ids), "pageInfo": {"hasNextPage": false}}}})
        };
        // The oracle's count below its own edges (ours 4 of 4): explained.
        let ids = ["a", "b", "c", "d"];
        let d = compare_answers(
            &mut ans(counted(4, &ids)),
            &mut ans(counted(1, &ids)),
            u64::MAX,
            10_000,
            &r,
        );
        let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, [crate::graphql_norm::COUNT_SELF_CONSISTENT_PATH]);
        // The oracle's count above its own edges (ours 1 of 1 against 3) stays a diff.
        let d = compare_answers(
            &mut ans(counted(1, &["a"])),
            &mut ans(counted(3, &["a"])),
            u64::MAX,
            10_000,
            &r,
        );
        assert!(
            d.iter().any(|e| e.path == "/data/transactions/totalCount"),
            "{d:?}"
        );
    }

    #[test]
    fn base64_matches_the_relay_id_form() {
        assert_eq!(base64_std(b"Block:S6LBhIyO"), "QmxvY2s6UzZMQmhJeU8=");
    }

    /// `nonFungibleTokenBalances` lists compare unordered, by `(chainId, tokenId)`: the
    /// oracle orders them by its own ingestion id, which chain data does not tell.
    mod nft_balance_order {
        use super::*;
        use crate::graphql_norm::NFT_BALANCE_ORDER_PATH as HIT;

        fn ans(body: Value) -> Answer {
            Answer {
                body,
                status: 200,
                raw: String::new(),
                ms: Vec::new(),
            }
        }

        fn paths(a: Value, b: Value) -> Vec<String> {
            compare_answers_with(&mut ans(a), &mut ans(b), u64::MAX, 10_000, &[], false)
                .into_iter()
                .map(|d| d.path)
                .collect()
        }

        fn row(chain: &str, token: &str, bal: &str) -> Value {
            json!({"chainId": chain, "tokenId": token, "balance": bal, "info": {"uri": token}})
        }

        fn account(rows: Vec<Value>) -> Value {
            json!({"data": {"nonFungibleAccount": {"accountName": "k:x",
                "nonFungibleTokenBalances": rows}}})
        }

        /// Ours' documented order: the token's blake2b-128, then the chain (one ledger).
        fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
            rows.sort_by_key(|r| {
                let c = r["chainId"].as_str().and_then(|c| c.parse::<u64>().ok());
                let t = r["tokenId"].as_str().unwrap();
                (kdx_types::hash::blake2b_128(t.as_bytes()), c)
            });
            rows
        }

        const LIST: &str = "/data/nonFungibleAccount/nonFungibleTokenBalances";

        #[test]
        fn same_rows_in_another_order_are_the_hit_alone() {
            let ours = sorted(vec![
                row("1", "t:a", "1"),
                row("1", "t:b", "2"),
                row("2", "t:c", "3"),
            ]);
            let theirs = vec![ours[2].clone(), ours[0].clone(), ours[1].clone()];
            assert_eq!(paths(account(ours), account(theirs)), [HIT]);
        }

        #[test]
        fn same_order_is_no_hit_at_all() {
            let rows = vec![row("1", "t:a", "1"), row("2", "t:c", "3")];
            assert!(paths(account(rows.clone()), account(rows)).is_empty());
        }

        #[test]
        fn one_balance_differing_is_reported_at_its_row_in_ours_order() {
            let ours = sorted(vec![
                row("1", "t:a", "1"),
                row("1", "t:b", "2"),
                row("2", "t:c", "3"),
            ]);
            // Stock lists them the other way round, its `t:b` holding with another balance.
            let theirs: Vec<Value> = ours
                .iter()
                .rev()
                .map(|r| {
                    if r["tokenId"] == "t:b" {
                        row("1", "t:b", "9")
                    } else {
                        r.clone()
                    }
                })
                .collect();
            let at = ours.iter().position(|r| r["tokenId"] == "t:b").unwrap();
            assert_eq!(
                paths(account(ours), account(theirs)),
                [format!("{LIST}/{at}/balance"), HIT.to_string()],
            );
        }

        #[test]
        fn a_row_only_in_ours_or_only_in_stock_is_reported() {
            let ours = sorted(vec![row("1", "t:a", "1"), row("1", "t:b", "2")]);
            // Only in ours, in the middle and at the end.
            let p = paths(account(ours.clone()), account(vec![ours[1].clone()]));
            assert_eq!(p, [format!("{LIST}/0")], "{p:?}");
            let p = paths(account(ours.clone()), account(vec![ours[0].clone()]));
            assert_eq!(p, [format!("{LIST}/1")], "{p:?}");
            // Only in stock, listed in another order than ours' rows: with `chainId` selected
            // the chain-rows marker takes the row out (the rest aligns). The marker is no
            // accepted gap here: on the non-fungible operations no allowlist entry matches
            // it, so the record is unexplained (see `allowlist.rs`, the `diff` assertion).
            let extra = row("3", "t:z", "5");
            let theirs = vec![extra.clone(), ours[1].clone(), ours[0].clone()];
            let p = paths(account(ours.clone()), account(theirs));
            assert_eq!(p, [HIT, "/~known-gap-missing-chain-rows"], "{p:?}");
            // Without `chainId` selected the row is a `Missing` entry past ours' last index.
            let r = |t: &str| json!({"tokenId": t, "balance": "1"});
            let p = paths(
                account(vec![r("t:a"), r("t:b")]),
                account(vec![r("t:z"), r("t:b"), r("t:a")]),
            );
            assert_eq!(p, [format!("{LIST}/2"), HIT.to_string()], "{p:?}");
            // One row each side, both left over: two reports, no row compared with the other.
            let theirs = vec![ours[0].clone(), extra];
            let p = paths(account(ours), account(theirs));
            assert_eq!(p, [format!("{LIST}/1"), format!("{LIST}/2")], "{p:?}");
        }

        #[test]
        fn the_key_holds_the_chain_the_same_token_on_two_chains() {
            let ours = sorted(vec![row("1", "t:a", "1"), row("2", "t:a", "2")]);
            let theirs = vec![ours[1].clone(), ours[0].clone()];
            assert_eq!(paths(account(ours.clone()), account(theirs)), [HIT]);
            // The chain-2 holding differs: it is not matched with the chain-1 row.
            let theirs = vec![row("2", "t:a", "7"), ours[0].clone()];
            assert_eq!(
                paths(account(ours), account(theirs)),
                [format!("{LIST}/1/balance"), HIT.to_string()],
            );
        }

        #[test]
        fn without_chain_id_selected_the_token_alone_is_the_key() {
            let r = |t: &str, b: &str| json!({"tokenId": t, "balance": b});
            let ours = sorted(vec![r("t:a", "1"), r("t:b", "2")]);
            let theirs = vec![r("t:b", "2"), r("t:a", "1")];
            assert_eq!(paths(account(ours.clone()), account(theirs)), [HIT]);
            let theirs = vec![r("t:b", "5"), r("t:a", "1")];
            assert_eq!(
                paths(account(ours), account(theirs)),
                [format!("{LIST}/1/balance"), HIT.to_string()],
            );
        }

        #[test]
        fn nonfungible_chain_account_and_nested_chain_accounts_align_too() {
            let chain = |rows: Vec<Value>| {
                json!({"data": {"nonFungibleChainAccount": {"chainId": "1",
                    "nonFungibleTokenBalances": rows}}})
            };
            let ours = sorted(vec![row("1", "t:a", "1"), row("1", "t:b", "2")]);
            let theirs = vec![ours[1].clone(), ours[0].clone()];
            assert_eq!(paths(chain(ours.clone()), chain(theirs)), [HIT]);

            let nested = |c0: Vec<Value>, c1: Vec<Value>| {
                json!({"data": {"nonFungibleAccount": {"chainAccounts": [
                    {"chainId": "0", "nonFungibleTokenBalances": c0},
                    {"chainId": "1", "nonFungibleTokenBalances": c1}]}}})
            };
            let c0 = vec![row("0", "t:k", "4")];
            let theirs = vec![ours[1].clone(), row("1", "t:a", "8")];
            assert_eq!(
                paths(nested(c0.clone(), ours.clone()), nested(c0, theirs)),
                [
                    "/data/nonFungibleAccount/chainAccounts/1/nonFungibleTokenBalances/0/balance"
                        .to_string(),
                    HIT.to_string()
                ],
            );
        }

        #[test]
        fn without_token_id_selected_the_order_stays_positional() {
            let r = |b: &str| json!({"chainId": "1", "balance": b});
            let p = paths(account(vec![r("1"), r("2")]), account(vec![r("2"), r("1")]));
            assert_eq!(
                p,
                [format!("{LIST}/0/balance"), format!("{LIST}/1/balance")]
            );
        }

        /// Rows of two ledgers as ours' list without `version` selected: the first ledger's
        /// run, then the second's, each ascending by token hash.
        fn two_ledgers() -> (Vec<Value>, Vec<Value>) {
            let mut toks: Vec<String> = (0..5).map(|i| format!("t:tok{i}")).collect();
            toks.sort_by_key(|t| kdx_types::hash::blake2b_128(t.as_bytes()));
            let r = |i: usize| json!({"chainId": "1", "tokenId": toks[i], "balance": "1"});
            let v1 = vec![r(1), r(3)];
            let v2 = vec![r(0), r(2), r(4)];
            (v1, v2)
        }

        #[test]
        fn ours_in_two_ledger_runs_without_version_is_accepted() {
            let (v1, v2) = two_ledgers();
            let ours: Vec<Value> = v1.into_iter().chain(v2).collect();
            let mut theirs = ours.clone();
            theirs.reverse();
            assert_eq!(paths(account(ours.clone()), account(theirs)), [HIT]);
            theirs = ours.clone();
            theirs.rotate_left(2);
            assert_eq!(paths(account(ours), account(theirs)), [HIT]);
        }

        #[test]
        fn ours_out_of_its_documented_order_is_never_accepted() {
            let (v1, v2) = two_ledgers();
            let ours: Vec<Value> = v1.iter().chain(&v2).cloned().collect();
            // Three runs without `version`: shuffled, stock in ours' documented order.
            let shuffled = vec![
                ours[1].clone(),
                ours[0].clone(),
                ours[3].clone(),
                ours[2].clone(),
                ours[4].clone(),
            ];
            let p = paths(account(shuffled), account(ours.clone()));
            assert!(!p.contains(&HIT.to_string()), "{p:?}");
            assert!(p.iter().any(|x| x.starts_with(LIST)), "{p:?}");
            // `version` selected, one ledger's rows in two runs: ours is out of order.
            let ver = |r: &Value, v: &str| {
                let mut r = r.clone();
                r["version"] = json!(v);
                r
            };
            let ours_v: Vec<Value> = [&v1[1], &v1[0]]
                .into_iter()
                .map(|r| ver(r, "v1"))
                .chain(v2.iter().map(|r| ver(r, "v2")))
                .collect();
            let mut theirs = ours_v.clone();
            theirs.reverse();
            let p = paths(account(ours_v), account(theirs));
            assert!(!p.contains(&HIT.to_string()), "{p:?}");
            assert!(p.iter().any(|x| x.starts_with(LIST)), "{p:?}");
            // `version` selected, each ledger one ascending run: accepted.
            let ours_ok: Vec<Value> = v1
                .iter()
                .map(|r| ver(r, "v1"))
                .chain(v2.iter().map(|r| ver(r, "v2")))
                .collect();
            let mut theirs = ours_ok.clone();
            theirs.reverse();
            assert_eq!(paths(account(ours_ok), account(theirs)), [HIT]);
        }

        #[test]
        fn a_repeated_key_on_either_side_is_not_merged() {
            let ours = sorted(vec![row("1", "t:a", "1"), row("1", "t:b", "2")]);
            let theirs = vec![ours[1].clone(), ours[0].clone(), ours[0].clone()];
            let p = paths(account(ours.clone()), account(theirs.clone()));
            assert!(!p.contains(&HIT.to_string()), "{p:?}");
            assert!(p.iter().any(|x| x.starts_with(LIST)), "{p:?}");
            let p = paths(account(theirs), account(ours));
            assert!(p.iter().any(|x| x.starts_with(LIST)), "{p:?}");
        }
    }
}

#[cfg(test)]
mod pact_tests {
    use super::*;

    fn gas_item(input_type: &str, hash: &str, nonce: &str, time: u64) -> Value {
        let cmd = json!({"meta": {"chainId": "0", "creationTime": time}, "nonce": nonce,
                         "payload": {"exec": {"code": "(+ 1 2)"}}})
        .to_string();
        json!({"amount": 7, "inputType": input_type,
               "transaction": json!({"cmd": cmd, "hash": hash, "sigs": []}).to_string()})
    }

    /// A server-built command compares by structure (time, nonce, hash blanked); the
    /// client's own command compares exactly.
    #[test]
    fn pact_answers_compare_on_their_stable_parts() {
        let body = |t: &str, h: &str, n: &str, c: u64| json!({"data": {"gasLimitEstimate": [gas_item(t, h, n, c)]}});
        let (mut a, mut b) = (body("code", "h1", "n1", 1), body("code", "h2", "n2", 2));
        normalize_pact(&mut a);
        normalize_pact(&mut b);
        assert!(diff(&a, &b).is_empty(), "{a} {b}");
        let (mut a, mut b) = (body("code", "h1", "n1", 1), body("code", "h1", "n1", 1));
        b["data"]["gasLimitEstimate"][0]["amount"] = json!(8);
        normalize_pact(&mut a);
        normalize_pact(&mut b);
        assert!(!diff(&a, &b).is_empty(), "amount is compared");
        let t = "stringified-command";
        let (mut a, mut b) = (body(t, "h1", "n", 1), body(t, "h2", "n", 1));
        normalize_pact(&mut a);
        normalize_pact(&mut b);
        assert!(
            !diff(&a, &b).is_empty(),
            "the client's command is compared exactly"
        );
    }

    #[test]
    fn pact_variables_are_stable_input() {
        let op = parse_op(
            "QPactQuery",
            "query($pactQuery: [PactQuery!]!) { pactQuery(pactQuery: $pactQuery) { status } }",
            false,
        )
        .unwrap();
        let s = Sample {
            chain: 3,
            height: 1,
            block_hash: "b".into(),
            request_key: "r".into(),
            accounts: vec![],
            header: json!({}),
            meta: json!({}),
            signers: json!([]),
        };
        let mut rng = <StdRng as rand::SeedableRng>::seed_from_u64(1);
        let v = vars_for(&op, &s, &mut rng).unwrap();
        let items = v["pactQuery"].as_array().unwrap();
        assert_eq!(items.len(), PACT_STABLE_CODE.len());
        assert!(items.iter().all(|i| i["chainId"] == "3"));
        let inputs = pact_gas_inputs(3);
        let cmd: Value = serde_json::from_str(inputs[1].as_str().unwrap()).unwrap();
        let cmd: Value = serde_json::from_str(cmd["cmd"].as_str().unwrap()).unwrap();
        assert_eq!(cmd["meta"]["chainId"], "3");
    }

    /// The stock self-transfer count class reads only a lone `transfers` root with a string
    /// `accountName` and no argument outside accountName, chainId, fungibleName, first, after.
    #[test]
    fn self_transfer_account_needs_a_lone_transfers_root_by_account() {
        let op = |q: &str| super::parse_op("Q", q, false).unwrap();
        let mut vars = serde_json::Map::new();
        vars.insert("a".into(), serde_json::json!("k:s"));
        vars.insert("n".into(), serde_json::json!(5));
        let ok = op(
            "query($a: String) { transfers(accountName: $a, chainId: \"0\", \
                     fungibleName: \"coin\", first: 5, after: \"x\") { totalCount } }",
        );
        assert_eq!(super::self_transfer_account(&ok, &vars), Ok("k:s".into()));
        let lit = op("{ transfers(accountName: \"k:t\") { totalCount } }");
        assert_eq!(super::self_transfer_account(&lit, &vars), Ok("k:t".into()));
        for q in [
            "query($a: String) { transfers(accountName: $a, blockHash: \"b\") { totalCount } }",
            "query($a: String) { transfers(accountName: $a, requestKey: \"r\") { totalCount } }",
            "query($a: String) { transfers(accountName: $a, isNFT: true) { totalCount } }",
            "query($a: String) { transfers(accountName: $a, last: 5) { totalCount } }",
            "query($n: Int) { transfers(accountName: $n) { totalCount } }",
            "{ transfers(chainId: \"0\") { totalCount } }",
            "query($a: String) { transactions(accountName: $a) { totalCount } }",
            "query($a: String) { transfers(accountName: $a) { totalCount } lastBlockHeight }",
            "query($a: String) { ...F } fragment F on Query { transfers(accountName: $a) { totalCount } }",
        ] {
            assert!(super::self_transfer_account(&op(q), &vars).is_err(), "{q}");
        }
    }

    /// The unknown-block candidate: a lone `block(hash:)` with a hash-shaped string, ours
    /// `{block: null}` alone and no error, the oracle no data and an error.
    #[test]
    fn unknown_block_candidate_needs_ours_plain_null_and_an_oracle_error() {
        use serde_json::json;
        let op = super::parse_op(
            "Q",
            "query($h: String!) { block(hash: $h) { height } }",
            false,
        )
        .unwrap();
        let hash = "Zq3_unknownBlockHashForTheCompareTests-0000";
        let mut vars = serde_json::Map::new();
        vars.insert("h".into(), json!(hash));
        let ans = |body: serde_json::Value, status: u16| super::Answer {
            body,
            status,
            raw: String::new(),
            ms: vec![0],
        };
        let stock = ans(
            json!({"data": null, "errors": [{"message": "Block not found",
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]}),
            200,
        );
        let ours = ans(json!({"data": {"block": null}}), 200);
        assert_eq!(
            super::unknown_block_candidate(&ours, &stock, &op, &vars),
            Some(hash.to_string())
        );
        for (why, a, b) in [
            (
                "ours data",
                ans(json!({"data": {"block": {"height": 1}}}), 200),
                &stock,
            ),
            (
                "ours extra key",
                ans(json!({"data": {"block": null, "x": null}}), 200),
                &stock,
            ),
            (
                "ours error",
                ans(
                    json!({"data": {"block": null}, "errors": [{"message": "e"}]}),
                    200,
                ),
                &stock,
            ),
            (
                "ours 5xx",
                ans(json!({"data": {"block": null}}), 500),
                &stock,
            ),
            (
                "oracle no error",
                ans(json!({"data": {"block": null}}), 200),
                &ans(json!({"data": null}), 200),
            ),
        ] {
            assert_eq!(
                super::unknown_block_candidate(&a, b, &op, &vars),
                None,
                "{why}"
            );
        }
        let mut bad = vars.clone();
        bad.insert("h".into(), json!("k:22fbc926"));
        assert_eq!(
            super::unknown_block_candidate(&ours, &stock, &op, &bad),
            None
        );
    }
}
