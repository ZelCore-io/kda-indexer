//! Golden capture, selection half: where the requests come from, which of them have an answer
//! that cannot change any more (the immutability filter), dedup by normalised request, and the
//! stratified pick. Nothing here does I/O on the network.
//!
//! A request qualifies when every row its answer can hold is pinned to finalised chain data:
//!
//! - by request key (`/txs/tx`, `/txs/txs`, `/txs/events?requestkey=`, GraphQL `transaction`,
//!   and `transactions`, `transfers` or `events` with `requestKey`),
//! - by block hash (`/txs/events?blockhash=`, GraphQL `block`, and `transactions`, `transfers`
//!   or `events` with `blockHash`),
//! - by both height bounds, the upper one at or below the capture bound (tip less the
//!   confirmations) and the span within the window (`Bound::window`): REST `minheight` and
//!   `maxheight` on `/txs/account`, `/txs/events` and `/txs/search?search=`, GraphQL `minHeight`
//!   and `maxHeight` on `transactions` and `events`, `startHeight` and `endHeight` on
//!   `blocksFromHeight`. A list with one bound missing gets it within the window (or both, from
//!   the capture bound); the original is kept in the record. A list that is wider than the
//!   window, or paged with a cursor that does not carry both bounds, is left out as
//!   [`UNBOUNDED`]: an open lower bound or an unknown name under a wide range makes the stock
//!   indexers scan a whole table, and stock must never be sent such a query.
//! - error shapes whose error cannot change: `/txs/tx` with no request key, `/txs/search` with
//!   neither or both of `search` and `pactid`, an unparsable `maxheight`.
//!
//! Left out: tip-relative routes (`/txs/recent`, `/stats`, `/coins`, balances, `/v1/txs`), GraphQL
//! roots that read state now or relative to the tip (`lastBlockHeight`, `networkInfo`,
//! `blocksFromDepth`, `completedBlockHeights`, accounts and balances, `pactQuery`,
//! `gasLimitEstimate`, `transactionsByPublicKey`, `node`/`nodes`, ...), `transfers` by account
//! (stock has no height bound on it), a bound above the capture bound, `minimumDepth` above the
//! confirmations, `/txs/search?pactid=` (a pact can still continue), and any selection of a
//! field that reads state now (`balance`, `totalBalance`, `chainAccounts`,
//! `nonFungibleTokenBalances`, `minerAccount` beyond its name). `crossChainTransfer` is kept
//! with a caveat: a late continuation can still fill it in.
//!
//! A request pinned by key or hash can still name a tx or block newer than the bound; the
//! capture checks the heights in ours' answer before it asks stock (`capture.rs`).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::gen::is_clean_path;
use crate::normalize::RouteKind;

/// One request as replayed: a compat path, or a GraphQL document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Req {
    Rest {
        path: String,
    },
    Gql {
        query: String,
        #[serde(default)]
        variables: Map<String, Value>,
        #[serde(
            rename = "operationName",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        operation_name: Option<String>,
    },
}

impl Req {
    pub fn rest(path: &str) -> Req {
        Req::Rest {
            path: path.to_string(),
        }
    }

    pub fn gql(query: &str, variables: Value) -> Req {
        Req::Gql {
            query: query.to_string(),
            variables: match variables {
                Value::Object(m) => m,
                _ => Map::new(),
            },
            operation_name: None,
        }
    }

    pub fn is_gql(&self) -> bool {
        matches!(self, Req::Gql { .. })
    }

    /// The dedup key: the path with its query pairs sorted, or the document with whitespace
    /// collapsed, the operation name and the variables with keys sorted.
    pub fn norm_key(&self) -> String {
        match self {
            Req::Rest { path } => {
                let (p, q) = path.split_once('?').unwrap_or((path, ""));
                let mut pairs: Vec<(String, String)> = url::form_urlencoded::parse(q.as_bytes())
                    .into_owned()
                    .collect();
                pairs.sort();
                let q = url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs(pairs)
                    .finish();
                format!("rest {} ? {q}", p.trim_end_matches('/'))
            }
            Req::Gql {
                query,
                variables,
                operation_name,
            } => format!(
                "gql {} | {} | {}",
                collapse_ws(query),
                operation_name.as_deref().unwrap_or(""),
                canonical(&Value::Object(variables.clone()))
            ),
        }
    }

    /// Stable id of the normalised request (16 hex characters of its sha256).
    pub fn id(&self) -> String {
        let h = Sha256::digest(self.norm_key().as_bytes());
        hex::encode(&h[..8])
    }
}

fn collapse_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// JSON text with object keys sorted at every level.
pub fn canonical(v: &Value) -> String {
    fn sort(v: &Value) -> Value {
        match v {
            Value::Object(m) => {
                let mut keys: Vec<&String> = m.keys().collect();
                keys.sort();
                let mut out = Map::new();
                for k in keys {
                    out.insert(k.clone(), sort(&m[k]));
                }
                Value::Object(out)
            }
            Value::Array(a) => Value::Array(a.iter().map(sort).collect()),
            x => x.clone(),
        }
    }
    sort(v).to_string()
}

/// A request read from a source, before the filter.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub req: Req,
    /// `log`, `corpus`, `seeds` or `edge`.
    pub source: &'static str,
    /// How often the source saw it (1 for seeds and edges).
    pub count: u64,
    /// The newest request-log time (unix ms, the log's `t`) it was seen at; only logs have one.
    pub last_seen_ms: Option<u64>,
}

/// A request that passed the filter, ready to capture.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    pub id: String,
    pub family: String,
    pub shape: String,
    pub source: String,
    pub count: u64,
    /// The newest time (unix ms) the request log saw it, when a log did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_ms: Option<u64>,
    pub request: Req,
    /// The request as the source had it, when the filter added a height bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<Req>,
    /// What pins the answer (`requestkey`, `blockhash`, `maxheight`, `maxheight+` = added, ...).
    pub pins: Vec<String>,
    /// Known ways the answer can still move (`crossChainTransfer`, `cursor`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caveats: Vec<String>,
}

/// What the filter made of one request.
#[derive(Debug, Clone, PartialEq)]
pub struct Pinned {
    pub req: Req,
    pub rewritten: bool,
    pub family: String,
    pub shape: String,
    pub pins: Vec<String>,
    pub caveats: Vec<String>,
}

/// The capture bound and the depth below the tip it stands for.
#[derive(Debug, Clone, Copy)]
pub struct Bound {
    /// Highest height an answer may hold: the lowest tip read less `confirmations`.
    pub height: u64,
    pub confirmations: u64,
    /// The widest height window (`maxheight - minheight`) a list or search may ask stock for.
    pub window: u64,
    /// The same for the built-in edge shapes.
    pub edge_window: u64,
}

/// Default of `--max-window`.
pub const DEFAULT_MAX_WINDOW: u64 = 1000;
/// Default of `--edge-window`.
pub const DEFAULT_EDGE_WINDOW: u64 = 100;
/// Prefix of the exclusion reasons that mean "stock would scan for this".
pub const UNBOUNDED: &str = "unbounded-for-stock";

impl Bound {
    pub fn new(height: u64, confirmations: u64) -> Bound {
        Bound {
            height,
            confirmations,
            window: DEFAULT_MAX_WINDOW,
            edge_window: DEFAULT_EDGE_WINDOW,
        }
    }

    /// The bound a candidate of `source` is judged by (edges get their own, narrower window).
    pub fn for_source(self, source: &str) -> Bound {
        if source == "edge" {
            Bound {
                window: self.edge_window,
                ..self
            }
        } else {
            self
        }
    }
}

/// The immutability filter: the pinned request (maybe rewritten with a bound) or the reason it
/// is left out.
pub fn classify(req: &Req, b: Bound) -> Result<Pinned, String> {
    match req {
        Req::Rest { path } => classify_rest(path, b),
        Req::Gql {
            query,
            variables,
            operation_name,
        } => classify_gql(query, variables, operation_name.as_deref(), b, true),
    }
}

// ---------------------------------------------------------------------------------------------
// REST
// ---------------------------------------------------------------------------------------------

fn classify_rest(path: &str, b: Bound) -> Result<Pinned, String> {
    if !is_clean_path(path) {
        return Err("rest: not a clean path".into());
    }
    let route = RouteKind::from_path(path);
    let family = format!("rest-{}", route.as_str());
    let q = path.split_once('?').map_or("", |x| x.1);
    let pairs: Vec<(String, String)> = url::form_urlencoded::parse(q.as_bytes())
        .into_owned()
        .collect();
    let get = |k: &str| pairs.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    let has = |k: &str| get(k).is_some_and(|v| !v.is_empty());
    let done = |req: Req, rewritten: bool, pins: &[&str]| {
        let shape = rest_shape(&req, &family);
        Ok(Pinned {
            req,
            rewritten,
            family: family.clone(),
            shape,
            pins: pins.iter().map(|s| s.to_string()).collect(),
            caveats: Vec::new(),
        })
    };
    match route {
        RouteKind::Tx | RouteKind::Txs => {
            if has("requestkey") {
                done(Req::rest(path), false, &["requestkey"])
            } else {
                done(Req::rest(path), false, &["error-shape"])
            }
        }
        RouteKind::Events if has("requestkey") || has("blockhash") => {
            let pin = if has("requestkey") {
                "requestkey"
            } else {
                "blockhash"
            };
            done(Req::rest(path), false, &[pin])
        }
        RouteKind::Search if has("search") == has("pactid") => {
            // Neither or both: an error that cannot change.
            done(Req::rest(path), false, &["error-shape"])
        }
        RouteKind::Search if has("pactid") => {
            Err("rest-search: pactid (a pact can still continue)".into())
        }
        RouteKind::Account | RouteKind::Events | RouteKind::Search => {
            // A list or search is bounded on both sides, or it is not sent to stock: an open
            // lower bound makes chainweb-data scan (and time out on) a whole table.
            let parse = |k: &str| -> Result<Option<u64>, ()> {
                match get(k).filter(|v| !v.is_empty()) {
                    None => Ok(None),
                    Some(v) => v.parse::<u64>().map(Some).map_err(|_| ()),
                }
            };
            // An unparsable bound is an error answer that cannot change (and costs nothing).
            let (Ok(min), Ok(max)) = (parse("minheight"), parse("maxheight")) else {
                return done(Req::rest(path), false, &["error-shape"]);
            };
            if max.is_some_and(|m| m > b.height) {
                return Err(format!("{family}: maxheight above the bound"));
            }
            if min.is_some_and(|n| n > b.height) {
                return Err(format!("{family}: minheight above the bound"));
            }
            let cursor = has("next");
            let (lo, hi, pins): (u64, u64, &[&str]) = match (min, max) {
                (Some(n), Some(m)) => {
                    let span = m.saturating_sub(n);
                    if span > b.window {
                        return Err(format!(
                            "{family}: {UNBOUNDED} (window of {span} blocks above {})",
                            b.window
                        ));
                    }
                    return done(Req::rest(path), false, &["minheight", "maxheight"]);
                }
                // A cursor belongs to the window of the request that made it: never widen it.
                _ if cursor => {
                    return Err(format!(
                        "{family}: {UNBOUNDED} (cursor without both bounds)"
                    ));
                }
                (None, Some(m)) => (m.saturating_sub(b.window), m, &["maxheight", "minheight+"]),
                (Some(n), None) => (
                    n,
                    b.height.min(n.saturating_add(b.window)),
                    &["minheight", "maxheight+"],
                ),
                (None, None) => (
                    b.height.saturating_sub(b.window),
                    b.height,
                    &["minheight+", "maxheight+"],
                ),
            };
            // An empty bound (`maxheight=`) is replaced, not repeated.
            let (base, query) = path.split_once('?').unwrap_or((path, ""));
            let mut kept: Vec<String> = query
                .split('&')
                .filter(|s| {
                    !s.is_empty()
                        && !matches!(*s, "minheight" | "minheight=" | "maxheight" | "maxheight=")
                })
                .map(str::to_string)
                .collect();
            if min.is_none() {
                kept.push(format!("minheight={lo}"));
            }
            if max.is_none() {
                kept.push(format!("maxheight={hi}"));
            }
            done(Req::rest(&format!("{base}?{}", kept.join("&"))), true, pins)
        }
        _ => Err(format!("{family}: tip-relative route")),
    }
}

fn rest_shape(req: &Req, family: &str) -> String {
    let Req::Rest { path } = req else {
        return family.to_string();
    };
    let q = path.split_once('?').map_or("", |x| x.1);
    let mut keys: Vec<String> = url::form_urlencoded::parse(q.as_bytes())
        .map(|(k, _)| k.into_owned())
        .collect();
    keys.sort();
    keys.dedup();
    format!("{family}?{}", keys.join(","))
}

/// The height of a chainweb-data `next` token (standard base64 without padding of Haskell
/// `show` text, `((height, ...), offset)`; docs/api.md "next tokens from chainweb-data").
pub fn cwd_next_height(token: &str) -> Option<u64> {
    use base64::Engine;
    // A `+` sent unescaped in a query reads back as a space.
    let t = token.replace(' ', "+");
    let t = t.trim_end_matches('=');
    let bytes = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(t)
        .ok()?;
    let text = String::from_utf8(bytes).ok()?;
    let rest = text.strip_prefix("((")?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() || !rest[digits.len()..].starts_with(',') {
        return None;
    }
    digits.parse().ok()
}

// ---------------------------------------------------------------------------------------------
// GraphQL
// ---------------------------------------------------------------------------------------------

/// Fields whose value is read now, wherever they are selected.
const MUTABLE_FIELDS: &[&str] = &[
    "balance",
    "totalBalance",
    "chainAccounts",
    "nonFungibleTokenBalances",
];
/// `minerAccount` children that do not change.
const MINER_STABLE: &[&str] = &["accountName", "chainId", "fungibleName", "__typename"];
/// Fields kept with a caveat.
const CAVEAT_FIELDS: &[&str] = &["crossChainTransfer"];

fn classify_gql(
    query: &str,
    variables: &Map<String, Value>,
    operation_name: Option<&str>,
    b: Bound,
    may_rewrite: bool,
) -> Result<Pinned, String> {
    use async_graphql_parser::types::{DocumentOperations, OperationType, Selection};
    let doc = async_graphql_parser::parse_query(query).map_err(|_| "gql: not parsed")?;
    if doc
        .operations
        .iter()
        .any(|(_, op)| op.node.ty != OperationType::Query)
    {
        return Err("gql: not a query".into());
    }
    let op = match (&doc.operations, operation_name) {
        (DocumentOperations::Single(op), _) => op,
        (DocumentOperations::Multiple(ops), Some(n)) => ops
            .iter()
            .find(|(k, _)| k.as_str() == n)
            .map(|(_, op)| op)
            .ok_or("gql: operationName selects no operation")?,
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => {
            ops.values().next().ok_or("gql: no operation")?
        }
        _ => return Err("gql: several operations, none named".into()),
    };
    let mut defaults = Map::new();
    for v in &op.node.variable_definitions {
        if let Some(d) = &v.node.default_value {
            if let Ok(j) = d.node.clone().into_json() {
                defaults.insert(v.node.name.node.to_string(), j);
            }
        }
    }
    // Every root field, through fragments at the root.
    let mut roots = Vec::new();
    let mut stack: Vec<&async_graphql_parser::types::SelectionSet> =
        vec![&op.node.selection_set.node];
    let mut seen_frag = HashSet::new();
    while let Some(set) = stack.pop() {
        for s in &set.items {
            match &s.node {
                Selection::Field(f) => roots.push(f),
                Selection::InlineFragment(i) => stack.push(&i.node.selection_set.node),
                Selection::FragmentSpread(fs) => {
                    let n = fs.node.fragment_name.node.to_string();
                    if seen_frag.insert(n.clone()) {
                        let fd = doc
                            .fragments
                            .iter()
                            .find(|(k, _)| k.as_str() == n)
                            .ok_or("gql: unknown fragment")?;
                        stack.push(&fd.1.node.selection_set.node);
                    }
                }
            }
        }
    }
    if roots.is_empty() {
        return Err("gql: no root field".into());
    }
    let mut root_names: Vec<String> = roots.iter().map(|f| f.node.name.node.to_string()).collect();
    root_names.sort();
    root_names.dedup();
    if root_names.iter().all(|n| n == "__typename") {
        return Err("gql: introspection only".into());
    }
    let family = format!("gql-{}", root_names.join("+"));

    // Fields that read state now, anywhere in the selection.
    let mut caveats = Vec::new();
    for f in &roots {
        scan_fields(&f.node.selection_set.node, &doc, None, 0, &mut caveats)?;
    }

    let arg = |f: &async_graphql_parser::Positioned<async_graphql_parser::types::Field>,
               name: &str|
     -> ArgVal {
        let Some((_, v)) = f
            .node
            .arguments
            .iter()
            .find(|(n, _)| n.node.as_str() == name)
        else {
            return ArgVal::Absent;
        };
        match v.node.clone().into_const() {
            Some(c) => match c.into_json() {
                Ok(Value::Null) | Err(_) => ArgVal::Null,
                Ok(j) => ArgVal::Val(j),
            },
            None => {
                let text = v.node.to_string();
                match text.strip_prefix('$') {
                    Some(var) => match variables.get(var).or_else(|| defaults.get(var)) {
                        Some(Value::Null) | None => ArgVal::UnsetVar(var.to_string()),
                        Some(j) => ArgVal::Val(j.clone()),
                    },
                    None => ArgVal::Null,
                }
            }
        }
    };

    let mut pins = Vec::new();
    // (root field, argument to add, how) for an unbounded list we may bound.
    let mut fixes: Vec<(usize, &'static str, ArgVal, u64)> = Vec::new();
    for (i, f) in roots.iter().enumerate() {
        let name = f.node.name.node.as_str();
        if name == "__typename" {
            continue;
        }
        if let ArgVal::Val(d) = arg(f, "minimumDepth") {
            if as_u64(&d).is_none_or(|d| d > b.confirmations) {
                return Err(format!("{family}: minimumDepth above the confirmations"));
            }
        }
        if !matches!(
            arg(f, "after"),
            ArgVal::Absent | ArgVal::Null | ArgVal::UnsetVar(_)
        ) || !matches!(
            arg(f, "before"),
            ArgVal::Absent | ArgVal::Null | ArgVal::UnsetVar(_)
        ) {
            push_unique(&mut caveats, "cursor");
        }
        let keyed = |k: &str| matches!(arg(f, k), ArgVal::Val(_));
        match name {
            "transaction" if keyed("requestKey") => pins.push("requestKey".to_string()),
            "block" if keyed("hash") => pins.push("hash".to_string()),
            "transactions" | "transfers" | "events" if keyed("requestKey") => {
                pins.push("requestKey".to_string())
            }
            "transactions" | "transfers" | "events" if keyed("blockHash") => {
                pins.push("blockHash".to_string())
            }
            "transactions" | "events" | "blocksFromHeight" => {
                // Both bounds, within the window, or the query is not sent to stock.
                let (lo_arg, hi_arg) = if name == "blocksFromHeight" {
                    ("startHeight", "endHeight")
                } else {
                    ("minHeight", "maxHeight")
                };
                let height = |a: &str| -> Result<Option<u64>, String> {
                    match arg(f, a) {
                        ArgVal::Val(v) => match as_u64(&v) {
                            Some(h) => Ok(Some(h)),
                            None => Err(format!("{family}: {a} not a height")),
                        },
                        _ => Ok(None),
                    }
                };
                let (lo, hi) = (height(lo_arg)?, height(hi_arg)?);
                if hi.is_some_and(|m| m > b.height) {
                    return Err(format!("{family}: {hi_arg} above the bound"));
                }
                if lo.is_some_and(|n| n > b.height) {
                    return Err(format!("{family}: {lo_arg} above the bound"));
                }
                let cursor = !matches!(
                    arg(f, "after"),
                    ArgVal::Absent | ArgVal::Null | ArgVal::UnsetVar(_)
                ) || !matches!(
                    arg(f, "before"),
                    ArgVal::Absent | ArgVal::Null | ArgVal::UnsetVar(_)
                );
                if let (Some(n), Some(m)) = (lo, hi) {
                    let span = m.saturating_sub(n);
                    if span > b.window {
                        return Err(format!(
                            "{family}: {UNBOUNDED} (window of {span} blocks above {})",
                            b.window
                        ));
                    }
                    pins.push(hi_arg.to_string());
                    if name != "blocksFromHeight" {
                        pins.push(lo_arg.to_string());
                    }
                    continue;
                }
                if !may_rewrite {
                    return Err(format!("{family}: {UNBOUNDED} (no {lo_arg} or {hi_arg})"));
                }
                if cursor {
                    return Err(format!(
                        "{family}: {UNBOUNDED} (cursor without both bounds)"
                    ));
                }
                // `startHeight` is the lower bound of `blocksFromHeight`: no guess for it.
                if name == "blocksFromHeight" && lo.is_none() {
                    return Err(format!("{family}: {UNBOUNDED} (no {lo_arg})"));
                }
                let (new_lo, new_hi) = match (lo, hi) {
                    (None, Some(m)) => (m.saturating_sub(b.window), m),
                    (Some(n), None) => (n, b.height.min(n.saturating_add(b.window))),
                    _ => (b.height.saturating_sub(b.window), b.height),
                };
                if lo.is_none() {
                    fixes.push((i, lo_arg, arg(f, lo_arg), new_lo));
                }
                if hi.is_none() {
                    fixes.push((i, hi_arg, arg(f, hi_arg), new_hi));
                }
            }
            "transfers" => return Err(format!("{family}: transfers without key or hash")),
            "transaction" | "block" => return Err(format!("{family}: no key")),
            _ => return Err(format!("{family}: tip-relative or state root")),
        }
    }

    if !fixes.is_empty() {
        let mut new_query = query.to_string();
        let mut new_vars = variables.clone();
        // Arguments written into the document, per root field; a variable with no value gets
        // one instead.
        let mut written: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        let mut added: Vec<&'static str> = Vec::new();
        for (i, arg_name, how, value) in fixes {
            added.push(arg_name);
            match how {
                ArgVal::UnsetVar(var) => {
                    new_vars.insert(var, json!(value));
                }
                ArgVal::Absent => written
                    .entry(i)
                    .or_default()
                    .push(format!("{arg_name}: {value}")),
                _ => return Err(format!("{family}: {arg_name} is null")),
            }
        }
        // Insert from the end so earlier offsets stay valid.
        let mut inserts: Vec<(usize, String)> = Vec::new();
        for (i, args) in written {
            let f = roots[i];
            let start =
                byte_offset(query, f.node.name.pos).ok_or("gql: field position out of range")?;
            let after_name = start + f.node.name.node.len();
            let rest = &query[after_name..];
            let skip = rest.len() - rest.trim_start_matches([' ', '\t', '\r', '\n', ',']).len();
            if rest[skip..].starts_with('(') {
                inserts.push((after_name + skip + 1, format!("{}, ", args.join(", "))));
            } else {
                inserts.push((after_name, format!("({})", args.join(", "))));
            }
        }
        inserts.sort_by_key(|x| std::cmp::Reverse(x.0));
        for (at, text) in inserts {
            new_query.insert_str(at, &text);
        }
        let mut p = classify_gql(&new_query, &new_vars, operation_name, b, false)?;
        p.rewritten = true;
        p.pins = p
            .pins
            .into_iter()
            .map(|x| {
                if added.contains(&x.as_str()) {
                    format!("{x}+")
                } else {
                    x
                }
            })
            .collect();
        p.req = Req::Gql {
            query: new_query,
            variables: new_vars,
            operation_name: operation_name.map(str::to_string),
        };
        return Ok(p);
    }

    let mut var_names: Vec<&str> = variables
        .iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, _)| k.as_str())
        .collect();
    var_names.sort();
    let doc_hash = hex::encode(&Sha256::digest(collapse_ws(query).as_bytes())[..5]);
    let shape = format!(
        "{family}|{}|{doc_hash}|{}",
        operation_name.unwrap_or(""),
        var_names.join(",")
    );
    pins.sort();
    pins.dedup();
    Ok(Pinned {
        req: Req::Gql {
            query: query.to_string(),
            variables: variables.clone(),
            operation_name: operation_name.map(str::to_string),
        },
        rewritten: false,
        family,
        shape,
        pins,
        caveats,
    })
}

#[derive(Debug, Clone)]
enum ArgVal {
    Absent,
    Null,
    /// A variable with no value (or null) and no default.
    UnsetVar(String),
    Val(Value),
}

fn as_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn push_unique(v: &mut Vec<String>, s: &str) {
    if !v.iter().any(|x| x == s) {
        v.push(s.to_string());
    }
}

/// Walks a selection set: an error for a field that reads state now, a caveat for one that can
/// still be filled in.
fn scan_fields(
    set: &async_graphql_parser::types::SelectionSet,
    doc: &async_graphql_parser::types::ExecutableDocument,
    parent: Option<&str>,
    depth: usize,
    caveats: &mut Vec<String>,
) -> Result<(), String> {
    use async_graphql_parser::types::Selection;
    if depth > 32 {
        return Err("gql: selection too deep".into());
    }
    for s in &set.items {
        match &s.node {
            Selection::Field(f) => {
                let n = f.node.name.node.as_str();
                if MUTABLE_FIELDS.contains(&n) {
                    return Err(format!("gql: selects {n} (read now)"));
                }
                if parent == Some("minerAccount") && !MINER_STABLE.contains(&n) {
                    return Err(format!("gql: selects minerAccount.{n} (read now)"));
                }
                if CAVEAT_FIELDS.contains(&n) {
                    push_unique(caveats, n);
                }
                scan_fields(&f.node.selection_set.node, doc, Some(n), depth + 1, caveats)?;
            }
            Selection::InlineFragment(i) => {
                scan_fields(&i.node.selection_set.node, doc, parent, depth + 1, caveats)?
            }
            Selection::FragmentSpread(fs) => {
                let n = fs.node.fragment_name.node.as_str();
                let fd = doc
                    .fragments
                    .iter()
                    .find(|(k, _)| k.as_str() == n)
                    .ok_or("gql: unknown fragment")?;
                scan_fields(
                    &fd.1.node.selection_set.node,
                    doc,
                    parent,
                    depth + 1,
                    caveats,
                )?;
            }
        }
    }
    Ok(())
}

/// Byte offset of a parser position (one-based line and character column).
fn byte_offset(text: &str, pos: async_graphql_parser::Pos) -> Option<usize> {
    let mut off = 0;
    for (i, line) in text.split_inclusive('\n').enumerate() {
        if i + 1 == pos.line {
            let col = line
                .char_indices()
                .nth(pos.column.checked_sub(1)?)
                .map(|(b, _)| b)?;
            return Some(off + col);
        }
        off += line.len();
    }
    None
}

// ---------------------------------------------------------------------------------------------
// Sources
// ---------------------------------------------------------------------------------------------

/// Counts of what a source reader skipped, by reason.
pub type Skips = BTreeMap<String, u64>;

/// The request log and its rotations (`<log>`, `<log>.1`, ...), oldest first.
pub fn log_files(path: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut i = 1;
    loop {
        let p = PathBuf::from(format!("{}.{i}", path.display()));
        if !p.exists() {
            break;
        }
        out.push(p);
        i += 1;
    }
    out.reverse();
    if path.exists() {
        out.push(path.to_path_buf());
    }
    out
}

/// The request of one request-log line (`[api.request_log]`, the format `hourly_check.py`
/// reads), or the reason it is skipped. Lines marked `local` (the harness's own replays) are
/// skipped, as the hourly check does.
pub fn log_line_request(line: &str) -> Result<Req, &'static str> {
    log_line(line).map(|x| x.0)
}

/// [`log_line_request`] and the line's time (`t`, unix ms) when it has one.
pub fn log_line(line: &str) -> Result<(Req, Option<u64>), &'static str> {
    let e: Value = serde_json::from_str(line).map_err(|_| "bad-line")?;
    let t = e.get("t").and_then(Value::as_u64);
    request_of(&e).map(|r| (r, t))
}

fn request_of(e: &Value) -> Result<Req, &'static str> {
    if e.get("local").and_then(Value::as_bool) == Some(true) {
        return Err("local");
    }
    let method = e.get("method").and_then(Value::as_str).unwrap_or("");
    match e.get("listener").and_then(Value::as_str) {
        Some("compat") => {
            if method != "GET" && method != "HEAD" {
                return Err("compat-method");
            }
            if e.get("uri_cut").and_then(Value::as_bool) == Some(true) {
                return Err("uri-cut");
            }
            let uri = e.get("uri").and_then(Value::as_str).ok_or("no-uri")?;
            Ok(Req::rest(uri))
        }
        Some("graphql") => {
            if method == "POST" {
                if e.get("gql_cut").and_then(Value::as_bool) == Some(true) {
                    return Err("gql-body-cut");
                }
                let g = e.get("gql").ok_or("gql-no-body")?;
                if g.is_array() {
                    return Err("gql-batch");
                }
                let q = g
                    .get("query")
                    .and_then(Value::as_str)
                    .ok_or("gql-no-body")?;
                let mut r = Req::gql(q, g.get("variables").cloned().unwrap_or(Value::Null));
                if let Req::Gql { operation_name, .. } = &mut r {
                    *operation_name = g
                        .get("operationName")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
                Ok(r)
            } else {
                let uri = e.get("uri").and_then(Value::as_str).ok_or("no-uri")?;
                let q = uri.split_once('?').map_or("", |x| x.1);
                let pairs: BTreeMap<String, String> = url::form_urlencoded::parse(q.as_bytes())
                    .into_owned()
                    .collect();
                let query = pairs.get("query").ok_or("gql-no-query")?;
                let vars = match pairs.get("variables") {
                    Some(v) => serde_json::from_str(v).map_err(|_| "gql-bad-variables")?,
                    None => Value::Null,
                };
                let mut r = Req::gql(query, vars);
                if let Req::Gql { operation_name, .. } = &mut r {
                    *operation_name = pairs.get("operationName").cloned();
                }
                Ok(r)
            }
        }
        _ => Err("listener"),
    }
}

/// Reads request logs (each with its rotations) into candidates, merged by normalised request
/// while reading: memory is bounded by the number of unique requests, not by the size of the
/// logs. Counts add up and `last_seen_ms` is the newest `t` of the merged lines. Returns the
/// candidates in first-seen order and the number of request lines read.
pub fn read_logs(paths: &[PathBuf], skips: &mut Skips) -> anyhow::Result<(Vec<Candidate>, u64)> {
    let mut out: Vec<Candidate> = Vec::new();
    // 16 bytes of the sha256 of the normalised request: a collision needs ~2^64 requests.
    let mut index: HashMap<[u8; 16], usize> = HashMap::new();
    let mut lines = 0u64;
    for p in paths {
        let files = log_files(p);
        anyhow::ensure!(!files.is_empty(), "{}: no such log", p.display());
        for f in files {
            let r = std::fs::File::open(&f).with_context(|| format!("opening {}", f.display()))?;
            let mut rd = BufReader::new(r);
            let mut buf = String::new();
            loop {
                buf.clear();
                if rd.read_line(&mut buf)? == 0 {
                    break;
                }
                let line = buf.trim_end_matches(['\n', '\r']);
                if line.trim().is_empty() {
                    continue;
                }
                match log_line(line) {
                    Ok((req, t)) => {
                        lines += 1;
                        let h = Sha256::digest(req.norm_key().as_bytes());
                        let mut k = [0u8; 16];
                        k.copy_from_slice(&h[..16]);
                        match index.get(&k) {
                            Some(&i) => {
                                out[i].count = out[i].count.saturating_add(1);
                                out[i].last_seen_ms = out[i].last_seen_ms.max(t);
                            }
                            None => {
                                index.insert(k, out.len());
                                out.push(Candidate {
                                    req,
                                    source: "log",
                                    count: 1,
                                    last_seen_ms: t,
                                });
                            }
                        }
                    }
                    Err(why) => *skips.entry(format!("log: {why}")).or_default() += 1,
                }
            }
        }
    }
    Ok((out, lines))
}

/// Reads a traffic corpus: the replay TSV of `replay-import` (`count\tGET\tpath`) or JSON lines
/// of `replay-batch` items (`{"path"}` or `{"query", "variables", "operationName"}`).
pub fn read_corpus(path: &Path, skips: &mut Skips) -> anyhow::Result<Vec<Candidate>> {
    let f = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut out = Vec::new();
    for line in BufReader::new(f).lines() {
        let line = line?;
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if t.starts_with('{') {
            match serde_json::from_str::<Req>(t) {
                Ok(req) => out.push(Candidate {
                    req,
                    source: "corpus",
                    count: 1,
                    last_seen_ms: None,
                }),
                Err(_) => *skips.entry("corpus: bad-json".into()).or_default() += 1,
            }
            continue;
        }
        let mut it = line.splitn(3, '\t');
        match (it.next(), it.next(), it.next()) {
            (Some(c), Some("GET"), Some(p)) => match c.parse::<u64>() {
                Ok(count) => out.push(Candidate {
                    req: Req::rest(p),
                    source: "corpus",
                    count: count.max(1),
                    last_seen_ms: None,
                }),
                Err(_) => *skips.entry("corpus: bad-count".into()).or_default() += 1,
            },
            _ => *skips.entry("corpus: bad-line".into()).or_default() += 1,
        }
    }
    Ok(out)
}

/// GraphQL document for a request-key seed.
const SEED_TX: &str = "query GoldenTx($requestKey: String!) { transaction(requestKey: $requestKey) { hash cmd { meta { chainId creationTime sender } } result { ... on TransactionResult { height badResult goodResult gas block { hash height chainId } } } } }";
/// GraphQL document for a height seed (one chain, one height).
const SEED_BLOCKS: &str = "query GoldenBlocks($startHeight: Int!, $endHeight: Int, $chainIds: [String!]) { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds) { edges { node { hash height chainId creationTime payloadHash transactions { totalCount } } } } }";

/// Candidates from the edge seeds file (`compare/seeds/<network>.toml`): request keys on
/// `/txs/tx`, `/txs/txs` and GraphQL `transaction`; heights as one-height `blocksFromHeight`;
/// accounts on `/txs/account` (bounded by the filter). Pact ids are left out (not pinned).
pub fn read_seeds(path: &Path) -> anyhow::Result<Vec<Candidate>> {
    let g = crate::gen::seeds::SeedGen::load(path)?;
    let mut out = Vec::new();
    let c = |req| Candidate {
        req,
        source: "seeds",
        count: 1,
        last_seen_ms: None,
    };
    for s in &g.seeds {
        let v = match &s.value {
            crate::gen::seeds::SeedValue::Int(n) => n.to_string(),
            crate::gen::seeds::SeedValue::Text(t) => t.clone(),
        };
        let enc = |x: &str| url::form_urlencoded::byte_serialize(x.as_bytes()).collect::<String>();
        match s.kind {
            crate::gen::seeds::SeedKind::RequestKey => {
                out.push(c(Req::rest(&format!("/txs/tx?requestkey={}", enc(&v)))));
                out.push(c(Req::rest(&format!("/txs/txs?requestkey={}", enc(&v)))));
                out.push(c(Req::gql(SEED_TX, json!({ "requestKey": v }))));
            }
            crate::gen::seeds::SeedKind::Height => {
                let Ok(h) = v.parse::<u64>() else { continue };
                let chains: Vec<String> = s.chain.iter().map(|c| c.to_string()).collect();
                let chains = if chains.is_empty() {
                    vec!["0".to_string()]
                } else {
                    chains
                };
                out.push(c(Req::gql(
                    SEED_BLOCKS,
                    json!({ "startHeight": h, "endHeight": h, "chainIds": chains }),
                )));
            }
            crate::gen::seeds::SeedKind::Account => {
                let a: String = url::form_urlencoded::byte_serialize(v.as_bytes()).collect();
                out.push(c(Req::rest(&format!("/txs/account/{a}?limit=50"))));
                if let Some(t) = &s.token {
                    out.push(c(Req::rest(&format!(
                        "/txs/account/{a}?token={}&limit=50",
                        enc(t)
                    ))));
                }
            }
            crate::gen::seeds::SeedKind::PactId => {}
        }
    }
    Ok(out)
}

/// Built-in edge and error shapes: bad and unknown keys, a missing account, empty windows,
/// limits at and past the cap, missing parameters. `{H}` is the bound height.
///
/// Every list or search here is pinned to one block (`minheight` = `maxheight` = `{H}`), never
/// open at either end: an unknown module or event name, a missing account or a search looked up
/// without a narrow window makes the stock indexers scan a whole table, and the one run that
/// did took the stock GraphQL server down for minutes. A shape with a minimum above its maximum
/// is left out for the same reason (the cost of an empty range is not worth the check).
const EDGE_REST: &[&str] = &[
    "/txs/tx",
    "/txs/tx?requestkey=",
    "/txs/tx?requestkey=not-a-request-key",
    "/txs/tx?requestkey=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "/txs/txs?requestkey=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "/txs/txs?requestkey=not-a-request-key",
    "/txs/events?requestkey=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "/txs/events?blockhash=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?minheight={H}&maxheight={H}",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?minheight={H}&maxheight={H}&limit=1",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?maxheight=notanumber",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?minheight={H}&maxheight={H}&limit=0",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?minheight={H}&maxheight={H}&offset=10001",
    "/txs/events?modulename=coin&name=TRANSFER&minheight={H}&maxheight={H}&limit=1",
    "/txs/events?modulename=coin&name=TRANSFER&minheight={H}&maxheight={H}&limit=0",
    "/txs/events?modulename=no-such-module&minheight={H}&maxheight={H}",
    "/txs/search",
    "/txs/search?search=coin&pactid=x",
    "/txs/search?search=ab&minheight={H}&maxheight={H}",
    "/txs/search?search=coin.transfer&minheight={H}&maxheight={H}&limit=250",
    "/txs/search?search=coin.transfer&minheight={H}&maxheight={H}&limit=251",
    "/txs/account/k:0000000000000000000000000000000000000000000000000000000000000000?minheight={H}&maxheight={H}&next=bm90LWEtdG9rZW4",
];
const EDGE_GQL: &[(&str, &str)] = &[
    (
        "query GoldenEdgeTx($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }",
        r#"{"requestKey":"not-a-request-key"}"#,
    ),
    (
        "query GoldenEdgeTx($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }",
        r#"{"requestKey":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
    ),
    (
        "query GoldenEdgeBlock($hash: String!) { block(hash: $hash) { hash height } }",
        r#"{"hash":"not-a-hash"}"#,
    ),
    (
        "query GoldenEdgeTxs($requestKey: String) { transactions(requestKey: $requestKey) { totalCount edges { node { hash } } } }",
        r#"{"requestKey":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
    ),
    (
        "query GoldenEdgeEvents($blockHash: String) { events(qualifiedEventName: \"coin.TRANSFER\", blockHash: $blockHash) { totalCount edges { node { requestKey } } } }",
        r#"{"blockHash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
    ),
    (
        "query GoldenEdgeAcct($a: String) { transactions(accountName: $a, minHeight: {H}, maxHeight: {H}) { totalCount edges { node { hash } } } }",
        r#"{"a":"k:0000000000000000000000000000000000000000000000000000000000000000"}"#,
    ),
    (
        "query GoldenEdgeFirst { transactions(accountName: \"k:0000000000000000000000000000000000000000000000000000000000000000\", minHeight: {H}, maxHeight: {H}, first: 0) { totalCount } }",
        "{}",
    ),
    (
        "query GoldenEdgeFirstCap { transactions(accountName: \"k:0000000000000000000000000000000000000000000000000000000000000000\", minHeight: {H}, maxHeight: {H}, first: 1001) { totalCount } }",
        "{}",
    ),
    (
        "query GoldenEdgeEmptyHeights { blocksFromHeight(startHeight: {H}, endHeight: 0, chainIds: [\"0\"]) { edges { node { hash } } } }",
        "{}",
    ),
    (
        "query GoldenEdgeBadChain { blocksFromHeight(startHeight: {H}, endHeight: {H}, chainIds: [\"20\"]) { edges { node { hash } } } }",
        "{}",
    ),
];

/// The built-in edge and error shapes at bound `h`.
pub fn edges(h: u64) -> Vec<Candidate> {
    let hs = h.to_string();
    let mut out: Vec<Candidate> = EDGE_REST
        .iter()
        .map(|p| Candidate {
            req: Req::rest(&p.replace("{H}", &hs)),
            source: "edge",
            count: 1,
            last_seen_ms: None,
        })
        .collect();
    for (q, v) in EDGE_GQL {
        let vars: Value = serde_json::from_str(v).expect("edge variables are JSON");
        out.push(Candidate {
            req: Req::gql(&q.replace("{H}", &hs), vars),
            source: "edge",
            count: 1,
            last_seen_ms: None,
        });
    }
    out
}

/// Why a planned item must not be sent to stock under the current rules (`None`: it may). The
/// stored request is judged as it is: one the filter would still have to rewrite (add a bound
/// to) is unsafe too, whatever its pins say.
pub fn unsafe_for_stock(it: &Item, b: Bound) -> Option<String> {
    match classify(&it.request, b.for_source(&it.source)) {
        Err(why) => Some(why),
        Ok(p) if p.rewritten => Some(format!("{}: {UNBOUNDED} (open bound)", p.family)),
        Ok(_) => None,
    }
}

// ---------------------------------------------------------------------------------------------
// Filter, dedup, stratified pick
// ---------------------------------------------------------------------------------------------

/// The filter's tallies.
#[derive(Debug, Default, Clone, Serialize)]
pub struct FilterStats {
    pub candidates: u64,
    pub pinned: u64,
    pub rewritten: u64,
    pub duplicates: u64,
    /// Left out, by reason.
    pub excluded: BTreeMap<String, u64>,
    /// Up to three example requests per reason (for review; the data dir is private).
    pub excluded_examples: BTreeMap<String, Vec<Req>>,
}

/// Runs the filter over the candidates and merges duplicates (by normalised request, after any
/// rewrite): counts add up, the first source seen is kept.
pub fn filter(cands: Vec<Candidate>, b: Bound, stats: &mut FilterStats) -> Vec<Item> {
    let mut by_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut out: Vec<Item> = Vec::new();
    for c in cands {
        stats.candidates += 1;
        match classify(&c.req, b.for_source(c.source)) {
            Ok(p) => {
                stats.pinned += 1;
                if p.rewritten {
                    stats.rewritten += 1;
                }
                let id = p.req.id();
                if let Some(&i) = by_id.get(&id) {
                    stats.duplicates += 1;
                    out[i].count = out[i].count.saturating_add(c.count);
                    out[i].last_seen_ms = out[i].last_seen_ms.max(c.last_seen_ms);
                    continue;
                }
                by_id.insert(id.clone(), out.len());
                out.push(Item {
                    id,
                    family: p.family,
                    shape: p.shape,
                    source: c.source.to_string(),
                    count: c.count,
                    last_seen_ms: c.last_seen_ms,
                    original: p.rewritten.then(|| c.req.clone()),
                    request: p.req,
                    pins: p.pins,
                    caveats: p.caveats,
                });
            }
            Err(why) => {
                *stats.excluded.entry(why.clone()).or_default() += 1;
                let ex = stats.excluded_examples.entry(why).or_default();
                if ex.len() < 3 {
                    ex.push(c.req);
                }
            }
        }
    }
    out
}

/// The stratified pick: families take turns, and inside a family its shapes take turns, one
/// item per turn, so every shape gets its first item before any shape gets its second (rare
/// shapes are kept) and no family crowds out the others. A shape gives at most `per_shape`
/// items, the pick at most `max_items`. Inside a shape, items go in id order (a stable
/// pseudo-random order). The result is in pick order, so a capture cut short still holds a
/// stratified prefix.
pub fn stratify(items: Vec<Item>, max_items: usize, per_shape: usize) -> Vec<Item> {
    let mut fams: BTreeMap<String, BTreeMap<String, Vec<Item>>> = BTreeMap::new();
    for it in items {
        fams.entry(it.family.clone())
            .or_default()
            .entry(it.shape.clone())
            .or_default()
            .push(it);
    }
    let mut queues: Vec<VecDeque<VecDeque<Item>>> = fams
        .into_values()
        .map(|shapes| {
            let mut shapes: Vec<Vec<Item>> = shapes.into_values().collect();
            // Most-seen shapes first within a round; every shape still gets its turn.
            shapes.sort_by_key(|s| std::cmp::Reverse(s.iter().map(|i| i.count).sum::<u64>()));
            shapes
                .into_iter()
                .map(|mut s| {
                    s.sort_by(|a, b| a.id.cmp(&b.id));
                    s.truncate(per_shape);
                    VecDeque::from(s)
                })
                .collect()
        })
        .collect();
    let mut out = Vec::new();
    while out.len() < max_items && queues.iter().any(|f| !f.is_empty()) {
        for fam in queues.iter_mut() {
            if out.len() >= max_items {
                break;
            }
            if let Some(mut shape) = fam.pop_front() {
                if let Some(it) = shape.pop_front() {
                    out.push(it);
                }
                if !shape.is_empty() {
                    fam.push_back(shape);
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
