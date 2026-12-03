//! Golden capture, selection half: where the requests come from, which of them may be sent to
//! stock (the stock allowlist) and have an answer that cannot change any more, dedup by
//! normalised request, and the stratified pick. Nothing here does I/O on the network.
//!
//! Stock (chainweb-data and the stock GraphQL indexer) runs some list and search queries as
//! unbounded table scans that keep running after the client gives up, so only shapes it answers
//! from an index are ever planned (an allowlist, docs/operations.md "Golden capture"):
//!
//! - REST `/txs/tx?requestkey=K` and `/txs/txs?requestkey=K`: exactly one parameter, K one
//!   well-formed request key ([`well_formed_key`]).
//! - GraphQL, one root field per document: `transaction(requestKey: K)`, `block(hash: H)`, and
//!   `blocksFromHeight(startHeight, endHeight, chainIds[, first])` with both heights at least
//!   1, the end at or below the capture bound, at most `Bound::window` heights (never above
//!   [`MAX_HEIGHT_SPAN`]) and an explicit list of chain ids. The selection under the root may
//!   only use the fields of `child`: columns of the row read and objects read by key or hash,
//!   no list or connection and no argument, except what hangs under `transaction(requestKey)`:
//!   `signers`, and a result's `events(first)` and `transfers(first)` (`first` at most 50; index
//!   scans by transaction id, but stock reads and sorts that transaction's rows before it
//!   applies `first`, so a page is bounded by the transaction's own row count) with their
//!   `crossChainTransfer` (no `LIMIT`: bounded by the transactions that share the pact id,
//!   normally 2).
//!
//! Everything else is left out with its reason (`<family>: <why>`): events, transfers,
//! transactions lists, searches, account histories, cursors, `minimumDepth`, empty or malformed
//! keys, zero or inverted heights, repeated parameters or arguments, several root fields.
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
    /// Most heights (`endHeight - startHeight + 1`) a `blocksFromHeight` may cover, 1 to
    /// [`MAX_HEIGHT_SPAN`].
    pub window: u64,
    /// The same for the built-in edge shapes.
    pub edge_window: u64,
}

/// The most heights a `blocksFromHeight` sent to stock may ever cover.
pub const MAX_HEIGHT_SPAN: u64 = 20;
/// Default of `--max-window`.
pub const DEFAULT_MAX_WINDOW: u64 = MAX_HEIGHT_SPAN;
/// Default of `--edge-window`.
pub const DEFAULT_EDGE_WINDOW: u64 = 1;
/// Most entries of `chainIds` (and of `first`) on a `blocksFromHeight` sent to stock.
const MAX_CHAIN_IDS: usize = 20;
const MAX_FIRST: u64 = 100;
/// The words every "not on the allowlist" reason carries.
pub const NOT_ALLOWED: &str = "not on the stock allowlist";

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

    /// Both windows within 1 to [`MAX_HEIGHT_SPAN`].
    pub fn check_windows(max_window: u64, edge_window: u64) -> anyhow::Result<()> {
        for (n, w) in [("max-window", max_window), ("edge-window", edge_window)] {
            anyhow::ensure!(
                (1..=MAX_HEIGHT_SPAN).contains(&w),
                "{n} must be 1 to {MAX_HEIGHT_SPAN} heights (got {w})"
            );
        }
        Ok(())
    }
}

/// A request key or block hash as stock stores it: 43 base64url characters (32 bytes, no
/// padding). Anything else (empty, a guess, an encoded or padded form) is not a lookup stock is
/// known to answer from an index.
pub fn well_formed_key(s: &str) -> bool {
    s.len() == 43
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
}

/// The stock allowlist and the immutability filter: the request as it may be sent to stock, or
/// the reason it is left out (`<family>: <why>`). Nothing is rewritten.
pub fn classify(req: &Req, b: Bound) -> Result<Pinned, String> {
    match req {
        Req::Rest { path } => classify_rest(path),
        Req::Gql {
            query,
            variables,
            operation_name,
        } => classify_gql(query, variables, operation_name.as_deref(), b),
    }
}

// ---------------------------------------------------------------------------------------------
// REST
// ---------------------------------------------------------------------------------------------

/// `/txs/tx?requestkey=K` and `/txs/txs?requestkey=K`, K one well-formed request key, written
/// as is: no other parameter, no repeat, no percent-encoding. chainweb-data answers them from
/// its request-key index.
fn classify_rest(path: &str) -> Result<Pinned, String> {
    if !is_clean_path(path) {
        return Err("rest: not a clean path".into());
    }
    let route = RouteKind::from_path(path);
    let family = format!("rest-{}", route.as_str());
    let (base, q) = path.split_once('?').unwrap_or((path, ""));
    if !matches!(base, "/txs/tx" | "/txs/txs") {
        return Err(format!("{family}: route {NOT_ALLOWED}"));
    }
    let Some(key) = q.strip_prefix("requestkey=") else {
        return Err(format!(
            "{family}: needs one requestkey parameter and nothing else"
        ));
    };
    if key.contains(['&', ';', '=']) {
        return Err(format!(
            "{family}: needs one requestkey parameter and nothing else"
        ));
    }
    if !well_formed_key(key) {
        return Err(format!(
            "{family}: requestkey not a well-formed request key"
        ));
    }
    let req = Req::rest(path);
    let shape = rest_shape(&req, &family);
    Ok(Pinned {
        req,
        rewritten: false,
        family,
        shape,
        pins: vec!["requestkey".into()],
        caveats: Vec::new(),
    })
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

// ---------------------------------------------------------------------------------------------
// GraphQL
// ---------------------------------------------------------------------------------------------

/// The object types reachable under an allowlisted root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Transaction,
    Command,
    Signer,
    Capability,
    Meta,
    Payload,
    Sig,
    TxResult,
    Block,
    /// `CrossTransfer.block`: the counterpart's block, leaves only. `parent` has a resolver of
    /// its own (a read per row), so it stays off here: under a page of up to 50 rows it would
    /// multiply, and the bound would rest on stock's own depth limits.
    CrossBlock,
    BlockConnection,
    BlockEdge,
    PageInfo,
    /// `Transaction.orphanedTransactions`: the same request key in other blocks, `id` and `hash`
    /// only (an orphan's `cmd` and `result` would run their resolvers once per orphan).
    OrphanTx,
    /// `TransactionResult.events(first)`, only under the pinned transaction's own result.
    TxEventConn,
    TxEventEdge,
    TxEvent,
    /// `TransactionResult.transfers(first)`, only under the pinned transaction's own result.
    TxTransferConn,
    TxTransferEdge,
    TxTransfer,
    /// `Transfer.crossChainTransfer`: the counterpart transfer, read by pact id.
    CrossTransfer,
    /// `CrossTransfer.transaction`: reads the counterpart transaction by its transfer id.
    CrossTx,
    /// The result of [`Ty::CrossTx`]: columns only, no `events`, `transfers` or `block`.
    CrossResult,
}

/// The most `first` a connection under a pinned transaction may ask for. 50 is what the
/// explorer's transaction page sends. Stock reads and sorts all of that transaction's rows
/// before its `LIMIT first + 1`, so the list itself costs no more at 50 than at 20; what
/// grows is `crossChainTransfer` (one indexed read chain per page row with an empty sender or
/// receiver), at most 50 per request instead of 20. Absent or null is stock's default page
/// of 20.
const MAX_CONNECTION_FIRST: u64 = 50;

/// The fields stock may be asked for under an allowlisted root: `Some(None)` a leaf (a column
/// of the row already read), `Some(Some(t))` an object read by primary key or hash, `None` not
/// allowed. Types are parent-aware: [`Ty::TxResult`] is reachable only from the `transaction`
/// root, so a result's `events` and `transfers` (the connections of [`takes_first`]) can never
/// hang under a `block`, `blocksFromHeight` or any other root, and `Block.transactions`,
/// `Block.events` and the root `events` and `transfers` stay out. The lists are a transaction's
/// `signers` (stock reads it by the transaction's primary key: an index scan of `Transactions_pkey`
/// and of `signers_transaction_id_idx`, about three rows, and no field of a `Signer` or of its
/// `clist` has a resolver of its own), and the two connections of its result: events by
/// `events_transactionid_idx` and transfers by `transfers_transactionid_idx`. Both are index
/// scans, but stock reads and sorts every event or transfer of that one transaction before it
/// applies `first` (at most 50 here), so a page is bounded by the transaction's own row count,
/// not by `first`. `crossChainTransfer` (at most once per page row) has no `LIMIT`: it reads
/// the transfers of every transaction that shares the pact id, normally 2, by
/// `transactiondetails_pactid_idx`, then its `block` (`Blocks` by hash, leaves only: no
/// `parent`, see [`Ty::CrossBlock`]) and `transaction` (`Transfers_pkey`) are one read each.
/// Nor is any field read now (`balance`, accounts), nor a
/// field stock resolves with a call to its node per block (`minerAccount`, a Pact `/local`;
/// `powHash`, an HTTP fetch without a timeout).
fn child(ty: Ty, field: &str) -> Option<Option<Ty>> {
    use Ty::*;
    if field == "__typename" {
        return Some(None);
    }
    Some(match (ty, field) {
        (Transaction, "hash" | "id") => None,
        (Transaction, "cmd") => Some(Command),
        (Transaction, "result") => Some(TxResult),
        (Transaction, "sigs") => Some(Sig),
        (Transaction, "orphanedTransactions") => Some(OrphanTx),
        (OrphanTx, "id" | "hash") => None,
        (Command, "networkId" | "nonce") => None,
        (Command, "meta") => Some(Meta),
        (Command, "signers") => Some(Signer),
        (Signer, "address" | "id" | "orderIndex" | "pubkey" | "scheme") => None,
        (Signer, "clist") => Some(Capability),
        (Capability, "args" | "name") => None,
        (Command, "payload") => Some(Payload),
        (Meta, "chainId" | "creationTime" | "gasLimit" | "gasPrice" | "sender" | "ttl") => None,
        (Payload, "code" | "data" | "pactId" | "proof" | "rollback" | "step") => None,
        (Sig, "sig") => None,
        (
            TxResult,
            "badResult" | "goodResult" | "gas" | "height" | "logs" | "continuation"
            | "transactionId" | "status" | "eventCount",
        ) => None,
        (TxResult, "block") => Some(Block),
        (TxResult, "events") => Some(TxEventConn),
        (TxEventConn, "totalCount") => None,
        (TxEventConn, "pageInfo") => Some(PageInfo),
        (TxEventConn, "edges") => Some(TxEventEdge),
        (TxEventEdge, "cursor") => None,
        (TxEventEdge, "node") => Some(TxEvent),
        (
            TxEvent,
            "id" | "name" | "moduleName" | "orderIndex" | "parameterText" | "parameters"
            | "qualifiedName" | "requestKey" | "chainId" | "height",
        ) => None,
        (TxResult, "transfers") => Some(TxTransferConn),
        (TxTransferConn, "totalCount") => None,
        (TxTransferConn, "pageInfo") => Some(PageInfo),
        (TxTransferConn, "edges") => Some(TxTransferEdge),
        (TxTransferEdge, "cursor") => None,
        (TxTransferEdge, "node") => Some(TxTransfer),
        (
            TxTransfer | CrossTransfer,
            "id" | "amount" | "creationTime" | "moduleHash" | "moduleName" | "orderIndex"
            | "receiverAccount" | "requestKey" | "senderAccount" | "tokenId" | "chainId" | "height"
            | "blockHash",
        ) => None,
        (TxTransfer, "crossChainTransfer") => Some(CrossTransfer),
        (CrossTransfer, "block") => Some(CrossBlock),
        (CrossTransfer, "transaction") => Some(CrossTx),
        (CrossTx, "hash" | "id") => None,
        (CrossTx, "result") => Some(CrossResult),
        (
            CrossResult,
            "badResult" | "goodResult" | "gas" | "logs" | "continuation" | "transactionId"
            | "eventCount" | "status",
        ) => None,
        (
            Block | CrossBlock,
            "hash" | "id" | "height" | "chainId" | "creationTime" | "difficulty" | "epoch"
            | "flags" | "nonce" | "payloadHash" | "weight" | "target" | "coinbase" | "canonical",
        ) => None,
        (Block, "parent") => Some(Block),
        (BlockConnection, "edges") => Some(BlockEdge),
        (BlockConnection, "pageInfo") => Some(PageInfo),
        (BlockEdge, "cursor") => None,
        (BlockEdge, "node") => Some(Block),
        (PageInfo, "hasNextPage" | "hasPreviousPage" | "startCursor" | "endCursor") => None,
        _ => return None,
    })
}

/// The fields that take an argument, and the one they take: `first` on a transaction result's
/// `events` and `transfers`. Stock has no ceiling on `first` (`LIMIT first + 1`, applied after it
/// has read and sorted the transaction's rows), so the value is bounded here: null or absent (stock's default page of 20) or an integer from 1 to
/// [`MAX_CONNECTION_FIRST`]. `last`, `after`, `before` and every other argument are refused.
fn takes_first(ty: Ty, field: &str) -> bool {
    matches!((ty, field), (Ty::TxResult, "events" | "transfers"))
}

/// The arguments of a field, each resolved through the request variables, then the operation's
/// defaults (unset is null); `None` when a value cannot be read.
fn resolve_args(
    f: &async_graphql_parser::types::Field,
    variables: &Map<String, Value>,
    defaults: &Map<String, Value>,
) -> Vec<(String, Option<Value>)> {
    f.arguments
        .iter()
        .map(|(n, v)| {
            let resolved = v
                .node
                .clone()
                .into_const_with(|var| {
                    let j = variables
                        .get(var.as_str())
                        .or_else(|| defaults.get(var.as_str()))
                        .cloned()
                        .unwrap_or(Value::Null);
                    serde_json::from_value(j).map_err(|_| ())
                })
                .ok()
                .and_then(|c| c.into_json().ok());
            (n.node.to_string(), resolved)
        })
        .collect()
}

/// The `first` of a connection field: `Ok(None)` for null or absent, `Ok(Some(n))` for 1 to
/// [`MAX_CONNECTION_FIRST`], otherwise why not.
fn connection_first(
    ty: Ty,
    field: &str,
    f: &async_graphql_parser::types::Field,
    ctx: &Ctx,
) -> Result<Option<u64>, String> {
    let mut first = None;
    let mut seen = false;
    for (n, v) in resolve_args(f, ctx.variables, ctx.defaults) {
        if n != "first" {
            return Err(format!(
                "selects {ty:?}.{field} with argument {n} ({NOT_ALLOWED})"
            ));
        }
        if std::mem::replace(&mut seen, true) {
            return Err(format!("selects {ty:?}.{field} with first given twice"));
        }
        first = match v {
            Some(Value::Null) => None,
            Some(Value::Number(x)) => match x.as_u64() {
                Some(n) if (1..=MAX_CONNECTION_FIRST).contains(&n) => Some(n),
                _ => {
                    return Err(format!(
                        "selects {ty:?}.{field} with first not 1 to {MAX_CONNECTION_FIRST}"
                    ))
                }
            },
            _ => {
                return Err(format!(
                    "selects {ty:?}.{field} with first not 1 to {MAX_CONNECTION_FIRST}"
                ))
            }
        };
    }
    Ok(first)
}

/// A GraphQL document stock may be sent: one query operation with exactly one root field,
/// `transaction(requestKey:)`, `block(hash:)` or a short `blocksFromHeight`, its arguments
/// resolved through variables and defaults, and a selection that stays on [`child`]. Aliases do
/// not matter (the field name is read) and fragments are followed.
fn classify_gql(
    query: &str,
    variables: &Map<String, Value>,
    operation_name: Option<&str>,
    b: Bound,
) -> Result<Pinned, String> {
    use async_graphql_parser::types::{DocumentOperations, OperationType, Selection};
    // Stock skips its own complexity check for this operation name.
    if operation_name == Some("IntrospectionQuery") {
        return Err("gql: operationName IntrospectionQuery".into());
    }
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
    let family = format!("gql-{}", root_names.join("+"));
    if roots.len() != 1 {
        return Err(format!("{family}: more than one root field"));
    }
    let f = roots[0];
    let name = f.node.name.node.as_str();
    let allowed: &[&str] = match name {
        "transaction" => &["requestKey"],
        "block" => &["hash"],
        "blocksFromHeight" => &["startHeight", "endHeight", "chainIds", "first"],
        _ => return Err(format!("{family}: root {NOT_ALLOWED}")),
    };
    let mut args: HashMap<String, Value> = HashMap::new();
    for (n, resolved) in resolve_args(&f.node, variables, &defaults) {
        if !allowed.contains(&n.as_str()) {
            return Err(format!("{family}: argument {n} {NOT_ALLOWED}"));
        }
        let resolved = resolved.ok_or_else(|| format!("{family}: argument {n} not readable"))?;
        if args.insert(n.clone(), resolved).is_some() {
            return Err(format!("{family}: argument {n} given twice"));
        }
    }
    let key = |a: &str| -> Result<(), String> {
        match args.get(a) {
            Some(Value::String(s)) if well_formed_key(s) => Ok(()),
            _ => Err(format!("{family}: {a} not a well-formed key")),
        }
    };
    let height = |a: &str| -> Result<u64, String> {
        match args.get(a).and_then(Value::as_u64) {
            Some(h) if h >= 1 => Ok(h),
            _ => Err(format!("{family}: {a} missing, zero or not a height")),
        }
    };
    let (ty, pins): (Ty, &[&str]) = match name {
        "transaction" => {
            key("requestKey")?;
            (Ty::Transaction, &["requestKey"])
        }
        "block" => {
            key("hash")?;
            (Ty::Block, &["hash"])
        }
        _ => {
            let (lo, hi) = (height("startHeight")?, height("endHeight")?);
            if hi < lo {
                return Err(format!("{family}: endHeight below startHeight"));
            }
            if hi > b.height {
                return Err(format!("{family}: endHeight above the bound"));
            }
            let most = b.window.min(MAX_HEIGHT_SPAN);
            if hi - lo + 1 > most {
                return Err(format!("{family}: more than {most} heights"));
            }
            let chains_ok = match args.get("chainIds") {
                Some(Value::Array(a)) => {
                    let ids: HashSet<&str> = a.iter().filter_map(Value::as_str).collect();
                    !a.is_empty()
                        && a.len() <= MAX_CHAIN_IDS
                        && ids.len() == a.len()
                        && ids.iter().all(|c| {
                            (1..=2).contains(&c.len()) && c.bytes().all(|d| d.is_ascii_digit())
                        })
                }
                _ => false,
            };
            if !chains_ok {
                return Err(format!(
                    "{family}: chainIds not an explicit list of chain ids"
                ));
            }
            if let Some(v) = args.get("first") {
                if v.as_u64().is_none_or(|n| n == 0 || n > MAX_FIRST) {
                    return Err(format!("{family}: first not 1 to {MAX_FIRST}"));
                }
            }
            (Ty::BlockConnection, &["startHeight", "endHeight"])
        }
    };
    let mut budget = Budget::default();
    let ctx = Ctx {
        doc: &doc,
        variables,
        defaults: &defaults,
    };
    check_selection(&f.node.selection_set.node, &ctx, ty, 0, &mut budget)
        .map_err(|e| format!("{family}: {e}"))?;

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
    Ok(Pinned {
        req: Req::Gql {
            query: query.to_string(),
            variables: variables.clone(),
            operation_name: operation_name.map(str::to_string),
        },
        rewritten: false,
        family,
        shape,
        pins: pins.iter().map(|s| s.to_string()).collect(),
        caveats: gql_caveats(query),
    })
}

/// Known ways a GraphQL answer can still move although its root is pinned: a selected
/// `crossChainTransfer` is `null` until the continuation lands, at any later height, on
/// another chain. Whether a captured one is complete cannot be told reliably, so every
/// document that names the field carries the caveat (golden classify rejects it). A field
/// name is always written out in the document (an alias renames the key, not the field;
/// variables cannot name fields), so a text match never misses one; case is ignored, so it
/// can only over-match.
pub fn gql_caveats(query: &str) -> Vec<String> {
    if query.to_ascii_lowercase().contains("crosschaintransfer") {
        vec!["crossChainTransfer".into()]
    } else {
        Vec::new()
    }
}

/// The most fields one document may select, counted after fragments are expanded. The explorer's
/// transaction page selects 77 distinct fields once merged, so the cap is 96.
const MAX_SELECTED_FIELDS: usize = 96;
/// The most selection items (fields, inline fragments, spreads) one document may visit: a
/// fragment that spreads others twice over would otherwise be walked exponentially often. This
/// is a CPU guard, tighter than the field cap: merged duplicates add no fields, so only this
/// stops them.
const MAX_SELECTION_ITEMS: usize = 256;

/// What a selection walk has used so far.
#[derive(Default)]
struct Budget {
    fields: usize,
    items: usize,
}

/// The document and the values its arguments resolve through.
struct Ctx<'a> {
    doc: &'a async_graphql_parser::types::ExecutableDocument,
    variables: &'a Map<String, Value>,
    defaults: &'a Map<String, Value>,
}

/// What one parent has selected so far, shared by every merged occurrence of it: the field
/// behind each response key, the field names used (to refuse a second response key onto one
/// field), the `first` each connection was selected with, and the scope of each field that has
/// a selection.
#[derive(Default)]
struct Scope {
    keys: HashMap<String, String>,
    firsts: HashMap<String, Option<u64>>,
    fields: HashSet<String>,
    children: HashMap<String, Scope>,
}

/// Walks a selection under type `ty`: every field must be on [`child`] and take no argument,
/// except `first` on the connections of [`takes_first`].
/// Under one parent (fragments expanded into it) a repeated selection of the same response key
/// and field is merged, as GraphQL does, and runs once (Apollo adds `__typename` to every
/// fragment, and union members often select the same leaf). A second response key onto a field
/// already selected (an alias) is refused, as is a response key reused for another field. Merged
/// selections count once towards [`MAX_SELECTED_FIELDS`], the most one document may select.
/// Two selections of one connection must resolve to the same `first`, or the document is refused.
fn check_selection(
    set: &async_graphql_parser::types::SelectionSet,
    ctx: &Ctx,
    ty: Ty,
    depth: usize,
    budget: &mut Budget,
) -> Result<(), String> {
    walk_selection(set, ctx, ty, depth, budget, &mut Scope::default())
}

fn walk_selection(
    set: &async_graphql_parser::types::SelectionSet,
    ctx: &Ctx,
    ty: Ty,
    depth: usize,
    budget: &mut Budget,
    scope: &mut Scope,
) -> Result<(), String> {
    use async_graphql_parser::types::Selection;
    if depth > 32 {
        return Err("selection too deep".into());
    }
    for s in &set.items {
        budget.items += 1;
        if budget.items > MAX_SELECTION_ITEMS {
            return Err(format!(
                "selection has more than {MAX_SELECTION_ITEMS} items"
            ));
        }
        match &s.node {
            Selection::Field(f) => {
                let n = f.node.name.node.as_str();
                let Some(next) = child(ty, n) else {
                    return Err(format!("selects {ty:?}.{n} ({NOT_ALLOWED})"));
                };
                let first = if takes_first(ty, n) {
                    Some(connection_first(ty, n, &f.node, ctx)?)
                } else if !f.node.arguments.is_empty() {
                    return Err(format!("selects {ty:?}.{n} with arguments"));
                } else {
                    None
                };
                let key = f.node.response_key().node.as_str();
                if let Some(first) = first {
                    if scope.firsts.get(key).is_some_and(|prev| *prev != first) {
                        return Err(format!("selects {ty:?}.{n} twice with a different first"));
                    }
                    scope.firsts.insert(key.to_string(), first);
                }
                match scope.keys.get(key) {
                    Some(prev) if prev == n => {}
                    Some(prev) => {
                        return Err(format!(
                            "selects response key {key} for two different fields ({ty:?}.{prev}, {ty:?}.{n})"
                        ));
                    }
                    None => {
                        if !scope.fields.insert(n.to_string()) {
                            return Err(format!("selects {ty:?}.{n} twice (aliases)"));
                        }
                        scope.keys.insert(key.to_string(), n.to_string());
                        budget.fields += 1;
                        if budget.fields > MAX_SELECTED_FIELDS {
                            return Err(format!("selects more than {MAX_SELECTED_FIELDS} fields"));
                        }
                    }
                }
                match next {
                    Some(t) => {
                        let child_scope = scope.children.entry(key.to_string()).or_default();
                        walk_selection(
                            &f.node.selection_set.node,
                            ctx,
                            t,
                            depth + 1,
                            budget,
                            child_scope,
                        )?
                    }
                    None if !f.node.selection_set.node.items.is_empty() => {
                        return Err(format!("selects {ty:?}.{n} with a selection"));
                    }
                    None => {}
                }
            }
            Selection::InlineFragment(i) => walk_selection(
                &i.node.selection_set.node,
                ctx,
                ty,
                depth + 1,
                budget,
                scope,
            )?,
            Selection::FragmentSpread(fs) => {
                let n = fs.node.fragment_name.node.as_str();
                let fd = ctx
                    .doc
                    .fragments
                    .iter()
                    .find(|(k, _)| k.as_str() == n)
                    .ok_or("unknown fragment")?;
                walk_selection(
                    &fd.1.node.selection_set.node,
                    ctx,
                    ty,
                    depth + 1,
                    budget,
                    scope,
                )?;
            }
        }
    }
    Ok(())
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
const SEED_BLOCKS: &str = "query GoldenBlocks($startHeight: Int!, $endHeight: Int, $chainIds: [String!]) { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds) { edges { node { hash height chainId creationTime payloadHash } } } }";

/// Candidates from the edge seeds file (`compare/seeds/<network>.toml`): request keys on
/// `/txs/tx`, `/txs/txs` and GraphQL `transaction`; heights as one-height `blocksFromHeight`.
/// Accounts and pact ids are left out (not on the stock allowlist).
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
            crate::gen::seeds::SeedKind::Account | crate::gen::seeds::SeedKind::PactId => {}
        }
    }
    Ok(out)
}

/// Built-in edge shapes: allowlisted lookups with well-formed inputs stock has no row for (an
/// unknown request key or block hash, a chain id that does not exist), each answered from an
/// index. `{H}` is the bound height. Error shapes that only test a parser (no key, a malformed
/// key or hash) and every list, search or account shape are not here: they are not on the
/// stock allowlist.
const EDGE_REST: &[&str] = &[
    "/txs/tx?requestkey=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "/txs/txs?requestkey=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
];
const EDGE_GQL: &[(&str, &str)] = &[
    (
        "query GoldenEdgeTx($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }",
        r#"{"requestKey":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
    ),
    (
        "query GoldenEdgeBlock($hash: String!) { block(hash: $hash) { hash height } }",
        r#"{"hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}"#,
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

/// Why a planned item must not be sent to stock under the current allowlist (`None`: it may).
/// The stored request is judged as it is.
pub fn unsafe_for_stock(it: &Item, b: Bound) -> Option<String> {
    classify(&it.request, b.for_source(&it.source)).err()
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
    /// Per family: candidates on the allowlist, and the ones left out by reason.
    pub per_family: BTreeMap<String, FamilyStats>,
}

/// One family's share of [`FilterStats`] (`selected` is filled in after the stratified pick).
#[derive(Debug, Default, Clone, Serialize)]
pub struct FamilyStats {
    pub allowlisted: u64,
    pub selected: u64,
    pub excluded: BTreeMap<String, u64>,
}

/// The family of an exclusion reason (`<family>: <why>`).
pub fn reason_family(why: &str) -> &str {
    why.split_once(": ").map_or(why, |x| x.0)
}

impl FilterStats {
    /// Per family: selected, allowlisted, excluded and the reasons, one family per block (the
    /// `--plan-only` printout).
    pub fn per_family_text(&self) -> String {
        let mut out = String::new();
        for (fam, s) in &self.per_family {
            let ex: u64 = s.excluded.values().sum();
            out += &format!(
                "{fam}: selected {}, allowlisted {}, excluded {ex}\n",
                s.selected, s.allowlisted
            );
            for (why, n) in &s.excluded {
                out += &format!("    excluded {n}: {why}\n");
            }
        }
        out
    }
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
                stats
                    .per_family
                    .entry(p.family.clone())
                    .or_default()
                    .allowlisted += 1;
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
                *stats
                    .per_family
                    .entry(reason_family(&why).to_string())
                    .or_default()
                    .excluded
                    .entry(why.clone())
                    .or_default() += 1;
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
mod stock_tests;
#[cfg(test)]
mod tests;
