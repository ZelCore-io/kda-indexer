//! Node-forward completeness probes (checker-after-oracles design, E1 / T7): `kda-compare
//! probe-batch`.
//!
//! The replay checks what ours answered against the node (soundness). It cannot see a row ours
//! should have listed and did not. The probes go the other way: they start from the node.
//!
//! **Sampler.** `--blocks` canonical blocks, drawn with a seeded generator (`--seed`; the
//! hourly check derives it from the hour, so a run can be repeated). Block `i` goes to the
//! `i`-th chain of a seeded shuffle of the 20 chains, at a uniform height on that chain's graph
//! up to `min(ours' tip, the node's lowest cut) - max(min_depth, REPLICA_TIP_MARGIN)`
//! ([`probe_top`]): heights near the tip are never drawn, so a block still moving is not
//! probed. An empty block (no user tx) is kept for at most a quarter of the blocks, else a
//! height is drawn again. `--block <chain>:<height>` probes given blocks instead; one above
//! the top is skipped (`skip: "near-tip"`).
//!
//! **Node side.** The canonical header on the cut's branch and its payload with outputs
//! ([`crate::gen::random::fetch_block`]: two node reads, payload checked against the header).
//! Every event of every user tx and of the coinbase is decoded; a block with an output or an
//! event the decoder does not read is `node-unprovable`, never compared.
//!
//! **Ours, per block, on every pair `[<ours>, "node"]` whose A is ours:**
//! - REST (`kda_indexer_compat`): `/txs/events?modulename=M&name=N&minheight=h&maxheight=h` for
//!   each event name of the block (`name` is chainweb-data's `LIKE '%N%'`, mirrored here), rows of
//!   chain `c` only (the route has no chain filter; other chains are not ours to judge); and
//!   `/txs/account/{a}?token=T&chain=c&minheight=h&maxheight=h` for each account on either side
//!   of a transfer row (chainweb-data's rule, `transfer_accounts`), at most [`BLOCK_QUERIES`]
//!   per block (a seeded subset above that, counted as `capped`).
//! - GraphQL (`kda_indexer_graphql`): `block(hash)` with its `transactions` (request keys) and
//!   its `events` (request key, order index, names and `parameters`), every page.
//!
//! **Verdict.** Each listed row must pair with a node row on (request key, idx) and equal it on
//! every field (event params and Pact values by [`crate::diff::json_exact_eq`], amounts by
//! exact decimal value, block time to the microsecond), each node row must be listed, and
//! nothing else may be listed. A field the node cannot prove (an amount that is not a decimal,
//! a cross-chain account that is not a string) leaves the row `unchecked`, never equal; a
//! query whose answer did not end within [`MAX_PAGES`] pages checks only what it listed
//! (`partial`). Classes per pair, worst first: `node-diff` (unexplained), `a-error` (ours
//! failed: transport, 5xx, GraphQL errors), `node-unreachable` (a node read failed: not
//! compared), `node-unprovable` (nothing provable, ours 4xx, or the budget spent: not
//! compared), `match`.
//!
//! **Read budget.** `--max-node-reads` (default [`DEFAULT_NODE_READS`], two per block drawn)
//! and `--max-queries` (default [`DEFAULT_QUERIES`] to ours, all pairs together) bound one run;
//! each target's own rate cap and the node client's `node_max_rps` still apply. A block reached
//! with the budget spent is skipped (`skip: "budget"`), a pair whose queries no longer fit is
//! `node-unprovable`.
//!
//! **Lines.** One JSON line per block, `replay-batch`'s shape plus the family:
//! `{"id": "probe:<c>:<h>", "family": "probe", "chain", "height", "block", "skip",
//! "outcomes": [{"pair", "class", "allowlist": [], "probe": {stats}, "record"?}]}`.

use std::collections::BTreeSet;

use kdx_decode::build::{parse_event, transfer_accounts};
use kdx_decode::DecodedBlock;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::{json, Value};

use crate::config::{CompareConfig, TargetKind};
use crate::gen::{enc_query, enc_segment};
use crate::run::{Ctx, REPLICA_TIP_MARGIN};
use crate::target::Target;

/// Blocks per run by default (the design's "about 20"; the floor is 15).
pub const DEFAULT_BLOCKS: usize = 20;
/// Node reads per run by default: two per block, with room for redrawn empty blocks.
pub const DEFAULT_NODE_READS: usize = 80;
/// Queries to ours per run by default, every pair together (the design's 100 to 300, with
/// room for paging).
pub const DEFAULT_QUERIES: usize = 400;
/// REST queries per block and pair at most; above it a seeded subset is asked.
pub const BLOCK_QUERIES: usize = 40;
/// Rows per page asked of ours, and pages per query at most.
pub const PAGE: usize = 100;
pub const MAX_PAGES: usize = 5;
/// Draws per wanted block at most (empty blocks are redrawn).
const DRAWS_PER_BLOCK: usize = 3;
/// Diff lines kept per outcome.
const DIFFS_KEPT: usize = 20;
/// Request key text of a coinbase row in ours' REST answers.
const COINBASE_RK: &str = "<coinbase>";

/// What one `probe-batch` run does.
#[derive(Debug, Clone)]
pub struct ProbeOpts {
    pub blocks: usize,
    pub seed: u64,
    pub max_node_reads: usize,
    pub max_queries: usize,
    /// Given blocks instead of drawn ones.
    pub at: Vec<(u8, u64)>,
}

impl Default for ProbeOpts {
    fn default() -> Self {
        ProbeOpts {
            blocks: DEFAULT_BLOCKS,
            seed: 0,
            max_node_reads: DEFAULT_NODE_READS,
            max_queries: DEFAULT_QUERIES,
            at: Vec::new(),
        }
    }
}

/// Parses `<chain>:<height>`.
pub fn parse_at(s: &str) -> anyhow::Result<(u8, u64)> {
    let (c, h) = s
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("--block wants <chain>:<height>, got {s:?}"))?;
    Ok((c.trim().parse()?, h.trim().parse()?))
}

/// The highest height probed: ours' tip and the node's lowest cut, less the larger of
/// `min_depth` and [`REPLICA_TIP_MARGIN`].
pub fn probe_top(ctx: &Ctx) -> u64 {
    ctx.tips
        .min_tip()
        .saturating_sub(ctx.cfg.min_depth.max(REPLICA_TIP_MARGIN))
}

/// The pairs probed: `(label, A target name, graphql)` for every `[<ours>, "node"]` pair (B the
/// node or a `node_local` target) whose A is ours' compat REST or GraphQL.
pub fn probe_pairs(cfg: &CompareConfig) -> Vec<(String, String, bool)> {
    let kind = |n: &str| cfg.targets.get(n).map(|t| t.kind);
    let mut out = Vec::new();
    for (a, b) in &cfg.pairs {
        let node_b = b == "node" || kind(b) == Some(TargetKind::NodeLocal);
        let gql = match kind(a) {
            Some(TargetKind::KdaIndexerCompat) => false,
            Some(TargetKind::KdaIndexerGraphql) => true,
            _ => continue,
        };
        let label = format!("{a}/{b}");
        if node_b && !out.iter().any(|(l, _, _)| *l == label) {
            out.push((label, a.clone(), gql));
        }
    }
    out
}

// ---------------------------------------------------------------------------------------
// The node's block

/// One event as ours lists it, from the node.
#[derive(Debug, Clone)]
pub(crate) struct NEv {
    /// REST text: the tx's request key, `<coinbase>` for a coinbase event.
    pub rest_rk: String,
    /// GraphQL text: the coinbase output's own `reqKey` for a coinbase event.
    pub gql_rk: String,
    /// chainweb-data's idx: the position in the tx, 0 for every coinbase event.
    pub idx: i64,
    pub module: String,
    pub qual: String,
    pub name: String,
    pub params: Value,
    pub module_hash: String,
}

/// One transfer row (chainweb-data's `mkTransferRows`), from the node.
#[derive(Debug, Clone)]
pub(crate) struct NXfer {
    pub rk: String,
    pub idx: i64,
    pub token: String,
    pub from: String,
    pub to: String,
    pub amount: Value,
    /// `(crossChainAccount, crossChainId)`; `None` when the node's value does not read.
    pub xchain: Option<(Value, Value)>,
}

#[derive(Debug, Clone)]
pub(crate) struct NodeBlock {
    pub chain: u8,
    pub height: u64,
    pub hash: String,
    pub time_us: u64,
    pub user_rks: Vec<String>,
    pub events: Vec<NEv>,
    pub xfers: Vec<NXfer>,
}

/// A param as `params->>i` reads it: a string as is, null none, anything else its JSON text.
fn ptxt(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Null => None,
        v => Some(v.to_string()),
    }
}

fn pint(v: Option<&Value>) -> Value {
    ptxt(v)
        .and_then(|t| t.trim().parse::<i64>().ok())
        .map_or(Value::Null, Value::from)
}

/// The other side of a cross-chain coin transfer, as ours joins it (`joinXChainInfo`):
/// a burn takes the `coin.TRANSFER_XCHAIN` just before it from the same account, a mint the
/// `pact.X_RESUME` of `coin.transfer-crosschain` to the same account. `None` when the
/// account found is not a string (its text would not be proven).
fn xchain(evs: &[NEv], t: &NXfer, coinbase: bool) -> Option<(Value, Value)> {
    let none = Some((Value::Null, Value::Null));
    if t.token != "coin" {
        return none;
    }
    let acct = |v: Option<&Value>| match v {
        None | Some(Value::Null) => Some(Value::Null),
        Some(Value::String(s)) => Some(Value::String(s.clone())),
        Some(_) => None,
    };
    if t.to.is_empty() {
        let src = evs.iter().find(|e| {
            e.idx == t.idx - 1
                && e.qual == "coin.TRANSFER_XCHAIN"
                && ptxt(e.params.get(0)).as_deref() == Some(t.from.as_str())
        });
        if let Some(e) = src {
            return Some((acct(e.params.get(1))?, pint(e.params.get(3))));
        }
    }
    if t.from.is_empty() && !coinbase {
        let dst = evs.iter().find(|e| {
            e.qual == "pact.X_RESUME"
                && ptxt(e.params.get(1)).as_deref() == Some("coin.transfer-crosschain")
                && ptxt(e.params.get(2).and_then(|a| a.get(1))).as_deref() == Some(t.to.as_str())
        });
        if let Some(e) = dst {
            return Some((
                acct(e.params.get(2).and_then(|a| a.get(0)))?,
                pint(e.params.get(0)),
            ));
        }
    }
    none
}

/// The events and transfers of one output (a user tx, or the coinbase).
fn output_rows(
    out: &Value,
    rest_rk: &str,
    gql_rk: &str,
    coinbase: bool,
    events: &mut Vec<NEv>,
    xfers: &mut Vec<NXfer>,
) -> Result<(), String> {
    let evs = match out.get("events") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Array(a)) => a,
        Some(_) => return Err(format!("the events of {gql_rk} are not a list")),
    };
    let mut mine = Vec::new();
    for (pos, e) in evs.iter().enumerate() {
        let p = parse_event(e).ok_or_else(|| format!("event {pos} of {gql_rk} does not decode"))?;
        mine.push((
            NEv {
                rest_rk: rest_rk.to_string(),
                gql_rk: gql_rk.to_string(),
                idx: if coinbase { 0 } else { pos as i64 },
                module: p.module.clone(),
                qual: p.event_name.clone(),
                name: p.name.to_string(),
                params: p.params.clone(),
                module_hash: p.module_hash.to_string(),
            },
            transfer_accounts(&p).map(|(f, t)| (f.to_string(), t.to_string())),
        ));
    }
    let tx_evs: Vec<NEv> = mine.iter().map(|(e, _)| e.clone()).collect();
    for (e, sides) in mine {
        if let Some((from, to)) = sides {
            let mut t = NXfer {
                rk: rest_rk.to_string(),
                idx: e.idx,
                token: e.module.clone(),
                from,
                to,
                amount: e.params.get(2).cloned().unwrap_or(Value::Null),
                xchain: None,
            };
            t.xchain = xchain(&tx_evs, &t, coinbase);
            xfers.push(t);
        }
        events.push(e);
    }
    Ok(())
}

/// The node's block as ours should list it. `Err`: something the probe cannot read, so the
/// block is not compared.
pub(crate) fn node_block(header: &Value, b: &DecodedBlock) -> Result<NodeBlock, String> {
    let hash = header
        .get("hash")
        .and_then(Value::as_str)
        .ok_or("the header has no hash")?
        .to_string();
    let mut events = Vec::new();
    let mut xfers = Vec::new();
    let mut user_rks = Vec::new();
    for tx in &b.txs {
        if tx.flags.output_unrepresentable || tx.output.is_null() {
            return Err("an output the decoder cannot represent".into());
        }
        let rk = tx.hash.to_b64url();
        output_rows(&tx.output, &rk, &rk, false, &mut events, &mut xfers)?;
        user_rks.push(rk);
    }
    if b.coinbase_unrepresentable || b.coinbase.is_null() {
        return Err("a coinbase the decoder cannot represent".into());
    }
    let cb_rk = b
        .coinbase
        .get("reqKey")
        .and_then(Value::as_str)
        .ok_or("the coinbase has no reqKey")?
        .to_string();
    output_rows(
        &b.coinbase,
        COINBASE_RK,
        &cb_rk,
        true,
        &mut events,
        &mut xfers,
    )?;
    Ok(NodeBlock {
        chain: b.header.chain_id,
        height: b.header.height,
        hash,
        time_us: b.header.creation_time,
        user_rks,
        events,
        xfers,
    })
}

// ---------------------------------------------------------------------------------------
// Comparison

/// What one pair's probe of one block found.
#[derive(Debug, Default, Clone)]
pub(crate) struct Tally {
    pub queries: usize,
    pub expected: usize,
    pub listed: usize,
    pub matched: usize,
    pub unchecked: usize,
    pub missing: usize,
    pub extra: usize,
    pub wrong: usize,
    pub partial: usize,
    pub capped: usize,
    pub refused: usize,
    pub ours_error: usize,
    pub budget: bool,
    pub diffs: Vec<Value>,
}

impl Tally {
    fn diff(&mut self, path: &str, kind: &str, detail: String) {
        if self.diffs.len() < DIFFS_KEPT {
            self.diffs
                .push(json!({"path": path, "kind": kind, "detail": detail}));
        }
    }

    fn stats(&self) -> Value {
        json!({"queries": self.queries, "expected": self.expected, "listed": self.listed,
            "matched": self.matched, "unchecked": self.unchecked, "missing": self.missing,
            "extra": self.extra, "wrong": self.wrong, "partial": self.partial,
            "capped": self.capped, "refused": self.refused, "ours_error": self.ours_error,
            "budget": self.budget})
    }

    /// The class (module docs, worst first). A pair that proved no row equal (only unchecked
    /// rows, or none) is `match` only when it asked, the node has no row for it and ours listed
    /// none (an empty answer the node confirms); else `node-unprovable`.
    pub(crate) fn class(&self) -> &'static str {
        if self.missing + self.extra + self.wrong > 0 {
            "node-diff"
        } else if self.ours_error > 0 {
            "a-error"
        } else if self.matched > 0
            || (self.queries > 0
                && self.expected == 0
                && self.listed == 0
                && self.refused == 0
                && self.partial == 0
                && !self.budget)
        {
            "match"
        } else {
            "node-unprovable"
        }
    }
}

/// How a row of ours compares with a node row of the same key.
enum RowEq {
    Equal,
    /// Equal on everything the node proves; this field is not proven.
    Unchecked,
    Differs(String),
}

/// Exact decimal value of a number, a string or Pact's `{"decimal"|"int": ..}`.
fn exact_decimal(v: &Value) -> Option<(bool, String, i64)> {
    let t = match v {
        Value::Number(n) => n.to_string(),
        Value::String(x) => x.trim().to_string(),
        Value::Object(m) if m.len() == 1 => match m.get("decimal").or_else(|| m.get("int")) {
            Some(Value::String(x)) => x.trim().to_string(),
            Some(Value::Number(n)) => n.to_string(),
            _ => return None,
        },
        _ => return None,
    };
    crate::diff::decimal_canon(&t)
}

fn s<'a>(r: &'a Value, k: &str) -> Option<&'a str> {
    r.get(k).and_then(Value::as_str)
}

/// A whole number written as a JSON number or a decimal string (GraphQL `BigInt`).
fn num(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64(),
        Value::String(x) => x.parse().ok(),
        _ => None,
    }
}

fn keys_are(r: &Value, keys: &[&str]) -> Result<(), String> {
    let m = r.as_object().ok_or("not an object")?;
    if let Some(k) = m.keys().find(|k| !keys.contains(&k.as_str())) {
        return Err(format!("field {k} the route does not list"));
    }
    if let Some(k) = keys.iter().find(|k| !m.contains_key(**k)) {
        return Err(format!("no field {k}"));
    }
    Ok(())
}

const EVENT_KEYS: &[&str] = &[
    "name",
    "params",
    "moduleHash",
    "chain",
    "height",
    "blockTime",
    "blockHash",
    "requestKey",
    "idx",
];
const XFER_KEYS: &[&str] = &[
    "blockHash",
    "requestKey",
    "chain",
    "height",
    "idx",
    "token",
    "fromAccount",
    "toAccount",
    "crossChainAccount",
    "crossChainId",
    "amount",
    "blockTime",
];

fn block_fields(r: &Value, nb: &NodeBlock) -> Result<(), String> {
    if r.get("chain").and_then(Value::as_u64) != Some(u64::from(nb.chain)) {
        return Err("chain".into());
    }
    if r.get("height").and_then(Value::as_u64) != Some(nb.height) {
        return Err("height".into());
    }
    if s(r, "blockHash") != Some(nb.hash.as_str()) {
        return Err("blockHash".into());
    }
    if !crate::run::block_time_is(s(r, "blockTime"), Some(nb.time_us)) {
        return Err("blockTime".into());
    }
    Ok(())
}

fn rest_event_eq(r: &Value, e: &NEv, nb: &NodeBlock) -> RowEq {
    if let Err(w) = keys_are(r, EVENT_KEYS).and_then(|_| block_fields(r, nb)) {
        return RowEq::Differs(w);
    }
    if s(r, "name") != Some(e.qual.as_str()) {
        return RowEq::Differs("name".into());
    }
    if s(r, "moduleHash") != Some(e.module_hash.as_str()) {
        return RowEq::Differs("moduleHash".into());
    }
    match r.get("params") {
        Some(p) if crate::diff::json_exact_eq(p, &e.params) => RowEq::Equal,
        _ => RowEq::Differs("params".into()),
    }
}

fn rest_xfer_eq(r: &Value, t: &NXfer, nb: &NodeBlock) -> RowEq {
    if let Err(w) = keys_are(r, XFER_KEYS).and_then(|_| block_fields(r, nb)) {
        return RowEq::Differs(w);
    }
    for (k, want) in [
        ("token", &t.token),
        ("fromAccount", &t.from),
        ("toAccount", &t.to),
    ] {
        if s(r, k) != Some(want.as_str()) {
            return RowEq::Differs(k.into());
        }
    }
    let mut unchecked = None;
    match (
        exact_decimal(&t.amount),
        r.get("amount").and_then(exact_decimal),
    ) {
        (None, _) => unchecked = Some("amount"),
        (Some(n), Some(o)) if n == o => {}
        _ => return RowEq::Differs("amount".into()),
    }
    match &t.xchain {
        None => unchecked = Some("crossChainAccount"),
        Some((xa, xc)) => {
            if r.get("crossChainAccount") != Some(xa) {
                return RowEq::Differs("crossChainAccount".into());
            }
            if !crate::diff::json_exact_eq(r.get("crossChainId").unwrap_or(&Value::Null), xc) {
                return RowEq::Differs("crossChainId".into());
            }
        }
    }
    match unchecked {
        Some(_) => RowEq::Unchecked,
        None => RowEq::Equal,
    }
}

fn gql_event_eq(r: &Value, e: &NEv, nb: &NodeBlock) -> RowEq {
    if num(r.get("chainId")) != Some(i64::from(nb.chain)) {
        return RowEq::Differs("chainId".into());
    }
    if num(r.get("height")).and_then(|h| u64::try_from(h).ok()) != Some(nb.height) {
        return RowEq::Differs("height".into());
    }
    for (k, want) in [
        ("qualifiedName", &e.qual),
        ("moduleName", &e.module),
        ("name", &e.name),
    ] {
        if s(r, k) != Some(want.as_str()) {
            return RowEq::Differs(k.into());
        }
    }
    let params: Option<Value> = s(r, "parameters").and_then(|t| serde_json::from_str(t).ok());
    match params {
        Some(p) if crate::diff::json_exact_eq(&p, &e.params) => RowEq::Equal,
        _ => RowEq::Differs("parameters".into()),
    }
}

/// Pairs ours' rows with the node's on their key, as multisets: each node row takes the first
/// unpaired row of ours with its key that equals it, else the first with its key (a wrong
/// row); a node row with no row of ours of its key is missing, and with `complete` false (the
/// answer did not end) that is not provable, so it is not counted. A row of ours left over is
/// extra.
#[allow(clippy::too_many_arguments)]
fn pair_rows<N>(
    t: &mut Tally,
    what: &str,
    node: &[&N],
    ours: &[&Value],
    nkey: impl Fn(&N) -> (String, i64),
    okey: impl Fn(&Value) -> Option<(String, i64)>,
    eq: impl Fn(&Value, &N) -> RowEq,
    complete: bool,
) {
    t.expected += node.len();
    t.listed += ours.len();
    let mut used = vec![false; ours.len()];
    let mut wrong: Vec<(usize, String)> = Vec::new();
    for n in node {
        let k = nkey(n);
        let same: Vec<usize> = (0..ours.len())
            .filter(|i| !used[*i] && okey(ours[*i]).as_ref() == Some(&k))
            .collect();
        let mut hit = None;
        let mut first_why = None;
        for i in &same {
            match eq(ours[*i], n) {
                RowEq::Equal => {
                    hit = Some((*i, false));
                    break;
                }
                RowEq::Unchecked => {
                    if hit.is_none() {
                        hit = Some((*i, true));
                    }
                }
                RowEq::Differs(w) => {
                    first_why.get_or_insert((*i, w));
                }
            }
        }
        match (hit, first_why) {
            (Some((i, unchecked)), _) => {
                used[i] = true;
                if unchecked {
                    t.unchecked += 1;
                } else {
                    t.matched += 1;
                }
            }
            (None, Some((i, w))) => {
                used[i] = true;
                wrong.push((i, w));
            }
            (None, None) => {
                if complete {
                    t.missing += 1;
                    t.diff(
                        what,
                        "missing",
                        format!("ours does not list {}/{}", k.0, k.1),
                    );
                }
            }
        }
    }
    for (i, w) in wrong {
        t.wrong += 1;
        let k = okey(ours[i]).unwrap_or_default();
        t.diff(
            what,
            "value",
            format!("ours' {}/{} differs from the node: {w}", k.0, k.1),
        );
    }
    for (i, r) in ours.iter().enumerate() {
        if !used[i] {
            t.extra += 1;
            let k = okey(r)
                .map(|(a, b)| format!("{a}/{b}"))
                .unwrap_or_else(|| "a row without requestKey or idx".into());
            t.diff(
                what,
                "extra",
                format!("ours lists {k}, the node has no such row"),
            );
        }
    }
}

/// `LIKE '%pat%'` on `text`: `_` one character, `%` any run.
fn like_contains(text: &str, pat: &str) -> bool {
    let p: Vec<char> = format!("%{pat}%").chars().collect();
    let t: Vec<char> = text.chars().collect();
    // dp[j]: p[..i] matches t[..j].
    let mut dp = vec![false; t.len() + 1];
    dp[0] = true;
    for pc in &p {
        let mut next = vec![false; t.len() + 1];
        if *pc == '%' {
            let mut any = false;
            for j in 0..=t.len() {
                any |= dp[j];
                next[j] = any;
            }
        } else {
            for j in 1..=t.len() {
                next[j] = dp[j - 1] && (*pc == '_' || *pc == t[j - 1]);
            }
        }
        dp = next;
    }
    dp[t.len()]
}

fn rk_idx(r: &Value) -> Option<(String, i64)> {
    Some((s(r, "requestKey")?.to_string(), r.get("idx")?.as_i64()?))
}

// ---------------------------------------------------------------------------------------
// Ours

/// Queries to ours left this run.
struct Budget {
    node_reads: usize,
    queries: usize,
}

enum Fetch {
    /// Every row, and whether the answer ended within the page limit.
    Rows(Vec<Value>, bool),
    /// ours refused (4xx, 429 included): not provable.
    Refused(String),
    /// ours failed (transport, 5xx, not JSON, GraphQL errors).
    Failed(String),
    Budget,
}

/// One REST query, every page (`next`) up to [`MAX_PAGES`]. A failed read is tried once more.
async fn rest_rows(target: &Target, path: &str, t: &mut Tally, budget: &mut Budget) -> Fetch {
    let mut rows = Vec::new();
    let mut next: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let p = match &next {
            Some(n) => format!("{path}&next={}", enc_query(n)),
            None => path.to_string(),
        };
        let mut last = None;
        let mut cap = None;
        for _ in 0..2 {
            if budget.queries == 0 {
                return Fetch::Budget;
            }
            budget.queries -= 1;
            t.queries += 1;
            match target.get(&p).await {
                Ok(c) if (200..300).contains(&c.status) => {
                    cap = Some(c);
                    break;
                }
                // A refusal, or load shedding (429): not an answer to judge.
                Ok(c) if (400..500).contains(&c.status) => {
                    return Fetch::Refused(format!("{p}: {}", c.status));
                }
                Ok(c) => last = Some(format!("{p}: status {}", c.status)),
                Err(e) => last = Some(format!("{p}: {e:#}")),
            }
        }
        let Some(cap) = cap else {
            return Fetch::Failed(last.unwrap_or_default());
        };
        match cap.json() {
            Some(Value::Array(a)) => rows.extend(a),
            _ => return Fetch::Failed(format!("{p}: not a JSON list")),
        }
        match cap.next_token() {
            Some(n) if !n.is_empty() => next = Some(n.to_string()),
            _ => return Fetch::Rows(rows, true),
        }
    }
    Fetch::Rows(rows, false)
}

const GQL_TXS: &str = "query ProbeTxs($h: String!, $after: String) { block(hash: $h) { \
    transactions(first: 100, after: $after) { totalCount pageInfo { hasNextPage endCursor } \
    edges { node { hash } } } } }";
const GQL_EVENTS: &str = "query ProbeEvents($h: String!, $after: String) { block(hash: $h) { \
    events(first: 100, after: $after) { totalCount pageInfo { hasNextPage endCursor } \
    edges { node { requestKey orderIndex qualifiedName moduleName name parameters chainId \
    height } } } } }";

/// One GraphQL block list (`field` of `block(hash)`), every page up to [`MAX_PAGES`]. `None`
/// rows: ours has no such block. The last value is ours' `totalCount`.
async fn gql_rows(
    target: &Target,
    query: &str,
    field: &str,
    hash: &str,
    t: &mut Tally,
    budget: &mut Budget,
) -> (Fetch, Option<i64>) {
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    let mut total = None;
    for _ in 0..MAX_PAGES {
        let body = json!({"query": query, "variables": {"h": hash, "after": after}});
        let mut last = None;
        let mut got = None;
        for _ in 0..2 {
            if budget.queries == 0 {
                return (Fetch::Budget, total);
            }
            budget.queries -= 1;
            t.queries += 1;
            match target.post_json(&body).await {
                Ok(c) if (200..300).contains(&c.status) => match c.json() {
                    Some(v) if v.get("errors").is_some_and(|e| !e.is_null()) => {
                        return (
                            Fetch::Failed(format!("{field}: errors {}", v["errors"])),
                            total,
                        );
                    }
                    Some(v) => {
                        got = Some(v);
                        break;
                    }
                    None => last = Some(format!("{field}: not JSON")),
                },
                Ok(c) => last = Some(format!("{field}: status {}", c.status)),
                Err(e) => last = Some(format!("{field}: {e:#}")),
            }
        }
        let Some(v) = got else {
            return (Fetch::Failed(last.unwrap_or_default()), total);
        };
        let block = v.pointer("/data/block");
        if block.is_some_and(Value::is_null) {
            return (Fetch::Rows(Vec::new(), true), Some(-1));
        }
        let Some(conn) = block.and_then(|b| b.get(field)) else {
            return (
                Fetch::Failed(format!("{field}: no data.block.{field}")),
                total,
            );
        };
        total = num(conn.get("totalCount"));
        for e in conn
            .get("edges")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            rows.push(e.get("node").cloned().unwrap_or(Value::Null));
        }
        let more = conn.pointer("/pageInfo/hasNextPage") == Some(&Value::Bool(true));
        match conn.pointer("/pageInfo/endCursor").and_then(Value::as_str) {
            Some(c) if more => after = Some(c.to_string()),
            _ if more => {
                return (
                    Fetch::Failed(format!("{field}: more pages, no cursor")),
                    total,
                )
            }
            _ => return (Fetch::Rows(rows, true), total),
        }
    }
    (Fetch::Rows(rows, false), total)
}

/// Counts a fetch that brought no rows; `None` when it did.
fn not_rows(f: Fetch, t: &mut Tally, what: &str) -> Option<(Vec<Value>, bool)> {
    match f {
        Fetch::Rows(r, complete) => {
            if !complete {
                t.partial += 1;
            }
            return Some((r, complete));
        }
        Fetch::Refused(w) => {
            t.refused += 1;
            t.diff(what, "refused", w);
        }
        Fetch::Failed(w) => {
            t.ours_error += 1;
            t.diff(what, "ours-error", w);
        }
        Fetch::Budget => t.budget = true,
    }
    None
}

/// The REST probe of one block.
async fn probe_rest(
    target: &Target,
    nb: &NodeBlock,
    rng: &mut StdRng,
    budget: &mut Budget,
) -> Tally {
    let mut t = Tally::default();
    let h = nb.height;
    let mut queries: Vec<(bool, String, String)> = Vec::new();
    let names: BTreeSet<(String, String)> = nb
        .events
        .iter()
        .map(|e| (e.module.clone(), e.name.clone()))
        .collect();
    for (m, n) in names {
        queries.push((true, m, n));
    }
    let accounts: BTreeSet<(String, String)> = nb
        .xfers
        .iter()
        .flat_map(|x| {
            [
                (x.from.clone(), x.token.clone()),
                (x.to.clone(), x.token.clone()),
            ]
        })
        .filter(|(a, _)| !a.is_empty())
        .collect();
    for (a, tok) in accounts {
        queries.push((false, a, tok));
    }
    if queries.len() > BLOCK_QUERIES {
        for i in (1..queries.len()).rev() {
            queries.swap(i, rng.random_range(0..=i));
        }
        t.capped = queries.len() - BLOCK_QUERIES;
        queries.truncate(BLOCK_QUERIES);
    }
    for (is_event, x, y) in queries {
        if is_event {
            let (module, name) = (x, y);
            if name.contains('\\') {
                // ours' LIKE may read a backslash as an escape: not mirrored here.
                t.refused += 1;
                continue;
            }
            let path = format!(
                "/txs/events?modulename={}&name={}&minheight={h}&maxheight={h}&limit={PAGE}",
                enc_query(&module),
                enc_query(&name)
            );
            let f = rest_rows(target, &path, &mut t, budget).await;
            let Some((rows, complete)) = not_rows(f, &mut t, &path) else {
                continue;
            };
            // The route has no chain filter: rows of other chains are not judged here.
            let ours: Vec<&Value> = rows
                .iter()
                .filter(|r| {
                    r.get("chain")
                        .and_then(Value::as_u64)
                        .is_none_or(|c| c == u64::from(nb.chain))
                })
                .collect();
            let node: Vec<&NEv> = nb
                .events
                .iter()
                .filter(|e| e.module == module && like_contains(&e.qual, &name))
                .collect();
            pair_rows(
                &mut t,
                &path,
                &node,
                &ours,
                |e: &NEv| (e.rest_rk.clone(), e.idx),
                rk_idx,
                |r, e| rest_event_eq(r, e, nb),
                complete,
            );
        } else {
            let (account, token) = (x, y);
            let path = format!(
                "/txs/account/{}?token={}&chain={}&minheight={h}&maxheight={h}&limit={PAGE}",
                enc_segment(&account),
                enc_query(&token),
                nb.chain
            );
            let f = rest_rows(target, &path, &mut t, budget).await;
            let Some((rows, complete)) = not_rows(f, &mut t, &path) else {
                continue;
            };
            let ours: Vec<&Value> = rows.iter().collect();
            // A transfer to oneself is two rows (chainweb-data unions both sides).
            let mut node: Vec<&NXfer> = Vec::new();
            for x in nb.xfers.iter().filter(|x| x.token == token) {
                if x.from == account {
                    node.push(x);
                }
                if x.to == account {
                    node.push(x);
                }
            }
            pair_rows(
                &mut t,
                &path,
                &node,
                &ours,
                |x: &NXfer| (x.rk.clone(), x.idx),
                rk_idx,
                |r, x| rest_xfer_eq(r, x, nb),
                complete,
            );
        }
    }
    t
}

/// The GraphQL probe of one block.
async fn probe_gql(target: &Target, nb: &NodeBlock, budget: &mut Budget) -> Tally {
    let mut t = Tally::default();
    let (f, total) = gql_rows(target, GQL_TXS, "transactions", &nb.hash, &mut t, budget).await;
    if let Some((rows, complete)) = not_rows(f, &mut t, "block.transactions") {
        if total == Some(-1) {
            t.diff("block", "missing", format!("ours has no block {}", nb.hash));
        }
        let ours: Vec<&Value> = rows.iter().collect();
        let node: Vec<&String> = nb.user_rks.iter().collect();
        pair_rows(
            &mut t,
            "block.transactions",
            &node,
            &ours,
            |rk: &String| (rk.clone(), 0),
            |r| Some((s(r, "hash")?.to_string(), 0)),
            |_, _| RowEq::Equal,
            complete,
        );
        if complete && total.is_some_and(|n| n >= 0) && total != Some(rows.len() as i64) {
            t.wrong += 1;
            t.diff(
                "block.transactions.totalCount",
                "value",
                format!("totalCount {total:?}, {} listed", rows.len()),
            );
        }
        if total == Some(-1) && nb.user_rks.is_empty() && nb.events.is_empty() {
            t.missing += 1;
        }
    }
    let (f, total) = gql_rows(target, GQL_EVENTS, "events", &nb.hash, &mut t, budget).await;
    if let Some((rows, complete)) = not_rows(f, &mut t, "block.events") {
        let ours: Vec<&Value> = rows.iter().collect();
        let node: Vec<&NEv> = nb.events.iter().collect();
        pair_rows(
            &mut t,
            "block.events",
            &node,
            &ours,
            |e: &NEv| (e.gql_rk.clone(), e.idx),
            |r| Some((s(r, "requestKey")?.to_string(), num(r.get("orderIndex"))?)),
            |r, e| gql_event_eq(r, e, nb),
            complete,
        );
        if complete && total.is_some_and(|n| n >= 0) && total != Some(rows.len() as i64) {
            t.wrong += 1;
            t.diff(
                "block.events.totalCount",
                "value",
                format!("totalCount {total:?}, {} listed", rows.len()),
            );
        }
    }
    t
}

// ---------------------------------------------------------------------------------------
// The run

fn line(
    id: &str,
    nb: Option<&NodeBlock>,
    at: (u8, u64),
    skip: Option<&str>,
    outs: Vec<Value>,
) -> Value {
    json!({"id": id, "family": "probe", "chain": at.0, "height": at.1,
        "block": nb.map(|b| b.hash.clone()), "skip": skip, "outcomes": outs})
}

fn outcome(pair: &str, a: &str, class: &str, t: Option<&Tally>, note: Option<String>) -> Value {
    let mut o = json!({"pair": pair, "class": class, "allowlist": []});
    if let Some(t) = t {
        o["probe"] = t.stats();
    }
    if class != "match" {
        let diff = t.map(|t| t.diffs.clone()).unwrap_or_default();
        o["record"] = json!({"a_target": a, "b_target": "node", "class": class,
            "diff": diff, "note": note});
    }
    o
}

/// Probes one block on every pair; `None` when the node read is skipped (budget).
async fn probe_block(
    ctx: &Ctx,
    pairs: &[(String, String, bool)],
    at: (u8, u64),
    rng: &mut StdRng,
    budget: &mut Budget,
) -> (Value, bool) {
    let id = format!("probe:{}:{}", at.0, at.1);
    if budget.node_reads < 2 {
        return (line(&id, None, at, Some("budget"), vec![]), false);
    }
    budget.node_reads -= 2;
    let all = |class: &str, note: String| -> Vec<Value> {
        pairs
            .iter()
            .map(|(l, a, _)| outcome(l, a, class, None, Some(note.clone())))
            .collect()
    };
    let fetched = crate::gen::random::fetch_block(&ctx.node, &ctx.tips, at.0, at.1).await;
    let (header, b) = match fetched {
        Ok(Some(x)) => x,
        Ok(None) => {
            let n = format!("the node has no canonical block at {}/{}", at.0, at.1);
            return (line(&id, None, at, None, all("node-unreachable", n)), false);
        }
        Err(e) => {
            let n = format!("node read: {e:#}");
            return (line(&id, None, at, None, all("node-unreachable", n)), false);
        }
    };
    let nb = match node_block(&header, &b) {
        Ok(nb) => nb,
        Err(w) => return (line(&id, None, at, None, all("node-unprovable", w)), false),
    };
    let mut outs = Vec::new();
    for (label, a, gql) in pairs {
        let Some(target) = ctx.targets.get(a) else {
            continue;
        };
        let t = if *gql {
            probe_gql(target, &nb, budget).await
        } else {
            probe_rest(target, &nb, rng, budget).await
        };
        outs.push(outcome(label, a, t.class(), Some(&t), None));
    }
    let empty = nb.user_rks.is_empty();
    (line(&id, Some(&nb), at, None, outs), empty)
}

/// `probe-batch`: one line per block on `out` (module docs).
pub async fn probe_batch(
    cfg: CompareConfig,
    opts: ProbeOpts,
    out: &mut (dyn std::io::Write + Send),
) -> anyhow::Result<()> {
    let pairs = probe_pairs(&cfg);
    if pairs.is_empty() {
        writeln!(
            out,
            "{}",
            json!({"id": "probe", "family": "probe", "skip": "no-pairs", "outcomes": []})
        )?;
        return Ok(());
    }
    let ctx = Ctx::new(cfg).await?;
    run_probes(&ctx, &pairs, &opts, out).await
}

pub(crate) async fn run_probes(
    ctx: &Ctx,
    pairs: &[(String, String, bool)],
    opts: &ProbeOpts,
    out: &mut (dyn std::io::Write + Send),
) -> anyhow::Result<()> {
    let mut rng = StdRng::seed_from_u64(opts.seed);
    let mut budget = Budget {
        node_reads: opts.max_node_reads,
        queries: opts.max_queries,
    };
    let top = probe_top(ctx);
    let mut emit = |v: Value| -> anyhow::Result<()> {
        writeln!(out, "{v}")?;
        out.flush()?;
        Ok(())
    };
    if !opts.at.is_empty() {
        for &(c, h) in &opts.at {
            if h > top {
                let id = format!("probe:{c}:{h}");
                emit(line(&id, None, (c, h), Some("near-tip"), vec![]))?;
                continue;
            }
            let (v, _) = probe_block(ctx, pairs, (c, h), &mut rng, &mut budget).await;
            emit(v)?;
        }
        return Ok(());
    }
    let mut chains: Vec<u8> = (0..20).collect();
    for i in (1..chains.len()).rev() {
        chains.swap(i, rng.random_range(0..=i));
    }
    let max_empty = opts.blocks / 4;
    let (mut kept, mut empty, mut draws) = (0usize, 0usize, 0usize);
    let mut seen = BTreeSet::new();
    while kept < opts.blocks && draws < opts.blocks * DRAWS_PER_BLOCK && budget.node_reads >= 2 {
        let c = chains[kept % chains.len()];
        draws += 1;
        if top < 1 {
            break;
        }
        // A height on the chain's graph (chains 10-19 start at the graph change).
        let mut h = None;
        for _ in 0..20 {
            let x = rng.random_range(1..=top);
            if ctx.graph.chains_at(x).contains(&c) {
                h = Some(x);
                break;
            }
        }
        let Some(h) = h else { continue };
        if !seen.insert((c, h)) {
            continue;
        }
        let (v, is_empty) = probe_block(ctx, pairs, (c, h), &mut rng, &mut budget).await;
        if is_empty && v["block"].is_string() {
            if empty >= max_empty {
                continue;
            }
            empty += 1;
        }
        kept += 1;
        emit(v)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_mirrors_chainweb_data() {
        assert!(like_contains("coin.TRANSFER", "TRANSFER"));
        assert!(like_contains("coin.TRANSFER_XCHAIN", "TRANSFER"));
        assert!(like_contains("coin.TRANSFERXXCHAIN", "TRANSFER_XCHAIN"));
        assert!(!like_contains("coin.TRANSFER", "TRANSFER_XCHAIN"));
        assert!(like_contains("a.b", "%"));
        assert!(!like_contains("coin.GAS", "TRANSFER"));
    }

    #[test]
    fn parse_at_reads_chain_and_height() {
        assert_eq!(parse_at("3:1200").unwrap(), (3, 1200));
        assert!(parse_at("3").is_err());
        assert!(parse_at("x:1").is_err());
    }
}
