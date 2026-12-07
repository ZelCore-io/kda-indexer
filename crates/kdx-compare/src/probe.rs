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
//! probed. A chain's genesis height (0, and the graph-change height of chains 10-19) is never
//! drawn: ours' REST hides genesis txs. Each draw reads the [`WINDOW`] canonical blocks at and
//! below the drawn height (above the chain's genesis) and keeps one of those with a user tx,
//! chosen uniformly with the same seeded generator, else the drawn (empty) block: most mainnet
//! blocks are coinbase-only, and one block per draw spent the read budget on them. Every block
//! of the node is reachable, and a block with a tx is about as likely kept in a busy stretch
//! as in a quiet one (its odds shrink only with the number of tx blocks sharing its windows,
//! not with how close the next one is). A payload the node's batch leaves out only removes
//! that block from the draw's choice. An empty block (no user tx) is probed for at most a
//! quarter of the blocks: emptiness is decided from the node's payload before ours is asked,
//! and an empty block past the quota is not asked at all (`skip: "empty-quota"`), so every
//! block ours answered for is reported. `--block <chain>:<height>` probes given blocks
//! instead; one above the top is skipped (`skip: "near-tip"`), a genesis height too
//! (`skip: "genesis"`).
//!
//! **Re-check.** `--recheck <json>` (`{"chain", "height", "block", "pairs": {"<pair>":
//! [query keys]}}`, from a first line's `probe.differed`) asks again exactly the queries that
//! differed, on those pairs only, nothing capped or drawn: a REST query's key is its path, a
//! GraphQL one's `block.transactions` or `block.events`. The block must still have the same
//! hash on the node, else every pair is `node-unprovable`. A key the block no longer yields is
//! counted as `unasked` (incomplete). The outcome lists the keys it `asked`.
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
//! failed: transport, a 5xx other than designed load shedding, GraphQL errors),
//! `node-unreachable` (a node read failed: not compared), `node-unprovable` (not compared:
//! nothing provable, or the pair did not complete every planned query: ours refused one
//! (4xx, 429), shed it (see below), an answer was `partial`, queries were `capped`, a
//! re-check key was `unasked`, or the budget ran out), `match` (every planned query answered
//! in full and every row equal). A diff found in an incomplete pair is still `node-diff`.
//!
//! **Designed load shedding** is not an answer to judge: ours' heavy-pool and in-flight 503s
//! and its search-gate 504, each told by its exact body text ([`HEAVY_BUSY`],
//! [`IN_FLIGHT_BUSY`], [`SEARCH_WAIT_TIMEOUT`], the texts of `kdx-api`'s `server::HEAVY_BUSY`,
//! `server::IN_FLIGHT_BUSY` and `search::WAIT_TIMEOUT`), counted as `shed`, after one retry
//! [`ProbeOpts::shed_retry_ms`] later. Any other 5xx, a bare 503 included, is ours failing.
//! On GraphQL, an answer whose every error has code [`GQL_LIMIT`] (ours' cap or busy slot) is
//! `refused`; any other GraphQL error is ours failing.
//! Heavy REST queries (an event name with a LIKE wildcard: `_`, `%`, `\`, which ours runs on
//! the heavy pool) are paced [`ProbeOpts::heavy_pace_ms`] apart so the probe does not shed
//! itself. GraphQL `totalCount` is not asked: completeness comes from paging every row.
//!
//! **Value encodings.** Amounts compare by exact decimal value whatever their encoding (a
//! JSON number, a string, Pact's `{"decimal": ..}` or `{"int": ..}`), and event params by
//! [`crate::diff::json_exact_eq`], where the numbers `1` and `1.0` are equal: the probe proves
//! values and completeness, not JSON types.
//!
//! **Read budget.** `--max-node-reads` (default [`DEFAULT_NODE_READS`], two per draw: a header
//! range and a payload batch; two per block given with `--block` or `--recheck`) and `--max-queries` (default [`DEFAULT_QUERIES`] to ours, all pairs
//! together) bound one run;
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

/// Blocks per run by default: about twice the hourly floor of 15 compared blocks, so a few
/// blocks not compared (refused, shed, partial, capped) still leave the hour well above it.
pub const DEFAULT_BLOCKS: usize = 32;
/// Node reads per run by default: requests, not blocks. A draw costs a header range and one
/// payload batch per `batch_limit` hashes (two at the default limit of 50 and a window of
/// [`WINDOW`] blocks; see [`crate::gen::random::window_reads`]). Blocks with a user tx are
/// 2-6% of mainnet heights, so a window holds one about 50-85% of the time: 32 blocks take
/// about 30-55 draws (60-110 node reads), with room to spare up to 200 draws. Each draw reads
/// 32 payloads (mostly small coinbase-only ones), so the bytes read per run are several times
/// those of one block per draw: the window saves round trips, not data.
pub const DEFAULT_NODE_READS: usize = 400;
/// Queries to ours per run by default, every pair together: about 12 per non-empty block on a
/// REST and a GraphQL pair (event names, transfer accounts, two GraphQL lists), 4 per empty
/// one, with room for paging and retries.
pub const DEFAULT_QUERIES: usize = 800;
/// Milliseconds between heavy REST queries by default.
pub const HEAVY_PACE_MS: u64 = 250;
/// Milliseconds before the one retry of a shed query by default (ours' `Retry-After: 1`).
pub const SHED_RETRY_MS: u64 = 1000;
/// ours' heavy-pool 503 body (`kdx-api` `server::HEAVY_BUSY`): designed load shedding.
pub const HEAVY_BUSY: &str =
    "this client already runs a heavy request and has others waiting: retry when they are done";
/// ours' in-flight cap 503 body (`kdx-api` `server::IN_FLIGHT_BUSY`): designed load shedding.
pub const IN_FLIGHT_BUSY: &str = "too many requests in flight";
/// ours' GraphQL refusal code for a cap or a busy slot (`kdx-graphql` `error::Code::Limit`).
pub const GQL_LIMIT: &str = "LIMIT";
/// ours' search-gate 504 body (`kdx-api` `search::WAIT_TIMEOUT`): designed load shedding.
pub const SEARCH_WAIT_TIMEOUT: &str =
    "request deadline exceeded while waiting for this client's earlier searches";
/// REST queries per block and pair at most; above it a seeded subset is asked.
pub const BLOCK_QUERIES: usize = 40;
/// Rows per page asked of ours, and pages per query at most.
pub const PAGE: usize = 100;
pub const MAX_PAGES: usize = 5;
/// Draws per wanted block at most (empty blocks past the quota are redrawn).
const DRAWS_PER_BLOCK: usize = 8;
/// Heights read per draw: the drawn height and the ones below it. Mainnet blocks with a user tx
/// are rare (2-6% of heights drawn by the hourly runs of 2026-12-07), so a draw of one block
/// spent most of the read budget on empty ones; a window of 32 holds one at least ~70% of the
/// time at 4%.
pub const WINDOW: u64 = 32;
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
    /// Re-checks instead of drawn or given blocks (module docs).
    pub recheck: Vec<Recheck>,
    /// Milliseconds between heavy REST queries.
    pub heavy_pace_ms: u64,
    /// Milliseconds before the one retry of a shed query.
    pub shed_retry_ms: u64,
}

/// One block's re-check: the queries that differed, per pair.
#[derive(Debug, Clone, PartialEq)]
pub struct Recheck {
    pub chain: u8,
    pub height: u64,
    /// The block hash of the first probe; `None` when it had none.
    pub block: Option<String>,
    pub pairs: std::collections::BTreeMap<String, BTreeSet<String>>,
}

/// Parses a `--recheck` value (module docs).
pub fn parse_recheck(s: &str) -> anyhow::Result<Recheck> {
    let v: Value = serde_json::from_str(s)?;
    let (c, h) = (
        v.get("chain").and_then(Value::as_u64),
        v.get("height").and_then(Value::as_u64),
    );
    let (Some(c), Some(h)) = (c, h) else {
        anyhow::bail!("--recheck wants chain and height");
    };
    let chain = u8::try_from(c).ok().filter(|c| *c < 20);
    let Some(chain) = chain else {
        anyhow::bail!("--recheck chain {c} is not 0-19");
    };
    let mut pairs = std::collections::BTreeMap::new();
    for (p, keys) in v
        .get("pairs")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow::anyhow!("--recheck wants pairs"))?
    {
        let keys: Option<BTreeSet<String>> = keys
            .as_array()
            .map(|a| a.iter().map(|k| k.as_str().map(str::to_string)).collect())
            .unwrap_or(None);
        match keys {
            Some(k) if !k.is_empty() => pairs.insert(p.clone(), k),
            _ => anyhow::bail!("--recheck pair {p} wants a list of query keys"),
        };
    }
    if pairs.is_empty() {
        anyhow::bail!("--recheck wants at least one pair");
    }
    Ok(Recheck {
        chain,
        height: h,
        block: v.get("block").and_then(Value::as_str).map(str::to_string),
        pairs,
    })
}

impl Default for ProbeOpts {
    fn default() -> Self {
        ProbeOpts {
            blocks: DEFAULT_BLOCKS,
            seed: 0,
            max_node_reads: DEFAULT_NODE_READS,
            max_queries: DEFAULT_QUERIES,
            at: Vec::new(),
            recheck: Vec::new(),
            heavy_pace_ms: HEAVY_PACE_MS,
            shed_retry_ms: SHED_RETRY_MS,
        }
    }
}

/// Parses `<chain>:<height>`.
pub fn parse_at(s: &str) -> anyhow::Result<(u8, u64)> {
    let (c, h) = s
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("--block wants <chain>:<height>, got {s:?}"))?;
    let c: u8 = c.trim().parse()?;
    if c >= 20 {
        anyhow::bail!("--block chain {c} is not 0-19");
    }
    Ok((c, h.trim().parse()?))
}

/// The chain's genesis height: the start of the first graph that has it.
fn genesis_height(ctx: &Ctx, chain: u8) -> Option<u64> {
    ctx.graph
        .change_heights()
        .into_iter()
        .find(|h| ctx.graph.chains_at(*h).contains(&chain))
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
    /// Queries ours shed by design (heavy-pool 503, search-gate 504).
    pub shed: usize,
    /// Re-check keys the block no longer yields.
    pub unasked: usize,
    pub ours_error: usize,
    pub budget: bool,
    pub diffs: Vec<Value>,
    /// Keys of the queries that differed or failed (what a re-check asks again).
    pub differed: BTreeSet<String>,
    /// On a re-check: the keys asked.
    pub asked: Option<Vec<String>>,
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
            "capped": self.capped, "refused": self.refused, "shed": self.shed,
            "unasked": self.unasked, "ours_error": self.ours_error, "budget": self.budget,
            "complete": self.complete(), "differed": self.differed, "asked": self.asked})
    }

    /// Every planned query answered in full: none refused, shed, partial, capped or unasked,
    /// and the budget held.
    pub(crate) fn complete(&self) -> bool {
        self.refused == 0
            && self.shed == 0
            && self.partial == 0
            && self.capped == 0
            && self.unasked == 0
            && !self.budget
    }

    /// The class (module docs, worst first). `match` needs every planned query complete
    /// ([`Tally::complete`]) and a row proved equal, or, with no row proved (only unchecked
    /// rows, or none), an asked query where the node has no row and ours listed none (an
    /// empty answer the node confirms); else `node-unprovable`.
    pub(crate) fn class(&self) -> &'static str {
        if self.missing + self.extra + self.wrong > 0 {
            "node-diff"
        } else if self.ours_error > 0 {
            "a-error"
        } else if self.complete()
            && (self.matched > 0 || (self.queries > 0 && self.expected == 0 && self.listed == 0))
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
    let before = t.missing + t.extra + t.wrong;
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
    if t.missing + t.extra + t.wrong > before {
        t.differed.insert(what.to_string());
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

/// Queries to ours left this run, and the pacing.
struct Budget {
    node_reads: usize,
    queries: usize,
    heavy_pace: std::time::Duration,
    shed_retry: std::time::Duration,
    last_heavy: Option<tokio::time::Instant>,
}

enum Fetch {
    /// Every row, and whether the answer ended within the page limit.
    Rows(Vec<Value>, bool),
    /// ours refused (4xx, 429 included): not provable.
    Refused(String),
    /// ours shed the query by design (heavy-pool 503, search-gate 504): not provable.
    Shed(String),
    /// ours failed (transport, any other 5xx, not JSON, GraphQL errors).
    Failed(String),
    Budget,
}

/// ours' designed load shedding (module docs): the status and its exact body text.
pub(crate) fn is_shed(status: u16, body: &[u8]) -> bool {
    let text = String::from_utf8_lossy(body);
    match status {
        503 => text.trim() == HEAVY_BUSY || text.trim() == IN_FLIGHT_BUSY,
        504 => text.trim() == SEARCH_WAIT_TIMEOUT,
        _ => false,
    }
}

/// ours' designed GraphQL refusal: a non-empty `errors` whose every error has
/// `extensions.code` exactly [`GQL_LIMIT`].
pub(crate) fn is_gql_limit(errors: &Value) -> bool {
    errors.as_array().is_some_and(|a| {
        !a.is_empty()
            && a.iter()
                .all(|e| e.pointer("/extensions/code").and_then(Value::as_str) == Some(GQL_LIMIT))
    })
}

/// A heavy REST query: an event name ours reads as a LIKE pattern (`kdx-api`
/// `compat::events::is_pattern`).
fn is_heavy_name(name: &str) -> bool {
    name.contains(['%', '_', '\\'])
}

/// One REST query, every page (`next`) up to [`MAX_PAGES`]. A failed read is tried once more,
/// a shed one once more after the shed wait. A real failure (transport, a non-shed 5xx) on
/// any attempt makes the query ours-error even when the retry is shed or refused: probe
/// traffic is kept out of v1's 5xx share, so the probe must never let one disappear.
async fn rest_rows(
    target: &Target,
    path: &str,
    heavy: bool,
    t: &mut Tally,
    budget: &mut Budget,
) -> Fetch {
    let mut rows = Vec::new();
    let mut next: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let p = match &next {
            Some(n) => format!("{path}&next={}", enc_query(n)),
            None => path.to_string(),
        };
        let mut failed = None;
        let mut shed = None;
        let mut cap = None;
        for attempt in 0..2 {
            if budget.queries == 0 {
                return Fetch::Budget;
            }
            if attempt > 0 && shed.is_some() {
                tokio::time::sleep(budget.shed_retry).await;
            }
            if heavy {
                if let Some(at) = budget.last_heavy {
                    tokio::time::sleep_until(at + budget.heavy_pace).await;
                }
                budget.last_heavy = Some(tokio::time::Instant::now());
            }
            budget.queries -= 1;
            t.queries += 1;
            match target.get(&p).await {
                Ok(c) if (200..300).contains(&c.status) => {
                    cap = Some(c);
                    break;
                }
                // A refusal, or the rate limiter (429): not an answer to judge.
                Ok(c) if (400..500).contains(&c.status) => {
                    return match failed {
                        Some(w) => Fetch::Failed(w),
                        None => Fetch::Refused(format!("{p}: {}", c.status)),
                    };
                }
                Ok(c) if is_shed(c.status, &c.body) => {
                    shed = Some(format!("{p}: {} (load shedding)", c.status));
                }
                Ok(c) => {
                    shed = None;
                    failed.get_or_insert(format!("{p}: status {}", c.status));
                }
                Err(e) => {
                    shed = None;
                    failed.get_or_insert(format!("{p}: {e:#}"));
                }
            }
        }
        let Some(cap) = cap else {
            return match (failed, shed) {
                (Some(w), _) => Fetch::Failed(w),
                (None, Some(w)) => Fetch::Shed(w),
                (None, None) => Fetch::Failed(String::new()),
            };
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

// No `totalCount`: ours may null it in place by design (COUNT_TIMEOUT, LIMIT, NOT_AVAILABLE),
// and every page of rows proves the count anyway.
const GQL_TXS: &str = "query ProbeTxs($h: String!, $after: String) { block(hash: $h) { \
    transactions(first: 100, after: $after) { pageInfo { hasNextPage endCursor } \
    edges { node { hash } } } } }";
const GQL_EVENTS: &str = "query ProbeEvents($h: String!, $after: String) { block(hash: $h) { \
    events(first: 100, after: $after) { pageInfo { hasNextPage endCursor } \
    edges { node { requestKey orderIndex qualifiedName moduleName name parameters chainId \
    height } } } } }";

/// One GraphQL block list (`field` of `block(hash)`), every page up to [`MAX_PAGES`]. The
/// flag: ours has no such block (`block` null). A failed first attempt (transport, non-2xx,
/// not JSON) keeps the query ours-error even when the retry is a designed LIMIT.
async fn gql_rows(
    target: &Target,
    query: &str,
    field: &str,
    hash: &str,
    t: &mut Tally,
    budget: &mut Budget,
) -> (Fetch, bool) {
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let body = json!({"query": query, "variables": {"h": hash, "after": after}});
        let mut last = None;
        let mut got = None;
        for _ in 0..2 {
            if budget.queries == 0 {
                return (Fetch::Budget, false);
            }
            budget.queries -= 1;
            t.queries += 1;
            match target.post_json(&body).await {
                Ok(c) if (200..300).contains(&c.status) => match c.json() {
                    // ours' designed LIMIT refusal (a cap or a busy slot): not an answer.
                    Some(v) if v.get("errors").is_some_and(is_gql_limit) => {
                        let f = match last {
                            Some(w) => Fetch::Failed(w),
                            None => Fetch::Refused(format!("{field}: LIMIT {}", v["errors"])),
                        };
                        return (f, false);
                    }
                    Some(v) if v.get("errors").is_some_and(|e| !e.is_null()) => {
                        return (
                            Fetch::Failed(format!("{field}: errors {}", v["errors"])),
                            false,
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
            return (Fetch::Failed(last.unwrap_or_default()), false);
        };
        let block = v.pointer("/data/block");
        if block.is_some_and(Value::is_null) {
            return (Fetch::Rows(Vec::new(), true), true);
        }
        let Some(conn) = block.and_then(|b| b.get(field)) else {
            return (
                Fetch::Failed(format!("{field}: no data.block.{field}")),
                false,
            );
        };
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
                    false,
                )
            }
            _ => return (Fetch::Rows(rows, true), false),
        }
    }
    (Fetch::Rows(rows, false), false)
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
        Fetch::Shed(w) => {
            t.shed += 1;
            t.diff(what, "shed", w);
        }
        Fetch::Failed(w) => {
            t.ours_error += 1;
            t.differed.insert(what.to_string());
            t.diff(what, "ours-error", w);
        }
        Fetch::Budget => t.budget = true,
    }
    None
}

/// One planned REST query: an event name `(module, name)` or a transfer account
/// `(account, token)`, with its path (the query's key).
struct RestQuery {
    event: bool,
    x: String,
    y: String,
    path: String,
}

/// The REST probe of one block: every planned query (a seeded subset above
/// [`BLOCK_QUERIES`]), or on a re-check (`only`) exactly the keys given, nothing capped.
async fn probe_rest(
    target: &Target,
    nb: &NodeBlock,
    rng: &mut StdRng,
    budget: &mut Budget,
    only: Option<&BTreeSet<String>>,
) -> Tally {
    let mut t = Tally::default();
    let h = nb.height;
    let mut queries: Vec<RestQuery> = Vec::new();
    let names: BTreeSet<(String, String)> = nb
        .events
        .iter()
        .map(|e| (e.module.clone(), e.name.clone()))
        .collect();
    for (m, n) in names {
        let path = format!(
            "/txs/events?modulename={}&name={}&minheight={h}&maxheight={h}&limit={PAGE}",
            enc_query(&m),
            enc_query(&n)
        );
        queries.push(RestQuery {
            event: true,
            x: m,
            y: n,
            path,
        });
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
        let path = format!(
            "/txs/account/{}?token={}&chain={}&minheight={h}&maxheight={h}&limit={PAGE}",
            enc_segment(&a),
            enc_query(&tok),
            nb.chain
        );
        queries.push(RestQuery {
            event: false,
            x: a,
            y: tok,
            path,
        });
    }
    if let Some(keys) = only {
        queries.retain(|q| keys.contains(&q.path));
        t.unasked = keys.len() - queries.len();
        t.asked = Some(queries.iter().map(|q| q.path.clone()).collect());
    } else if queries.len() > BLOCK_QUERIES {
        for i in (1..queries.len()).rev() {
            queries.swap(i, rng.random_range(0..=i));
        }
        t.capped = queries.len() - BLOCK_QUERIES;
        queries.truncate(BLOCK_QUERIES);
    }
    for q in queries {
        let path = &q.path;
        if q.event {
            let (module, name) = (q.x, q.y);
            if name.contains('\\') {
                // ours' LIKE may read a backslash as an escape: not mirrored here.
                t.refused += 1;
                continue;
            }
            let f = rest_rows(target, path, is_heavy_name(&name), &mut t, budget).await;
            let Some((rows, complete)) = not_rows(f, &mut t, path) else {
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
                path,
                &node,
                &ours,
                |e: &NEv| (e.rest_rk.clone(), e.idx),
                rk_idx,
                |r, e| rest_event_eq(r, e, nb),
                complete,
            );
        } else {
            let (account, token) = (q.x, q.y);
            let f = rest_rows(target, path, false, &mut t, budget).await;
            let Some((rows, complete)) = not_rows(f, &mut t, path) else {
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
                path,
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

const GQL_TXS_KEY: &str = "block.transactions";
const GQL_EVENTS_KEY: &str = "block.events";

/// The GraphQL probe of one block: both lists, or on a re-check (`only`) the keys given.
async fn probe_gql(
    target: &Target,
    nb: &NodeBlock,
    budget: &mut Budget,
    only: Option<&BTreeSet<String>>,
) -> Tally {
    let mut t = Tally::default();
    let wanted = |k: &str| only.is_none_or(|o| o.contains(k));
    if let Some(keys) = only {
        let known = [GQL_TXS_KEY, GQL_EVENTS_KEY];
        t.unasked = keys.iter().filter(|k| !known.contains(&k.as_str())).count();
        t.asked = Some(
            known
                .iter()
                .filter(|k| keys.contains(**k))
                .map(|k| k.to_string())
                .collect(),
        );
    }
    if wanted(GQL_TXS_KEY) {
        let (f, no_block) =
            gql_rows(target, GQL_TXS, "transactions", &nb.hash, &mut t, budget).await;
        if let Some((rows, complete)) = not_rows(f, &mut t, GQL_TXS_KEY) {
            if no_block {
                t.diff("block", "missing", format!("ours has no block {}", nb.hash));
            }
            let ours: Vec<&Value> = rows.iter().collect();
            let node: Vec<&String> = nb.user_rks.iter().collect();
            pair_rows(
                &mut t,
                GQL_TXS_KEY,
                &node,
                &ours,
                |rk: &String| (rk.clone(), 0),
                |r| Some((s(r, "hash")?.to_string(), 0)),
                |_, _| RowEq::Equal,
                complete,
            );
            if no_block && nb.user_rks.is_empty() && nb.events.is_empty() {
                t.missing += 1;
                t.differed.insert(GQL_TXS_KEY.to_string());
            }
        }
    }
    if wanted(GQL_EVENTS_KEY) {
        let (f, _) = gql_rows(target, GQL_EVENTS, "events", &nb.hash, &mut t, budget).await;
        if let Some((rows, complete)) = not_rows(f, &mut t, GQL_EVENTS_KEY) {
            let ours: Vec<&Value> = rows.iter().collect();
            let node: Vec<&NEv> = nb.events.iter().collect();
            pair_rows(
                &mut t,
                GQL_EVENTS_KEY,
                &node,
                &ours,
                |e: &NEv| (e.gql_rk.clone(), e.idx),
                |r| Some((s(r, "requestKey")?.to_string(), num(r.get("orderIndex"))?)),
                |r, e| gql_event_eq(r, e, nb),
                complete,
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

fn all_pairs(pairs: &[(String, String, bool)], class: &str, note: &str) -> Vec<Value> {
    pairs
        .iter()
        .map(|(l, a, _)| outcome(l, a, class, None, Some(note.to_string())))
        .collect()
}

/// Reads one block from the node (two node reads). `Err`: the line to emit instead (budget,
/// node failure, a payload the probe cannot read); ours is never asked for it.
async fn read_block(
    ctx: &Ctx,
    pairs: &[(String, String, bool)],
    at: (u8, u64),
    budget: &mut Budget,
) -> Result<NodeBlock, Value> {
    let id = format!("probe:{}:{}", at.0, at.1);
    if budget.node_reads < 2 {
        return Err(line(&id, None, at, Some("budget"), vec![]));
    }
    budget.node_reads -= 2;
    let fetched = crate::gen::random::fetch_block(&ctx.node, &ctx.tips, at.0, at.1).await;
    let (header, b) = match fetched {
        Ok(Some(x)) => x,
        Ok(None) => {
            let n = format!("the node has no canonical block at {}/{}", at.0, at.1);
            return Err(line(
                &id,
                None,
                at,
                None,
                all_pairs(pairs, "node-unreachable", &n),
            ));
        }
        Err(e) => {
            let n = format!("node read: {e:#}");
            return Err(line(
                &id,
                None,
                at,
                None,
                all_pairs(pairs, "node-unreachable", &n),
            ));
        }
    };
    node_block(&header, &b)
        .map_err(|w| line(&id, None, at, None, all_pairs(pairs, "node-unprovable", &w)))
}

/// The index in `window` (highest first, as [`crate::gen::random::fetch_window`] returns it)
/// of the block a draw keeps: one chosen uniformly with `rng` among the blocks with a user tx,
/// else `0` (the drawn height's block, empty). A block whose payload no batch answer held
/// (`None`) is never chosen among those with a tx.
fn pick_in_window(window: &[(Value, Option<Value>)], rng: &mut StdRng) -> usize {
    let has_tx = |p: &Option<Value>| {
        p.as_ref()
            .and_then(|p| p.get("transactions"))
            .and_then(Value::as_array)
            .is_some_and(|t| !t.is_empty())
    };
    let with_tx: Vec<usize> = (0..window.len())
        .filter(|&i| has_tx(&window[i].1))
        .collect();
    if with_tx.is_empty() {
        0
    } else {
        with_tx[rng.random_range(0..with_tx.len())]
    }
}

/// The lowest height of the window drawn at `h`: [`WINDOW`] heights at and below it, above
/// the chain's genesis height `genesis` (a drawn height is never the genesis one).
fn window_lo(h: u64, genesis: Option<u64>) -> u64 {
    h.saturating_sub(WINDOW - 1)
        .max(genesis.map_or(0, |g| g + 1))
        .min(h)
}

/// Reads the canonical blocks of chain `at.0` at `lo..=at.1` from the node (a header range
/// and its payload batches, [`crate::gen::random::window_reads`]) and keeps one
/// ([`pick_in_window`]): a block with a user tx chosen with the run's seeded `rng`, else the
/// block at `at.1` (empty). A block whose payload the batch left out is not a candidate; if
/// it is the drawn empty one, the draw is `node-unreachable`. `Err`: the line to emit instead,
/// as [`read_block`]'s.
async fn read_window(
    ctx: &Ctx,
    pairs: &[(String, String, bool)],
    at: (u8, u64),
    lo: u64,
    rng: &mut StdRng,
    budget: &mut Budget,
) -> Result<NodeBlock, Value> {
    let id = format!("probe:{}:{}", at.0, at.1);
    let reads = crate::gen::random::window_reads(&ctx.node, at.1 - lo + 1);
    if budget.node_reads < reads {
        return Err(line(&id, None, at, Some("budget"), vec![]));
    }
    budget.node_reads -= reads;
    let fetched = crate::gen::random::fetch_window(&ctx.node, &ctx.tips, at.0, lo, at.1).await;
    let window = match fetched {
        Ok(w) if !w.is_empty() => w,
        Ok(_) => {
            let n = format!("the node has no canonical block at {}/{}", at.0, at.1);
            return Err(line(
                &id,
                None,
                at,
                None,
                all_pairs(pairs, "node-unreachable", &n),
            ));
        }
        Err(e) => {
            let n = format!("node read: {e:#}");
            return Err(line(
                &id,
                None,
                at,
                None,
                all_pairs(pairs, "node-unreachable", &n),
            ));
        }
    };
    let missing = window.iter().filter(|(_, p)| p.is_none()).count();
    if missing > 0 {
        tracing::warn!(
            chain = at.0,
            lo,
            hi = at.1,
            missing,
            "probe window: payloads the node's batch left out are not candidates"
        );
    }
    let (header, payload) = &window[pick_in_window(&window, rng)];
    let got = (
        at.0,
        header.get("height").and_then(Value::as_u64).unwrap_or(at.1),
    );
    let id = format!("probe:{}:{}", got.0, got.1);
    let Some(payload) = payload else {
        let n = format!(
            "node read: block {}/{}: no payload in the batch",
            got.0, got.1
        );
        return Err(line(
            &id,
            None,
            got,
            None,
            all_pairs(pairs, "node-unreachable", &n),
        ));
    };
    let b = crate::gen::random::decode_checked(header, payload).map_err(|e| {
        let n = format!("node read: block {}/{}: {e:#}", got.0, got.1);
        line(
            &id,
            None,
            got,
            None,
            all_pairs(pairs, "node-unreachable", &n),
        )
    })?;
    node_block(header, &b).map_err(|w| {
        line(
            &id,
            None,
            got,
            None,
            all_pairs(pairs, "node-unprovable", &w),
        )
    })
}

/// Asks ours for one block read from the node, on every pair, or on a re-check only the pairs
/// and keys it names. Every block asked is one line.
async fn ask_ours(
    ctx: &Ctx,
    pairs: &[(String, String, bool)],
    nb: &NodeBlock,
    rng: &mut StdRng,
    budget: &mut Budget,
    recheck: Option<&Recheck>,
) -> Value {
    let id = format!("probe:{}:{}", nb.chain, nb.height);
    let mut outs = Vec::new();
    for (label, a, gql) in pairs {
        let only = match recheck {
            Some(r) => match r.pairs.get(label) {
                Some(k) => Some(k),
                None => continue,
            },
            None => None,
        };
        let Some(target) = ctx.targets.get(a) else {
            continue;
        };
        let t = if *gql {
            probe_gql(target, nb, budget, only).await
        } else {
            probe_rest(target, nb, rng, budget, only).await
        };
        // ours' tip is read over all chains: a chain of ours behind h lists nothing for it.
        let note = (t.missing > 0).then(|| {
            format!(
                "rows missing: if ours' chain {} is behind height {} (see the follow check), \
                 this is lag, not lost rows",
                nb.chain, nb.height
            )
        });
        outs.push(outcome(label, a, t.class(), Some(&t), note));
    }
    line(&id, Some(nb), (nb.chain, nb.height), None, outs)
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
        heavy_pace: std::time::Duration::from_millis(opts.heavy_pace_ms),
        shed_retry: std::time::Duration::from_millis(opts.shed_retry_ms),
        last_heavy: None,
    };
    let top = probe_top(ctx);
    let mut emit = |v: Value| -> anyhow::Result<()> {
        writeln!(out, "{v}")?;
        out.flush()?;
        Ok(())
    };
    let skip_of = |c: u8, h: u64| match genesis_height(ctx, c) {
        None => Some("no-chain"),
        Some(g) if g == h => Some("genesis"),
        Some(_) if h > top => Some("near-tip"),
        Some(_) => None,
    };
    if !opts.recheck.is_empty() {
        for r in &opts.recheck {
            let at = (r.chain, r.height);
            let id = format!("probe:{}:{}", at.0, at.1);
            if let Some(why) = skip_of(at.0, at.1) {
                emit(line(&id, None, at, Some(why), vec![]))?;
                continue;
            }
            let named: Vec<(String, String, bool)> = pairs
                .iter()
                .filter(|(l, _, _)| r.pairs.contains_key(l))
                .cloned()
                .collect();
            let nb = match read_block(ctx, &named, at, &mut budget).await {
                Ok(nb) => nb,
                Err(v) => {
                    emit(v)?;
                    continue;
                }
            };
            if r.block.as_deref() != Some(nb.hash.as_str()) {
                let n = format!(
                    "the node's block at {}/{} is now {}, not {:?}: not the block that differed",
                    at.0, at.1, nb.hash, r.block
                );
                emit(line(
                    &id,
                    Some(&nb),
                    at,
                    None,
                    all_pairs(&named, "node-unprovable", &n),
                ))?;
                continue;
            }
            emit(ask_ours(ctx, &named, &nb, &mut rng, &mut budget, Some(r)).await)?;
        }
        return Ok(());
    }
    if !opts.at.is_empty() {
        for &(c, h) in &opts.at {
            if let Some(why) = skip_of(c, h) {
                let id = format!("probe:{c}:{h}");
                emit(line(&id, None, (c, h), Some(why), vec![]))?;
                continue;
            }
            match read_block(ctx, pairs, (c, h), &mut budget).await {
                Ok(nb) => emit(ask_ours(ctx, pairs, &nb, &mut rng, &mut budget, None).await)?,
                Err(v) => emit(v)?,
            }
        }
        return Ok(());
    }
    let mut chains: Vec<u8> = (0..20).collect();
    for i in (1..chains.len()).rev() {
        chains.swap(i, rng.random_range(0..=i));
    }
    let max_empty = opts.blocks / 4;
    let (mut kept, mut empty, mut draws) = (0usize, 0usize, 0usize);
    // Moves to the next chain when one has no height on the graph below the top.
    let mut skew = 0usize;
    let mut seen = BTreeSet::new();
    let mut drawn = BTreeSet::new();
    let max_draws = opts.blocks.saturating_mul(DRAWS_PER_BLOCK);
    // Reads of a full window: a window clamped at genesis needs no more.
    let max_reads = crate::gen::random::window_reads(&ctx.node, WINDOW);
    while kept < opts.blocks && draws < max_draws && budget.node_reads >= max_reads {
        let c = chains[(kept + skew) % chains.len()];
        draws += 1;
        if top < 1 {
            break;
        }
        // A height on the chain's graph (chains 10-19 start at the graph change), never the
        // chain's genesis height.
        let genesis = genesis_height(ctx, c);
        let mut h = None;
        for _ in 0..20 {
            let x = rng.random_range(1..=top);
            if ctx.graph.chains_at(x).contains(&c) && genesis.is_some_and(|g| g != x) {
                h = Some(x);
                break;
            }
        }
        let Some(h) = h else {
            skew += 1;
            continue;
        };
        if !drawn.insert((c, h)) {
            continue;
        }
        // The window below the drawn height, on the chain's graph and above its genesis.
        let lo = window_lo(h, genesis);
        let nb = match read_window(ctx, pairs, (c, h), lo, &mut rng, &mut budget).await {
            Ok(nb) => nb,
            Err(v) => {
                kept += 1;
                emit(v)?;
                continue;
            }
        };
        // Two windows can keep the same block: it is probed once, and the draw writes no line.
        if !seen.insert((nb.chain, nb.height)) {
            tracing::info!(
                chain = nb.chain,
                height = nb.height,
                drawn = h,
                "probe draw kept a block an earlier draw kept: not probed again"
            );
            continue;
        }
        if nb.user_rks.is_empty() {
            // Decided before ours is asked: an empty block past the quota costs no query.
            if empty >= max_empty {
                let id = format!("probe:{c}:{}", nb.height);
                emit(line(
                    &id,
                    Some(&nb),
                    (c, nb.height),
                    Some("empty-quota"),
                    vec![],
                ))?;
                continue;
            }
            empty += 1;
        }
        kept += 1;
        emit(ask_ours(ctx, pairs, &nb, &mut rng, &mut budget, None).await)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn win(tx: &[bool]) -> Vec<(Value, Option<Value>)> {
        tx.iter()
            .map(|&t| {
                let txs = if t { json!([["tx"]]) } else { json!([]) };
                (json!({}), Some(json!({ "transactions": txs })))
            })
            .collect()
    }

    #[test]
    fn window_pick_is_uniform_among_tx_blocks() {
        // Adjacent tx blocks (indices 1 and 2) and one far below (5): each about a third.
        let w = win(&[false, true, true, false, false, true, false]);
        let mut rng = StdRng::seed_from_u64(9);
        let mut n = [0usize; 7];
        for _ in 0..3000 {
            n[pick_in_window(&w, &mut rng)] += 1;
        }
        for i in [1, 2, 5] {
            assert!((800..=1200).contains(&n[i]), "{n:?}");
        }
        assert_eq!(n[0] + n[3] + n[4] + n[6], 0, "{n:?}");
        // No tx block: the drawn (first, highest) block.
        assert_eq!(pick_in_window(&win(&[false, false]), &mut rng), 0);
        // A missing payload is never a candidate.
        let mut w = win(&[false, true, true]);
        w[2].1 = None;
        for _ in 0..50 {
            assert_eq!(pick_in_window(&w, &mut rng), 1);
        }
        // The same seed picks the same blocks.
        let w = win(&[true; 32]);
        let picks = |s| {
            let mut r = StdRng::seed_from_u64(s);
            (0..8)
                .map(|_| pick_in_window(&w, &mut r))
                .collect::<Vec<_>>()
        };
        assert_eq!(picks(4), picks(4));
    }

    #[test]
    fn window_is_clamped_above_genesis() {
        // Chain 0 (genesis 0): never below 1.
        assert_eq!(window_lo(5, Some(0)), 1);
        assert_eq!(window_lo(100, Some(0)), 100 - (WINDOW - 1));
        // Chains 10-19 (genesis at the graph change): never at or below it.
        let g = 852_054;
        assert_eq!(window_lo(g + 1, Some(g)), g + 1);
        assert_eq!(window_lo(g + 10, Some(g)), g + 1);
        assert_eq!(window_lo(g + 40, Some(g)), g + 40 - (WINDOW - 1));
        assert_eq!(window_lo(g + WINDOW, Some(g)), g + 1);
    }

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
