//! The compare loop (spec section 7.4): draw requests, send them to both sides of each pair,
//! normalise, diff, classify, log and count.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::allowlist::Allowlist;
use crate::config::CompareConfig;
use crate::diff::{
    cut_to_common_range, diff_route, follow_pages, recent_diff, Cover, DiffEntry, DiffKind, Paged,
    PAGE_CUT_PATH, PAGE_DUP_PATH, STATS_ESTIMATE_PATH, STATS_SUPPLY_PATH,
};
use crate::gen::random::{canonical_header, RandomGen};
use crate::gen::replay::ReplayGen;
use crate::gen::seeds::SeedGen;
use crate::gen::{Generator, Mixer, OracleRef, Request, Tips, CHAIN_FROM_A};
use crate::metrics::Metrics;
use crate::normalize::{normalize, RouteKind};
use crate::oracle;
use crate::report::{
    iso_secs, now_secs, sh_quote, sh_url, trim_body, DailySummary, DiffLog, DiffRecord,
};
use crate::target::{HttpCapture, Target};

/// Workers sending requests concurrently (the shared limiter caps the rate). Kept low:
/// slow chainweb-data queries (account/events pages) can take 30 s each.
const WORKERS: usize = 3;
/// kda-txs's own query limit; a 404 that took this long is its timeout.
const KDA_TXS_LIMIT_MS: u64 = 29_000;
/// An in-memory `/v1/txs` compare with a side's body over this many bytes
/// takes the one permit of [`V1TXS_LARGE`] first.
const V1TXS_LARGE_BYTES: usize = 8 << 20;
/// Process-wide, one large in-memory `/v1/txs` compare at a time (about
/// 0.8 GiB at the 32 MiB cap a side), so the workers together stay under `MemoryMax=4G`.
pub(crate) static V1TXS_LARGE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
/// At most this many A-only account rows are checked against chainweb-data's /txs/tx.
const GAP_CHECKS: usize = 5;
/// At most this many canonical-header lookups on the node per compare for the orphan rules
/// (rows at a (chain, height) already looked up are free). Seen live: 13 chainweb-data orphan
/// rows in one 3-page account answer, and more than 50 kda-txs orphan rows in one
/// `/v1/txs/k:7fb0d75f.../coin/250` answer; a 250-row page needs at most 250 lookups.
const ORPHAN_CHECKS: usize = 300;
/// JSON path of the visible allowlist hit for a genesis request key that A answers 404 on
/// `/txs/tx` because it is stored on several chains (chainweb-data does the same).
const GENESIS_MULTI_PATH: &str = "/~genesis-multi-chain";
/// A `/txs/tx` or `/txs/txs` request key that is not one (`<coinbase>`), which ours rejects
/// with a 4xx and no row: the node pair's visible hit (allowlist id `not-a-request-key`).
const NOT_A_REQUEST_KEY_PATH: &str = "/~not-a-request-key";
/// JSON path of the visible allowlist hit for kda-txs event lists the node contradicts.
const KDATXS_EVENTS_NODE_PATH: &str = "/~kdatxs-events-node";
/// JSON path of the visible allowlist hit for event rows chainweb-data lacks at whole heights.
const CWD_EVENTS_GAP_PATH: &str = "/~cwd-events-missing-node";
/// At most this many rows per compare go to the node for the event tie-break.
const EVENT_NODE_CHECKS: usize = 25;
/// JSON path of the visible allowlist hit for rows missing from chainweb-data's transfers.
const CWD_TRANSFERS_GAP_PATH: &str = "/~cwd-transfers-gap";
/// Visible hit of `/txs/search?search=` rows chainweb-data matched through a `cont` tx's
/// initial code.
const SEARCH_CONT_HISTORY_PATH: &str = "/~search-cont-history";
/// Visible hit of `/txs/search?pactid=` rows compared with ties sorted by request key.
const PACTID_TIE_ORDER_PATH: &str = "/~pactid-tie-order";
/// Visible hit of `/txs/search?search=` rows of one height in another order (allowlist id
/// `search-tie-order`; a harness checklist item).
const SEARCH_TIE_ORDER_PATH: &str = "/~search-tie-order";
/// Visible hit of a `/txs/search?search=` answer of ours cut at a whole height
/// (`X-Search-Truncated` with `Chainweb-Next`): stock's rows below the cut leave the compare
/// (allowlist id `search-page-cut`).
const SEARCH_PAGE_CUT_PATH: &str = "/~search-page-cut";
/// Path of the visible hit for a compat list request with a negative `limit` that ours
/// answers `500 Something went wrong`, as chainweb-data does (allowlist id
/// `stock-negative-limit-500`).
const STOCK_NEGATIVE_LIMIT_PATH: &str = "/~stock-negative-limit-500";

/// JSON path of the visible allowlist hit for [`events_as_multiset`].
const EVENT_ORDER_PATH: &str = "/~event-order";
/// JSON path of the visible allowlist hit for rows above a lagging oracle's tip.
const ORACLE_LAG_PATH: &str = "/~oracle-lag";
/// JSON path of the diff for ours' `/stats` count older than [`STATS_COUNT_AGE_CAP`] (or an
/// `x-count-age` that is no age), and, under it, of the visible allowlist hit for ours' supply
/// lagging by what the heights of an honoured age minted.
const STATS_COUNT_AGE_PATH: &str = "/~stats-count-age";
/// The largest `x-count-age` the harness honours: the served WARN
/// threshold, 3 x the refresher's `REFRESH_EVERY` (120 s). An older count means a stuck
/// refresher, a defect of ours: no widening, and the record carries `/~stats-count-age`.
const STATS_COUNT_AGE_CAP: f64 = 360.0;
/// JSON path of the visible allowlist hit for a kda-txs answer that changed on a retry.
const ORACLE_UNSTABLE_PATH: &str = "/~oracle-unstable";
/// JSON path of the visible allowlist hit for the oldest height cut at a `/v1/txs` limit.
const LIMIT_EDGE_PATH: &str = "/~limit-edge";
/// Heights below A's tip that the oracles (chainweb-data, kda-txs) may not have filled yet:
/// seen live, chainweb-data at its tip still missed rows 1-4 h old (filled later), so rows of
/// the last 12 h (1440 heights) are not compared against them.
const ORACLE_HORIZON: u64 = 1440;
/// JSON path of the visible allowlist hit for a chainweb-data page that ended on a coinbase row.
const CWD_CURSOR_SKIP_PATH: &str = "/~cwd-cursor-skip";
/// JSON path of the visible allowlist hit for /v1/txs rows kda-txs leaves out.
const KDATXS_GAP_PATH: &str = "/~kdatxs-gap";
/// JSON paths of the visible allowlist hits for A-only rows the node confirms.
const CWD_MISSING_NODE_PATH: &str = "/~cwd-missing-node";
const KDATXS_MISSING_NODE_PATH: &str = "/~kdatxs-missing-node";
/// At most this many A-only rows per compare are polled on the node for that rule.
const NODE_GAP_CHECKS: usize = 300;
/// Request keys per node `/poll` call of that rule.
const NODE_POLL_CHUNK: usize = 25;
/// Replica pair: list rows are compared only up to the lower of the two tips minus this
/// many heights. A tip is the highest row height on `/txs/recent`; a chain can sit below
/// it by up to the braid's diameter (3 on the 20-chain graph) plus whatever the tail of
/// that side lags on that one chain, so the top heights are not final on both sides yet.
pub(crate) const REPLICA_TIP_MARGIN: u64 = 5;
/// How long a chainweb-data tip reading is reused.
const ORACLE_TIP_TTL: Duration = Duration::from_secs(60);
/// Upper bound of the supply minted per height on all chains together (coinbase rewards; live
/// about 31 KDA per height in 2026-11), used when chainweb-data's tip lags A's.
const SUPPLY_PER_HEIGHT: f64 = 60.0;
/// Pause before the one retry of a `/v1/txs` diff against kda-txs.
const KDA_TXS_RETRY: Duration = Duration::from_secs(30);
/// A canonical hash read on the node is reused by later compares only this many heights or
/// more below the chain's cut (a fork near the tip can still change it).
const CANON_CACHE_DEPTH: u64 = 20;
/// Entries of that cache at most; it is emptied when full.
const CANON_CACHE_MAX: usize = 100_000;

/// One rule's canonical lookups ([`Ctx::canon_cached`]): the answers per (chain, height) (the
/// hash, and the whole header where a rule needs it) and the reads, with the node's cut read
/// once for them.
pub(crate) struct CanonCache {
    map: HashMap<(u8, u64), Option<String>>,
    pub(crate) headers: HashMap<(u8, u64), Option<Value>>,
    pub(crate) st: crate::graphql_window::Reads,
}

impl Default for CanonCache {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            headers: HashMap::new(),
            st: crate::graphql_window::Reads::labelled("orphan-check"),
        }
    }
}

/// JSON path of the visible allowlist hit for `/txs/search` rows chainweb-data lists in a
/// block that is not on the node's canonical branch.
const ORACLE_ORPHAN_PATH: &str = "/~oracle-orphan";
/// JSON path of the visible allowlist hit for `/txs/search` rows chainweb-data lacks below its
/// tip while the node puts them in kda-indexer's canonical block.
const ORACLE_GAP_PATH: &str = "/~oracle-gap";

/// For each pair of tx objects at the same place (the object itself, or the same index of
/// two arrays) whose `events` hold the same items in another order, sorts both `events`
/// arrays by canonical text. Returns how many txs that was.
fn events_as_multiset(a: &mut Value, b: &mut Value) -> u32 {
    fn one(x: &mut Value, y: &mut Value) -> u32 {
        let (Some(Value::Array(ex)), Some(Value::Array(ey))) =
            (x.get_mut("events"), y.get_mut("events"))
        else {
            return 0;
        };
        if ex == ey || ex.len() != ey.len() {
            return 0;
        }
        // Equal in their own order, a number only spelled another way (`7.60486248e-3`,
        // `0.00760486248`): not a reorder. The differ already takes such numbers as equal
        // (exact decimal value), so nothing about it is a hit.
        if ex
            .iter()
            .zip(ey.iter())
            .all(|(x, y)| crate::diff::json_exact_eq(x, y))
        {
            return 0;
        }
        // Sort by text with numbers as f64 (the sides can write the same decimal in other
        // forms, e.g. 0.2463053640037912 with more digits); equal means no diff entries.
        let mut sx = ex.clone();
        let mut sy = ey.clone();
        sx.sort_by_cached_key(num_canon_text);
        sy.sort_by_cached_key(num_canon_text);
        if !crate::diff::diff(&Value::Array(sx.clone()), &Value::Array(sy.clone())).is_empty() {
            return 0;
        }
        *ex = sx;
        *ey = sy;
        1
    }
    match (a, b) {
        (Value::Array(xa), Value::Array(xb)) => xa
            .iter_mut()
            .zip(xb.iter_mut())
            .map(|(x, y)| one(x, y))
            .sum(),
        (x @ Value::Object(_), y @ Value::Object(_)) => one(x, y),
        _ => 0,
    }
}

/// Items of array `a` that `b` does not hold (as a multiset; non-arrays hold nothing).
fn only_in_first(a: &Value, b: &Value) -> Vec<Value> {
    let (Value::Array(xa), Value::Array(xb)) = (a, b) else {
        return Vec::new();
    };
    let mut left: HashMap<String, usize> = HashMap::new();
    for x in xb {
        *left.entry(x.to_string()).or_default() += 1;
    }
    xa.iter()
        .filter(|x| match left.get_mut(&x.to_string()) {
            Some(n) if *n > 0 => {
                *n -= 1;
                false
            }
            _ => true,
        })
        .cloned()
        .collect()
}
const TIP_REFRESH: Duration = Duration::from_secs(60);
const SUMMARY_FLUSH: Duration = Duration::from_secs(60);
/// Consecutive A errors (timeouts, 5xx) that pause all A traffic: a slow chainweb-data keeps
/// running abandoned queries, so the harness backs off instead of adding more.
pub(crate) const BACKOFF_AFTER: u32 = 3;
pub(crate) const BACKOFF_FIRST: Duration = Duration::from_secs(120);
pub(crate) const BACKOFF_MAX: Duration = Duration::from_secs(900);

/// Canonical text of a value with every number written as its f64.
fn num_canon_text(v: &Value) -> String {
    fn walk(v: &Value) -> Value {
        match v {
            Value::Number(n) => json!(n.as_f64().map(|f| f.to_string())),
            Value::Array(x) => Value::Array(x.iter().map(walk).collect()),
            Value::Object(m) => {
                Value::Object(m.iter().map(|(k, x)| (k.clone(), walk(x))).collect())
            }
            other => other.clone(),
        }
    }
    walk(v).to_string()
}

/// Rewrites every JSON number as its nearest f64.
/// Body bytes an allowlisted REST record keeps on each side.
pub const ALLOWLISTED_BODY: usize = 4096;

pub(crate) fn numbers_as_f64(v: &mut Value) {
    match v {
        Value::Number(n) => {
            if let Some(x) = n.as_f64().and_then(serde_json::Number::from_f64) {
                *n = x;
            }
        }
        Value::Array(x) => x.iter_mut().for_each(numbers_as_f64),
        Value::Object(m) => m.values_mut().for_each(numbers_as_f64),
        _ => {}
    }
}

fn len_of(v: &Value) -> usize {
    v.as_array().map_or(0, Vec::len)
}

fn row_height(r: &Value) -> Option<u64> {
    r.get("height").and_then(Value::as_u64)
}

/// Drops rows above `h`; returns how many.
fn drop_above(v: &mut Value, h: u64) -> usize {
    let Value::Array(x) = v else { return 0 };
    let n = x.len();
    x.retain(|r| row_height(r).is_none_or(|rh| rh <= h));
    n - x.len()
}

fn drop_at_or_below(v: &mut Value, h: u64) {
    if let Value::Array(x) = v {
        x.retain(|r| row_height(r).is_none_or(|rh| rh > h));
    }
}

/// Cuts both sides at `cut`, the lowest height of a side that held its full limit: rows
/// below it go on both sides. At `cut` itself a limiting side (`split_a`, `split_b`: full, its
/// lowest height `cut`) may hold only some of the height's rows, so the other side's rows
/// there that it lacks go; when both are limiting, every row at `cut` goes. A limiting
/// side's row at `cut` that the complete side lacks stays a difference.
fn cut_at_limit(va: &mut Value, vb: &mut Value, cut: u64, split_a: bool, split_b: bool) {
    let at = |v: &Value| -> Value {
        Value::Array(
            v.as_array()
                .map(|x| {
                    x.iter()
                        .filter(|r| row_height(r) == Some(cut))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default(),
        )
    };
    let (at_a, at_b) = (at(va), at(vb));
    let keep = |v: &mut Value, keep_at: Vec<Value>| {
        drop_at_or_below(v, cut);
        if let Value::Array(x) = v {
            x.extend(keep_at);
        }
    };
    match (split_a, split_b) {
        (true, false) => {
            let b_surplus = only_keys_in_first(&at_b, &at_a);
            let b_keep = only_keys_in_first(&at_b, &Value::Array(b_surplus));
            keep(va, at_a.as_array().cloned().unwrap_or_default());
            keep(vb, b_keep);
        }
        (false, true) => {
            let a_surplus = only_keys_in_first(&at_a, &at_b);
            let a_keep = only_keys_in_first(&at_a, &Value::Array(a_surplus));
            keep(va, a_keep);
            keep(vb, at_b.as_array().cloned().unwrap_or_default());
        }
        _ => {
            drop_at_or_below(va, cut);
            drop_at_or_below(vb, cut);
        }
    }
}

fn min_height(v: &Value) -> Option<u64> {
    v.as_array()?.iter().filter_map(row_height).min()
}

/// Height up to which a replica pair compares list rows: the lower of the two tips minus
/// `REPLICA_TIP_MARGIN`.
pub(crate) fn replica_clamp(tip_a: u64, tip_b: u64) -> u64 {
    tip_a.min(tip_b).saturating_sub(REPLICA_TIP_MARGIN)
}

/// Replica pair `/stats`: the supply grows with every height, so two copies at tips
/// `tip_a` and `tip_b` differ by what the heights between them minted. When the side with
/// the higher tip holds the higher supply (either way inside `REPLICA_TIP_MARGIN`) and the
/// difference is within `(tip gap + REPLICA_TIP_MARGIN) * SUPPLY_PER_HEIGHT`, the field is
/// removed from both sides and the pair returned, reported as the supply tolerance (skew).
/// 5E: a frozen `serve` replica fell ~120 heights behind and every `/stats` was a diff.
fn replica_supply_skew(
    va: &mut Value,
    vb: &mut Value,
    tip_a: u64,
    tip_b: u64,
) -> Option<(Value, Value)> {
    const K: &str = "coinsInCirculation";
    let x = va.get(K).and_then(num_value)?;
    let y = vb.get(K).and_then(num_value)?;
    if x == y {
        return None;
    }
    let gap = tip_a.abs_diff(tip_b);
    let direction = gap <= REPLICA_TIP_MARGIN || (x > y) == (tip_a > tip_b);
    let tol = 1e-6 * x.abs().max(y.abs());
    let room = (gap + REPLICA_TIP_MARGIN) as f64 * SUPPLY_PER_HEIGHT + tol;
    if !direction || (x - y).abs() > room {
        return None;
    }
    let pair = (va.get(K).cloned()?, vb.get(K).cloned()?);
    for v in [va, vb] {
        if let Some(m) = v.as_object_mut() {
            m.remove(K);
        }
    }
    Some(pair)
}

/// A `/result` difference `/poll`'s cut-down rendering of an older tx can make on its own:
/// a failure's `callStack` (served `[]`) or `info` (served `<toplevel>:0`), or a `refInfo` the
/// node's object lacks (a guard served without it).
fn poll_result_rendering(e: &DiffEntry) -> bool {
    let p = e.path.as_str();
    p == "/result/error/callStack"
        || p.starts_with("/result/error/callStack/")
        || p == "/result/error/info"
        || (p.starts_with("/result/") && p.ends_with("/refInfo") && e.b.is_none())
}

/// Replica pair: splits off the route-intrinsic tolerance entries (`/stats` count and
/// supply inside their tolerance, which move on every block, so two independently tailing
/// stores differ there whenever they read different tips). Returns the other entries and
/// whether any tolerance entry was dropped (the outcome is then `skew`, not `match`).
/// Every oracle-defect allowlist entry stays out of a replica pair.
fn split_replica_skew(d: Vec<DiffEntry>) -> (Vec<DiffEntry>, bool) {
    let n = d.len();
    let rest: Vec<DiffEntry> = d
        .into_iter()
        .filter(|e| e.path != STATS_ESTIMATE_PATH && e.path != STATS_SUPPLY_PATH)
        .collect();
    let skew = rest.len() != n;
    (rest, skew)
}

fn num_value(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

/// The `limit` query value, if any.
/// Rows of `a` whose (requestKey, blockHash, idx) is not in `b` (counted as a multiset).
/// (requestKey, blockHash, idx) of a row: the identity both list rules match rows by.
type RowKey = (String, String, Option<String>);

fn row_key(r: &Value) -> RowKey {
    let s = |k: &str| r.get(k).and_then(Value::as_str).unwrap_or("").to_string();
    let idx = r.get("idx").and_then(Value::as_f64).map(|f| f.to_string());
    (s("requestKey"), s("blockHash"), idx)
}

/// A row's chain id, written as an integer or (after [`numbers_as_f64`], kda-txs pair) as a
/// float.
fn row_chain(r: &Value) -> Option<u8> {
    let c = r.get("chain")?;
    if let Some(n) = c.as_u64() {
        return u8::try_from(n).ok();
    }
    let f = c.as_f64()?;
    (f.fract() == 0.0 && (0.0..=255.0).contains(&f)).then_some(f as u8)
}

/// Two event lists with the same items, in any order (numbers compared as written).
fn same_events(a: &Value, b: &Value) -> bool {
    let (Value::Array(x), Value::Array(y)) = (a, b) else {
        return a == b;
    };
    if x.len() != y.len() {
        return false;
    }
    let mut sx = x.clone();
    let mut sy = y.clone();
    sx.sort_by_cached_key(num_canon_text);
    sy.sort_by_cached_key(num_canon_text);
    crate::diff::diff(&Value::Array(sx), &Value::Array(sy)).is_empty()
}

fn only_keys_in_first(a: &Value, b: &Value) -> Vec<Value> {
    let key = row_key;
    let mut have: HashMap<RowKey, usize> = HashMap::new();
    if let Value::Array(xb) = b {
        for r in xb {
            *have.entry(key(r)).or_default() += 1;
        }
    }
    let mut out = Vec::new();
    if let Value::Array(xa) = a {
        for r in xa {
            match have.get_mut(&key(r)) {
                Some(n) if *n > 0 => *n -= 1,
                _ => out.push(r.clone()),
            }
        }
    }
    out
}

/// The request keys of a page's rows.
fn request_keys(v: &Value) -> std::collections::HashSet<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r.get("requestKey").and_then(Value::as_str))
        .map(str::to_string)
        .collect()
}

/// `/v1/txs` rows only ours lists, which no rule can prove field by field (the whole tx
/// output): whether stock's page as fetched (`stock_rks`, [`request_keys`]) lists the request
/// key of any of them. Then stock's copy is in another block (an orphan copy) or was cut
/// from the compare (a page edge, the lag window, ours' limit edge), and taking ours' row out
/// on its block alone could hide a row ours carried over from an orphaned block; the rules
/// that would (`kdatxs-gap`, `kdatxs-missing-node`) refuse.
fn stock_lists_request_key(stock_rks: &std::collections::HashSet<String>, rows: &[Value]) -> bool {
    rows.iter().any(|r| {
        r.get("requestKey")
            .and_then(Value::as_str)
            .is_some_and(|k| stock_rks.contains(k))
    })
}

/// The account a `/txs/account/{account}` or `/v1/txs/{account}/...` request names.
fn query_account(req: &Request) -> String {
    path_account(&req.route, &req.path_and_query)
}

/// [`query_account`] of a request's `route` and `path_and_query`.
fn path_account(route: &RouteKind, path_and_query: &str) -> String {
    if *route == RouteKind::V1Txs {
        return crate::via_cwd::parse(path_and_query).account;
    }
    let path = path_and_query.split('?').next().unwrap_or("");
    path.strip_prefix("/txs/account/")
        .map(crate::via_cwd::pct_decode)
        .unwrap_or_default()
}

/// Whether a query selects a row (the node rows check, `run/node_rows.rs`): `Selected`,
/// `Excluded` (the row provably fails one of the query's filters: a wrong answer), or
/// `NotProvable` (a filter whose reading is not exact here: neither).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Selection {
    Selected,
    NotProvable(String),
    Excluded(String),
}

impl Selection {
    /// Folds one filter's reading into the verdict so far: `Excluded` wins, then
    /// `NotProvable`.
    pub(crate) fn and(self, other: Selection) -> Selection {
        match (self, other) {
            (e @ Selection::Excluded(_), _) | (_, e @ Selection::Excluded(_)) => e,
            (n @ Selection::NotProvable(_), _) | (_, n @ Selection::NotProvable(_)) => n,
            _ => Selection::Selected,
        }
    }
}

/// [`Selection`] of an account row on the queried account's page: it names `account` as its
/// sender or receiver, its token is the request's `token` (default `coin`), and it meets
/// every other filter of the request: `chain` exactly, `minheight`/`maxheight` as inclusive
/// bounds; `limit`, `offset` and `next` select no row. A row failing any of these is
/// `Excluded`. Any other parameter, one given twice, a value that does not parse, or a `+`
/// in the query (form decoding reads it as a space, which stock's server need not) for the
/// token, is `NotProvable`.
pub(crate) fn account_selection(req: &Request, row: &Value, account: &str) -> Selection {
    use Selection::{Excluded, NotProvable, Selected};
    let s = |k: &str| row.get(k).and_then(Value::as_str);
    if account.is_empty() {
        return NotProvable("no queried account".into());
    }
    let rk = s("requestKey").unwrap_or("");
    if s("fromAccount") != Some(account) && s("toAccount") != Some(account) {
        return Excluded(format!("ours' row {rk} does not name {account}"));
    }
    let Ok(u) = url::Url::parse(&format!("http://h{}", req.path_and_query)) else {
        return NotProvable("the query does not parse".into());
    };
    let plus = u.query().is_some_and(|q| q.contains('+'));
    let h = row_height(row);
    let mut seen = std::collections::HashSet::new();
    let mut token = None;
    let mut out = Selected;
    for (k, v) in u.query_pairs() {
        if !seen.insert(k.to_string()) {
            return NotProvable(format!("{k} given twice"));
        }
        let one = match k.as_ref() {
            "token" => {
                token = Some(v.to_string());
                Selected
            }
            "chain" => match (v.parse::<u8>(), row_chain(row)) {
                (Ok(q), Some(c)) if q == c && c.to_string() == v => Selected,
                (Ok(q), Some(c)) if q == c => NotProvable(format!("chain={v}")),
                (Ok(q), Some(c)) => Excluded(format!("ours' row {rk} is on chain {c}, not {q}")),
                _ => NotProvable(format!("chain={v}")),
            },
            "minheight" | "maxheight" => height_bound(&k, &v, h, rk),
            "limit" | "offset" | "next" => Selected,
            _ => NotProvable(format!("parameter {k}")),
        };
        out = out.and(one);
    }
    let want = token.unwrap_or_else(|| "coin".into());
    let tok = if s("token") == Some(want.as_str()) {
        Selected
    } else if plus {
        NotProvable("a + in the query".into())
    } else {
        Excluded(format!("ours' row {rk} is not of token {want}"))
    };
    out.and(tok)
}

/// One `minheight`/`maxheight` filter (inclusive) on a row at height `h`.
pub(crate) fn height_bound(k: &str, v: &str, h: Option<u64>, rk: &str) -> Selection {
    match (v.parse::<u64>(), h) {
        (Ok(m), Some(h)) if (k == "minheight" && h < m) || (k == "maxheight" && h > m) => {
            Selection::Excluded(format!("ours' row {rk} at {h} is outside {k}={m}"))
        }
        (Ok(_), Some(_)) => Selection::Selected,
        _ => Selection::NotProvable(format!("{k}={v}")),
    }
}

/// Whether an account row belongs to the queried account's page ([`account_selection`]
/// selects it). The node proof of a row ([`orphan_rows::account_row_on_poll`]) shows the
/// row is a true transfer, not that it belongs on this page (a tx with a gas or second
/// transfer of the account names it in another event).
pub(super) fn account_row_is_queried(req: &Request, row: &Value, account: &str) -> bool {
    account_selection(req, row, account) == Selection::Selected
}

/// Seconds per block height on every chain (Kadena's block time).
const SECS_PER_HEIGHT: f64 = 30.0;

/// Heights produced in ours' `x-count-age`: the age over the
/// block time, rounded up; no header (or one that is no number), no widening. An age above
/// [`STATS_COUNT_AGE_CAP`] gives no widening either.
fn count_age_heights(age_secs: Option<f64>) -> f64 {
    age_secs
        .filter(|a| a.is_finite() && *a > 0.0 && *a <= STATS_COUNT_AGE_CAP)
        .map_or(0.0, |a| (a / SECS_PER_HEIGHT).ceil())
}

/// Ours' `x-count-age` header that is not an age the harness honours (a
/// number from 0 to [`STATS_COUNT_AGE_CAP`]) is a diff at `/~stats-count-age`: a stuck
/// refresher serves an ever older count. No header gives no diff (and no widening).
fn stats_count_age_diff(header: Option<&str>) -> Option<DiffEntry> {
    let h = header?;
    let honoured = h
        .trim()
        .parse::<f64>()
        .is_ok_and(|a| a.is_finite() && (0.0..=STATS_COUNT_AGE_CAP).contains(&a));
    (!honoured).then(|| DiffEntry {
        path: STATS_COUNT_AGE_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!(h)),
        b: Some(json!(STATS_COUNT_AGE_CAP)),
    })
}

/// `/stats.coinsInCirculation` against chainweb-data, ours `x`, chainweb-data's `y`, past the
/// relative 1e-6: ours above by at most the supply minted in the tip gap (at least
/// 240 heights: chainweb-data fills recent heights late), or, since STATS-FIX serves a count
/// up to `x-count-age` old, ours below by at most the supply minted in the heights of that
/// age (the same per-height maximum). Without the header ours may not be below.
fn stats_supply_lag(x: f64, y: f64, a_tip: u64, b_tip: u64, age_secs: Option<f64>) -> bool {
    let d = a_tip.saturating_sub(b_tip).max(240) as f64;
    let tol = 1e-6 * x.abs().max(y.abs());
    let aged = count_age_heights(age_secs) * SUPPLY_PER_HEIGHT;
    (x - y).abs() > tol
        && if x > y {
            x - y <= d * SUPPLY_PER_HEIGHT + tol
        } else {
            y - x <= aged + tol
        }
}

/// `/coins` against chainweb-data: a difference past the relative 1e-6 of
/// `coins-supply-tolerance` is the tip gap when the side with the higher tip has the higher
/// supply and the difference is at most the coinbase minted between the two tips, plus that
/// relative tolerance (seen live: 2,621.7 KDA with chainweb-data about 145
/// heights behind). Tips are A's and chainweb-data's `/txs/recent`; no gap, no allowance.
/// Returns the visible hit.
fn coins_tip_lag(a: &Value, b: &Value, a_tip: u64, b_tip: u64) -> Option<DiffEntry> {
    let x = crate::diff::num_or_text_f64(a)?;
    let y = crate::diff::num_or_text_f64(b)?;
    let tol = 1e-6 * x.abs().max(y.abs());
    let d = (x - y).abs();
    if a_tip == 0 || a_tip == b_tip || d <= tol || (x > y) != (a_tip > b_tip) {
        return None;
    }
    let minted = crate::rewards::minted_between(a_tip.min(b_tip), a_tip.max(b_tip));
    (d <= minted + tol).then(|| DiffEntry {
        path: format!("{ORACLE_LAG_PATH}/coins"),
        kind: DiffKind::Changed,
        a: Some(json!({"value": a, "tip": a_tip})),
        b: Some(json!({"value": b, "tip": b_tip, "minted_between": minted})),
    })
}

/// A side's whole answer for the diff log: the first page's body, or the pages' rows merged
/// when it was paged (the diff paths index into the merged rows).
fn paged_body(p: &Paged) -> String {
    match p.pages.as_slice() {
        [one] => trim_body(&one.body),
        _ if p.items.is_array() => trim_body(p.items.to_string().as_bytes()),
        pages => pages
            .first()
            .map(|c| trim_body(&c.body))
            .unwrap_or_default(),
    }
}

/// Oracle rows split on the node ([`Ctx::split_by_node`]).
#[derive(Debug, Default)]
pub(crate) struct NodeSplit {
    /// The node's canonical block at the row's (chain, height) is another one.
    pub orphans: Vec<Value>,
    /// The node's canonical block there is the row's.
    pub canonical: Vec<Value>,
    /// The node could not say (a failed read, a spent cap, a height above the cut).
    pub undecided: Vec<Value>,
}

/// What [`Ctx::search_oracle_rows`] moved out of a `/txs/search` compare.
#[derive(Debug, Default)]
struct SearchRows {
    /// chainweb-data rows in a block off the node's canonical branch.
    orphans: Vec<Value>,
    /// A rows above chainweb-data's tip.
    lag: Vec<Value>,
    /// A rows below it that the node puts in A's canonical block.
    gap: Vec<Value>,
    /// chainweb-data's tip, when it was read.
    b_tip: Option<u64>,
    /// Rows of A and of B dropped at or past the last row of a full page.
    a_cut: usize,
    b_cut: usize,
}

/// A `/txs/search` row's place in the answer order: `pactid` successful first, then height
/// descending; `search=` height descending.
fn search_place(pactid: bool, r: &Value) -> (bool, std::cmp::Reverse<u64>) {
    let failed = pactid && r.get("result").and_then(Value::as_str) != Some("TxSucceeded");
    let h = r.get("height").and_then(Value::as_u64).unwrap_or(0);
    (failed, std::cmp::Reverse(h))
}

impl SearchRows {
    /// The visible allowlist hits.
    fn hits(&self) -> Vec<DiffEntry> {
        let first = |rows: &[Value]| -> Vec<Value> {
            rows.iter()
                .take(10)
                .map(|r| {
                    json!([
                        r.get("chain"),
                        r.get("height"),
                        r.get("requestKey"),
                        r.get("blockHash")
                    ])
                })
                .collect()
        };
        let mut d = Vec::new();
        if !self.orphans.is_empty() {
            d.push(DiffEntry {
                path: ORACLE_ORPHAN_PATH.into(),
                kind: DiffKind::Missing,
                a: None,
                b: Some(json!({"rows": self.orphans.len(), "a_cut": self.a_cut,
                    "b_cut": self.b_cut, "first": first(&self.orphans)})),
            });
        }
        if !self.lag.is_empty() {
            d.push(DiffEntry {
                path: ORACLE_LAG_PATH.into(),
                kind: DiffKind::Extra,
                a: Some(json!({"rows": self.lag.len(), "b_tip": self.b_tip,
                    "a_cut": self.a_cut, "b_cut": self.b_cut, "first": first(&self.lag)})),
                b: None,
            });
        }
        if !self.gap.is_empty() {
            d.push(DiffEntry {
                path: ORACLE_GAP_PATH.into(),
                kind: DiffKind::Extra,
                a: Some(json!({"rows": self.gap.len(), "b_tip": self.b_tip,
                    "a_cut": self.a_cut, "b_cut": self.b_cut, "first": first(&self.gap)})),
                b: None,
            });
        }
        d
    }
}

/// Whether a `/txs/search` side may hold more rows than it answered: a `pactid` answer has
/// no `Chainweb-Next`, so one with `limit` rows (default and maximum 50) may be cut; a
/// `search=` answer is complete unless a pending `Chainweb-Next` was left (then the two
/// sides were already cut to their common depth).
fn search_page_full(path_and_query: &str, rows: usize, page_cut: bool) -> bool {
    if page_cut || !path_and_query.contains("pactid=") {
        return false;
    }
    let limit = query_limit(path_and_query).map_or(50, |l| l.min(50));
    rows >= limit
}

/// Whether a kda-indexer `/txs/search?search=` side stopped at a whole height: its last page
/// says `X-Search-Truncated` and left a `Chainweb-Next` pending, and holds fewer rows than the
/// limit (a full page can end inside a height). Such an answer lists every match from its
/// first row's height down to its last height (PR 145), so it is a prefix of the whole list.
/// When the pending token is a height-done token, its height is the side's floor (it covers
/// every height down to it, even below its last row); see [`Cover::Whole`].
fn search_cut_whole(req: &Request, p: &Paged) -> Option<Cover> {
    let last = p.pages.last()?;
    let whole = req.route == RouteKind::Search
        && req.path_and_query.contains("search=")
        && p.truncated
        && last.status == 200
        && last
            .header("x-search-truncated")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        && query_limit(&req.path_and_query)
            .zip(last.json().and_then(|v| v.as_array().map(Vec::len)))
            .is_some_and(|(limit, n)| n < limit);
    whole.then(|| Cover::Whole(last.next_token().and_then(height_done_of)))
}

/// The height of a kda-indexer height-done token (kdx-api `cursor.rs`: unpadded base64url of
/// `version 1 | TxKey (height in the high 32 bits) | sub | fp`, sub `u16::MAX` marking
/// height-done); `None` for any other token.
fn height_done_of(token: &str) -> Option<u64> {
    let b = kdx_types::hash::b64url_decode(token).ok()?;
    if b.len() != 15 || b[0] != 1 || b[9..11] != [0xff, 0xff] {
        return None;
    }
    Some(u64::from(u32::from_be_bytes(b[1..5].try_into().ok()?)))
}

fn query_limit(path_and_query: &str) -> Option<usize> {
    let q = path_and_query.split_once('?')?.1;
    url::form_urlencoded::parse(q.as_bytes())
        .find(|(k, _)| k == "limit")
        .and_then(|(_, v)| v.parse().ok())
}

pub struct Ctx {
    pub cfg: CompareConfig,
    pub targets: HashMap<String, Target>,
    pub node: kdx_node::NodeClient,
    pub tips: Arc<Tips>,
    pub graph: kdx_node::ChainGraph,
    pub allow: Allowlist,
    pub log: DiffLog,
    pub summary: Mutex<DailySummary>,
    pub metrics: Metrics,
    /// Set on shutdown: workers finish their current request and take no new ones.
    pub stopping: std::sync::atomic::AtomicBool,
    /// Circuit breaker on A: consecutive errors and the current pause.
    a_errors_in_row: std::sync::atomic::AtomicU32,
    backoff: Mutex<(Option<tokio::time::Instant>, Duration)>,
    /// chainweb-data tip per target name (time read, max height on `/txs/recent`).
    oracle_tips: Mutex<HashMap<String, (std::time::Instant, u64)>>,
    /// The node's canonical block hash per (chain, height), read on the cut's branch and kept
    /// across compares once at least CANON_CACHE_DEPTH heights below the chain's cut (the
    /// answer for every (chain, height, hash) question at that place).
    canon: Mutex<HashMap<(u8, u64), String>>,
    /// Node reads the stock orphan-block classes may still start this run
    /// ([`orphan_blocks::ORPHAN_CLASS_RUN_READS`]).
    orph_reads: std::sync::atomic::AtomicUsize,
    /// Stock copies the `blocksFromHeight` page shift may still read this run
    /// ([`orphan_blocks::SHIFT_COPY_RUN_READS`]).
    shift_copy_reads: std::sync::atomic::AtomicUsize,
    /// Rows the orphan transfer count class may still read this run
    /// ([`orphan_counts::ORPHAN_COUNT_RUN_ROWS`]).
    pub(crate) orphan_count_rows: std::sync::atomic::AtomicUsize,
    /// Stock reads the orphan transfer count class may still make this run
    /// ([`orphan_counts::ORPHAN_COUNT_STOCK_READS`]).
    pub(crate) orphan_count_stock_reads: std::sync::atomic::AtomicUsize,
    /// REST replica differences the node referee may still check this run
    /// ([`replica_referee::REST_REFEREE_RUN_CHECKS`]).
    pub(crate) rest_referee_checks: std::sync::atomic::AtomicUsize,
    /// Node reads the REST node rows check may still make this hour (`node_rows_reads_per_hour`,
    /// refilled each hour in `run`): its own budget, apart from the GraphQL `node_budget`.
    pub(crate) rows_budget: std::sync::atomic::AtomicUsize,
    /// Pages the size proofs of refused searches may still read this run
    /// ([`search_cap::RUN_PAGES`], refilled with `rows_budget` in `run`).
    pub(crate) search_cap_pages: std::sync::atomic::AtomicUsize,
    /// GraphQL operations, sampler and oracle guard (empty without GraphQL pairs).
    pub gql: crate::graphql::GqlState,
    /// GraphQL replica pairs (A, peer) refused for the rest of the run: the peer answered as
    /// the same instance as ours ([`crate::graphql_replica`]).
    pub(crate) replica_refused: Mutex<std::collections::HashSet<(String, String)>>,
    /// Field rule `oracle_missing_blocks`: the highest all-history `transactions` count stock
    /// answered this run, per scope (`None`: all chains; `Some(c)`: chain `c` alone). A
    /// stock count below it is never explained (stock went back). In memory only: a new
    /// run starts with none.
    pub(crate) stock_counts_seen: Mutex<HashMap<Option<u8>, u64>>,
}

/// What one compare produced.
#[derive(Debug, Clone)]
pub struct Outcome {
    pub class: String,
    pub record: Option<DiffRecord>,
    /// Allowlist ids that matched (an `allowlisted` outcome carries no record).
    pub allowlist_ids: Vec<String>,
}

impl Outcome {
    /// The line `kda-compare once` prints first: the class, and the allowlist ids that
    /// matched when there are any.
    pub fn summary_line(&self) -> String {
        if self.allowlist_ids.is_empty() {
            format!("class={}", self.class)
        } else {
            format!(
                "class={} allowlist={}",
                self.class,
                self.allowlist_ids.join(",")
            )
        }
    }
}

impl Ctx {
    pub async fn new(cfg: CompareConfig) -> anyhow::Result<Ctx> {
        // The window referee's header-by-hash reads (1 r/s, their own
        // client) and the node client (`node_max_rps` − 1) stay within `node_max_rps` only
        // from 2 up; with an oracle target (header reads on) a lower one is refused, here so
        // that `referee --rps 1` is refused too. 0 (no limit) is refused as well: it keeps
        // no bound on the node.
        let oracle = cfg
            .targets
            .values()
            .any(|t| t.kind == crate::config::TargetKind::GraphqlOracle);
        if oracle && cfg.node_max_rps < 2 {
            anyhow::bail!(
                "node_max_rps {} is below 2: with a GraphQL oracle target, the window referee's header reads \
                 (1 r/s) and the node client must share at least 2 reads a second",
                cfg.node_max_rps
            );
        }
        let node = cfg.node_client()?;
        let targets = Target::all(&cfg)?
            .into_iter()
            .map(|t| (t.name.clone(), t))
            .collect();
        let allow = Allowlist::load(&cfg.allowlist)?;
        let log = DiffLog::new(&cfg.out_dir)?;
        let graph = node.chain_graph().await?;
        let gql = crate::graphql::GqlState::new(&cfg)?;
        let ctx = Ctx {
            gql,
            graph,
            node,
            targets,
            tips: Arc::new(Tips::default()),
            allow,
            log,
            summary: Mutex::new(DailySummary::load_or_new(&cfg.out_dir)),
            metrics: Metrics::new(),
            stopping: std::sync::atomic::AtomicBool::new(false),
            a_errors_in_row: std::sync::atomic::AtomicU32::new(0),
            backoff: Mutex::new((None, BACKOFF_FIRST)),
            oracle_tips: Mutex::new(HashMap::new()),
            canon: Mutex::new(HashMap::new()),
            orph_reads: std::sync::atomic::AtomicUsize::new(orphan_blocks::ORPHAN_CLASS_RUN_READS),
            shift_copy_reads: std::sync::atomic::AtomicUsize::new(
                orphan_blocks::SHIFT_COPY_RUN_READS,
            ),
            orphan_count_rows: std::sync::atomic::AtomicUsize::new(
                orphan_counts::ORPHAN_COUNT_RUN_ROWS,
            ),
            orphan_count_stock_reads: std::sync::atomic::AtomicUsize::new(
                orphan_counts::ORPHAN_COUNT_STOCK_READS,
            ),
            rest_referee_checks: std::sync::atomic::AtomicUsize::new(
                replica_referee::REST_REFEREE_RUN_CHECKS,
            ),
            replica_refused: Mutex::default(),
            stock_counts_seen: Mutex::default(),
            rows_budget: std::sync::atomic::AtomicUsize::new(cfg.node_rows_reads_per_hour),
            search_cap_pages: std::sync::atomic::AtomicUsize::new(search_cap::RUN_PAGES),
            cfg,
        };
        // The `compare/` assets and the build, logged and kept in the summary.
        let line = crate::assets::assets_line_with(
            &ctx.cfg.allowlist,
            &ctx.cfg.graphql.own_ops_dir,
            &ctx.cfg.graphql.field_rules,
            ctx.cfg.replay.as_deref(),
        )?;
        tracing::info!(assets = %line, "harness assets");
        ctx.summary.lock().expect("summary").assets.insert(line);
        ctx.refresh_tips().await?;
        Ok(ctx)
    }

    pub fn primary(&self) -> Option<&Target> {
        self.cfg.primary_target().and_then(|n| self.targets.get(n))
    }

    pub async fn refresh_tips(&self) -> anyhow::Result<()> {
        self.tips.refresh(&self.node, self.primary()).await
    }

    pub(crate) fn count_request(&self, route: &str, target: &str, n: usize) {
        let mut s = self.summary.lock().expect("summary");
        for _ in 0..n {
            self.metrics.request(route, target);
            s.request(route, target);
        }
    }

    pub(crate) fn count_class(&self, route: &str, class: &str) {
        self.metrics.diff(route, class);
        self.summary.lock().expect("summary").class(route, class);
    }

    pub fn flush_summary(&self) {
        let mut s = self.summary.lock().expect("summary");
        let rolled = match s.flush(&self.cfg.out_dir) {
            Ok(Some(mut fresh)) => {
                fresh.graphql_unpaired = std::mem::take(&mut s.graphql_unpaired);
                fresh.assets = std::mem::take(&mut s.assets);
                *s = fresh;
                true
            }
            Ok(None) => false,
            Err(e) => {
                tracing::warn!(error = %e, "summary flush");
                false
            }
        };
        // The day rolled; the past days' diff logs are rotated
        // (outside the summary lock).
        drop(s);
        if rolled {
            self.rotate_logs();
        }
    }

    /// Compresses the past days' diff logs ([`crate::report::rotate_logs`]) and
    /// logs each day's bytes.
    pub fn rotate_logs(&self) {
        let today = crate::report::date_of(crate::report::now_secs());
        match crate::report::rotate_logs(&self.cfg.out_dir, &today) {
            Ok(days) => {
                for (date, raw, zst) in days {
                    tracing::info!(date, raw, zst, "diff log rotated");
                }
            }
            Err(e) => tracing::warn!(error = %e, "diff log rotation"),
        }
    }

    /// Waits while the A circuit breaker is open.
    async fn wait_backoff(&self) {
        let until = self.backoff.lock().expect("backoff").0;
        if let Some(t) = until {
            if t > tokio::time::Instant::now() {
                tokio::time::sleep_until(t).await;
            }
        }
    }

    fn note_a_result(&self, class: &str) {
        use std::sync::atomic::Ordering;
        let mut b = self.backoff.lock().expect("backoff");
        if class == "a-error" {
            let n = self.a_errors_in_row.fetch_add(1, Ordering::Relaxed) + 1;
            if n >= BACKOFF_AFTER {
                let pause = b.1;
                tracing::warn!(
                    secs = pause.as_secs(),
                    "A keeps failing: pausing A requests"
                );
                b.0 = Some(tokio::time::Instant::now() + pause);
                b.1 = (pause * 2).min(BACKOFF_MAX);
                self.a_errors_in_row.store(0, Ordering::Relaxed);
                drop(b);
                self.count_class("breaker", "a-paused");
            }
        } else {
            self.a_errors_in_row.store(0, Ordering::Relaxed);
            b.1 = BACKOFF_FIRST;
        }
    }

    /// Sends `req` through every pair; returns one outcome per pair.
    pub async fn process(&self, req: &Request) -> Vec<Outcome> {
        self.process_tagged(req)
            .await
            .into_iter()
            .map(|(_, o)| o)
            .collect()
    }

    /// [`Ctx::process`] with each outcome's pair (`a/b`), which `replay-batch` prints so the
    /// hourly re-check can tell which pair a re-checked answer belongs to.
    pub async fn process_tagged(&self, req: &Request) -> Vec<(String, Outcome)> {
        self.wait_backoff().await;
        let mut out = Vec::new();
        for (a, b) in &self.cfg.pairs {
            let Some(ta) = self.targets.get(a) else {
                continue;
            };
            // A pair only compares a request both sides serve (the node serves no /v1/txs).
            if !ta.kind.serves(req.route) {
                continue;
            }
            let o = if b == "node" || b == "node_local" {
                // The node serves no /v1/txs: only ours' rows are checked on it (`node_rows`).
                if req.route == RouteKind::V1Txs
                    && (b != "node" || ta.kind != crate::config::TargetKind::KdaIndexerCompat)
                {
                    continue;
                }
                if req.route == RouteKind::Balances {
                    self.balances_vs_local(req, ta).await
                } else if b == "node_local" {
                    continue;
                } else {
                    self.vs_node(req, ta).await
                }
            } else if let Some(tb) = self.targets.get(b) {
                if !tb.kind.serves(req.route) {
                    continue;
                }
                let mut o = self.vs_target(req, ta, tb, None).await;
                // A replica pair's difference: the node names the wrong host, or says it
                // cannot (`replica_referee`); never explained.
                if o.class == "diff"
                    && ta.kind == crate::config::TargetKind::KdaIndexerCompat
                    && tb.kind == crate::config::TargetKind::KdaIndexerCompat
                {
                    o = self.rest_replica_referee(req, ta, tb, o).await;
                }
                // kda-txs is fed by its own indexer and can answer differently a moment later
                // (seen live: set shifts that were gone when re-fetched). One retry; when it
                // agrees, the visible hit /~oracle-unstable replaces the diff.
                if o.class == "diff"
                    && req.route == RouteKind::V1Txs
                    && tb.kind == crate::config::TargetKind::KdaTxs
                {
                    tokio::time::sleep(KDA_TXS_RETRY).await;
                    let unstable = DiffEntry {
                        path: ORACLE_UNSTABLE_PATH.into(),
                        kind: DiffKind::Changed,
                        a: None,
                        b: None,
                    };
                    let o2 = self.vs_target(req, ta, tb, Some(unstable)).await;
                    if o2.class != "diff" {
                        o = o2;
                    }
                }
                o
            } else {
                continue;
            };
            let route = req.route.as_str();
            self.summary
                .lock()
                .expect("summary")
                .pair(route, a, b, &o.class);
            self.note_a_result(&o.class);
            self.count_class(route, &o.class);
            // A node-rows match carries only its stats (`replay-batch` prints them): no diff
            // log line.
            let stats_only =
                o.class == "match" && o.record.as_ref().and_then(node_rows::rows_stats).is_some();
            if let Some(rec) = o.record.as_ref().filter(|_| !stats_only) {
                {
                    let mut s = self.summary.lock().expect("summary");
                    s.record_hits(rec, &self.allow);
                    if replica_referee::unexplained_class(&rec.class) {
                        s.unexplained(route, &rec.diff);
                    }
                }
                if let Err(e) = self.log.append(rec) {
                    tracing::warn!(error = %e, "diff log append");
                }
            }
            out.push((format!("{a}/{b}"), o));
        }
        out
    }

    async fn fetch_a(&self, req: &Request, t: &Target) -> anyhow::Result<Paged> {
        let depth = if req.route.paginated() {
            self.cfg.follow_depth
        } else {
            0
        };
        let p = follow_pages(t, &req.path_and_query, depth).await;
        let n = p.as_ref().map(|p| p.pages.len()).unwrap_or(1);
        self.count_request(req.route.as_str(), &t.name, n);
        if let Ok(p) = &p {
            let mut s = self.summary.lock().expect("summary");
            for c in &p.pages {
                s.latency(req.route.as_str(), &t.name, c.ms);
            }
        }
        p
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &self,
        req: &Request,
        a: &Target,
        b_name: &str,
        a_cap: Option<&Paged>,
        b_status: Option<u16>,
        b_body: String,
        diff: Vec<DiffEntry>,
        class: &str,
        allowlisted: &[String],
        b_curl: String,
        note: Option<String>,
    ) -> DiffRecord {
        let first = a_cap.and_then(|p| p.pages.first());
        DiffRecord {
            ts: iso_secs(now_secs()),
            route: req.route.as_str().to_string(),
            request: req.path_and_query.clone(),
            a_target: a.name.clone(),
            b_target: b_name.to_string(),
            a_status: first.map(|c| c.status),
            b_status,
            a_body_trimmed: a_cap.map(paged_body).unwrap_or_default(),
            b_body_trimmed: trim_body(b_body.as_bytes()),
            diff,
            class: class.to_string(),
            allowlisted: (!allowlisted.is_empty()).then(|| allowlisted.join(",")),
            known_gap: None,
            curl: format!("curl -s {} ; {}", sh_url("A", &req.path_and_query), b_curl),
            note,
            body_cap: None,
            a_pages: None,
            a_tip_height: None,
            a_lowest_height: None,
        }
    }

    /// A against another target: same path on both sides.
    async fn vs_target(
        &self,
        req: &Request,
        ta: &Target,
        tb: &Target,
        extra: Option<DiffEntry>,
    ) -> Outcome {
        let pa = self.fetch_a(req, ta).await;
        let pb = self.fetch_a(req, tb).await;
        // A /v1/txs answer over the body cap on either side
        // is compared by a streamed hash of the normalized rows, never cut or set aside.
        let over = |p: &anyhow::Result<Paged>| {
            p.as_ref()
                .err()
                .is_some_and(|e| e.is::<crate::target::BodyOverCap>())
        };
        if req.route == RouteKind::V1Txs && (over(&pa) || over(&pb)) {
            return self.v1txs_streamed(req, ta, tb, pa, pb, extra).await;
        }
        // Ours' refusal of a search over its response cap, on a pair of two kda-indexers.
        let ours = crate::config::TargetKind::KdaIndexerCompat;
        if let Ok(a) = &pa {
            if ta.kind == ours && tb.kind == ours && search_cap::is_cap_refusal(req, a) {
                return self
                    .search_cap_refused(req, ta, &tb.name, a, Some(&pb))
                    .await;
            }
        }
        let (mut pa, mut pb) = match (pa, pb) {
            (Ok(a), Ok(b)) => (a, b),
            (Err(e), _) => return self.a_error(req, ta, &tb.name, None, &format!("{e:#}")),
            (Ok(a), Err(e)) => {
                return self.b_error(
                    req,
                    ta,
                    &tb.name,
                    Some(&a),
                    &format!("{e:#}"),
                    String::new(),
                )
            }
        };
        let sa = pa.pages[0].status;
        let sb = pb.pages[0].status;
        if is_search_gate_refusal(req, &pa) {
            return self.a_search_busy(req, ta, &tb.name, &pa);
        }
        if sa >= 500 {
            return self.a_error(req, ta, &tb.name, Some(&pa), "5xx");
        }
        // kda-txs answers 404 "Not Found" when its own 30 s query limit runs out (seen live on
        // busy accounts): an oracle failure, not an answer.
        if tb.kind == crate::config::TargetKind::KdaTxs
            && sb == 404
            && pb.pages[0].ms >= KDA_TXS_LIMIT_MS
        {
            return self.b_error(
                req,
                ta,
                &tb.name,
                Some(&pa),
                "kda-txs answered 404 at its 30 s query limit",
                String::new(),
            );
        }
        // chainweb-data answers 500 to a `next` cursor in our format (seen live on
        // /txs/account/{account} and /txs/events: the request a client sent with ours'
        // Chainweb-Next), or 400 "Invalid next token" (seen live 2026-12-03 on
        // /txs/events?search=...): it cannot read our cursor, so there is no answer of its to
        // compare. Class `oracle-fault` (errB; the hourly check's stock-unavailable, never
        // equal), and only where ours answered a 2xx with a JSON list and stock's 5xx or 400
        // carries no data; ours failing too, any other stock status (404, 422, 429 and every
        // other 4xx stay a compare), or a request without our cursor stays a normal compare.
        // A 400 counts only when its body names the cursor ("Invalid next token", any case):
        // a 400 for any other parameter (one ours may wrongly accept) stays a compare.
        // The routes are the ones that take `next` (`PagingParams`): account, events and
        // search (`/txs/recent` has no `next`).
        if tb.kind == crate::config::TargetKind::ChainwebData
            && matches!(
                req.route,
                RouteKind::Account | RouteKind::Events | RouteKind::Search
            )
            && (sb >= 500 || (sb == 400 && says_invalid_next_token(&pb.pages[0].body)))
            && !json_has_data(&pb.pages[0].body)
            && (200..300).contains(&sa)
            && pa.items.is_array()
            && pa.pages[0].json().is_some_and(|v| v.is_array())
            && has_our_cursor(&req.path_and_query)
        {
            // Exactly 500 "Invalid next token" is chainweb-data saying it cannot read our
            // cursor format: structural, not an outage. Class `cursor-unreadable` (not
            // compared; never stock-unavailable, never equal). Any other 5xx or 400 text
            // stays `oracle-fault`.
            let class = if sb == 500 && is_exact_invalid_next_token(&pb.pages[0].body) {
                CURSOR_UNREADABLE
            } else {
                "oracle-fault"
            };
            let reason = if class == CURSOR_UNREADABLE {
                "not compared: chainweb-data cannot read ours' next cursor (500 \"Invalid next token\")".to_string()
            } else {
                format!("chainweb-data {sb} on a next cursor in our format")
            };
            let rec = self.record(
                req,
                ta,
                &tb.name,
                Some(&pa),
                Some(sb),
                String::from_utf8_lossy(&pb.pages[0].body).into_owned(),
                Vec::new(),
                class,
                &[],
                String::new(),
                Some(reason),
            );
            return Outcome {
                allowlist_ids: Vec::new(),
                class: class.into(),
                record: Some(rec),
            };
        }
        // A large in-memory /v1/txs answer waits for the process-wide permit,
        // held to the end of this compare.
        let bytes = |p: &Paged| p.pages.iter().map(|c| c.body.len()).sum::<usize>();
        let _large = if req.route == RouteKind::V1Txs
            && (bytes(&pa) > V1TXS_LARGE_BYTES || bytes(&pb) > V1TXS_LARGE_BYTES)
        {
            Some(
                V1TXS_LARGE
                    .acquire()
                    .await
                    .expect("V1TXS_LARGE is never closed"),
            )
        } else {
            None
        };
        // A one-page answer's rows are moved, not copied: its record shows
        // the page body. Merged pages keep their rows for the record.
        let rows = |p: &mut Paged| {
            if p.pages.len() == 1 {
                std::mem::take(&mut p.items)
            } else {
                p.items.clone()
            }
        };
        let (mut va, mut vb) = (rows(&mut pa), rows(&mut pb));
        // /v1/txs: the request keys stock lists as fetched, before any rule cuts its rows.
        let stock_rks0 = if req.route == RouteKind::V1Txs {
            request_keys(&vb)
        } else {
            std::collections::HashSet::new()
        };
        // Ours' lowest height as fetched, for the row-by-row rules.
        let lowest_a0 = min_height(&va);
        // Ours' own row count before any cut.
        let len_a0 = len_of(&va);
        // /v1/txs pairs: the two pages do not overlap in height and kda-txs' rows end lower
        // (the first reads kept for the re-read's node check).
        let edge_rows = (req.route == RouteKind::V1Txs
            && tb.kind == crate::config::TargetKind::KdaTxs
            && sa == 200
            && sb == 200
            && compose::edge_shape(&va, &vb))
        .then(|| (va.clone(), vb.clone()));
        // A kda-indexer `search=` answer cut by its scan or candidate cap ends at a whole
        // height, so that height stays in the compare (see [`search_cut_whole`]).
        let compat = |k| k == crate::config::TargetKind::KdaIndexerCompat;
        let (cover_a, cover_b) = (
            compat(ta.kind)
                .then(|| search_cut_whole(req, &pa))
                .flatten(),
            compat(tb.kind)
                .then(|| search_cut_whole(req, &pb))
                .flatten(),
        );
        let whole_a = cover_a.is_some();
        // Ours' cut decides the common range (stock reaches at least as deep).
        let search_cut = whole_a
            && (!pb.truncated
                || min_height(&vb)
                    .zip(min_height(&va))
                    .is_some_and(|(b, a)| b <= a));
        let page_cut = req.route.paginated()
            && cut_to_common_range(
                &mut va,
                cover_a.unwrap_or(Cover::of(pa.truncated, false)),
                &mut vb,
                cover_b.unwrap_or(Cover::of(pb.truncated, false)),
            );
        // chainweb-data's Chainweb-Next cursor is (height, request key, idx) without the chain:
        // after a page that ends on a coinbase row it skips the coinbase rows of the other
        // chains at that height (seen live: /txs/events coin.TRANSFER at 3293927, 10 of 20
        // coinbase rows). That height is dropped on both sides.
        let mut cursor_skip = 0usize;
        if req.route.paginated()
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            let n = pb.pages.len();
            let hs: Vec<u64> = pb.pages[..n.saturating_sub(1)]
                .iter()
                .filter_map(|c| {
                    let v = c.json()?;
                    let last = v.as_array()?.last()?.clone();
                    (last.get("requestKey").and_then(Value::as_str) == Some("<coinbase>"))
                        .then(|| row_height(&last))
                        .flatten()
                })
                .collect();
            if !hs.is_empty() {
                let before = len_of(&va) + len_of(&vb);
                for v in [&mut va, &mut vb] {
                    if let Value::Array(x) = v {
                        x.retain(|r| row_height(r).is_none_or(|h| !hs.contains(&h)));
                    }
                }
                cursor_skip = before - (len_of(&va) + len_of(&vb));
            }
        }
        // The oracles lag A and fill recent heights late. Account, event and
        // /v1/txs rows are compared only below A's tip minus ORACLE_HORIZON; when that drops
        // rows, a side that held its full limit (the oracle also when cut at a page) is cut at
        // its lowest height on both sides.
        // Whether each side held its full limit, read before any rule drops rows; used by the
        // node-confirmed rule below too.
        let row_limit = if req.route == RouteKind::V1Txs {
            crate::via_cwd::parse(&req.path_and_query)
                .limit
                .ok()
                .map(|l| l as usize)
        } else {
            query_limit(&req.path_and_query)
        };
        // In every rule ours is full only by its own page: cut at its own
        // depth, or holding a known limit's rows counted before any cut. `page_cut` is never
        // evidence of it (the oracle's cut sets it too), and an unknown limit is not full.
        let full_a_known = pa.truncated || row_limit.is_some_and(|l| len_a0 >= l);
        let full_b0 = pb.truncated || page_cut || row_limit.is_none_or(|l| len_of(&vb) >= l);
        let mut lag_rows = 0usize;
        // Replica pair (two kda-indexer targets): rows above the lower of the two tips minus
        // a margin are dropped (the sides read different tips and a chain can trail its
        // side's tip), with no allowlist hit.
        let replica = ta.kind == crate::config::TargetKind::KdaIndexerCompat
            && tb.kind == crate::config::TargetKind::KdaIndexerCompat;
        // Ours' tip as this compare read it, also kept on the record.
        let a_tip0 = self.tips.a_tip();
        let clamp_to = if replica {
            match (self.oracle_tip(ta).await, self.oracle_tip(tb).await) {
                (Some(x), Some(y)) => Some(replica_clamp(x, y)),
                _ => None,
            }
        } else {
            (a_tip0 > ORACLE_HORIZON).then(|| a_tip0 - ORACLE_HORIZON)
        };
        if matches!(
            req.route,
            RouteKind::Account | RouteKind::Events | RouteKind::V1Txs
        ) && sa == 200
            && sb == 200
            && clamp_to.is_some()
        {
            let clamp = clamp_to.unwrap_or(0);
            let limit = if req.route == RouteKind::V1Txs {
                crate::via_cwd::parse(&req.path_and_query)
                    .limit
                    .ok()
                    .map(|l| l as usize)
            } else {
                query_limit(&req.path_and_query)
            };
            // Only a known limit (or a cut page) makes a side partial at its
            // lowest height; an unknown limit (`/txs/events`) is not full. For
            // ours, only ours' own page (`full_a_known`), never the oracle's cut.
            let full = |n: usize, t: bool| t || limit.is_some_and(|l| n >= l);
            let (na, nb) = (len_of(&va), len_of(&vb));
            let fa = full_a_known;
            let fb = full(nb, pb.truncated || page_cut);
            // The window is for rows the oracle has not filled yet, which are
            // rows it lacks. A row only the oracle lists there is no lag: it stays in the
            // compare unless it is near A's tip or the node shows its block is an orphan.
            // When ours held a known limit (or was cut at a page), an
            // oracle-only row at or below ours' lowest height is ours' limit, not evidence.
            let (min_a0, min_b0) = (min_height(&va), min_height(&vb));
            // On a paged route the page cut already removed the partial height,
            // and `na >= limit` counts merged pages, so neither marks ours' limit edge. The
            // floor and the cut before the drop are for the single-page route only.
            let single = !req.route.paginated();
            let floor = min_a0.filter(|_| single && fa);
            let kept_b = if replica {
                Vec::new()
            } else {
                self.lag_window_oracle_only(&va, &mut vb, clamp, floor)
                    .await
            };
            let dropped = drop_above(&mut va, clamp) + drop_above(&mut vb, clamp);
            if dropped > 0 {
                // The lowest heights before the window dropped rows, so a full
                // side whose page lies wholly in the window still cuts the other side's rows
                // below it.
                let (min_a, min_b) = if single {
                    (min_a0, min_b0)
                } else {
                    (min_height(&va), min_height(&vb))
                };
                let cut = [(fa, min_a), (fb, min_b)]
                    .into_iter()
                    .filter_map(|(f, h)| if f { h } else { None })
                    .max();
                if let Some(cut) = cut {
                    cut_at_limit(
                        &mut va,
                        &mut vb,
                        cut,
                        fa && min_a == Some(cut),
                        fb && min_b == Some(cut),
                    );
                }
                lag_rows = (na + nb) - (len_of(&va) + len_of(&vb) + kept_b.len());
            }
            if let Value::Array(xb) = &mut vb {
                xb.extend(kept_b);
            }
        }
        // kda-txs can stop one row short of the limit (seen live: limit 250, 250 rows on A,
        // 249 on kda-txs, A's extra row the oldest). Only when ours holds
        // `limit` rows and kda-txs exactly one fewer (`nb + 1 == na == limit`), both sides are
        // cut at the higher of the two lowest heights ([`cut_at_limit`]).
        let mut limit_edge = 0usize;
        if req.route == RouteKind::V1Txs && sa == 200 && sb == 200 {
            if let Ok(l) = crate::via_cwd::parse(&req.path_and_query).limit {
                let (na, nb) = (len_of(&va), len_of(&vb));
                if nb + 1 == na && na as u64 == l {
                    if let (Some(x), Some(y)) = (min_height(&va), min_height(&vb)) {
                        // Both sides stop at a limit (kda-txs one short of it): at the cut, a
                        // row the limiting side has and the other lacks stays a diff.
                        cut_at_limit(&mut va, &mut vb, x.max(y), x >= y, y >= x);
                        limit_edge = (na + nb) - (len_of(&va) + len_of(&vb));
                    }
                }
            }
        }
        // STATS-FIX: ours' /stats count is up to `x-count-age` seconds old. Past the cap the
        // refresher is stuck: a diff on every pair, and no widening.
        let count_age = pa
            .pages
            .first()
            .and_then(|c| c.header("x-count-age"))
            .filter(|_| req.route == RouteKind::Stats && sa == 200);
        let count_age_diff = stats_count_age_diff(count_age);
        // /stats against a lagging chainweb-data: the supply differs by what was minted in
        // the heights between the two tips, or, ours below, by what the heights of
        // ours' honoured count age minted (reported at `/~stats-count-age/coinsInCirculation`).
        let mut supply_lag: Option<(bool, Value, Value)> = None;
        if req.route == RouteKind::Stats
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            let a_tip = self.tips.a_tip();
            // chainweb-data's /txs/recent can time out (seen live 01:32Z, supply 2730 KDA
            // lower): the tip is then taken as A's and the 240-height floor applies.
            {
                let b_tip = self.oracle_tip(tb).await.unwrap_or(a_tip);
                let x = va.get("coinsInCirculation").and_then(num_value);
                let y = vb.get("coinsInCirculation").and_then(num_value);
                let age = count_age.and_then(|v| v.trim().parse::<f64>().ok());
                if let (Some(x), Some(y)) = (x, y) {
                    if stats_supply_lag(x, y, a_tip, b_tip, age) {
                        let pair = (
                            x < y,
                            va.get("coinsInCirculation").cloned().unwrap_or(Value::Null),
                            vb.get("coinsInCirculation").cloned().unwrap_or(Value::Null),
                        );
                        for v in [&mut va, &mut vb] {
                            if let Some(m) = v.as_object_mut() {
                                m.remove("coinsInCirculation");
                            }
                        }
                        supply_lag = Some(pair);
                    }
                }
            }
        }
        // Replica pair /stats: the supply tolerance follows the real tip gap.
        let mut replica_supply: Option<(Value, Value)> = None;
        if req.route == RouteKind::Stats && replica && sa == 200 && sb == 200 {
            if let (Some(x), Some(y)) = (self.oracle_tip(ta).await, self.oracle_tip(tb).await) {
                replica_supply = replica_supply_skew(&mut va, &mut vb, x, y);
            }
        }
        // /coins against chainweb-data: the supply grows with every block, so a difference
        // within the coinbase minted between the two tips is that gap.
        let mut coins_lag: Option<DiffEntry> = None;
        if req.route == RouteKind::Coins
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
            && va != vb
        {
            if let Some(b_tip) = self.oracle_tip(tb).await {
                coins_lag = coins_tip_lag(&va, &vb, self.tips.a_tip(), b_tip);
                if coins_lag.is_some() {
                    vb = va.clone();
                }
            }
        }
        normalize(&req.route, &mut va);
        normalize(&req.route, &mut vb);
        // chainweb-data and kda-txs list a tx's events in their own order (seen live on
        // cross-chain txs: node and compat [TRANSFER, TRANSFER_XCHAIN, TRANSFER, X_YIELD],
        // both oracles [TRANSFER, TRANSFER, TRANSFER_XCHAIN, X_YIELD]). The node pair checks
        // the order; here a tx's events compare as a multiset, as the visible hit /~event-order.
        let event_order = if matches!(req.route, RouteKind::Tx | RouteKind::Txs | RouteKind::V1Txs)
        {
            events_as_multiset(&mut va, &mut vb)
        } else {
            0
        };
        // Oracle rows of orphaned blocks: chainweb-data (account, events) and kda-txs
        // (/v1/txs) can list a tx in a block the node no longer has as canonical, beside or
        // instead of the canonical one. Rows confirmed against the node go under /orphans.
        let mut orphans: Vec<Value> = Vec::new();
        if matches!(
            req.route,
            RouteKind::Account | RouteKind::Events | RouteKind::V1Txs
        ) && sa == 200
            && sb == 200
        {
            orphans = self
                .oracle_orphans_rows(&req.route, &req.path_and_query, &mut va, &mut vb)
                .await;
        }
        // chainweb-data's /txs/recent can list a tx in an orphaned block (seen live:
        // qTm3DYap... chain 14 height 7395953, chainweb-data block G33Rgc_P beside the canonical
        // rt2smpaG; 2026-12-03, three txs on chain 1 at 7458308 in WIPHEThW, canonical
        // -wK2DwF6). A row both sides list once by request key takes ours' blockHash (and
        // blockTime) only when the node's /poll and its cut's branch prove ours' block
        // (allowlist `cwd-recent-orphan-block`); its other fields still compare.
        let mut recent_orphan_hit: Option<DiffEntry> = None;
        if req.route == RouteKind::Recent
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            recent_orphan_hit = self.recent_orphan_blocks(&va, &mut vb).await;
        }
        // chainweb-data's /txs/recent shorter than ours, its missing slots spent on orphan
        // copies of txs already on its page (seen live 2026-12-05, 8 rows against 10): ours'
        // tail leaves only when stock's /txs/txs and the node prove it (allowlist
        // `cwd-recent-orphan-short`, `orphan_blocks::recent_orphan_short`).
        let mut recent_short_hit: Option<DiffEntry> = None;
        if req.route == RouteKind::Recent
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            recent_short_hit = self.recent_orphan_short(tb, &va, &mut vb).await;
        }
        // chainweb-data's transfers table misses some rows whose TRANSFER event it does hold
        // (seen live on chain 0 around heights 1.59M-1.69M). Rows only A lists, when B lists
        // no row of its own, are checked against B's own /txs/tx (at most GAP_CHECKS calls);
        // confirmed ones leave the diff as the visible hit /~cwd-transfers-gap. B's /txs/tx
        // only labels the class (it names B's block and accounts, not ours' amount, idx or
        // time): each row must also be proven field by field on the node's /poll
        // (`node_confirms`, as cwd-missing-node), and a row A lists twice settles nothing.
        let mut gap_rows: Vec<Value> = Vec::new();
        if req.route == RouteKind::Account && sa == 200 && sb == 200 {
            let only_a = only_in_first(&va, &vb);
            let account = query_account(req);
            if !only_a.is_empty()
                && only_a.len() <= GAP_CHECKS
                && only_in_first(&vb, &va).is_empty()
                && !account.is_empty()
                && !compose::listed_more_than_once(&va, &only_a)
            {
                let mut all = true;
                for r in &only_a {
                    if !self.cwd_has_transfer(req, tb, r).await {
                        all = false;
                        break;
                    }
                }
                if all && self.node_confirms(req, &only_a, &account).await {
                    if let Value::Array(xa) = &mut va {
                        for r in &only_a {
                            if let Some(i) = xa.iter().position(|x| x == r) {
                                xa.remove(i);
                            }
                        }
                    }
                    gap_rows = only_a;
                }
            }
        }
        // kda-txs leaves out some rows of an account (seen live: 28481ce2... chain 0 height
        // 1288814, xwallet-xchain-gas chain 5 height 7386167, canonical blocks). /v1/txs rows
        // only A lists, when kda-txs lists no row of its own, are checked against
        // chainweb-data's /txs/tx: same block and an event naming the account (the label),
        // and proven whole on the node (`node_confirms`). Confirmed rows
        // leave the diff as the visible hit /~kdatxs-gap. A row whose request key kda-txs lists
        // on its page as fetched (a copy a cut dropped, or in another block) is not asked, and
        // a row A lists twice settles nothing (each copy would pass on its own).
        let mut kt_gap: Vec<Value> = Vec::new();
        if req.route == RouteKind::V1Txs
            && tb.kind == crate::config::TargetKind::KdaTxs
            && sa == 200
            && sb == 200
        {
            let only_a = only_in_first(&va, &vb);
            if !only_a.is_empty()
                && only_a.len() <= GAP_CHECKS
                && only_in_first(&vb, &va).is_empty()
                && !stock_lists_request_key(&stock_rks0, &only_a)
                && !compose::listed_more_than_once(&va, &only_a)
            {
                let account = crate::via_cwd::parse(&req.path_and_query).account;
                let mut all = true;
                for r in &only_a {
                    if !self.cwd_names_account(req, r, &account).await {
                        all = false;
                        break;
                    }
                }
                // chainweb-data's word only labels the class: every row must also be proven
                // whole on the node (`node_confirms`: /poll, the canonical header and the
                // signed command), so a row ours kept from an orphaned block, or with any
                // wrong field, stays in the compare.
                if all && self.node_confirms(req, &only_a, &account).await {
                    if let Value::Array(xa) = &mut va {
                        for r in &only_a {
                            if let Some(i) = xa.iter().position(|x| x == r) {
                                xa.remove(i);
                            }
                        }
                    }
                    kt_gap = only_a;
                }
            }
        }
        // chainweb-data lacks the events of whole height ranges (seen live: no coin.TRANSFER
        // at 7392632-7392963 with its tip at 7395650, so its pages skip them). A rows at a
        // height above B's lowest where B lists no row at all are checked on the node: a user
        // tx in A's block with the row's event (/poll), a coinbase row in the node's canonical
        // block. When all agree they leave the diff as the visible hit /~cwd-events-missing-node
        // and, both pages full, both sides are cut at the higher of their lowest heights.
        let mut ev_gap: Vec<Value> = Vec::new();
        if req.route == RouteKind::Events
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            let b_heights: std::collections::HashSet<u64> = match &vb {
                Value::Array(xb) => xb.iter().filter_map(row_height).collect(),
                _ => Default::default(),
            };
            let b_min = min_height(&vb);
            let gap: Vec<Value> = match &va {
                Value::Array(xa) => xa
                    .iter()
                    .filter(|r| {
                        row_height(r)
                            .is_some_and(|h| b_min.is_none_or(|m| h > m) && !b_heights.contains(&h))
                    })
                    .cloned()
                    .collect(),
                _ => Vec::new(),
            };
            if !gap.is_empty()
                && gap.len() <= NODE_GAP_CHECKS
                && self.node_confirms_events(req, &gap).await
            {
                let a_min0 = min_height(&va);
                if let Value::Array(xa) = &mut va {
                    xa.retain(|r| !gap.contains(r));
                }
                if full_a_known && full_b0 {
                    if let Some(cut) = a_min0.max(b_min) {
                        drop_at_or_below(&mut va, cut);
                        drop_at_or_below(&mut vb, cut);
                    }
                }
                ev_gap = gap;
            }
        }
        // chainweb-data's /txs/events offset pages: it orders by height only, so each offset
        // query may order a height's rows differently (a walk repeats rows at page boundaries
        // and skips as many), and it lists events of orphaned blocks; both move every later
        // page (seen 2026-12-03: name=DISPATCH-ID&limit=250&offset=250, 8 repeats in 946 rows,
        // and an orphan copy at 7259615 of an event the node has at 7259616). Rows that still
        // differ are settled by refetching the pages around the offset on both sides
        // (`offset_shift`, at most SHIFT_STOCK_PAGES extra chainweb-data GETs) with node reads;
        // when every proof holds, the explained rows leave both sides as the visible hit
        // /~cwd-offset-shift. Any failed proof leaves the compare as it was.
        let mut shift_hit: Option<DiffEntry> = None;
        if req.route == RouteKind::Events
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
            && pa.pages.len() == 1
            && pb.pages.len() == 1
            && !page_cut
            && ev_gap.is_empty()
            && offset_shift::offset_paging(&req.path_and_query).is_some()
            && (!only_keys_in_first(&va, &vb).is_empty()
                || !only_keys_in_first(&vb, &va).is_empty())
        {
            let page = |p: &Paged| {
                p.pages[0]
                    .json()
                    .and_then(|v| v.as_array().cloned())
                    .unwrap_or_default()
            };
            if let Ok((v, gets)) = self
                .cwd_offset_shift(req, ta, tb, page(&pa), page(&pb))
                .await
            {
                let keys = |rows: &[Value]| -> std::collections::HashSet<RowKey> {
                    rows.iter().map(row_key).collect()
                };
                let (a_out, b_out) = (
                    keys(&v.ours_only),
                    keys(&[v.stock_only.as_slice(), v.orphans.as_slice()].concat()),
                );
                if let Value::Array(xa) = &mut va {
                    xa.retain(|r| !a_out.contains(&row_key(r)));
                }
                if let Value::Array(xb) = &mut vb {
                    xb.retain(|r| !b_out.contains(&row_key(r)));
                }
                shift_hit = Some(offset_shift::shift_entry(&v, gets));
            }
        }
        // Where the node agrees with A, an oracle that differs is at
        // fault. Seen live: chainweb-data answers short account pages without a Chainweb-Next
        // (7590fd61... chain 0: 7 rows of 50; 6d87fd6e... heights 1151496-1153496: no rows, A
        // 35 rows in node block 6tpjetrL), and kda-txs answers a varying subset of /v1/txs
        // (acc28032.../coin/250: 63, then 54, 404, 47 rows; A 125). When both sides held their
        // full limit they are first cut at the higher of their lowest heights (rows below it
        // cannot be compared). Then, with no row only B lists, every row only A lists is polled
        // on the node: when each is in A's block and has an event naming the account (an
        // account row also proven field by field on that /poll entry; a /v1/txs row only when
        // B's page as fetched lists its request key nowhere; no row A lists twice), those
        // rows move to the visible hit /~cwd-missing-node or /~kdatxs-missing-node.
        let mut node_gap: Vec<Value> = Vec::new();
        let mut window_cut = 0usize;
        let node_gap_pair = matches!(
            (req.route, tb.kind),
            (RouteKind::Account, crate::config::TargetKind::ChainwebData)
                | (RouteKind::V1Txs, crate::config::TargetKind::KdaTxs)
        );
        if node_gap_pair && sa == 200 && sb == 200 && gap_rows.is_empty() && kt_gap.is_empty() {
            let (mut ca, mut cb) = (va.clone(), vb.clone());
            if full_a_known && full_b0 {
                if let (Some(x), Some(y)) = (min_height(&ca), min_height(&cb)) {
                    // At the cut, only the complete side's surplus goes.
                    cut_at_limit(&mut ca, &mut cb, x.max(y), x >= y, y >= x);
                }
            }
            // Rows match by (requestKey, blockHash, idx): value diffs of a shared row
            // stay diffs of their own and do not block this rule.
            let only_a = only_keys_in_first(&ca, &cb);
            let only_b = only_keys_in_first(&cb, &ca);
            let cut_rows = (len_of(&va) + len_of(&vb)) - (len_of(&ca) + len_of(&cb));
            if only_b.is_empty()
                && only_a.len() <= NODE_GAP_CHECKS
                && (cut_rows > 0 || !only_a.is_empty())
            {
                let account = query_account(req);
                // A row ours lists twice settles nothing (each copy would pass on its own);
                // a /v1/txs row whose request key stock lists (its copy cut, or in another
                // block) has no field proof.
                let refused = account.is_empty()
                    || compose::listed_more_than_once(&ca, &only_a)
                    || (req.route == RouteKind::V1Txs
                        && stock_lists_request_key(&stock_rks0, &only_a));
                let ok = only_a.is_empty()
                    || (!refused && self.node_confirms(req, &only_a, &account).await);
                if ok {
                    if let Value::Array(xa) = &mut ca {
                        for r in &only_a {
                            if let Some(i) = xa.iter().position(|x| x == r) {
                                xa.remove(i);
                            }
                        }
                    }
                    window_cut = cut_rows;
                    va = ca;
                    vb = cb;
                    node_gap = only_a;
                }
            }
        }
        // (REST records where several rules apply): when no single rule above took
        // the record, its one-sided rows are settled row by row, each by one rule's check.
        let mut composed: Vec<DiffEntry> = Vec::new();
        if node_gap_pair
            && sa == 200
            && sb == 200
            && gap_rows.is_empty()
            && kt_gap.is_empty()
            && node_gap.is_empty()
            && window_cut == 0
        {
            let (mut ca, mut cb) = (va.clone(), vb.clone());
            let kdatxs = tb.kind == crate::config::TargetKind::KdaTxs;
            if let Ok(h) = self
                .rest_compose(
                    req,
                    kdatxs,
                    &mut ca,
                    &mut cb,
                    full_a_known,
                    lowest_a0,
                    clamp_to,
                    &stock_rks0,
                )
                .await
            {
                va = ca;
                vb = cb;
                composed = h;
            }
        }
        // chainweb-data keeps rows of orphaned blocks: on /txs/txs it lists them beside the
        // canonical row, and its /txs/tx answers 404 when a request key has several rows.
        // A's row must be one of B's (the node pair checks that A's block is canonical); B's
        // other rows go under /orphans (allowlist `orphan-rows-txs`, whose `request_any` names
        // /txs/txs too).
        // A B row in the node's canonical block is no orphan: it stays a row A lacks (seen
        // live: genesis request keys on every chain, chainweb-data listing all 20 rows and
        // compat one).
        if req.route == RouteKind::Txs && sa == 200 && sb == 200 {
            let mut other = Vec::new();
            if let (Value::Array(xa), Value::Array(xb)) = (&va, &mut vb) {
                let hashes: Vec<&Value> = xa.iter().filter_map(|r| r.get("blockHash")).collect();
                if !xa.is_empty() && xb.len() > xa.len() {
                    let (keep, o): (Vec<Value>, Vec<Value>) = xb
                        .drain(..)
                        .partition(|r| r.get("blockHash").is_some_and(|h| hashes.contains(&h)));
                    *xb = keep;
                    other = o;
                }
            }
            if !other.is_empty() {
                // Rows the node shows canonical, and rows it cannot settle, stay in the
                // compare (a row A lacks): only a proven orphan leaves.
                let split = self.split_by_node(other).await;
                orphans = split.orphans;
                if !split.canonical.is_empty() || !split.undecided.is_empty() {
                    if let Value::Array(xb) = &mut vb {
                        xb.extend(split.canonical);
                        xb.extend(split.undecided);
                    }
                    normalize(&req.route, &mut vb);
                }
            }
        }
        let orphan_tx = if req.route == RouteKind::Tx && sa == 200 && sb == 404 {
            self.cwd_orphan_rows(req, tb, &va).await
        } else {
            None
        };
        // Genesis txs: compat serves them on /txs/tx and /txs/txs as chainweb-data does (the
        // genesis-txs gap), so a status difference there is a diff like any other.
        // The status difference is part of the explained orphan case.
        // chainweb-data 404 on /txs/tx, or an empty /txs/txs, where ours lists rows: a stock
        // gap only when the node proves every row of ours (allowlist `cwd-tx-gap-node`).
        let stock_empty =
            sb == 404 || (sb == 200 && matches!(&vb, Value::Array(x) if x.is_empty()));
        let tx_gap = if orphan_tx.is_none()
            && matches!(req.route, RouteKind::Tx | RouteKind::Txs)
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && stock_empty
        {
            self.tx_stock_gap(&va).await
        } else {
            None
        };
        let status_explained = orphan_tx.is_some() || tx_gap.is_some();
        // kda-txs writes decimals as JSON doubles (seen live: kdswap-gas-payer event amounts
        // whose exact decimal has more digits than an f64 holds); compare at f64 precision
        // (only here: the row rules above read heights and chains as integers).
        if tb.kind == crate::config::TargetKind::KdaTxs {
            numbers_as_f64(&mut va);
            numbers_as_f64(&mut vb);
        }
        // kda-txs answers a row's events differently from one fetch to the next (seen live:
        // d763d377.../coin/50, e4f0a329.../coin/50, the gas and main TRANSFER from/to and
        // amounts, gone on a refetch). Rows both sides list whose events differ are polled
        // on the node: when the node's events in A's block equal A's for every such row,
        // B's events are replaced by A's under the visible hit /~kdatxs-events-node.
        let mut ev_node: Vec<Value> = Vec::new();
        if req.route == RouteKind::V1Txs
            && tb.kind == crate::config::TargetKind::KdaTxs
            && sa == 200
            && sb == 200
        {
            ev_node = self.events_node_tiebreak(req, &va, &mut vb).await;
        }
        // /txs/search against chainweb-data: rows one side lacks, settled on the node.
        let search_rows = if req.route == RouteKind::Search
            && tb.kind == crate::config::TargetKind::ChainwebData
            && sa == 200
            && sb == 200
        {
            let full = |v: &Value| search_page_full(&req.path_and_query, len_of(v), page_cut);
            let full = (full(&va), full(&vb));
            self.search_oracle_rows(req, tb, &mut va, &mut vb, full)
                .await
        } else {
            SearchRows::default()
        };
        let (mut d, skew) = if let Some(hit) = tx_gap {
            (vec![hit], false)
        } else if let Some(rows) = orphan_tx {
            (
                vec![DiffEntry {
                    path: "/orphans".into(),
                    kind: DiffKind::Missing,
                    a: None,
                    b: Some(Value::Array(rows)),
                }],
                false,
            )
        } else if req.route == RouteKind::Recent {
            recent_diff(&va, &vb)
        } else if req.route == RouteKind::Search
            && tb.kind == crate::config::TargetKind::ChainwebData
            && req.path_and_query.contains("pactid=")
        {
            // chainweb-data orders pactid rows by (success, height) only; Postgres leaves ties
            // in any order (seen both ways live). Compare ties by request key on both sides.
            let key = |r: &Value| {
                (
                    r.get("result").and_then(Value::as_str) != Some("TxSucceeded"),
                    std::cmp::Reverse(r.get("height").and_then(Value::as_u64)),
                    r.get("requestKey")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                )
            };
            let mut reordered = false;
            for v in [&mut va, &mut vb] {
                if let Value::Array(x) = v {
                    let before = x.clone();
                    x.sort_by_key(key);
                    reordered |= *x != before;
                }
            }
            let mut d = diff_route(&req.route, &va, &vb);
            if reordered {
                d.push(DiffEntry {
                    path: PACTID_TIE_ORDER_PATH.into(),
                    kind: DiffKind::Changed,
                    a: None,
                    b: None,
                });
            }
            (d, false)
        } else if req.route == RouteKind::Search
            && tb.kind == crate::config::TargetKind::ChainwebData
            && req.path_and_query.contains("search=")
        {
            // chainweb-data also matches `cont` txs through their initial tx's code
            // (`code` null, `initialCode` set there); kda-indexer matches a tx's own exec code
            // only. Drop those rows and report the visible hit. Only when stock's page was
            // full (cut by its limit or a pending page) are ours' rows past stock's remaining
            // count the next page's, and cut; otherwise ours stays whole, so any row ours lists
            // past them stays in the compare.
            let mut dropped = 0usize;
            if let Value::Array(xb) = &mut vb {
                let before = xb.len();
                // After ours' whole-height cut both sides are cut by height already, so ours'
                // rows of its last height are real and stay.
                let stock_full = !whole_a
                    && (pb.truncated || page_cut || row_limit.is_some_and(|l| before >= l));
                xb.retain(|r| {
                    !(r.get("code").is_some_and(Value::is_null)
                        && r.get("initialCode").is_some_and(|c| !c.is_null()))
                });
                dropped = before - xb.len();
                let n = xb.len();
                if dropped > 0 && stock_full {
                    if let Value::Array(xa) = &mut va {
                        xa.truncate(n);
                    }
                }
            }
            // chainweb-data orders `search=` rows by height only and leaves the rows of one
            // height to Postgres: those compare as a set; across heights the order
            // counts, and a row listed twice changes the set.
            let differed = va != vb;
            let mut reordered = false;
            for v in [&mut va, &mut vb] {
                if let Value::Array(x) = v {
                    reordered |= crate::normalize::height_ties_as_set(x);
                }
            }
            let mut d = diff_route(&req.route, &va, &vb);
            if differed && reordered {
                d.push(DiffEntry {
                    path: SEARCH_TIE_ORDER_PATH.into(),
                    kind: DiffKind::Changed,
                    a: None,
                    b: None,
                });
            }
            if dropped > 0 {
                d.push(DiffEntry {
                    path: SEARCH_CONT_HISTORY_PATH.into(),
                    kind: DiffKind::Changed,
                    a: None,
                    b: Some(json!(dropped)),
                });
            }
            (d, false)
        } else {
            (diff_route(&req.route, &va, &vb), false)
        };
        // /txs/recent against chainweb-data: a continuation whose first step sits in a height
        // chainweb-data has not filled yet shows `initialCode`/`previousSteps` null there (seen
        // live on fresh cross-chain txs; filled later). Reported under the oracle-lag hit.
        if req.route == RouteKind::Recent && tb.kind == crate::config::TargetKind::ChainwebData {
            for e in d.iter_mut() {
                if (e.path.ends_with("/initialCode") || e.path.ends_with("/previousSteps"))
                    && e.b.as_ref().is_none_or(Value::is_null)
                {
                    e.path = format!("{ORACLE_LAG_PATH}{}", e.path);
                }
            }
        }
        if !node_gap.is_empty() || window_cut > 0 {
            let keys: Vec<Value> = node_gap
                .iter()
                .take(10)
                .map(|r| json!([r.get("chain"), r.get("height"), r.get("requestKey")]))
                .collect();
            let path = if tb.kind == crate::config::TargetKind::KdaTxs {
                KDATXS_MISSING_NODE_PATH
            } else {
                CWD_MISSING_NODE_PATH
            };
            d.push(DiffEntry {
                path: path.into(),
                kind: DiffKind::Extra,
                a: Some(json!({"rows": node_gap.len(), "window_cut": window_cut, "first": keys})),
                b: None,
            });
        }
        d.extend(composed);
        d.extend(shift_hit);
        d.extend(recent_orphan_hit);
        d.extend(recent_short_hit);
        if !ev_gap.is_empty() {
            let first: Vec<Value> = ev_gap
                .iter()
                .take(10)
                .map(|r| json!([r.get("chain"), r.get("height"), r.get("requestKey")]))
                .collect();
            d.push(DiffEntry {
                path: CWD_EVENTS_GAP_PATH.into(),
                kind: DiffKind::Extra,
                a: Some(json!({"rows": ev_gap.len(), "first": first})),
                b: None,
            });
        }
        if !ev_node.is_empty() {
            d.push(DiffEntry {
                path: KDATXS_EVENTS_NODE_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({"rows": ev_node.len(), "first": &ev_node[..ev_node.len().min(10)]})),
                b: None,
            });
        }
        if !kt_gap.is_empty() {
            d.push(DiffEntry {
                path: KDATXS_GAP_PATH.into(),
                kind: DiffKind::Extra,
                a: Some(Value::Array(kt_gap)),
                b: None,
            });
        }
        if cursor_skip > 0 {
            d.push(DiffEntry {
                path: CWD_CURSOR_SKIP_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(cursor_skip)),
                b: None,
            });
        }
        if lag_rows > 0 && !replica {
            d.push(DiffEntry {
                path: ORACLE_LAG_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(lag_rows)),
                b: None,
            });
        }
        if let Some((x, y)) = replica_supply {
            d.push(DiffEntry {
                path: STATS_SUPPLY_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(x),
                b: Some(y),
            });
        }
        d.extend(coins_lag);
        d.extend(count_age_diff);
        if let Some((aged, x, y)) = supply_lag {
            // Ours below is ours' count lag, not the oracle's.
            let at = if aged {
                STATS_COUNT_AGE_PATH
            } else {
                ORACLE_LAG_PATH
            };
            d.push(DiffEntry {
                path: format!("{at}/coinsInCirculation"),
                kind: DiffKind::Changed,
                a: Some(x),
                b: Some(y),
            });
        }
        if limit_edge > 0 {
            d.push(DiffEntry {
                path: LIMIT_EDGE_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(limit_edge)),
                b: None,
            });
        }
        if let Some(e) = extra {
            d.push(e);
        }
        if event_order > 0 {
            d.push(DiffEntry {
                path: EVENT_ORDER_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(event_order)),
                b: Some(json!(event_order)),
            });
        }
        if !gap_rows.is_empty() {
            d.push(DiffEntry {
                path: CWD_TRANSFERS_GAP_PATH.into(),
                kind: DiffKind::Extra,
                a: Some(Value::Array(gap_rows)),
                b: None,
            });
        }
        d.extend(search_rows.hits());
        if !orphans.is_empty() {
            d.push(DiffEntry {
                path: "/orphans".into(),
                kind: DiffKind::Missing,
                a: None,
                b: Some(Value::Array(orphans)),
            });
        }
        if pa.boundary_dups + pb.boundary_dups > 0 {
            d.push(DiffEntry {
                path: PAGE_DUP_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(pa.boundary_dups)),
                b: Some(json!(pb.boundary_dups)),
            });
        }
        if page_cut && !replica {
            d.push(DiffEntry {
                path: if search_cut {
                    SEARCH_PAGE_CUT_PATH
                } else {
                    PAGE_CUT_PATH
                }
                .into(),
                kind: DiffKind::Changed,
                a: Some(json!(pa.pages.len())),
                b: Some(json!(pb.pages.len())),
            });
        }
        if sa != sb && !status_explained {
            d.insert(
                0,
                DiffEntry {
                    path: "/@status".into(),
                    kind: DiffKind::Changed,
                    a: Some(json!(sa)),
                    b: Some(json!(sb)),
                },
            );
        }
        // /v1/txs pairs: a record the rules leave unexplained at the recent-window edge is
        // re-read once, 60 s later.
        if let Some((a0, b0)) = &edge_rows {
            let (un, _) = self
                .allow
                .classify_request(&req.route, &req.path_and_query, &[], &d);
            if !un.is_empty() {
                if let Ok(ev) = self.v1txs_edge_live(req, ta, tb, a0, b0).await {
                    d = vec![DiffEntry {
                        path: compose::KDATXS_EDGE_LAG_PATH.into(),
                        kind: DiffKind::Changed,
                        a: Some(ev),
                        b: None,
                    }];
                }
            }
        }
        let curl_b = format!("curl -s {}", sh_url("B", &req.path_and_query));
        let b_body = paged_body(&pb);
        let mut o = self.finish(
            req,
            ta,
            &tb.name,
            &pa,
            Some(sb),
            b_body,
            d,
            false,
            curl_b,
            None,
        );
        // The stored forms bound oracle-only rows by these, as live does.
        if let Some(r) = &mut o.record {
            r.a_tip_height = (a_tip0 > 0).then_some(a_tip0);
            r.a_lowest_height = lowest_a0;
        }
        // Items on one side only (the sides read slightly different tips) are not a diff.
        if skew && o.class == "match" {
            o.class = "skew".into();
        }
        o
    }

    /// A `/v1/txs` compare where a side's answer is over the body cap
    /// (the 250-row page over 8 MB of a live run): both sides are hashed row by row
    /// ([`crate::streamed`]). Equal row sets pass; anything else is a diff with
    /// `/~v1txs-streamed-hash`, and the first differing row, when a bounded second read finds
    /// it, under `/~v1txs-streamed-row/<request key>`. No row rule of [`Ctx::vs_target`]
    /// applies. Transport failures stay a-error or b-error.
    async fn v1txs_streamed(
        &self,
        req: &Request,
        ta: &Target,
        tb: &Target,
        pa: anyhow::Result<Paged>,
        pb: anyhow::Result<Paged>,
        extra: Option<DiffEntry>,
    ) -> Outcome {
        use crate::streamed::{self as st, HASH_PATH, ROW_PATH};
        let f64 = tb.kind == crate::config::TargetKind::KdaTxs;
        let (a, a_mem) = match self.streamed_side(req, ta, pa, f64).await {
            Ok(x) => x,
            Err(e) => return self.a_error(req, ta, &tb.name, None, &e),
        };
        let (b, b_mem) = match self.streamed_side(req, tb, pb, f64).await {
            Ok(x) => x,
            Err(e) => return self.b_error(req, ta, &tb.name, None, &e, String::new()),
        };
        let pa = Paged {
            pages: vec![HttpCapture {
                status: a.status,
                headers: a.headers.clone(),
                body: bytes::Bytes::new(),
                ms: a.ms,
            }],
            items: Value::Null,
            truncated: false,
            boundary_dups: 0,
        };
        if a.status >= 500 {
            return self.a_error(req, ta, &tb.name, Some(&pa), "5xx");
        }
        if tb.kind == crate::config::TargetKind::KdaTxs
            && b.status == 404
            && b.ms >= KDA_TXS_LIMIT_MS
        {
            return self.b_error(
                req,
                ta,
                &tb.name,
                Some(&pa),
                "kda-txs answered 404 at its 30 s query limit",
                String::new(),
            );
        }
        let mut d = Vec::new();
        let mut found = String::new();
        if !st::equal(&a, &b) {
            if a.status != b.status {
                d.push(DiffEntry {
                    path: "/@status".into(),
                    kind: DiffKind::Changed,
                    a: Some(json!(a.status)),
                    b: Some(json!(b.status)),
                });
            }
            d.push(DiffEntry {
                path: HASH_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(a.summary()),
                b: Some(b.summary()),
            });
            if let Some(k) = st::first_differing(&a, &b) {
                let ra = self.streamed_row(req, ta, a_mem.as_ref(), &k, f64).await;
                let rb = self.streamed_row(req, tb, b_mem.as_ref(), &k, f64).await;
                found = format!(
                    "; first differing row {k}: the second read found it on {}",
                    match (&ra, &rb) {
                        (Some(_), Some(_)) => "both sides",
                        (Some(_), None) => "A only",
                        (None, Some(_)) => "B only",
                        (None, None) => "neither side",
                    }
                );
                let kind = match (&ra, &rb) {
                    (Some(_), None) => DiffKind::Extra,
                    (None, Some(_)) => DiffKind::Missing,
                    _ => DiffKind::Changed,
                };
                d.push(DiffEntry {
                    path: format!("{ROW_PATH}/{k}"),
                    kind,
                    a: ra,
                    b: rb,
                });
            }
        }
        d.extend(extra);
        let note = format!(
            "streamed /v1/txs compare (an answer over the {}-byte body cap): A {} bytes, {} rows; \
             B {} bytes, {} rows{found}",
            ta.body_cap(&req.path_and_query),
            a.bytes,
            a.rows.len(),
            b.bytes,
            b.rows.len()
        );
        tracing::info!(request = %req.path_and_query, equal = d.is_empty(), "{note}");
        let curl_b = format!("curl -s {}", sh_url("B", &req.path_and_query));
        self.finish(
            req,
            ta,
            &tb.name,
            &pa,
            Some(b.status),
            String::new(),
            d,
            false,
            curl_b,
            Some(note),
        )
    }

    /// One side of [`Ctx::v1txs_streamed`]: an answer read in memory is hashed there (a
    /// composed answer over the cap carries its capture); an answer over the cap is read
    /// again as a stream. The capture, when in memory, serves the second read.
    async fn streamed_side(
        &self,
        req: &Request,
        t: &Target,
        prior: anyhow::Result<Paged>,
        f64: bool,
    ) -> Result<(crate::streamed::Side, Option<HttpCapture>), String> {
        use crate::streamed::{hash_capture, Hasher, STREAM_CAP};
        let mem = match prior {
            Ok(p) => p.pages.into_iter().next(),
            Err(e) => match e.downcast::<crate::target::BodyOverCap>() {
                Ok(o) => o.capture,
                Err(e) => return Err(format!("{e:#}")),
            },
        };
        if let Some(c) = mem {
            return Ok((hash_capture(&c, f64), Some(c)));
        }
        let mut h = Hasher::new(200, f64);
        let meta = t
            .get_chunks(&req.path_and_query, STREAM_CAP + 1, &mut |c| h.feed(c))
            .await
            .map_err(|e| format!("{e:#}"))?;
        self.count_request(req.route.as_str(), &t.name, 1);
        // The hasher is made before the status is known: a status other than 200 is a fault
        // of its own.
        let mut side = h.finish(meta.headers, meta.ms);
        if meta.status != 200 {
            side.fault = Some(format!("HTTP {}", meta.status));
            side.rows.clear();
        }
        side.status = meta.status;
        Ok((side, None))
    }

    /// The bounded second read of [`Ctx::v1txs_streamed`]: the first row with request key
    /// `key` (at most [`crate::streamed::SHOWN_ROW_CAP`] bytes), from the capture in memory
    /// or one more streamed read that stops at the row.
    async fn streamed_row(
        &self,
        req: &Request,
        t: &Target,
        mem: Option<&HttpCapture>,
        key: &str,
        f64: bool,
    ) -> Option<Value> {
        let mut f = crate::streamed::Finder::new(key, f64);
        match mem {
            Some(c) => {
                f.feed(&c.body);
            }
            None => {
                let r = t
                    .get_chunks(&req.path_and_query, crate::streamed::STREAM_CAP, &mut |c| {
                        f.feed(c)
                    })
                    .await;
                self.count_request(req.route.as_str(), &t.name, 1);
                r.ok()?;
            }
        }
        f.found
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: &Paged,
        b_status: Option<u16>,
        b_body: String,
        d: Vec<DiffEntry>,
        legacy: bool,
        curl_b: String,
        note: Option<String>,
    ) -> Outcome {
        self.finish_on(
            req, ta, b_name, pa, b_status, b_body, d, legacy, curl_b, note, false,
        )
    }

    /// [`Ctx::finish`]; `bound_node`: B is the node's Merkle-bound payload output and A is
    /// ours (the compat/node pair of `/txs/tx` and `/txs/txs`), so the allowlist entries
    /// marked `not_on_bound_node` are skipped.
    #[allow(clippy::too_many_arguments)]
    fn finish_on(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: &Paged,
        b_status: Option<u16>,
        b_body: String,
        d: Vec<DiffEntry>,
        legacy: bool,
        curl_b: String,
        note: Option<String>,
        bound_node: bool,
    ) -> Outcome {
        // A pair of two kda-indexer targets (primary and replica) has no allowlist: the
        // entries explain differences from chainweb-data, the node or kda-txs, never between
        // two copies of this indexer. Only the route-intrinsic `/stats` tolerances apply
        // (the sides read different tips); they make the outcome `skew`.
        let replica_pair = ta.kind == crate::config::TargetKind::KdaIndexerCompat
            && self.targets.get(b_name).map(|t| t.kind)
                == Some(crate::config::TargetKind::KdaIndexerCompat);
        let mut replica_skew = false;
        let all = d.clone();
        let (unexplained, ids, known) = if replica_pair {
            let (rest, skew) = split_replica_skew(d);
            replica_skew = skew;
            (rest, Vec::new(), Default::default())
        } else {
            let a_headers: Vec<(String, String)> =
                pa.pages.iter().flat_map(|c| c.headers.clone()).collect();
            let c = self.allow.classify_known_on(
                &req.route,
                &req.path_and_query,
                &a_headers,
                &d,
                bound_node,
            );
            (c.unexplained.clone(), c.ids.clone(), c)
        };
        let (legacy_entries, other): (Vec<_>, Vec<_>) = if legacy {
            unexplained
                .into_iter()
                .partition(|e| oracle::is_cmd_path(&e.path))
        } else {
            (Vec::new(), unexplained)
        };
        let class = if !other.is_empty() {
            "diff"
        } else if !known.known.is_empty() {
            // A KNOWN-GAP hit is never explained.
            "known-gap"
        } else if legacy {
            // Known category: the node serves a re-encoded cmd for this tx (logged with the
            // rehash note even when every projected field agrees).
            "legacy-cmd"
        } else if !ids.is_empty() {
            "allowlisted"
        } else if replica_skew {
            "skew"
        } else {
            "match"
        };
        // An allowlisted record is logged with its entry ids (its
        // hits are counted from the record, as for the others); its bodies are cut to
        // `ALLOWLISTED_BODY` bytes, since its diff entries carry the values.
        let record = match class {
            "diff" | "legacy-cmd" | "known-gap" | "allowlisted" => {
                let mut entries = match class {
                    "known-gap" | "allowlisted" => all,
                    _ => other,
                };
                if class == "diff" || class == "legacy-cmd" {
                    entries.extend(legacy_entries);
                    entries.extend(known.known.iter().cloned());
                }
                Some(self.record(
                    req,
                    ta,
                    b_name,
                    Some(pa),
                    b_status,
                    b_body,
                    entries,
                    class,
                    &ids,
                    curl_b,
                    note,
                ))
                .map(|mut r| {
                    r.known_gap = (!known.known_ids.is_empty()).then(|| known.known_ids.join(","));
                    if class == "allowlisted" {
                        r.a_body_trimmed =
                            crate::report::trim_escaped(&r.a_body_trimmed, ALLOWLISTED_BODY);
                        r.b_body_trimmed =
                            crate::report::trim_escaped(&r.b_body_trimmed, ALLOWLISTED_BODY);
                    }
                    r
                })
            }
            _ => None,
        };
        Outcome {
            allowlist_ids: ids,
            class: class.to_string(),
            record,
        }
    }

    fn a_error(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: Option<&Paged>,
        msg: &str,
    ) -> Outcome {
        // chainweb-data's own answer to a negative `limit` (its Postgres rejects `LIMIT -1`),
        // which ours copies on purpose: allowlisted when the allowlist carries the entry,
        // else still ours' error.
        let stock_500 = pa
            .filter(|pa| is_stock_negative_limit_500(req, pa))
            .and_then(|pa| {
                let (path, text) = (STOCK_NEGATIVE_LIMIT_PATH, STOCK_FAULT_TEXT);
                self.a_refusal_hit(req, ta, b_name, pa, path, text, msg)
            });
        if let Some(o) = stock_500 {
            return o;
        }
        let rec = self.record(
            req,
            ta,
            b_name,
            pa,
            None,
            String::new(),
            Vec::new(),
            "a-error",
            &[],
            String::new(),
            Some(msg.to_string()),
        );
        Outcome {
            allowlist_ids: Vec::new(),
            class: "a-error".into(),
            record: Some(rec),
        }
    }

    /// Ours' answer `pa`, an error it gives on purpose with the body `text`, as the
    /// allowlisted hit `path`; `None` when the allowlist does not carry its entry.
    #[allow(clippy::too_many_arguments)]
    fn a_refusal_hit(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: &Paged,
        path: &str,
        text: &str,
        msg: &str,
    ) -> Option<Outcome> {
        let hit = DiffEntry {
            path: path.into(),
            kind: DiffKind::Changed,
            a: Some(Value::String(text.into())),
            b: None,
        };
        let (unexplained, ids) = self.allow.classify_request(
            &req.route,
            &req.path_and_query,
            &[],
            std::slice::from_ref(&hit),
        );
        if !unexplained.is_empty() || ids.is_empty() {
            return None;
        }
        let rec = self.record(
            req,
            ta,
            b_name,
            Some(pa),
            None,
            String::new(),
            vec![hit],
            "allowlisted",
            &ids,
            String::new(),
            Some(msg.to_string()),
        );
        Some(Outcome {
            allowlist_ids: ids,
            class: "allowlisted".into(),
            record: Some(rec),
        })
    }

    /// Ours' search gate refused the replayed search ([`is_search_gate_refusal`]): class
    /// [`crate::graphql::A_SEARCH_BUSY`], not compared and not `a-error`.
    fn a_search_busy(&self, req: &Request, ta: &Target, b_name: &str, pa: &Paged) -> Outcome {
        let class = crate::graphql::A_SEARCH_BUSY;
        let note = format!(
            "ours' search gate refused this client (HTTP {}): not compared",
            pa.pages[0].status
        );
        let rec = self.record(
            req,
            ta,
            b_name,
            Some(pa),
            None,
            String::new(),
            Vec::new(),
            class,
            &[],
            String::new(),
            Some(note),
        );
        Outcome {
            allowlist_ids: Vec::new(),
            class: class.into(),
            record: Some(rec),
        }
    }

    fn b_error(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: Option<&Paged>,
        msg: &str,
        curl_b: String,
    ) -> Outcome {
        let rec = self.record(
            req,
            ta,
            b_name,
            pa,
            None,
            String::new(),
            Vec::new(),
            "b-error",
            &[],
            curl_b,
            Some(msg.to_string()),
        );
        Outcome {
            allowlist_ids: Vec::new(),
            class: "b-error".into(),
            record: Some(rec),
        }
    }

    fn simple(class: &str) -> Outcome {
        Outcome {
            allowlist_ids: Vec::new(),
            class: class.into(),
            record: None,
        }
    }

    /// The balances pair: A is `/api/v1/accounts/{a}/balances?token&chain`
    /// on kda-indexer native, B is `({token}.details (read-msg "a"))` on the node's `/local`
    /// (the same read `kdx_node::local` makes). Balances compare as decimal values, guards as
    /// JSON. A difference on a row that is `stale`, or whose `as_of_height` is more than 2 below
    /// the node's read height, is retried once after 60 s and then reported as `skew`.
    async fn balances_vs_local(&self, req: &Request, ta: &Target) -> Outcome {
        let Ok(u) = url::Url::parse(&format!("http://h{}", req.path_and_query)) else {
            return Self::simple("bad-request");
        };
        let account = u
            .path_segments()
            .and_then(|mut s| s.nth(3).map(str::to_owned))
            .map(|a| percent_decode(&a))
            .unwrap_or_default();
        let q: std::collections::HashMap<String, String> = u
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let (Some(token), Some(Ok(chain))) =
            (q.get("token"), q.get("chain").map(|c| c.parse::<u8>()))
        else {
            return Self::simple("bad-request");
        };
        let local = kdx_node::LocalClient::new(
            self.node.clone(),
            kdx_node::LocalOpts {
                rps: self.cfg.node_max_rps.max(1),
                concurrency: 1,
            },
        );
        let mut attempt = 0;
        loop {
            attempt += 1;
            let pa = match self.fetch_a(req, ta).await {
                Ok(p) => p,
                Err(e) => return self.a_error(req, ta, "node_local", None, &format!("{e:#}")),
            };
            if pa.pages[0].status >= 500 {
                return self.a_error(req, ta, "node_local", Some(&pa), "5xx");
            }
            let rows = pa
                .items
                .get("items")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let row = rows.iter().find(|r| {
                r.get("module").and_then(Value::as_str) == Some(token.as_str())
                    && r.get("chain").and_then(Value::as_u64) == Some(u64::from(chain))
            });
            let b = local.details(chain, token, &account).await;
            let b_text = match &b {
                Ok(kdx_node::Local::Found { value, height, .. }) => {
                    format!("{{\"balance\":{:?},\"height\":{height}}}", value.balance)
                }
                Ok(kdx_node::Local::Absent) => "absent".to_string(),
                // Pact failures and node errors give no answer to compare (a token module
                // without `details`): not a diff.
                Err(e) => {
                    return self.b_error(
                        req,
                        ta,
                        "node_local",
                        Some(&pa),
                        &format!("{e}"),
                        String::new(),
                    )
                }
            };
            let (diff, uncertain) = match &b {
                Ok(l) => balance_diff(row, l, &|h| self.graph.chains_at(h).len()),
                Err(_) => (Vec::new(), false),
            };
            if diff.is_empty() {
                return Self::simple("match");
            }
            if uncertain && attempt == 1 {
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
            if uncertain {
                let rec = self.record(
                    req,
                    ta,
                    "node_local",
                    Some(&pa),
                    None,
                    b_text,
                    diff,
                    "skew",
                    &[],
                    String::new(),
                    Some("balance differs from /local past the skew allowance".into()),
                );
                return Outcome {
                    allowlist_ids: Vec::new(),
                    class: "skew".into(),
                    record: Some(rec),
                };
            }
            return self.finish(
                req,
                ta,
                "node_local",
                &pa,
                None,
                b_text,
                diff,
                false,
                String::new(),
                None,
            );
        }
    }

    /// A against the node oracle.
    async fn vs_node(&self, req: &Request, ta: &Target) -> Outcome {
        let pa = match self.fetch_a(req, ta).await {
            Ok(p) => p,
            Err(e) => return self.a_error(req, ta, "node", None, &format!("{e:#}")),
        };
        let sa = pa.pages[0].status;
        if is_search_gate_refusal(req, &pa) {
            return self.a_search_busy(req, ta, "node", &pa);
        }
        if ta.kind == crate::config::TargetKind::KdaIndexerCompat
            && search_cap::is_cap_refusal(req, &pa)
        {
            return self.search_cap_refused(req, ta, "node", &pa, None).await;
        }
        if sa >= 500 {
            return self.a_error(req, ta, "node", Some(&pa), &format!("status {sa}"));
        }
        let mut va = pa.items.clone();
        normalize(&req.route, &mut va);
        match &req.oracle {
            // The rows of ours' list routes, every request of them (`node_rows`); a stock A
            // has no row check here.
            None if node_rows::rows_route(req.route)
                && ta.kind == crate::config::TargetKind::KdaIndexerCompat =>
            {
                self.rows_vs_node(req, ta, &pa).await
            }
            None => Self::simple("no-oracle"),
            Some(OracleRef::Poll { chain, request_key }) => {
                self.poll_compare(req, ta, &pa, *chain, request_key).await
            }
            Some(OracleRef::Header {
                chain,
                height,
                hash,
            }) => {
                self.header_compare(req, ta, &pa, *chain, *height, hash)
                    .await
            }
        }
    }

    /// `rk` is validated as base64url by the caller; everything is shell-quoted anyway.
    fn node_curl_poll(&self, chain: u8, rk: &str) -> String {
        let body = serde_json::json!({ "requestKeys": [rk] }).to_string();
        format!(
            "curl -s -X POST -H 'content-type: application/json' -d {} {}",
            sh_quote(&body),
            sh_url(
                "B",
                &format!(
                    "/chainweb/0.0/{}/chain/{chain}/pact/api/v1/poll",
                    self.cfg.network
                )
            )
        )
    }

    async fn poll_compare(
        &self,
        req: &Request,
        ta: &Target,
        pa: &Paged,
        chain: u8,
        rk: &str,
    ) -> Outcome {
        let a_body = &pa.items;
        let a_first = match a_body {
            Value::Array(xs) => xs.first().cloned(),
            Value::Object(_) => Some(a_body.clone()),
            _ => None,
        };
        if !crate::gen::is_request_key(rk) {
            // Not a request key (seen live from clients: `requestkey=<coinbase>`): the node has
            // no `/poll` answer for it. Where ours rejects it, a 4xx with no row (chainweb-data's
            // own answer is compared in the chainweb-data pair, status included), the outcome
            // is the visible hit `/~not-a-request-key` (allowlist id `not-a-request-key`).
            // Ours serving a row, a 2xx or a 3xx for it stays `bad-request-key`
            // (unexplained), and so does a value that percent-decodes to a request key (a
            // client's `%2D` for `-`): ours rejecting a real key is not this class.
            if crate::gen::is_request_key(&percent_decode(rk)) {
                return Self::simple("bad-request-key");
            }
            let sa = pa.pages[0].status;
            let rows = match a_body {
                Value::Array(xs) => !xs.is_empty(),
                Value::Object(m) => m.contains_key("requestKey") || m.contains_key("result"),
                _ => false,
            };
            if !(400..500).contains(&sa) || rows {
                return Self::simple("bad-request-key");
            }
            let d = vec![DiffEntry {
                path: NOT_A_REQUEST_KEY_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!(sa)),
                b: None,
            }];
            return self.finish(
                req,
                ta,
                "node",
                pa,
                None,
                String::new(),
                d,
                false,
                String::new(),
                Some("not a request key: the node is not asked".into()),
            );
        }
        let chain = if chain == CHAIN_FROM_A {
            match a_first
                .as_ref()
                .and_then(|v| v.get("chain"))
                .and_then(Value::as_u64)
            {
                Some(c) => c as u8,
                None => return Self::simple("no-oracle"),
            }
        } else {
            chain
        };
        let curl_b = self.node_curl_poll(chain, rk);
        let route = req.route.as_str();
        self.count_request(route, "node", 1);
        let poll = match self.node.poll(chain, &[rk.to_string()]).await {
            Ok(m) => m,
            Err(e) => return self.b_error(req, ta, "node", Some(pa), &format!("{e:#}"), curl_b),
        };
        let a_found = pa.pages[0].status == 200 && a_first.is_some();
        let Some(entry) = poll.get(rk).cloned() else {
            if !a_found {
                return Self::simple("match");
            }
            let d = vec![DiffEntry {
                path: "/".into(),
                kind: DiffKind::Extra,
                a: a_first,
                b: None,
            }];
            return self.finish(
                req,
                ta,
                "node",
                pa,
                Some(200),
                "{}".into(),
                d,
                false,
                curl_b,
                Some("node /poll does not know this request key".into()),
            );
        };
        // No height in the poll answer: nothing to anchor the oracle to (never default to 0).
        let Some(height) = entry
            .pointer("/metaData/blockHeight")
            .and_then(Value::as_u64)
        else {
            return Self::simple("no-oracle");
        };
        if height > self.tips.min_tip() {
            return Self::simple("out-of-range");
        }
        self.count_request(route, "node", 2);
        let header = match canonical_header(&self.node, &self.tips, chain, height).await {
            Ok(Some(h)) => h,
            Ok(None) => {
                return self.b_error(req, ta, "node", Some(pa), "no canonical header", curl_b)
            }
            Err(e) => return self.b_error(req, ta, "node", Some(pa), &format!("{e:#}"), curl_b),
        };
        // /poll reports the block the node saw the tx in; if that is not the canonical header
        // at the height any more, the tx was reorged.
        let poll_hash = entry.pointer("/metaData/blockHash").and_then(Value::as_str);
        let canon_hash = header.get("hash").and_then(Value::as_str);
        if poll_hash.is_some() && poll_hash != canon_hash {
            let rec = self.record(
                req,
                ta,
                "node",
                Some(pa),
                Some(200),
                header.to_string(),
                Vec::new(),
                "reorg",
                &[],
                curl_b,
                Some(format!(
                    "poll blockHash {} is not the canonical block {} at height {height}",
                    poll_hash.unwrap_or_default(),
                    canon_hash.unwrap_or_default()
                )),
            );
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "reorg".into(),
                record: Some(rec),
            };
        }
        let tx = match self.payload_tx(chain, &header, rk).await {
            Ok(t) => t,
            Err(e) => return self.b_error(req, ta, "node", Some(pa), &format!("{e:#}"), curl_b),
        };
        let mut vb = oracle::from_poll(&entry, &header, tx.as_ref());
        let block_hash = vb.get("blockHash").cloned().unwrap_or(Value::Null);
        // A side: the canonical row (for /txs/txs, other rows go under /orphans; copies of a
        // genesis tx in other chains' genesis blocks are not orphans).
        let mut va = match (&req.route, a_body) {
            (RouteKind::Txs, Value::Array(rows)) => {
                let (canon, orphans): (Vec<&Value>, Vec<&Value>) = rows
                    .iter()
                    .filter(|r| !self.genesis_copy(r, chain))
                    .partition(|r| r.get("blockHash") == Some(&block_hash));
                let mut v = canon
                    .first()
                    .map(|r| oracle::project_tx_detail(r))
                    .unwrap_or(Value::Null);
                if !orphans.is_empty() {
                    if let Value::Object(m) = &mut v {
                        m.insert(
                            "orphans".into(),
                            Value::Array(
                                orphans.iter().map(|r| oracle::project_block(r)).collect(),
                            ),
                        );
                    }
                }
                v
            }
            (_, Value::Object(_)) => oracle::project_tx_detail(a_body),
            _ => Value::Null,
        };
        // The result, events, continuation, gas, logs and txId are the Merkle-bound payload
        // output's when it reads (`bound`), else `/poll`'s re-rendering
        // ([`oracle::from_poll`]).
        let bound = oracle::bound_output(&entry, tx.as_ref()).is_some();
        // Ours' events and continuation are compared exactly, `refSpec` order included,
        // against the payload's (the set rule of `normalize` stays for stock, whose order is a
        // stock-compat matter).
        let compat = ta.kind == crate::config::TargetKind::KdaIndexerCompat;
        let exact = compat && !va.is_null();
        let exact_pairs: Vec<(&str, Value, Value)> = ["events", "continuation"]
            .into_iter()
            .map(|k| {
                (
                    k,
                    crate::normalize::exact_field(&va, k),
                    crate::normalize::exact_field(&vb, k),
                )
            })
            .collect();
        normalize(&req.route, &mut va);
        normalize(&req.route, &mut vb);
        let mut d = if va.is_null() {
            // A does not have the tx (or only orphan rows). A genesis tx whose request key A
            // stores on several chains is a 404 on /txs/tx, as in chainweb-data: checked
            // on A's /txs/txs, it gets its own path so the allowlist can name it.
            let genesis = height == 0 || !self.graph.chains_at(height - 1).contains(&chain);
            let multi = genesis
                && req.route == RouteKind::Tx
                && self.a_genesis_multi(req, ta, rk, chain, &block_hash).await;
            vec![DiffEntry {
                path: if multi {
                    GENESIS_MULTI_PATH.into()
                } else {
                    "/".into()
                },
                kind: DiffKind::Missing,
                a: None,
                b: Some(vb.clone()),
            }]
        } else {
            diff_route(&req.route, &va, &vb)
        };
        // Differences only `/poll`'s rendering can make, when the payload output does not
        // read: never a node-diff, never a match (`node-unprovable`).
        let mut unprovable = Vec::new();
        for (k, xa, xb) in exact_pairs {
            let top = format!("/{k}");
            let already = d
                .iter()
                .any(|e| e.path == top || e.path.starts_with(&format!("{top}/")));
            if !exact || xa == xb || already {
                continue;
            }
            let e = DiffEntry {
                path: top,
                kind: DiffKind::Changed,
                a: Some(xa),
                b: Some(xb),
            };
            if bound {
                d.push(e);
            } else {
                // `/poll` sorts a `refSpec`: an order the node does not show.
                unprovable.push(e);
            }
        }
        if !bound && !va.is_null() {
            // `/poll` cuts an older tx's result down (a guard without `refInfo`, a failure's
            // `callStack: []` and `info`); its status is never re-rendered. Only those
            // differences are unprovable; any other under `/result` stays a node-diff.
            let status = d
                .iter()
                .any(|e| e.path == "/result" || e.path == "/result/status");
            if !status {
                let (u, rest): (Vec<_>, Vec<_>) = d.into_iter().partition(poll_result_rendering);
                unprovable.extend(u);
                d = rest;
            }
        }
        let legacy = !va.is_null() && tx.as_ref().is_some_and(|t| !oracle::cmd_hashes(t));
        let note = match (&tx, legacy) {
            (Some(t), true) => {
                let a_row = match (&req.route, a_body) {
                    (RouteKind::Txs, Value::Array(rows)) => rows
                        .iter()
                        .find(|r| r.get("blockHash") == Some(&block_hash))
                        .cloned(),
                    (_, Value::Object(_)) => Some(a_body.clone()),
                    _ => None,
                };
                a_row.map(|row| {
                    let (rebuilt, template) = oracle::rehash_from_a(t, &row);
                    format!(
                        "legacy cmd: node-served cmd does not hash to the request key; cmd rebuilt from A's fields hashes={rebuilt}; node cmd reserialises to its own text={template}"
                    )
                })
            }
            _ => None,
        };
        let b_body = serde_json::to_string(&entry).unwrap_or_default();
        // Against the bound payload output, the entries marked `not_on_bound_node` do not
        // apply to ours: their reason (the node's cut-down rendering) is not this side.
        let o = self.finish_on(
            req,
            ta,
            "node",
            pa,
            Some(200),
            b_body.clone(),
            d,
            legacy,
            curl_b.clone(),
            note,
            bound && compat,
        );
        if unprovable.is_empty() || matches!(o.class.as_str(), "diff" | "known-gap") {
            return o;
        }
        let why = "the block payload's outputs do not read or are not committed to by the header: these differences could come from /poll's re-rendering alone";
        let rec = self.record(
            req,
            ta,
            "node",
            Some(pa),
            Some(200),
            b_body,
            unprovable,
            node_rows::NODE_UNPROVABLE,
            &[],
            curl_b,
            Some(why.into()),
        );
        Outcome {
            allowlist_ids: Vec::new(),
            class: node_rows::NODE_UNPROVABLE.into(),
            record: Some(rec),
        }
    }

    async fn payload_tx(
        &self,
        chain: u8,
        header: &Value,
        rk: &str,
    ) -> anyhow::Result<Option<kdx_decode::DecodedTx>> {
        let ph = header
            .get("payloadHash")
            .and_then(Value::as_str)
            .context("header without payloadHash")?;
        let payload = self.node.payload_with_outputs(chain, ph).await?;
        let b = crate::gen::random::decode_checked(header, &payload)?;
        // The outputs are read only when the header commits to them; else the tx keeps its
        // command (the projection's command fields, each `cmd` bound to its request key) and
        // its output is `null`, which [`oracle::from_poll`] does not read.
        let bound = crate::gen::random::outputs_committed(&b);
        if let Err(e) = &bound {
            tracing::debug!(error = %format!("{e:#}"), rk, "payload outputs not committed");
        }
        Ok(b.txs
            .into_iter()
            .find(|t| t.hash.to_b64url() == rk)
            .map(|mut t| {
                if bound.is_err() {
                    t.output = Value::Null;
                }
                t
            }))
    }

    /// The tx `rk` of the block whose header `hd` is (the canonical one, read by the caller),
    /// decoded from its `payloadWithOutputs`, its outputs recomputed up to the header's payload
    /// hash ([`crate::gen::random::payload_tx_committed`]), the read through the compare's node read cap, the
    /// run's node budget and the client's limiter (`st`, [`Ctx::h7_payload`]).
    pub(crate) async fn node_payload_tx(
        &self,
        chain: u8,
        hd: &Value,
        rk: &str,
        st: &mut crate::graphql_window::Reads,
    ) -> Result<kdx_decode::DecodedTx, String> {
        let ph = hd
            .get("payloadHash")
            .and_then(Value::as_str)
            .ok_or("the header has no payloadHash")?;
        let payload = self.h7_payload(chain, ph, st).await.map_err(|e| {
            let h = hd.get("height").unwrap_or(&Value::Null);
            format!(
                "{}payload at chain {chain} height {h}: {e}",
                orphan_rows::NODE_READ
            )
        })?;
        crate::gen::random::payload_tx_committed(hd, &payload, rk)
    }

    /// Ours' `/v1/txs` rows `rows`, each proven on the node field by field
    /// ([`orphan_rows::v1tx_row_proof`]): its `/poll` entry, the canonical header at its
    /// (chain, height) and the signed command of that block's payload, and on the page of
    /// `account` (the request's namespace or coin). Reads go through one compare's caps.
    async fn v1txs_rows_on_node(&self, req: &Request, rows: &[Value], account: &str) -> bool {
        let ns = crate::via_cwd::parse(&req.path_and_query).namespace;
        let mut cache = CanonCache::default();
        let mut checks = 0usize;
        for r in rows {
            if let Err(why) = self
                .v1tx_row_on_node(r, account, &ns, &mut cache, &mut checks)
                .await
            {
                tracing::debug!(%why, "a /v1/txs row only ours lists is not proven on the node");
                return false;
            }
        }
        true
    }

    async fn v1tx_row_on_node(
        &self,
        r: &Value,
        account: &str,
        ns: &str,
        cache: &mut CanonCache,
        checks: &mut usize,
    ) -> Result<(), String> {
        let rk = r
            .get("requestKey")
            .and_then(Value::as_str)
            .ok_or("ours' row has no request key")?;
        let (Some(c), Some(h)) = (row_chain(r), row_height(r)) else {
            return Err(format!("ours' row {rk} has no chain or height"));
        };
        let p = self
            .h7_poll(c, rk, &mut cache.st)
            .await?
            .ok_or_else(|| format!("the node's /poll does not know {rk}"))?;
        let hd = self
            .canon_header(cache, checks, c, h)
            .await
            .flatten()
            .ok_or_else(|| format!("no canonical header at chain {c} height {h}"))?;
        let tx = self.node_payload_tx(c, &hd, rk, &mut cache.st).await?;
        orphan_rows::v1tx_row_proof(r, &p, &hd, &tx, account, ns)
    }

    /// chainweb-data's `/txs/tx` for `row`'s request key is in the same block and has an
    /// event whose params name `account`.
    async fn cwd_names_account(&self, req: &Request, row: &Value, account: &str) -> bool {
        let Some(cwd) = self
            .targets
            .values()
            .find(|t| t.kind == crate::config::TargetKind::ChainwebData)
        else {
            return false;
        };
        let Some(rk) = row.get("requestKey").and_then(Value::as_str) else {
            return false;
        };
        self.count_request(req.route.as_str(), &cwd.name, 1);
        let Ok(page) = cwd.get(&format!("/txs/tx?requestkey={rk}")).await else {
            return false;
        };
        let Some(tx) = page.json().filter(|_| page.status == 200) else {
            return false;
        };
        if tx.get("blockHash") != row.get("blockHash") {
            return false;
        }
        tx.get("events")
            .and_then(Value::as_array)
            .is_some_and(|evs| {
                evs.iter().any(|e| {
                    e.get("params")
                        .and_then(Value::as_array)
                        .is_some_and(|p| p.iter().any(|x| x.as_str() == Some(account)))
                })
            })
    }

    /// Whether the node's `/poll` puts every row's request key in the row's block, with an
    /// event whose params name `account`. Coinbase rows are not confirmed.
    ///
    /// An account row (`cwd-missing-node`) must also be proven field by field on that same
    /// `/poll` entry, with no other read ([`orphan_rows::account_row_on_poll`]: height,
    /// `blockTime`, and the TRANSFER at its `idx` with its accounts and exact amount), so a
    /// row ours carried over from an orphaned block never passes on its block alone. A
    /// `/v1/txs` row (`kdatxs-missing-node`, `kdatxs-gap`) is proven whole on the node
    /// instead ([`Self::v1txs_rows_on_node`]: `/poll`, the canonical header and the signed
    /// command; continuations refuse). Any other route refuses.
    async fn node_confirms(&self, req: &Request, rows: &[Value], account: &str) -> bool {
        match req.route {
            RouteKind::Account => {}
            RouteKind::V1Txs => return self.v1txs_rows_on_node(req, rows, account).await,
            _ => return false,
        }
        let mut by_chain: HashMap<u8, Vec<(String, String, &Value)>> = HashMap::new();
        for r in rows {
            let s = |k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
            let (Some(rk), Some(bh), Some(c)) = (
                s("requestKey"),
                s("blockHash"),
                r.get("chain").and_then(Value::as_u64),
            ) else {
                return false;
            };
            if rk == "<coinbase>" {
                return false;
            }
            let Ok(c) = u8::try_from(c) else {
                return false;
            };
            by_chain.entry(c).or_default().push((rk, bh, r));
        }
        for (c, keys) in by_chain {
            for chunk in keys.chunks(NODE_POLL_CHUNK) {
                // One read of the run's budget (the referee's --max-reads).
                if !self.gql.take_node_read() {
                    return false;
                }
                let rks: Vec<String> = chunk.iter().map(|(rk, _, _)| rk.clone()).collect();
                self.count_request(req.route.as_str(), "node", 1);
                let Ok(res) = self.node.poll(c, &rks).await else {
                    return false;
                };
                for (rk, bh, row) in chunk {
                    let Some(v) = res.get(rk) else {
                        return false;
                    };
                    let in_block = v.pointer("/metaData/blockHash").and_then(Value::as_str)
                        == Some(bh.as_str());
                    let names = v
                        .get("events")
                        .and_then(Value::as_array)
                        .is_some_and(|evs| {
                            evs.iter().any(|e| {
                                e.get("params")
                                    .and_then(Value::as_array)
                                    .is_some_and(|p| p.iter().any(|x| x.as_str() == Some(account)))
                            })
                        });
                    if !(in_block && names) {
                        return false;
                    }
                    if !account_row_is_queried(req, row, account)
                        || orphan_rows::account_row_on_poll(row, v).is_err()
                    {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Whether chainweb-data's own `/txs/tx` for the row's request key, in the row's block,
    /// carries the row's `{token}.TRANSFER` event from `fromAccount` to `toAccount`. A label
    /// only: it proves no field of ours' row, so its caller also asks [`Self::node_confirms`].
    async fn cwd_has_transfer(&self, req: &Request, tb: &Target, row: &Value) -> bool {
        if tb.kind != crate::config::TargetKind::ChainwebData {
            return false;
        }
        let s = |k: &str| row.get(k).and_then(Value::as_str);
        let (Some(rk), Some(token)) = (s("requestKey"), s("token")) else {
            return false;
        };
        if rk == "<coinbase>" {
            return false;
        }
        self.count_request(req.route.as_str(), &tb.name, 1);
        let Ok(page) = tb.get(&format!("/txs/tx?requestkey={rk}")).await else {
            return false;
        };
        let Some(tx) = page.json().filter(|_| page.status == 200) else {
            return false;
        };
        if tx.get("blockHash") != row.get("blockHash") {
            return false;
        }
        let name = format!("{token}.TRANSFER");
        let accts = |v: Option<&Value>| match v {
            Some(Value::String(a)) => a.clone(),
            _ => String::new(),
        };
        tx.get("events")
            .and_then(Value::as_array)
            .is_some_and(|evs| {
                evs.iter().any(|e| {
                    let p = e.get("params").and_then(Value::as_array);
                    e.get("name").and_then(Value::as_str) == Some(name.as_str())
                        && p.is_some_and(|p| {
                            accts(p.first()) == accts(row.get("fromAccount"))
                                && accts(p.get(1)) == accts(row.get("toAccount"))
                        })
                })
            })
    }

    /// chainweb-data's tip: the max height on its `/txs/recent`, read at most once a minute.
    async fn oracle_tip(&self, tb: &Target) -> Option<u64> {
        if let Some((t, h)) = self.oracle_tips.lock().expect("tips").get(&tb.name) {
            if t.elapsed() < ORACLE_TIP_TTL {
                return Some(*h);
            }
        }
        self.count_request("oracle-tip", &tb.name, 1);
        let cap = tb.get("/txs/recent").await.ok()?;
        if cap.status != 200 {
            return None;
        }
        let h = cap
            .json()?
            .as_array()?
            .iter()
            .filter_map(row_height)
            .max()?;
        self.oracle_tips
            .lock()
            .expect("tips")
            .insert(tb.name.clone(), (std::time::Instant::now(), h));
        Some(h)
    }

    /// [`Self::oracle_orphans_rows`] without the field proofs (the GraphQL duplicate rule,
    /// whose `va` holds only the keys and is dropped): ours' rows are never touched.
    pub(crate) async fn oracle_orphans(&self, va: &mut Value, vb: &mut Value) -> Vec<Value> {
        self.oracle_orphans_in(None, va, vb).await
    }

    /// Moves stock rows of orphaned blocks out of `vb` (the two arms below, each on the node's
    /// canonical block read on a fresh cut's branch). Ours' rows whose only stock copies were
    /// moved stay in the compare unless every field of theirs is proven on the node against
    /// those copies ([`Ctx::orphan_pair_proof`], `run/orphan_rows.rs`): then ours' rows leave
    /// `va`; else stock's copies go back to `vb` where they were, and the difference stays.
    /// Returns the moved stock rows.
    /// `path`: the request's path and query (its account and namespace).
    pub(crate) async fn oracle_orphans_rows(
        &self,
        route: &RouteKind,
        path: &str,
        va: &mut Value,
        vb: &mut Value,
    ) -> Vec<Value> {
        self.oracle_orphans_in(Some((route, path)), va, vb).await
    }

    async fn oracle_orphans_in(
        &self,
        route: Option<(&RouteKind, &str)>,
        va: &mut Value,
        vb: &mut Value,
    ) -> Vec<Value> {
        let (Value::Array(xa), Value::Array(xb)) = (&mut *va, &mut *vb) else {
            return Vec::new();
        };
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let route_name = route.map_or("graphql", |(r, _)| r.as_str());
        let mut a_block: HashMap<String, (String, u8, u64)> = HashMap::new();
        // A's block per (chain, height): oracle rows at an A height in another block (coinbase
        // rows carry no request key to match) are orphan candidates too.
        let mut a_at: HashMap<(u8, u64), String> = HashMap::new();
        for r in xa.iter() {
            if let (Some(rk), Some(bh), Some(c), Some(h)) = (
                s(r, "requestKey"),
                s(r, "blockHash"),
                r.get("chain").and_then(Value::as_u64),
                r.get("height").and_then(Value::as_u64),
            ) {
                a_at.insert((c as u8, h), bh.clone());
                if rk != "<coinbase>" {
                    a_block.insert(rk, (bh, c as u8, h));
                }
            }
        }
        // Canonical hash per (chain, height), shared by both rules; at most ORPHAN_CHECKS
        // lookups per compare.
        let mut canon_at = CanonCache::default();
        let mut checks = 0usize;
        // Stock rows shown to be orphans, by index (moved out at the end, in order).
        let mut orphan = vec![false; xb.len()];
        for i in 0..xb.len() {
            let r = &xb[i];
            let at = (
                r.get("chain").and_then(Value::as_u64).map(|c| c as u8),
                r.get("height").and_then(Value::as_u64),
            );
            let hit = match (s(r, "requestKey"), s(r, "blockHash")) {
                (Some(rk), Some(bh)) => a_block
                    .get(&rk)
                    .filter(|(abh, _, _)| *abh != bh)
                    .cloned()
                    .or_else(|| match at {
                        (Some(c), Some(h)) => a_at
                            .get(&(c, h))
                            .filter(|abh| **abh != bh)
                            .map(|abh| (abh.clone(), c, h)),
                        _ => None,
                    }),
                _ => None,
            };
            let Some((abh, c, h)) = hit else {
                continue;
            };
            let canon = self.canon_cached(&mut canon_at, &mut checks, c, h).await;
            orphan_rows::canon_none_warn(&canon, route_name, c, h);
            orphan[i] = canon.is_some_and(|ch| ch == Some(abh));
            // An account's page (/txs/account, /v1/txs) where ours lists no row of this tx but
            // another row at (c, h): the canonical block may still hold this tx touching the
            // account, a row ours lacks. Stock's orphan copy stays unless the canonical
            // payload shows no such tx, as in the second arm below.
            if let (true, Some((route, path)), Some(rk)) = (orphan[i], route, s(r, "requestKey")) {
                if rk != "<coinbase>"
                    && !a_block.contains_key(&rk)
                    && matches!(route, RouteKind::Account | RouteKind::V1Txs)
                {
                    let account = path_account(route, path);
                    orphan[i] = !self
                        .canon_block_may_list(
                            &mut canon_at,
                            &mut checks,
                            c,
                            h,
                            &rk,
                            &account,
                            route_name,
                        )
                        .await;
                }
            }
        }
        // B rows (coinbase or not) at a (chain, height) where A lists no row: an orphan when
        // the node's canonical block there is another one (seen live: 99cb7008...?chain=1,
        // chainweb-data coinbase row in T6y_F81b at chain 1 height 7392440, canonical
        // 3J36InYO, whose coinbase went to another miner; k:b649fd12...?token=coin, a failed
        // tx's gas TRANSFER in ytgyQjrM at chain 0 height 6894865, canonical TDOizl_M, request
        // key unknown to the node's /poll on every chain).
        for j in 0..xb.len() {
            if orphan[j] {
                continue;
            }
            let r = &xb[j];
            let (Some(c), Some(h), Some(bh)) = (
                r.get("chain").and_then(Value::as_u64).map(|c| c as u8),
                r.get("height").and_then(Value::as_u64),
                s(r, "blockHash"),
            ) else {
                continue;
            };
            if a_at.contains_key(&(c, h)) {
                continue;
            }
            let canon = self.canon_cached(&mut canon_at, &mut checks, c, h).await;
            orphan_rows::canon_none_warn(&canon, route_name, c, h);
            let canon_hash = canon.flatten();
            orphan[j] = canon_hash.is_some_and(|ch| ch != bh);
            // An account's page (/txs/account, /v1/txs): ours lists nothing at (c, h), so a
            // tx the canonical block there holds, touching the account, is a row ours lacks.
            // Stock's orphan copy of it stays in the compare unless the canonical payload
            // shows no such tx ([`Ctx::canon_block_may_list`]).
            if let (true, Some((route, path)), Some(rk)) = (orphan[j], route, s(r, "requestKey")) {
                if rk != "<coinbase>" && matches!(route, RouteKind::Account | RouteKind::V1Txs) {
                    let account = path_account(route, path);
                    orphan[j] = !self
                        .canon_block_may_list(
                            &mut canon_at,
                            &mut checks,
                            c,
                            h,
                            &rk,
                            &account,
                            route_name,
                        )
                        .await;
                }
            }
        }
        // Ours' rows whose only stock copies are orphans: proven field by field on the node
        // against those copies, or the copies stay (module notes of `run/orphan_rows.rs`).
        if let Some((route, path)) = route {
            let mut rks: Vec<String> = Vec::new();
            for (i, r) in xb.iter().enumerate() {
                if let Some(rk) = s(r, "requestKey") {
                    if orphan[i] && !rks.contains(&rk) {
                        rks.push(rk);
                    }
                }
            }
            let mut budget = orphan_rows::ORPHAN_PAIR_ROWS;
            let mut proven: Vec<String> = Vec::new();
            for rk in rks {
                let mine = |r: &Value| s(r, "requestKey").as_deref() == Some(rk.as_str());
                let ours: Vec<&Value> = xa.iter().filter(|r| mine(r)).collect();
                let still = xb.iter().enumerate().any(|(i, r)| !orphan[i] && mine(r));
                if ours.is_empty() || still {
                    continue;
                }
                let copies: Vec<&Value> = xb
                    .iter()
                    .enumerate()
                    .filter(|(i, r)| orphan[*i] && mine(r))
                    .map(|(_, r)| r)
                    .collect();
                let proof = self
                    .orphan_pair_proof(
                        route,
                        path,
                        &rk,
                        &ours,
                        &copies,
                        &mut canon_at,
                        &mut checks,
                        &mut budget,
                    )
                    .await;
                match proof {
                    Ok(()) => proven.push(rk),
                    Err(why) => {
                        orphan_rows::log_refusal("oracle-orphan-rows", route_name, &rk, &why);
                        for (i, r) in xb.iter().enumerate() {
                            if mine(r) {
                                orphan[i] = false;
                            }
                        }
                    }
                }
            }
            xa.retain(|r| !s(r, "requestKey").is_some_and(|rk| proven.contains(&rk)));
        }
        let mut moved = Vec::new();
        let mut keep = Vec::with_capacity(xb.len());
        for (r, o) in xb.drain(..).zip(orphan) {
            if o {
                moved.push(r);
            } else {
                keep.push(r);
            }
        }
        *xb = keep;
        moved
    }

    /// The node's canonical block hash at `(c, h)`: from `cache`, from the cache shared by all
    /// compares (heights at least CANON_CACHE_DEPTH below the chain's cut, past any reorg),
    /// or one lookup while fewer than ORPHAN_CHECKS were made. A lookup reads the canonical
    /// header on the branch of the node's cut read fresh for this cache (`header/branch` with
    /// that cut's hash as `upper`, [`Ctx::h7_canonical`]; never the plain header range, which
    /// also returns orphans, and never the run's cut, which a reorg since it was read can
    /// leave naming an orphan). The cut is read once per cache and never re-read, so every
    /// answer of one cache is on one cut; a height above it is `Some(None)`. `None` when a
    /// read fails or a cap is spent: the lookups, the compare's node read cap or the run's node
    /// budget. Reads go through the node client and its share of `node_max_rps`.
    pub(crate) async fn canon_cached(
        &self,
        cache: &mut CanonCache,
        checks: &mut usize,
        c: u8,
        h: u64,
    ) -> Option<Option<String>> {
        if let Some(v) = cache.map.get(&(c, h)) {
            return Some(v.clone());
        }
        let known = self.canon.lock().expect("canon").get(&(c, h)).cloned();
        if let Some(v) = known {
            cache.map.insert((c, h), Some(v.clone()));
            return Some(Some(v));
        }
        if *checks >= ORPHAN_CHECKS {
            return None;
        }
        *checks += 1;
        let v = self
            .h7_canonical(c, h, &mut cache.st)
            .await
            .ok()?
            .and_then(|hd| hd.get("hash").and_then(Value::as_str).map(str::to_string));
        if let Some(hash) = &v {
            if self
                .tips
                .cut_height(c)
                .is_some_and(|top| h.saturating_add(CANON_CACHE_DEPTH) <= top)
            {
                let mut g = self.canon.lock().expect("canon");
                if g.len() >= CANON_CACHE_MAX {
                    g.clear();
                }
                g.insert((c, h), hash.clone());
            }
        }
        cache.map.insert((c, h), v.clone());
        Some(v)
    }

    /// `/txs/search` against chainweb-data, rows one side lists and the other
    /// lacks (by request key and block). First, when a side held a full page, rows at or past
    /// its last row's place in the answer order leave both sides (the next rows of that side
    /// were not fetched). Then:
    /// - a chainweb-data row leaves `vb` as an orphan when the node's canonical block at its
    ///   (chain, height), on the cut's branch, is another one (seen live: 23
    ///   records, e.g. chain 2 height 7399318, chainweb-data block oC2lnmOL, canonical
    ///   OHz-ZmnP). `search=` rows chainweb-data matched through a `cont` tx's initial code
    ///   are left to the search route design.
    /// - an A row above chainweb-data's tip is oracle lag (seen live: 5unn... chain 0, B's
    ///   newest row 60-150 heights below A's); below it, oracle gap when the node's `/poll`
    ///   puts the tx in A's block and that block is canonical (the 2026-11-10 hole).
    ///
    /// Rows the node cannot settle stay diffs.
    async fn search_oracle_rows(
        &self,
        req: &Request,
        tb: &Target,
        va: &mut Value,
        vb: &mut Value,
        (full_a, full_b): (bool, bool),
    ) -> SearchRows {
        let mut out = SearchRows::default();
        let (Value::Array(xa), Value::Array(xb)) = (&mut *va, &mut *vb) else {
            return out;
        };
        let pactid = req.path_and_query.contains("pactid=");
        let place = |r: &Value| search_place(pactid, r);
        let bound = [(full_a, xa.last()), (full_b, xb.last())]
            .into_iter()
            .filter_map(|(full, last)| if full { last.map(place) } else { None })
            .min();
        if let Some(bound) = bound {
            let (na, nb) = (xa.len(), xb.len());
            xa.retain(|r| place(r) < bound);
            xb.retain(|r| place(r) < bound);
            out.a_cut = na - xa.len();
            out.b_cut = nb - xb.len();
        }
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let key = |r: &Value| (s(r, "requestKey"), s(r, "blockHash"));
        let cont_history = |r: &Value| {
            req.path_and_query.contains("search=")
                && r.get("code").is_some_and(Value::is_null)
                && r.get("initialCode").is_some_and(|c| !c.is_null())
        };
        let mut cache = CanonCache::default();
        let mut checks = 0usize;
        let a_keys: std::collections::HashSet<_> = xa.iter().map(key).collect();
        let mut i = 0;
        while i < xb.len() {
            let r = &xb[i];
            let at = (
                row_chain(r),
                r.get("height").and_then(Value::as_u64),
                s(r, "blockHash"),
            );
            let (Some(c), Some(h), Some(bh)) = at else {
                i += 1;
                continue;
            };
            if a_keys.contains(&key(r)) || cont_history(r) {
                i += 1;
                continue;
            }
            let canon = self
                .canon_cached(&mut cache, &mut checks, c, h)
                .await
                .flatten();
            if canon.is_some_and(|ch| ch != bh) {
                out.orphans.push(xb.remove(i));
            } else {
                i += 1;
            }
        }
        let b_keys: std::collections::HashSet<_> = xb.iter().map(key).collect();
        // A tx ours lists twice in one block settles nothing (each copy would pass the node
        // proof on its own): neither copy leaves, so the duplicate stays a difference.
        let mut a_count: HashMap<_, usize> = HashMap::new();
        for r in xa.iter() {
            *a_count.entry(key(r)).or_default() += 1;
        }
        let only_a: Vec<usize> = (0..xa.len())
            .filter(|&i| !b_keys.contains(&key(&xa[i])) && a_count[&key(&xa[i])] == 1)
            .collect();
        if only_a.is_empty() {
            return out;
        }
        out.b_tip = self.oracle_tip(tb).await;
        let mut lag = Vec::new();
        let mut asked = Vec::new();
        for i in only_a {
            let h = xa[i].get("height").and_then(Value::as_u64);
            if h.zip(out.b_tip).is_some_and(|(h, t)| h > t) {
                lag.push(i);
            } else {
                asked.push(i);
            }
        }
        let rows: Vec<&Value> = asked.iter().map(|&i| &xa[i]).collect();
        let ok = self
            .node_in_canonical_block(req, &rows, &out.orphans, &mut cache, &mut checks)
            .await;
        let gap: Vec<usize> = asked
            .iter()
            .zip(ok)
            .filter_map(|(&i, ok)| ok.then_some(i))
            .collect();
        let mut gone: Vec<(usize, bool)> = lag
            .into_iter()
            .map(|i| (i, true))
            .chain(gap.into_iter().map(|i| (i, false)))
            .collect();
        gone.sort_unstable();
        for &(i, is_lag) in gone.iter().rev() {
            let r = xa.remove(i);
            if is_lag {
                out.lag.insert(0, r);
            } else {
                out.gap.insert(0, r);
            }
        }
        out
    }

    /// Per row: the node's `/poll` puts its request key in the row's block, that block is
    /// the canonical one at the row's (chain, height) on the cut's branch, and every field of
    /// the row is proven ([`Ctx::search_row_proof`]: `result` and `continuation` by the
    /// `/poll` entry, `blockTime` by the canonical header, `code`, `sender` and
    /// `creationTime` by the signed command in that block's payload, the query selecting the
    /// row, and the command fields by stock's orphan copy in `copies` when stock lists one).
    /// At most NODE_GAP_CHECKS rows are asked,
    /// in `/poll` calls of NODE_POLL_CHUNK; the others, and rows the node does not answer,
    /// are not confirmed.
    async fn node_in_canonical_block(
        &self,
        req: &Request,
        rows: &[&Value],
        copies: &[Value],
        cache: &mut CanonCache,
        checks: &mut usize,
    ) -> Vec<bool> {
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let mut ok = vec![false; rows.len()];
        let mut by_chain: std::collections::BTreeMap<u8, Vec<usize>> = Default::default();
        for (i, r) in rows.iter().enumerate().take(NODE_GAP_CHECKS) {
            if let (Some(c), Some(_), Some(_)) =
                (row_chain(r), s(r, "requestKey"), s(r, "blockHash"))
            {
                by_chain.entry(c).or_default().push(i);
            }
        }
        for (c, idx) in by_chain {
            for chunk in idx.chunks(NODE_POLL_CHUNK) {
                let rks: Vec<String> = chunk
                    .iter()
                    .filter_map(|&i| s(rows[i], "requestKey"))
                    .collect();
                self.count_request(req.route.as_str(), "node", 1);
                let Ok(res) = self.node.poll(c, &rks).await else {
                    continue;
                };
                for &i in chunk {
                    let r = rows[i];
                    let (Some(rk), Some(bh), Some(h)) = (
                        s(r, "requestKey"),
                        s(r, "blockHash"),
                        r.get("height").and_then(Value::as_u64),
                    ) else {
                        continue;
                    };
                    let Some(p) = res.get(&rk) else { continue };
                    let polled = p.pointer("/metaData/blockHash").and_then(Value::as_str);
                    if polled != Some(bh.as_str()) {
                        continue;
                    }
                    // The whole header: its creationTime proves a blockTime, its payload
                    // hash names the payload holding the signed command.
                    let Some(hd) = self.canon_header(cache, checks, c, h).await.flatten() else {
                        continue;
                    };
                    if hd.get("hash").and_then(Value::as_str) != Some(bh.as_str()) {
                        continue;
                    }
                    let tx = match self.node_payload_tx(c, &hd, &rk, &mut cache.st).await {
                        Ok(t) => t,
                        Err(why) => {
                            tracing::debug!(%why, rk, "search oracle gap refused");
                            continue;
                        }
                    };
                    let mut stock = copies
                        .iter()
                        .filter(|b| s(b, "requestKey").as_deref() == Some(rk.as_str()));
                    let copy = match (stock.next(), stock.next()) {
                        (c, None) => c,
                        // Two orphan copies: which one to compare is not known.
                        _ => continue,
                    };
                    match Self::search_row_proof(r, p, Some(&hd), copy, &tx, &req.path_and_query) {
                        Ok(()) => ok[i] = true,
                        Err(why) => tracing::debug!(%why, rk, "search oracle gap refused"),
                    }
                }
            }
        }
        ok
    }

    /// The oracle-lag window narrowed: rows above `clamp` that only
    /// the oracle (`vb`) lists, by (requestKey, blockHash, idx), are taken out of `vb` and
    /// returned to stay in the compare. Lag explains rows the oracle lacks, not rows it has
    /// and A lacks. Left in `vb` (to be dropped with the window) are only rows within
    /// `REPLICA_TIP_MARGIN` of A's tip (the oracle may be read after a new block) and rows
    /// whose block the node shows is not canonical (an orphan the oracle keeps). A row the
    /// node cannot settle (no header, the read budget spent) stays in the compare.
    /// `floor`, ours' lowest height when ours held a known limit (or was cut
    /// at a page): rows at or below it are ours' limit, not evidence, and stay in `vb`.
    async fn lag_window_oracle_only(
        &self,
        va: &Value,
        vb: &mut Value,
        clamp: u64,
        floor: Option<u64>,
    ) -> Vec<Value> {
        let near_tip = self.tips.a_tip().saturating_sub(REPLICA_TIP_MARGIN);
        let low = clamp.max(floor.unwrap_or(0));
        let window = |v: &Value| -> Value {
            Value::Array(
                v.as_array()
                    .map(|x| {
                        x.iter()
                            .filter(|r| row_height(r).is_some_and(|h| h > low && h <= near_tip))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default(),
            )
        };
        let only_b = only_keys_in_first(&window(vb), va);
        let mut cache = CanonCache::default();
        let mut checks = 0usize;
        let mut kept = Vec::new();
        for r in only_b {
            let orphan = match (
                row_chain(&r),
                row_height(&r),
                r.get("blockHash").and_then(Value::as_str),
            ) {
                (Some(c), Some(h), Some(bh)) => self
                    .canon_cached(&mut cache, &mut checks, c, h)
                    .await
                    .flatten()
                    .is_some_and(|ch| ch != bh),
                _ => false,
            };
            if !orphan {
                kept.push(r);
            }
        }
        if let Value::Array(xb) = vb {
            for r in &kept {
                if let Some(i) = xb.iter().position(|x| x == r) {
                    xb.remove(i);
                }
            }
        }
        kept
    }

    /// Splits oracle rows into (orphans, canonical, undecided) on the node's canonical block at
    /// each row's (chain, height), read on the branch of a cut read fresh for this split
    /// ([`Ctx::canon_cached`]). A row is an orphan only on a positive proof: the branch holds
    /// another block there. Canonical when it holds the row's block. Undecided when the node
    /// cannot say either way: a failed read (the cut or the branch), a spent cap, a height
    /// above the cut, or a row without its chain, height or block. Undecided rows are never
    /// orphans: the callers leave them in the compare.
    async fn split_by_node(&self, rows: Vec<Value>) -> NodeSplit {
        let mut cache = CanonCache::default();
        let mut checks = 0usize;
        let mut out = NodeSplit::default();
        for r in rows {
            let at = (
                r.get("chain")
                    .and_then(Value::as_u64)
                    .and_then(|c| u8::try_from(c).ok()),
                r.get("height").and_then(Value::as_u64),
                r.get("blockHash").and_then(Value::as_str),
            );
            let canon = match at {
                (Some(c), Some(h), Some(bh)) => self
                    .canon_cached(&mut cache, &mut checks, c, h)
                    .await
                    .flatten()
                    .map(|ch| ch == bh),
                _ => None,
            };
            match canon {
                Some(false) => out.orphans.push(r),
                Some(true) => out.canonical.push(r),
                None => out.undecided.push(r),
            }
        }
        out
    }

    /// A row of another chain's genesis block: a copy of a genesis tx whose request key
    /// repeats across chains, not an orphan of `chain`.
    fn genesis_copy(&self, r: &Value, chain: u8) -> bool {
        r.get("chain").and_then(Value::as_u64) != Some(u64::from(chain)) && self.is_genesis_row(r)
    }

    /// A's `/txs/txs` lists `rk` in the canonical genesis block of `chain` and in at least
    /// one other chain's genesis block (then its `/txs/tx` answers 404, as
    /// chainweb-data's does for a request key with several rows).
    async fn a_genesis_multi(
        &self,
        req: &Request,
        ta: &Target,
        rk: &str,
        chain: u8,
        block_hash: &Value,
    ) -> bool {
        self.count_request(req.route.as_str(), &ta.name, 1);
        let Ok(page) = ta.get(&format!("/txs/txs?requestkey={rk}")).await else {
            return false;
        };
        let Some(Value::Array(rows)) = page.json() else {
            return false;
        };
        page.status == 200
            && rows.len() >= 2
            && rows.iter().all(|r| self.is_genesis_row(r))
            && rows.iter().any(|r| {
                r.get("chain").and_then(Value::as_u64) == Some(u64::from(chain))
                    && r.get("blockHash") == Some(block_hash)
            })
    }

    /// Node tie-break of per-row events against kda-txs. Rows both sides list (by
    /// request key, block and idx) whose `events` differ are polled on the node (at most
    /// EVENT_NODE_CHECKS rows). When for every such row the node has the tx in A's block,
    /// that block is canonical, and its payload output (never `/poll`'s re-rendering) holds
    /// A's events, B's events are set to A's and `[chain, height, requestKey]` of each
    /// row is returned; otherwise nothing changes.
    async fn events_node_tiebreak(&self, req: &Request, va: &Value, vb: &mut Value) -> Vec<Value> {
        let (Value::Array(xa), Value::Array(xb)) = (va, &mut *vb) else {
            return Vec::new();
        };
        let mut a_by: HashMap<RowKey, &Value> = HashMap::new();
        for r in xa {
            a_by.entry(row_key(r)).or_insert(r);
        }
        let mut cand: Vec<(usize, &Value)> = Vec::new();
        for (i, rb) in xb.iter().enumerate() {
            if let Some(ra) = a_by.get(&row_key(rb)) {
                if ra.get("events") != rb.get("events") {
                    cand.push((i, ra));
                }
            }
        }
        if cand.is_empty() || cand.len() > EVENT_NODE_CHECKS {
            return Vec::new();
        }
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let mut by_chain: HashMap<u8, Vec<String>> = HashMap::new();
        for (_, ra) in &cand {
            let (Some(rk), Some(c)) = (s(ra, "requestKey"), row_chain(ra)) else {
                return Vec::new();
            };
            by_chain.entry(c).or_default().push(rk);
        }
        let mut node: HashMap<String, Value> = HashMap::new();
        for (c, rks) in by_chain {
            for chunk in rks.chunks(NODE_POLL_CHUNK) {
                self.count_request(req.route.as_str(), "node", 1);
                let Ok(res) = self.node.poll(c, chunk).await else {
                    return Vec::new();
                };
                for rk in chunk {
                    let Some(v) = res.get(rk) else {
                        return Vec::new();
                    };
                    node.insert(rk.clone(), v.clone());
                }
            }
        }
        let mut cache = CanonCache::default();
        let mut checks = 0usize;
        for (_, ra) in &cand {
            let rk = s(ra, "requestKey").unwrap_or_default();
            let Some(n) = node.get(&rk) else {
                return Vec::new();
            };
            let in_block = n.pointer("/metaData/blockHash").and_then(Value::as_str)
                == s(ra, "blockHash").as_deref();
            if !in_block {
                return Vec::new();
            }
            // A's events against the canonical block's payload output, never /poll's
            // re-rendering (a module reference's `refSpec` sorted). Unread: no tie-break.
            let (Some(c), Some(h)) = (row_chain(ra), row_height(ra)) else {
                return Vec::new();
            };
            let Some(Some(hd)) = self.canon_header(&mut cache, &mut checks, c, h).await else {
                return Vec::new();
            };
            if hd.get("hash").and_then(Value::as_str) != s(ra, "blockHash").as_deref() {
                return Vec::new();
            }
            let Ok(tx) = self.node_payload_tx(c, &hd, &rk, &mut cache.st).await else {
                return Vec::new();
            };
            let Ok(n) = orphan_rows::with_payload_events(n, &tx, &rk) else {
                return Vec::new();
            };
            let mut ne = oracle::v1txs_events(&n);
            numbers_as_f64(&mut ne);
            let mut ae = ra.get("events").cloned().unwrap_or(Value::Null);
            numbers_as_f64(&mut ae);
            // A modref's `refSpec` as a set on both sides, as the compare normalized A.
            crate::normalize::refspec_as_set(&mut ne);
            crate::normalize::refspec_as_set(&mut ae);
            if !in_block || !same_events(&ae, &ne) {
                return Vec::new();
            }
        }
        let mut out = Vec::new();
        let fixes: Vec<(usize, Value)> = cand
            .iter()
            .map(|(i, ra)| (*i, ra.get("events").cloned().unwrap_or(Value::Null)))
            .collect();
        for (i, ev) in fixes {
            let r = &mut xb[i];
            out.push(json!([
                r.get("chain"),
                r.get("height"),
                r.get("requestKey")
            ]));
            if let Some(m) = r.as_object_mut() {
                m.insert("events".into(), ev);
            }
        }
        out
    }

    /// Event rows (`/txs/events` shape) confirmed on the node, every one by
    /// [`Ctx::node_events_at_idx`]: `/poll` has the tx in the row's block at the row's height,
    /// the tx's event at the row's `idx` has the row's name and params (strict JSON equality,
    /// [`crate::diff::json_exact_eq`]) and `moduleHash`, and the node's canonical header at the
    /// row's (chain, height) is that block, its `creationTime` the row's `blockTime`. Any
    /// failed read, a coinbase row (no request key to poll), a row without the fields to check
    /// or two rows sharing (request key, block, idx) refuses them all. Header reads share one
    /// canonical-header budget.
    async fn node_confirms_events(&self, req: &Request, rows: &[Value]) -> bool {
        let keys: Vec<RowKey> = rows.iter().map(row_key).collect();
        if keys.iter().collect::<std::collections::HashSet<_>>().len() != keys.len() {
            return false;
        }
        let mut checks = 0usize;
        let ok = self
            .node_events_at_idx(req, rows, &mut CanonCache::default(), &mut checks)
            .await;
        keys.iter().all(|k| ok.contains(k))
    }

    /// A row of a genesis block: height 0, or the first height of a chain added later.
    fn is_genesis_row(&self, r: &Value) -> bool {
        let h = r.get("height").and_then(Value::as_u64);
        let c = r.get("chain").and_then(Value::as_u64);
        match (h, c) {
            (Some(0), Some(_)) => true,
            (Some(h), Some(c)) => {
                u8::try_from(c).is_ok_and(|c| !self.graph.chains_at(h - 1).contains(&c))
            }
            _ => false,
        }
    }

    /// chainweb-data's `/txs/tx` answers 404 when it holds several rows for a request key
    /// (orphaned blocks). One extra `/txs/txs` call on B: when it lists A's block plus other
    /// blocks, those other rows are returned (they go under `/orphans`).
    async fn cwd_orphan_rows(&self, req: &Request, tb: &Target, va: &Value) -> Option<Vec<Value>> {
        if tb.kind != crate::config::TargetKind::ChainwebData {
            return None;
        }
        let a_hash = va.get("blockHash")?.clone();
        let (_, q) = req.path_and_query.split_once('?')?;
        let rk = q.split('&').find_map(|p| p.strip_prefix("requestkey="))?;
        self.count_request(req.route.as_str(), &tb.name, 1);
        let page = tb.get(&format!("/txs/txs?requestkey={rk}")).await.ok()?;
        let Some(Value::Array(rows)) = page.json() else {
            return None;
        };
        if page.status != 200 || rows.len() < 2 {
            return None;
        }
        let (mine, other): (Vec<Value>, Vec<Value>) = rows
            .into_iter()
            .partition(|r| r.get("blockHash") == Some(&a_hash));
        if mine.is_empty() || other.is_empty() {
            return None;
        }
        // A row in the node's canonical block is no orphan (A should list it too), and a row
        // the node cannot settle is not shown to be one: either keeps the 404 a difference.
        let split = self.split_by_node(other).await;
        (split.canonical.is_empty() && split.undecided.is_empty()).then_some(split.orphans)
    }

    async fn header_compare(
        &self,
        req: &Request,
        ta: &Target,
        pa: &Paged,
        chain: u8,
        height: u64,
        hash: &str,
    ) -> Outcome {
        if height > self.tips.min_tip() {
            return Self::simple("out-of-range");
        }
        let body = format!("{{\"lower\":[],\"upper\":[\"<cut hash of chain {chain}>\"]}}");
        let curl_b = format!(
            "curl -s -X POST -H 'accept: application/json;blockheader-encoding=object' -H 'content-type: application/json' -d {} {}",
            sh_quote(&body),
            sh_url(
                "B",
                &format!(
                    "/chainweb/0.0/{}/chain/{chain}/header/branch?minheight={height}&maxheight={height}",
                    self.cfg.network
                )
            )
        );
        self.count_request(req.route.as_str(), "node", 1);
        let header = match canonical_header(&self.node, &self.tips, chain, height).await {
            Ok(Some(h)) => h,
            Ok(None) => {
                return self.b_error(req, ta, "node", Some(pa), "no canonical header", curl_b)
            }
            Err(e) => return self.b_error(req, ta, "node", Some(pa), &format!("{e:#}"), curl_b),
        };
        if header.get("hash").and_then(Value::as_str) != Some(hash) {
            let rec = self.record(
                req,
                ta,
                "node",
                Some(pa),
                Some(200),
                header.to_string(),
                Vec::new(),
                "reorg",
                &[],
                curl_b,
                Some(format!("sampled block {hash} is no longer canonical")),
            );
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "reorg".into(),
                record: Some(rec),
            };
        }
        let mut vb = Value::Object(oracle::header_fields(&header));
        let bh = vb.get("blockHash").cloned();
        let mut va = match &pa.items {
            Value::Array(rows) => {
                let (canon, orphans): (Vec<&Value>, Vec<&Value>) = rows
                    .iter()
                    .filter(|r| !self.genesis_copy(r, chain))
                    .partition(|r| r.get("blockHash") == bh.as_ref());
                let mut v = canon
                    .first()
                    .map(|r| oracle::project_block(r))
                    .unwrap_or(Value::Null);
                if !orphans.is_empty() {
                    if let Value::Object(m) = &mut v {
                        m.insert(
                            "orphans".into(),
                            Value::Array(
                                orphans.iter().map(|r| oracle::project_block(r)).collect(),
                            ),
                        );
                    }
                }
                v
            }
            _ => Value::Null,
        };
        normalize(&req.route, &mut va);
        normalize(&req.route, &mut vb);
        // Genesis blocks included: compat serves their txs on /txs/txs (the genesis-txs gap).
        let d = diff_route(&req.route, &va, &vb);
        self.finish(
            req,
            ta,
            "node",
            pa,
            Some(200),
            header.to_string(),
            d,
            false,
            curl_b,
            None,
        )
    }
}

/// `run`: continuous loop until SIGINT/SIGTERM (or `max_secs`, when set).
pub async fn run(cfg: CompareConfig, max_secs: Option<u64>) -> anyhow::Result<()> {
    let ctx = Arc::new(Ctx::new(cfg).await?);
    // The live run (never the referee, which reads the logs) rotates the past
    // days' diff logs at start and at each day roll.
    ctx.rotate_logs();
    tokio::spawn(refill_rows_budget(ctx.clone(), ROWS_BUDGET_PERIOD));
    if let Some(bind) = ctx.cfg.metrics_bind.clone() {
        let m = ctx.metrics.clone();
        tokio::spawn(async move {
            if let Err(e) = m.serve(bind).await {
                tracing::error!(error = %e, "metrics server");
            }
        });
    }
    // The GraphQL lanes are awaited by `finish`, so their last steps land before the final
    // summary flush.
    let gql: Vec<tokio::task::JoinHandle<()>> = if ctx.cfg.has_graphql_pairs() {
        vec![tokio::spawn(crate::graphql::run_loop(ctx.clone()))]
    } else {
        Vec::new()
    };
    let rest = ctx
        .cfg
        .pairs
        .iter()
        .any(|(a, _)| ctx.targets.get(a).is_some_and(|t| !t.kind.is_graphql()));
    if !rest {
        // GraphQL pairs only: no REST generator or workers; tips and summaries as usual.
        let c = ctx.clone();
        tokio::spawn(async move {
            let mut t_tip = tokio::time::interval(TIP_REFRESH);
            let mut t_sum = tokio::time::interval(SUMMARY_FLUSH);
            t_tip.tick().await;
            loop {
                tokio::select! {
                    _ = t_tip.tick() => {
                        if let Err(e) = c.refresh_tips().await {
                            tracing::warn!(error = %e, "tip refresh");
                        }
                    }
                    _ = t_sum.tick() => c.flush_summary(),
                }
            }
        });
        shutdown_signal(max_secs).await;
        let (tx, _rx) = mpsc::channel::<Request>(1);
        return finish(ctx, tx, gql).await;
    }
    let graph = ctx.node.chain_graph().await?;
    let random = Some(RandomGen::new(
        ctx.node.clone(),
        graph,
        ctx.tips.clone(),
        ctx.cfg.min_depth,
    ));
    let seeds = match &ctx.cfg.seeds {
        Some(p) => Some(SeedGen::load(p)?.with_node(ctx.node.clone(), ctx.tips.clone())),
        None => None,
    };
    let replay = match &ctx.cfg.replay {
        Some(p) => Some(ReplayGen::load(p)?),
        None => None,
    };
    let mut mixer = Mixer::new(random, seeds, replay, ctx.cfg.mix.clone());

    let (tx, rx) = mpsc::channel::<Request>(32);
    if let Some(secs) = ctx.cfg.coins_every_secs {
        tokio::spawn(coins_cadence(tx.downgrade(), Duration::from_secs(secs)));
    }
    let rx = Arc::new(tokio::sync::Mutex::new(rx));
    let mut workers = gql;
    for _ in 0..WORKERS {
        let ctx = ctx.clone();
        let rx = rx.clone();
        workers.push(tokio::spawn(async move {
            loop {
                let req = { rx.lock().await.recv().await };
                let Some(req) = req else { break };
                if ctx.stopping.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                for o in ctx.process(&req).await {
                    tracing::debug!(route = req.route.as_str(), class = %o.class, path = %req.path_and_query);
                }
            }
        }));
    }
    // Periodic tip refresh and summary flush.
    {
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let mut t_tip = tokio::time::interval(TIP_REFRESH);
            let mut t_sum = tokio::time::interval(SUMMARY_FLUSH);
            t_tip.tick().await;
            loop {
                tokio::select! {
                    _ = t_tip.tick() => {
                        if let Err(e) = ctx.refresh_tips().await {
                            tracing::warn!(error = %e, "tip refresh");
                        }
                    }
                    _ = t_sum.tick() => ctx.flush_summary(),
                }
            }
        });
    }
    let stop = shutdown_signal(max_secs);
    tokio::pin!(stop);
    let mut empty_seen = 0;
    loop {
        tokio::select! {
            _ = &mut stop => break,
            r = mixer.next() => {
                match r {
                    Ok(reqs) => {
                        let e = mixer.empty_blocks();
                        for _ in empty_seen..e {
                            ctx.count_class("block", "empty-block");
                        }
                        empty_seen = e;
                        for q in reqs {
                            tokio::select! {
                                _ = &mut stop => { return finish(ctx, tx, workers).await; }
                                s = tx.send(q) => { if s.is_err() { break; } }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %format!("{e:#}"), "generator");
                        ctx.count_class("generator", "gen-error");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        }
    }
    finish(ctx, tx, workers).await
}

/// The period of the REST node rows check's budget (`node_rows_reads_per_hour`).
const ROWS_BUDGET_PERIOD: Duration = Duration::from_secs(3_600);

/// The live run's REST node rows budget: `node_rows_reads_per_hour` again at each `every` (a
/// budget for the whole run would starve the row checks once spent). Unspent reads do not
/// carry over. The size proofs' pages ([`search_cap::RUN_PAGES`]) are refilled with it. The
/// GraphQL `node_budget` is never touched here.
pub(crate) async fn refill_rows_budget(ctx: Arc<Ctx>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tick.tick().await;
        ctx.rows_budget.store(
            ctx.cfg.node_rows_reads_per_hour,
            std::sync::atomic::Ordering::Relaxed,
        );
        ctx.search_cap_pages
            .store(search_cap::RUN_PAGES, std::sync::atomic::Ordering::Relaxed);
    }
}

/// `coins_every_secs`: one `/coins` request into the REST pipeline per period, so
/// the `/coins` minimum fits a gate window without a separate `once --path /coins` loop. The
/// weak sender lets the pipeline close at shutdown.
async fn coins_cadence(tx: mpsc::WeakSender<Request>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let Some(tx) = tx.upgrade() else { break };
        let q = Request::new("/coins".into(), crate::gen::Origin::Random, None);
        if tx.send(q).await.is_err() {
            break;
        }
    }
}

async fn finish(
    ctx: Arc<Ctx>,
    tx: mpsc::Sender<Request>,
    workers: Vec<tokio::task::JoinHandle<()>>,
) -> anyhow::Result<()> {
    tracing::info!("shutting down: finishing in-flight requests");
    ctx.stopping
        .store(true, std::sync::atomic::Ordering::Relaxed);
    drop(tx);
    for w in workers {
        let _ = tokio::time::timeout(Duration::from_secs(60), w).await;
    }
    ctx.flush_summary();
    tracing::info!("summary flushed");
    Ok(())
}

async fn shutdown_signal(max_secs: Option<u64>) {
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
    let timer = async {
        match max_secs {
            Some(s) => tokio::time::sleep(Duration::from_secs(s)).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = ctrl_c => {}
        _ = term => {}
        _ = timer => {}
    }
}

/// `once`: one request through the full pipeline; returns the outcomes.
pub async fn once(cfg: CompareConfig, path: &str) -> anyhow::Result<Vec<Outcome>> {
    let ctx = Ctx::new(cfg).await?;
    // Oracle from the request itself: tx/txs with a request key use /poll (chain from A).
    let req = Request::new(
        path.to_string(),
        crate::gen::Origin::Seed,
        poll_oracle(path),
    );
    let out = ctx.process(&req).await;
    ctx.flush_summary();
    Ok(out)
}

/// The `/poll` oracle of a `/txs/tx` or `/txs/txs` request with a request key (chain from A).
pub(crate) fn poll_oracle(path: &str) -> Option<OracleRef> {
    match RouteKind::from_path(path) {
        RouteKind::Tx | RouteKind::Txs => path
            .split_once('?')
            .and_then(|(_, q)| q.split('&').find_map(|kv| kv.strip_prefix("requestkey=")))
            .map(|rk| OracleRef::Poll {
                chain: CHAIN_FROM_A,
                request_key: rk.to_string(),
            }),
        _ => None,
    }
}

/// One `replay-batch` input line: a REST path, or a GraphQL document with its variables.
#[derive(Debug, serde::Deserialize)]
pub struct BatchItem {
    pub id: String,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub variables: Option<serde_json::Map<String, Value>>,
    /// The client's `operationName`, sent along with the document.
    #[serde(default, rename = "operationName")]
    pub operation_name: Option<String>,
}

/// The verdict line `replay-batch` prints for one item: the outcomes of every pair (the pair
/// `a/b`, class, allowlist ids, and the diff record of a non-matching one), or `skip` with the
/// reason the item was not compared. The hourly check clears a re-checked difference only
/// when the pair that differed now compares equal, so it needs the pair of every outcome.
pub fn batch_line(id: &str, skip: Option<&str>, out: &[(String, Outcome)]) -> Value {
    let outcomes: Vec<Value> = out
        .iter()
        .map(|(pair, o)| {
            let mut v = json!({ "pair": pair, "class": o.class, "allowlist": o.allowlist_ids });
            if let Some(r) = o.record.as_ref().filter(|_| o.class != "match") {
                v["record"] = serde_json::to_value(r).unwrap_or(Value::Null);
            }
            // The node row checks' "rows checked / rows listed" (`node_rows`).
            if let Some(st) = o.record.as_ref().and_then(node_rows::rows_stats) {
                v["rows"] = st;
            }
            v
        })
        .collect();
    json!({ "id": id, "skip": skip, "outcomes": outcomes })
}

/// `replay-batch`: every item through the full pipeline (normalisers, allowlist, node
/// oracles, target rate caps), at most `concurrency` items at a time, one verdict line each
/// on `out` as it finishes (any order; lines carry the item's id).
pub async fn replay_batch(
    cfg: CompareConfig,
    items: Vec<BatchItem>,
    concurrency: usize,
    out: &mut (dyn std::io::Write + Send),
) -> anyhow::Result<()> {
    use futures::StreamExt;
    let ctx = Ctx::new(cfg).await?;
    let ctx = &ctx;
    let mut lines = futures::stream::iter(items)
        .map(|it| async move {
            if let Some(path) = it.path.as_deref() {
                let req = Request::new(
                    path.to_string(),
                    crate::gen::Origin::Seed,
                    poll_oracle(path),
                );
                let o = ctx.process_tagged(&req).await;
                batch_line(&it.id, None, &o)
            } else if let Some(q) = it.query.as_deref() {
                let (skip, o) = crate::graphql::replay_one_tagged(
                    ctx,
                    q,
                    it.operation_name.as_deref(),
                    it.variables.unwrap_or_default(),
                )
                .await;
                batch_line(&it.id, skip, &o)
            } else {
                batch_line(&it.id, Some("empty"), &[])
            }
        })
        .buffer_unordered(concurrency.max(1));
    while let Some(v) = lines.next().await {
        writeln!(out, "{v}")?;
        out.flush()?;
    }
    ctx.flush_summary();
    Ok(())
}

/// Whether a body is JSON holding data: a non-empty array or object. A server fault's plain
/// text (`Something went wrong`) or empty body is not.
fn json_has_data(body: &[u8]) -> bool {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Array(a)) => !a.is_empty(),
        Ok(Value::Object(o)) => !o.is_empty(),
        _ => false,
    }
}

/// Ours' search gate refusals on REST (`kdx-api` `search.rs`, `refusal`): (status, exact
/// body). kdx-compare does not depend on kdx-api, so the texts are copied; they must match
/// `CLIENT_BUSY`, `GLOBAL_BUSY` and `WAIT_TIMEOUT` there.
const SEARCH_GATE_REFUSALS: &[(u16, &str)] = &[
    (
        429,
        "this client already runs searches and has others waiting: retry when they are done",
    ),
    (503, "too many searches in flight: retry shortly"),
    (
        504,
        "request deadline exceeded while waiting for this client's earlier searches",
    ),
];

/// True when ours answered a search route with exactly its search gate's refusal (status and
/// body, [`SEARCH_GATE_REFUSALS`]): `/txs/search`, `/txs/events` with `search=`, or native
/// `/api/v1/search/code` and `/api/v1/search/events`. Designed load shedding while the
/// gate's slots are taken (the replay sends its items from one address, and the hosts'
/// checkers replay against each other), not a fault: [`crate::graphql::A_SEARCH_BUSY`]. Any
/// other status or body, or another route, stays `a-error`.
pub(crate) fn is_search_gate_refusal(req: &Request, pa: &Paged) -> bool {
    let Some(p) = pa.pages.first() else {
        return false;
    };
    let path = req.path_and_query.split('?').next().unwrap_or("");
    let path = path.trim_end_matches('/');
    let search_route = match req.route {
        RouteKind::Search => true,
        RouteKind::Events => req.path_and_query.split_once('?').is_some_and(|(_, q)| {
            url::form_urlencoded::parse(q.as_bytes()).any(|(k, _)| k == "search")
        }),
        _ => matches!(path, "/api/v1/search/code" | "/api/v1/search/events"),
    };
    search_route
        && SEARCH_GATE_REFUSALS
            .iter()
            .any(|(s, b)| p.status == *s && p.body.as_ref() == b.as_bytes())
}

/// chainweb-data's body for a server fault (a failed SQL query among them).
const STOCK_FAULT_TEXT: &str = "Something went wrong";

/// True when ours answered a compat list route (`/txs/account`, `/txs/events`,
/// `/txs/search`) whose single `limit` is a negative integer with exactly chainweb-data's
/// answer to it: status 500, body `Something went wrong` (kdx-api `compat/schemas.rs`).
fn is_stock_negative_limit_500(req: &Request, pa: &Paged) -> bool {
    let Some(p) = pa.pages.first() else {
        return false;
    };
    p.status == 500
        && p.body.as_ref() == STOCK_FAULT_TEXT.as_bytes()
        && matches!(
            req.route,
            RouteKind::Account | RouteKind::Events | RouteKind::Search
        )
        && has_negative_limit(&req.path_and_query)
}

/// Whether the query has exactly one `limit` and it is a negative integer (servant's
/// `Integer`: `-` then digits, not all zero).
fn has_negative_limit(path_and_query: &str) -> bool {
    let Some((_, q)) = path_and_query.split_once('?') else {
        return false;
    };
    let mut limits = url::form_urlencoded::parse(q.as_bytes())
        .filter(|(k, _)| k == "limit")
        .map(|(_, v)| v);
    let (Some(v), None) = (limits.next(), limits.next()) else {
        return false;
    };
    v.strip_prefix('-').is_some_and(|d| {
        !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()) && d.bytes().any(|b| b != b'0')
    })
}

/// Class of a replay with ours' `next` cursor that chainweb-data answers 500 with exactly
/// "Invalid next token": not compared, and not a stock failure (the hourly check's
/// `not-compared`, outside the stock-unavailable count).
pub(crate) const CURSOR_UNREADABLE: &str = "cursor-unreadable";

/// True when a chainweb-data body is exactly its cursor-rejection text, "Invalid next token"
/// (surrounding whitespace and one pair of JSON string quotes ignored; case kept).
fn is_exact_invalid_next_token(body: &[u8]) -> bool {
    let t = String::from_utf8_lossy(body);
    let t = t.trim();
    let t = t
        .strip_prefix('"')
        .and_then(|x| x.strip_suffix('"'))
        .unwrap_or(t);
    t == "Invalid next token"
}

/// True when a chainweb-data body carries its cursor-rejection message, "Invalid next token"
/// (a substring, case ignored).
fn says_invalid_next_token(body: &[u8]) -> bool {
    String::from_utf8_lossy(body)
        .to_ascii_lowercase()
        .contains("invalid next token")
}

/// Whether the request's `next` is a cursor in our format (kdx-api `cursor.rs`: unpadded
/// base64url of 15 bytes, version byte 1), which chainweb-data cannot read.
fn has_our_cursor(path_and_query: &str) -> bool {
    let Some((_, q)) = path_and_query.split_once('?') else {
        return false;
    };
    url::form_urlencoded::parse(q.as_bytes())
        .filter(|(k, _)| k == "next")
        .any(|(_, v)| kdx_types::hash::b64url_decode(&v).is_ok_and(|b| b.len() == 15 && b[0] == 1))
}

/// Percent-decoded path segment.
fn percent_decode(s: &str) -> String {
    url::form_urlencoded::parse(s.replace('+', "%2B").as_bytes())
        .next()
        .map(|(k, v)| {
            if v.is_empty() {
                k.into_owned()
            } else {
                format!("{k}={v}")
            }
        })
        .unwrap_or_default()
}

/// Equal as decimals: `1`, `1.0` and `1.00` are the same balance.
/// The balances pair's compare of kda-indexer's row for (token, chain) with the node's
/// `details` answer: the diff entries and whether they may be a race (a missing or extra row,
/// a guard change, or a balance on a `stale` row or one read 3+ heights below the node's).
/// A's balance row against the node's `/local`: the diff and whether it may be a race (the
/// pair then retries once, then counts it as skew). `chains_at`: the chain count at a height.
fn balance_diff(
    row: Option<&Value>,
    b: &kdx_node::Local<kdx_node::Details>,
    chains_at: &dyn Fn(u64) -> usize,
) -> (Vec<DiffEntry>, bool) {
    let (mut diff, mut uncertain) = (Vec::new(), false);
    let mut push = |path: &str, a: Option<Value>, b: Option<Value>| {
        diff.push(DiffEntry {
            path: path.into(),
            kind: DiffKind::Changed,
            a,
            b,
        });
    };
    match b {
        kdx_node::Local::Found { value, height, .. } => match row {
            None => {
                push("/row", None, Some(Value::String(value.balance.clone())));
                uncertain = true;
            }
            Some(r) => {
                let bal = r.get("balance").and_then(Value::as_str).unwrap_or("");
                if !same_decimal(bal, &value.balance) {
                    push(
                        "/balance",
                        Some(Value::String(bal.into())),
                        Some(Value::String(value.balance.clone())),
                    );
                    let as_of = r.get("as_of_height").and_then(Value::as_u64).unwrap_or(0);
                    uncertain = r.get("stale").and_then(Value::as_bool) == Some(true)
                        || as_of + 2 < *height
                        || (r.get("module").and_then(Value::as_str) == Some("coin")
                            && coinbase_skew(bal, as_of, &value.balance, *height, chains_at));
                }
                if r.get("guard") != Some(&value.guard) {
                    push("/guard", r.get("guard").cloned(), Some(value.guard.clone()));
                    uncertain = true;
                }
            }
        },
        kdx_node::Local::Absent => {
            if let Some(r) = row {
                push("/row", r.get("balance").cloned(), None);
                uncertain = true;
            }
        }
    }
    (diff, uncertain)
}

/// Heights between the two reads that [`coinbase_skew`] considers at most.
const COINBASE_SKEW_HEIGHTS: u64 = 20;

/// Whether two coin balances of one account, read at heights `ours_h` and `theirs_h`, differ
/// by the coinbase of some of the blocks between them: a miner's balance grows by
/// one block reward per block it mines, so the read at the higher height is higher by k
/// rewards of those heights (1 <= k <= the gap). Seen live: k:e7f7130f...
/// chain 12, 32186.381987524380 at 7400410 against the node's 32187.286033524380 at
/// 7400412, one coinbase of 0.904046.
fn coinbase_skew(
    ours: &str,
    ours_h: u64,
    theirs: &str,
    theirs_h: u64,
    chains_at: &dyn Fn(u64) -> usize,
) -> bool {
    use crate::rewards::{block_reward, fixed};
    let (Some(x), Some(y)) = (fixed(ours), fixed(theirs)) else {
        return false;
    };
    let (lo, hi, d) = if theirs_h > ours_h {
        (ours_h, theirs_h, y - x)
    } else {
        (theirs_h, ours_h, x - y)
    };
    if d <= 0 || hi - lo > COINBASE_SKEW_HEIGHTS {
        return false;
    }
    let mut sums = std::collections::BTreeSet::from([0i128]);
    for h in lo + 1..=hi {
        let Some(r) = block_reward(h, chains_at(h)) else {
            return false;
        };
        let next: Vec<i128> = sums.iter().map(|s| s + r).collect();
        sums.extend(next);
    }
    sums.contains(&d)
}

fn same_decimal(a: &str, b: &str) -> bool {
    fn norm(s: &str) -> String {
        let s = s.trim();
        match s.split_once('.') {
            Some((i, f)) => match f.trim_end_matches('0') {
                "" => i.to_owned(),
                f => format!("{i}.{f}"),
            },
            None => s.to_owned(),
        }
    }
    norm(a) == norm(b)
}

mod compose;
mod keysetref_guard;
mod node_rows;
mod offset_shift;
pub(crate) use offset_shift::block_time_is;
mod orphan_blocks;
pub(crate) mod orphan_counts;
pub(crate) mod orphan_rows;
pub(crate) mod replica_referee;
mod search_cap;

#[cfg(test)]
mod mock_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// `replay-batch`: an input line is a REST path or a GraphQL document; a verdict line
    /// carries every pair's class and allowlist ids, the skip reason, and no record for a
    /// match. Only tx/txs with a request key get the `/poll` oracle.
    #[test]
    fn replay_batch_lines() {
        let rest: BatchItem =
            serde_json::from_str(r#"{"id":"1","path":"/txs/tx?requestkey=abc"}"#).unwrap();
        assert_eq!(rest.path.as_deref(), Some("/txs/tx?requestkey=abc"));
        let g: BatchItem =
            serde_json::from_str(r#"{"id":"2","query":"{ a }","variables":{"x":1}}"#).unwrap();
        assert_eq!(g.variables.unwrap()["x"], 1);
        assert!(matches!(
            poll_oracle("/txs/tx?requestkey=abc"),
            Some(OracleRef::Poll { ref request_key, .. }) if request_key == "abc"
        ));
        assert!(poll_oracle("/txs/recent").is_none());
        let out = [
            (
                "compat/cwd".to_string(),
                Outcome {
                    class: "allowlisted".into(),
                    record: None,
                    allowlist_ids: vec!["stats-estimate".into()],
                },
            ),
            (
                "compat/node".to_string(),
                Outcome {
                    class: "match".into(),
                    record: None,
                    allowlist_ids: Vec::new(),
                },
            ),
        ];
        let v = batch_line("7", None, &out);
        assert_eq!(v["id"], "7");
        assert!(v["skip"].is_null());
        assert_eq!(v["outcomes"][0]["pair"], "compat/cwd");
        assert_eq!(v["outcomes"][1]["pair"], "compat/node");
        assert_eq!(v["outcomes"][0]["allowlist"][0], "stats-estimate");
        assert_eq!(v["outcomes"][1]["class"], "match");
        assert!(v["outcomes"][1].get("record").is_none());
        let v = batch_line("8", Some("tip-only"), &[]);
        assert_eq!(v["skip"], "tip-only");
        assert_eq!(v["outcomes"].as_array().unwrap().len(), 0);
    }

    /// The balances pair's compare.
    #[test]
    fn balances_pair_compare() {
        use kdx_node::{Details, Local};
        let guard = serde_json::json!({"keys": ["ab"], "pred": "keys-all"});
        let found = |bal: &str, height| Local::Found {
            value: Details {
                balance: bal.into(),
                guard: guard.clone(),
                guard_capped: false,
            },
            height,
            prev_hash: None,
        };
        let row = |bal: &str, as_of: u64, stale: bool| {
            serde_json::json!({"module": "coin", "chain": 1, "balance": bal,
                "guard": guard, "as_of_height": as_of, "stale": stale})
        };
        let c20 = |_: u64| 20usize;
        // Same decimal in another spelling: a match.
        let r = row("1.50", 100, false);
        assert_eq!(
            super::balance_diff(Some(&r), &found("1.5", 101), &c20),
            (vec![], false)
        );
        // A fresh row with another balance: a sure diff.
        let (d, unsure) = super::balance_diff(Some(&r), &found("2.0", 101), &c20);
        assert_eq!(
            (d.len(), d[0].path.as_str(), unsure),
            (1, "/balance", false)
        );
        // A stale row, or one read 3 heights below the node: maybe a race.
        assert!(super::balance_diff(Some(&row("1.5", 100, true)), &found("2.0", 101), &c20).1);
        assert!(super::balance_diff(Some(&r), &found("2.0", 103), &c20).1);
        // Guard change, missing row, extra row.
        let other = serde_json::json!({"module": "coin", "chain": 1, "balance": "1.5",
            "guard": {"keys": ["cd"], "pred": "keys-all"}, "as_of_height": 100});
        let (d, unsure) = super::balance_diff(Some(&other), &found("1.5", 101), &c20);
        assert_eq!((d[0].path.as_str(), unsure), ("/guard", true));
        let (d, unsure) = super::balance_diff(None, &found("1.5", 101), &c20);
        assert_eq!((d[0].path.as_str(), unsure), ("/row", true));
        let (d, unsure) = super::balance_diff(Some(&r), &Local::Absent, &c20);
        assert_eq!(
            (d[0].path.as_str(), d[0].b.is_none(), unsure),
            ("/row", true, true)
        );
        assert_eq!(
            super::balance_diff(None, &Local::Absent, &c20),
            (vec![], false)
        );
    }

    /// /coins past the relative 1e-6 is chainweb-data's tip lag only within
    /// the coinbase minted between the two tips (18.08092 KDA per height at 7.40M).
    /// Ours' /stats supply below chainweb-data's by what the
    /// heights of its `x-count-age` minted is explained; by more, or with no header, a diff.
    /// Ours above keeps the tip-gap rule.
    #[test]
    fn stats_supply_tolerance_widens_by_our_count_age() {
        let y = 379_866_205.03;
        // 1e-6 of the supply is about 380; 240 s = 8 heights = 480 at 60 per height.
        let lag = |by: f64, age: Option<f64>| stats_supply_lag(y - by, y, 100, 100, age);
        assert!(lag(800.0, Some(240.0)), "lags by its age");
        assert!(!lag(900.0, Some(240.0)), "lags by more than its age");
        assert!(!lag(800.0, None), "no header, no widening");
        assert!(!lag(800.0, Some(f64::NAN)));
        assert!(!lag(10.0, Some(240.0)), "inside 1e-6 is no lag");
        assert_eq!(count_age_heights(Some(241.0)), 9.0);
        assert_eq!(count_age_heights(Some(-5.0)), 0.0);
        // Ours above: the tip gap (240 heights at least), as before.
        assert!(stats_supply_lag(y + 10_000.0, y, 100, 100, None));
        assert!(!stats_supply_lag(y + 20_000.0, y, 100, 100, None));
    }

    /// The honoured `x-count-age` is capped at 360 s, the served WARN
    /// threshold. A stuck refresher (age 10,000 s, 1e6 s) widens nothing, and its header is a
    /// diff at `/~stats-count-age`; an age at the cap still widens (12 heights, 720 KDA).
    #[test]
    fn stats_count_age_is_capped_at_the_warn_threshold() {
        let y = 379_866_205.03;
        let lag = |by: f64, age: Option<f64>| stats_supply_lag(y - by, y, 100, 100, age);
        // Review probe 1: a lag of 1,000,000 KDA under an age of 1e6 s.
        assert!(!lag(1_000_000.0, Some(1e6)), "a stuck count widens nothing");
        // Inside ceil(10,000 / 30) x 60 = 20,040 KDA, yet past the cap: a diff.
        assert!(!lag(10_000.0, Some(10_000.0)));
        assert!(!lag(1_000.0, Some(361.0)), "one second past the cap");
        assert!(
            lag(1_000.0, Some(360.0)),
            "at the cap: 720 + 1e-6 of the supply"
        );
        assert_eq!(count_age_heights(Some(361.0)), 0.0);
        assert_eq!(count_age_heights(Some(360.0)), 12.0);
        // The header past the cap (or no age at all) is a diff; an honoured one, or none, not.
        for ok in [None, Some("0"), Some("120"), Some(" 360 ")] {
            assert!(stats_count_age_diff(ok).is_none(), "{ok:?}");
        }
        for bad in ["361", "10000", "-5", "inf", "NaN", "soon"] {
            let e = stats_count_age_diff(Some(bad)).expect(bad);
            assert_eq!(e.path, "/~stats-count-age");
            assert_eq!(e.a, Some(json!(bad)));
        }
    }

    /// The aged lag is ours' and has its own PROPOSED entry; the bare
    /// `/~stats-count-age` diff matches no entry, and the oracle's tip lag keeps its own.
    #[test]
    fn stats_count_age_hits_are_ours_not_the_oracles() {
        let al = crate::allowlist::Allowlist::load(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml"),
        )
        .unwrap();
        let classify = |path: &str| {
            let e = DiffEntry {
                path: path.into(),
                kind: DiffKind::Changed,
                a: Some(json!(1.0)),
                b: Some(json!(2.0)),
            };
            al.classify_request(&RouteKind::Stats, "/stats", &[], &[e])
        };
        let (left, ids) = classify("/~stats-count-age/coinsInCirculation");
        assert!(left.is_empty() && ids == vec!["stats-count-age-lag".to_string()]);
        let (left, ids) = classify("/~stats-count-age");
        assert_eq!((left.len(), ids.len()), (1, 0), "a stuck count is a diff");
        let (left, ids) = classify("/~oracle-lag/coinsInCirculation");
        assert!(left.is_empty() && ids == vec!["oracle-tip-lag".to_string()]);
    }

    /// `/orphans` is credited to the entry whose rule produced it, so
    /// each orphan entry is hit: account, events and /v1/txs to the ACCEPTED
    /// `oracle-orphan-rows`, /txs/tx (404) and /txs/txs to `orphan-rows-txs`; a request
    /// neither covers stays a diff (/txs/recent orphans are `cwd-recent-orphan-block`'s, which
    /// never moves rows under /orphans).
    #[test]
    fn orphan_entries_are_scoped_so_each_is_hit() {
        let al = crate::allowlist::Allowlist::load(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml"),
        )
        .unwrap();
        let orphans = [DiffEntry {
            path: "/orphans".into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(json!([{"blockHash": "x"}])),
        }];
        let id = |route: RouteKind, request: &str| {
            let (left, ids) = al.classify_request(&route, request, &[], &orphans);
            left.is_empty().then(|| ids.join(","))
        };
        let node_checked = Some("oracle-orphan-rows".to_string());
        let txs = Some("orphan-rows-txs".to_string());
        assert_eq!(
            id(RouteKind::Account, "/txs/account/k:ab?token=coin"),
            node_checked
        );
        let events = "/txs/events?modulename=coin&name=TRANSFER";
        assert_eq!(id(RouteKind::Events, events), node_checked);
        assert_eq!(id(RouteKind::V1Txs, "/v1/txs/k:ab/coin/250"), node_checked);
        assert_eq!(id(RouteKind::Tx, "/txs/tx?requestkey=YbvRG1"), txs);
        assert_eq!(id(RouteKind::Recent, "/txs/recent?limit=50"), None);
        assert_eq!(id(RouteKind::Search, "/txs/search?search=coin"), None);
        // /txs/txs is the request this entry is named for.
        assert_eq!(id(RouteKind::Txs, "/txs/txs?requestkey=YbvRG1"), txs);
    }

    #[test]
    fn coins_tolerance_scales_with_the_tip_gap() {
        // A live run, 04:43:29Z: A - B = 2,621.7 KDA, chainweb-data ~145 heights behind.
        let a: Value = serde_json::from_str("379699987.13176").unwrap();
        let b: Value = serde_json::from_str("379697365.43176").unwrap();
        let hit = coins_tip_lag(&a, &b, 7_400_100, 7_399_955).expect("145 heights");
        assert_eq!(hit.path, "/~oracle-lag/coins");
        let (left, ids) = crate::allowlist::Allowlist::load(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml"),
        )
        .unwrap()
        .classify_request(&RouteKind::Coins, "/coins", &[], &[hit]);
        assert!(left.is_empty() && ids == vec!["oracle-tip-lag".to_string()]);
        // No gap, or a gap whose coinbase (10 heights, 181 KDA) is too small: a diff.
        assert!(coins_tip_lag(&a, &b, 7_400_100, 7_400_100).is_none());
        assert!(coins_tip_lag(&a, &b, 7_400_100, 7_400_090).is_none());
        assert!(coins_tip_lag(&a, &b, 0, 7_399_955).is_none());
        // The side behind has the higher supply: a diff.
        assert!(coins_tip_lag(&b, &a, 7_400_100, 7_399_955).is_none());
        // chainweb-data ahead of A by 145 heights, its supply higher by as much: the gap.
        assert!(coins_tip_lag(&b, &a, 7_399_955, 7_400_100).is_some());
        // coins_tolerance_is_numeric's far value (9,987 KDA) stays a diff at 145 heights.
        let far: Value = serde_json::from_str("379690000.0").unwrap();
        assert!(coins_tip_lag(&a, &far, 7_400_100, 7_399_955).is_none());
        // Within the relative tolerance the diff code's own hit applies, not this one.
        let near: Value = serde_json::from_str("379699932.889").unwrap();
        assert!(coins_tip_lag(&a, &near, 7_400_100, 7_399_955).is_none());
    }

    /// A balance diff equal to coinbases of the heights between A's read
    /// and the node's is tip skew (a live-run record: 0.904046 over 2 heights).
    #[test]
    fn balances_coinbase_skew() {
        use kdx_node::{Details, Local};
        let guard = serde_json::json!({"keys": ["ab"], "pred": "keys-all"});
        let node = |bal: &str, height| Local::Found {
            value: Details {
                balance: bal.into(),
                guard: guard.clone(),
                guard_capped: false,
            },
            height,
            prev_hash: None,
        };
        let ours = |module: &str, bal: &str, as_of: u64| {
            serde_json::json!({"module": module, "chain": 12, "balance": bal,
                "guard": guard, "as_of_height": as_of, "stale": false})
        };
        let graph = |h: u64| if h >= 852_054 { 20 } else { 10 };
        let unsure = |row: Value, n| balance_diff(Some(&row), &n, &graph);
        // k:e7f7130f... chain 12, 07:38:17Z: one coinbase of 0.904046 over 2 heights.
        let (d, skew) = unsure(
            ours("coin", "32186.381987524380", 7_400_410),
            node("32187.286033524380", 7_400_412),
        );
        assert_eq!((d.len(), d[0].path.as_str(), skew), (1, "/balance", true));
        // Two coinbases over 2 heights: skew. Three, or one off by 1e-6, or the node lower
        // while ahead: a sure diff.
        assert!(coinbase_skew(
            "10.0",
            7_400_410,
            "11.808092",
            7_400_412,
            &graph
        ));
        assert!(!coinbase_skew(
            "10.0",
            7_400_410,
            "12.712138",
            7_400_412,
            &graph
        ));
        assert!(!coinbase_skew(
            "10.0",
            7_400_410,
            "10.904047",
            7_400_412,
            &graph
        ));
        assert!(!coinbase_skew(
            "10.904046",
            7_400_410,
            "10.0",
            7_400_412,
            &graph
        ));
        // The node behind A: A higher by one coinbase is skew too.
        assert!(coinbase_skew(
            "10.904046",
            7_400_412,
            "10.0",
            7_400_411,
            &graph
        ));
        // Same height, or another token: no coinbase between.
        assert!(!coinbase_skew(
            "10.0",
            7_400_412,
            "10.904046",
            7_400_412,
            &graph
        ));
        let (_, skew) = unsure(
            ours("free.token", "32186.381987524380", 7_400_410),
            node("32187.286033524380", 7_400_412),
        );
        assert!(!skew);
        // Before the 20-chain graph the reward is split over 10 chains.
        assert!(coinbase_skew("1.0", 100, "3.304523", 101, &graph));
    }

    #[test]
    fn only_keys_ignores_value_diffs() {
        let a = json!([{"requestKey": "x", "blockHash": "h", "gasLimit": null},
                       {"requestKey": "y", "blockHash": "h"}]);
        let b = json!([{"requestKey": "x", "blockHash": "h", "gasLimit": 600},
                       {"requestKey": "y", "blockHash": "o"}]);
        let o = only_keys_in_first(&a, &b);
        assert_eq!(o.len(), 1);
        assert_eq!(o[0]["requestKey"], "y");
    }

    #[test]
    fn query_account_reads_both_routes() {
        let r = |p: &str| Request::new(p.to_string(), crate::gen::Origin::Replay, None);
        assert_eq!(
            query_account(&r("/txs/account/k%3Aab12?chain=0&limit=50")),
            "k:ab12"
        );
        assert_eq!(query_account(&r("/v1/txs/k:ab12/coin/10")), "k:ab12");
        assert_eq!(query_account(&r("/txs/recent")), "");
    }

    #[test]
    fn lag_and_limit_helpers() {
        let mut v = json!([{"height": 9}, {"height": 7}, {"height": 5}, {"height": 5}]);
        assert_eq!(drop_above(&mut v, 7), 1);
        assert_eq!(min_height(&v), Some(5));
        drop_at_or_below(&mut v, 5);
        assert_eq!(len_of(&v), 1);
        assert_eq!(
            query_limit("/txs/account/k:a?token=coin&limit=10"),
            Some(10)
        );
        assert_eq!(query_limit("/txs/account/k:a"), None);
        assert_eq!(num_value(&json!("1.5")), Some(1.5));
    }

    /// 5E: the replica `/stats` supply tolerance follows the real tip gap, in the gap's
    /// direction.
    #[test]
    fn replica_supply_tolerance_follows_the_tip_gap() {
        let s = |x: f64| json!({"transactionCount": 1, "coinsInCirculation": x});
        let base = 379_720_725.947;
        // 120 heights apart at ~18 KDA per height: 2160 KDA, far over the 1e-6 tolerance.
        let (mut a, mut b) = (s(base + 2160.0), s(base));
        let pair = replica_supply_skew(&mut a, &mut b, 1120, 1000).expect("skew");
        assert_eq!(pair.1, json!(base));
        assert!(a.get("coinsInCirculation").is_none() && b.get("coinsInCirculation").is_none());
        assert_eq!(a.get("transactionCount"), Some(&json!(1)));
        // Same gap, B ahead: B holds the higher supply.
        let (mut a, mut b) = (s(base), s(base + 2160.0));
        assert!(replica_supply_skew(&mut a, &mut b, 1000, 1120).is_some());
        // The lagging side holding the higher supply is not skew.
        let (mut a, mut b) = (s(base), s(base + 2160.0));
        assert!(replica_supply_skew(&mut a, &mut b, 1120, 1000).is_none());
        assert!(a.get("coinsInCirculation").is_some());
        // More than the gap can mint (125 heights * 60 KDA + 1e-6 relative ~ 7880 KDA).
        let (mut a, mut b) = (s(base + 8000.0), s(base));
        assert!(replica_supply_skew(&mut a, &mut b, 1120, 1000).is_none());
        // Tips equal: up to the margin's worth either way.
        let (mut a, mut b) = (s(base), s(base + 200.0));
        assert!(replica_supply_skew(&mut a, &mut b, 1000, 1000).is_some());
        // Equal values: nothing to report.
        let (mut a, mut b) = (s(base), s(base));
        assert!(replica_supply_skew(&mut a, &mut b, 1120, 1000).is_none());
    }

    /// `kda-compare once` names the allowlist ids of an allowlisted outcome (it has no record).
    #[test]
    fn once_line_names_the_allowlist_ids() {
        let mut o = Outcome {
            allowlist_ids: vec!["stats-estimate".into(), "event-order".into()],
            class: "allowlisted".into(),
            record: None,
        };
        assert_eq!(
            o.summary_line(),
            "class=allowlisted allowlist=stats-estimate,event-order"
        );
        o.allowlist_ids.clear();
        o.class = "match".into();
        assert_eq!(o.summary_line(), "class=match");
    }

    /// A replica pair keeps the `/stats` tolerances (as `skew`) and nothing else, and its
    /// list clamp leaves a margin below the lower tip, so a chain trailing its side's tip
    /// does not show as missing top rows.
    #[test]
    fn replica_pair_tolerances_and_clamp() {
        // Two stores a few blocks apart: count and supply move inside the tolerances.
        let a = json!({"transactionCount": 1_000_000, "coinsInCirculation": 300_000_000.0});
        let b = json!({"transactionCount": 1_000_040, "coinsInCirculation": 300_000_093.0});
        let (rest, skew) = split_replica_skew(diff_route(&RouteKind::Stats, &a, &b));
        assert!(rest.is_empty(), "{rest:?}");
        assert!(skew);
        // Outside the tolerance it stays an unexplained diff.
        let c = json!({"transactionCount": 1_000_000, "coinsInCirculation": 300_500_000.0});
        let (rest, skew) = split_replica_skew(diff_route(&RouteKind::Stats, &a, &c));
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].path, "/coinsInCirculation");
        assert!(!skew);
        // Equal sides: a match, not skew.
        let (rest, skew) = split_replica_skew(diff_route(&RouteKind::Stats, &a, &a));
        assert!(rest.is_empty() && !skew);
        // Any other path is kept (no oracle allowlist entry applies to the pair).
        let (rest, skew) = split_replica_skew(vec![DiffEntry {
            path: ORACLE_LAG_PATH.into(),
            kind: DiffKind::Changed,
            a: None,
            b: None,
        }]);
        assert_eq!(rest.len(), 1);
        assert!(!skew);

        // List clamp: A's tip 100 on chain 0; B's tip 100 on chain 0, but B's chain 1 is
        // still at 97. Rows at 98..=100 on chain 1 exist on A only.
        let rows = |c1_top: u64| {
            let mut v = Vec::new();
            for h in (90..=100).rev() {
                v.push(json!({"chain": 0, "height": h}));
                if h <= c1_top {
                    v.push(json!({"chain": 1, "height": h}));
                }
            }
            Value::Array(v)
        };
        let (mut va, mut vb) = (rows(100), rows(97));
        // Both tips read 100 (B's chain 0 is at its tip), so the old clamp was 100.
        let naive = 100u64;
        let (mut na, mut nb) = (va.clone(), vb.clone());
        drop_above(&mut na, naive);
        drop_above(&mut nb, naive);
        assert_ne!(na, nb, "the old clamp at min(tipA, tipB) leaves a gap");
        let clamp = replica_clamp(100, 100);
        assert_eq!(clamp, 95);
        drop_above(&mut va, clamp);
        drop_above(&mut vb, clamp);
        assert_eq!(va, vb);
        assert_eq!(replica_clamp(3, 9), 0);
    }

    /// Event tie-break helpers: rows match by (requestKey, blockHash, idx); event lists
    /// compare as multisets at f64 precision; the node projection is the /v1/txs shape.
    #[test]
    fn event_tiebreak_helpers() {
        let a = json!({"requestKey": "r", "blockHash": "b", "events": []});
        let b = json!({"requestKey": "r", "blockHash": "b", "events": [1]});
        assert_eq!(row_key(&a), row_key(&b));
        assert_ne!(
            row_key(&a),
            row_key(&json!({"requestKey": "r", "blockHash": "c"}))
        );
        let x = json!([{"name": "coin.TRANSFER", "params": ["a", "b", 1.5]},
                       {"name": "coin.TRANSFER", "params": ["a", "m", 0.1]}]);
        let y = json!([{"name": "coin.TRANSFER", "params": ["a", "m", 0.1]},
                       {"name": "coin.TRANSFER", "params": ["a", "b", 1.5]}]);
        assert!(same_events(&x, &y));
        // The tie-break runs after numbers_as_f64 (seen live: chain 2.0 made it give up).
        let mut f = json!({"chain": 7, "height": 5});
        numbers_as_f64(&mut f);
        assert_eq!(row_chain(&f), Some(7));
        assert_eq!(row_chain(&json!({"chain": 19})), Some(19));
        assert_eq!(row_chain(&json!({"chain": 1.5})), None);
        // Numeric meta strings project as numbers (tx -rSHnkpP...).
        assert_eq!(crate::oracle::meta_num(json!("0.00000001")), json!(1e-8));
        assert_eq!(crate::oracle::meta_num(json!("600")), json!(600));
        assert_eq!(crate::oracle::meta_num(json!(1e-8)), json!(1e-8));
        assert_eq!(crate::oracle::meta_num(json!("abc")), json!("abc"));
        let z = json!([{"name": "coin.TRANSFER", "params": ["a", "m", 1.5]},
                       {"name": "coin.TRANSFER", "params": ["a", "b", 0.1]}]);
        assert!(!same_events(&x, &z));
        let poll = json!({"events": [
            {"name": "TRANSFER", "module": {"namespace": null, "name": "coin"},
             "moduleHash": "h", "params": ["a", "b", 1.5]},
            {"name": "X", "module": {"namespace": "n", "name": "m"}, "moduleHash": "h"}
        ]});
        assert_eq!(
            crate::oracle::v1txs_events(&poll),
            json!([{"name": "coin.TRANSFER", "params": ["a", "b", 1.5]},
                   {"name": "n.m.X", "params": []}])
        );
    }

    /// A tx whose events are equal in their own order, with a number only spelled another
    /// way (`7.60486248e-3` against `0.00760486248`), is not a reorder, and the differ has
    /// nothing on it. RED with the in-order check reverted (counted as a reorder).
    #[test]
    fn event_number_spelling_is_not_a_reorder() {
        let n = |t: &str| serde_json::from_str::<Value>(t).unwrap();
        let mut a = n(r#"[{"requestKey": "rk-1", "events": [
            {"name": "coin.TRANSFER", "params": ["k:a", "k:b", 7.60486248e-3]},
            {"name": "n.m.FEE", "params": ["k:a", 6.3432e-4]}]}]"#);
        let mut b = n(r#"[{"requestKey": "rk-1", "events": [
            {"name": "coin.TRANSFER", "params": ["k:a", "k:b", 0.00760486248]},
            {"name": "n.m.FEE", "params": ["k:a", 0.00063432]}]}]"#);
        assert_ne!(a, b);
        let (a0, b0) = (a.clone(), b.clone());
        assert_eq!(events_as_multiset(&mut a, &mut b), 0);
        assert_eq!((&a, &b), (&a0, &b0));
        assert!(crate::diff::diff_route(&RouteKind::V1Txs, &a, &b).is_empty());
    }

    /// A true order difference is still a reorder, also with a number spelled another way.
    /// RED if the in-order check took a reorder for equal.
    #[test]
    fn event_true_reorder_is_still_counted() {
        let n = |t: &str| serde_json::from_str::<Value>(t).unwrap();
        let mut a = n(r#"[{"requestKey": "rk-1", "events": [
            {"name": "coin.TRANSFER", "params": ["k:a", "k:b", 7.60486248e-3]},
            {"name": "n.m.FEE", "params": ["k:a", 1.0]}]}]"#);
        let mut b = n(r#"[{"requestKey": "rk-1", "events": [
            {"name": "n.m.FEE", "params": ["k:a", 1.0]},
            {"name": "coin.TRANSFER", "params": ["k:a", "k:b", 0.00760486248]}]}]"#);
        assert_eq!(events_as_multiset(&mut a, &mut b), 1);
        let mut a =
            n(r#"{"events": [{"name": "X", "params": [1]}, {"name": "Y", "params": [2]}]}"#);
        let mut b =
            n(r#"{"events": [{"name": "Y", "params": [2]}, {"name": "X", "params": [1]}]}"#);
        assert_eq!(events_as_multiset(&mut a, &mut b), 1);
    }
}
