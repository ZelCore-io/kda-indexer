//! Node checks of ours' REST list rows (checker-after-oracles design, T6b): the node pair
//! (`["compat", "node"]`) of `/txs/account`, `/txs/events`, `/v1/txs`, `/txs/search` and
//! `/txs/recent`, for every request of those routes (replay, random and seed alike).
//!
//! **Soundness, per row.** Up to [`NODE_ROWS_PER_ITEM`] rows of ours' answer are sampled
//! (all of them below that; above it, evenly spaced and deterministic). Their request keys go
//! to the node's `/poll` in batches per chain. Every sampled row with a request key must then
//! be in the node's canonical chain in the row's block at the row's height (`/poll`
//! `metaData`); after that, each route's existing proof decides the rest of the row:
//! - `/txs/account`: the row names the queried account, and
//!   [`orphan_rows::account_row_on_poll`] (blockTime, the TRANSFER at the row's `idx` with
//!   its accounts, token and exact amount).
//! - `/txs/events`: the event at the row's `idx` of the canonical block's payload output
//!   ([`orphan_rows::with_payload_events`]; never `/poll`'s, which re-renders params) has the
//!   row's name and params (strict JSON equality) and `moduleHash`, and the block time is the
//!   row's `blockTime`. A payload output that does not read is unchecked.
//! - `/v1/txs`: [`orphan_rows::v1tx_row_proof`] on the canonical header and the signed
//!   command of that block's payload (every field, and the row's TRANSFER naming the account).
//! - `/txs/search` and `/txs/recent`: [`orphan_rows::summary_row_proof`] (result, code,
//!   sender, creationTime, continuation, blockTime); for `search=` with one plain term the
//!   proven code must hold it, and `minheight`/`maxheight` must bound the row.
//!
//! **Selection.** A proven row must also be one the query selects ([`Selection`]): a row
//! that provably fails a filter (another chain, token, account, height range, event name,
//! module, request key or block) is a mismatch. A row whose selection is not provable here
//! (a LIKE pattern, a `param` or `search` term, an unknown parameter, a `+`) is not proven:
//! it counts as `unchecked` (and in `selection_unchecked`), never as `checked`.
//!
//! **Never weaker.** A row the node cannot prove is *unchecked*, never equal: a coinbase
//! row, a continuation (its history is not proven), a command that does not hash to its
//! request key. The block check above still runs on such a row first, so a row in the wrong
//! block is a mismatch whatever else it holds. A proof that fails is a mismatch, never
//! unchecked. A row that breaks ours' own contract (no request key, chain, height,
//! `blockHash` or `idx` on a non-coinbase row, a field ours' route does not list, no
//! `moduleHash` on an event) is a mismatch too.
//!
//! **`/txs/recent` completeness.** Ours lists the newest user txs, height descending. For the
//! heights strictly above its lowest listed height and up to its highest (at most
//! [`RECENT_WINDOW_HEIGHTS`] of them), every user tx in the node's canonical block of every
//! chain must be listed. Heights within [`REPLICA_TIP_MARGIN`] of the node's cut are not
//! checked (`window: "tip"`): a chain ours has not reached yet is timing, not a gap. The
//! window is opportunistic (on a live answer it is nearly always at the tip); its outcome is
//! in the stats (`window`), which the hourly check counts. Completeness of `/txs/recent` is
//! carried by the E1 probes, not by the replay.
//!
//! **Classes** (shared with the GraphQL node pairs): `node-diff` (any mismatch:
//! unexplained, never allowlisted), else `node-unreachable` (a node read failed: not
//! compared), else `node-unprovable` (nothing provable, ours not 2xx, or the item's cap or the
//! run's node read budget spent: not compared), else `match`. Every outcome carries a record
//! whose note is `node-rows <stats JSON>`; `replay-batch` prints the stats as `rows`.
//!
//! **Read budget.** Each read goes through [`Ctx::h7_take`] with [`Reads::rows`](crate::graphql_window::Reads::rows) set: the
//! compare's cap and the check's own budget, `node_rows_reads_per_hour` ([`Ctx::rows_budget`],
//! refilled each hour in `run`), never the GraphQL window referee's `node_budget`; and at most
//! `node_rows_item_reads` per item. Rows are sampled so the item's proofs fit its cap.

use std::collections::{BTreeMap, HashSet};

use super::offset_shift::{block_time_is, event_matches_node, event_selection, EventNodeDiff};
use super::orphan_rows::{
    exec_cmd, payload_output, summary_row_proof, v1tx_row_proof, EVENT_PROVEN, INTRINSIC,
    TRANSFER_PROVEN,
};
use super::*;

/// Rows of one answer checked at most; more are sampled evenly.
pub(crate) const NODE_ROWS_PER_ITEM: usize = 25;
/// The classes of the node pairs (shared with the GraphQL node pairs).
pub(crate) const NODE_DIFF: &str = "node-diff";
pub(crate) const NODE_UNREACHABLE: &str = "node-unreachable";
pub(crate) const NODE_UNPROVABLE: &str = "node-unprovable";
/// The record note's prefix; the stats JSON follows.
pub(crate) const NODE_ROWS_NOTE: &str = "node-rows ";
/// `/txs/recent`: heights of the completeness window at most.
pub(crate) const RECENT_WINDOW_HEIGHTS: u64 = 3;

/// The routes whose rows the node pair checks.
pub(crate) fn rows_route(r: RouteKind) -> bool {
    matches!(
        r,
        RouteKind::Account
            | RouteKind::Events
            | RouteKind::V1Txs
            | RouteKind::Search
            | RouteKind::Recent
    )
}

/// Indices of the rows checked out of `n`: all of them up to `k`, else `k` evenly spaced.
pub(crate) fn sample_rows(n: usize, k: usize) -> Vec<usize> {
    if n <= k {
        (0..n).collect()
    } else {
        (0..k).map(|i| i * n / k).collect()
    }
}

/// What one item's node check saw ("rows checked / rows listed").
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub(crate) struct RowStats {
    pub listed: usize,
    pub sampled: usize,
    /// Rows the node proved whole.
    pub checked: usize,
    pub mismatched: usize,
    /// Rows (or their fields) the node cannot prove.
    pub unchecked: usize,
    /// Rows not read: a node read failed.
    pub unavailable: usize,
    /// Rows not read: the item's read cap or the run's node read budget is spent.
    #[serde(default)]
    pub budget: usize,
    /// Rows proven true but whose selection by the query is not provable (also counted in
    /// `unchecked`).
    pub selection_unchecked: usize,
    /// Ours' status when it is not 2xx (nothing is checked then).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ours_status: Option<u16>,
    /// `/txs/recent`: `checked` (ran), `tip` (skipped near the node's tip), `wide`, `none`
    /// (no height above the lowest), `cap` (the item's read cap leaves no room), `budget`
    /// (the run's budget ran out), `unavailable` (a node read failed); absent elsewhere.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub window: Option<String>,
    pub window_blocks: usize,
    pub window_missing: usize,
}

/// One sampled row's verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RowVerdict {
    /// The node proves the row; `NotProvable` selection leaves it unchecked.
    Match(Selection),
    Mismatch(String),
    Unchecked(String),
    /// A node read failed.
    Unavailable(String),
    /// The item's cap or the run's budget is spent.
    Budget(String),
}

/// A `/v1/txs` row's verdict from [`v1tx_row_proof`]. A payload output that does not read
/// ([`payload_output`]: `Null`, or not the key's) is not compared: unchecked
/// (`node-unprovable`), never a node-diff and never a match.
pub(super) fn v1tx_verdict(
    r: &Value,
    p: &Value,
    hd: &Value,
    tx: &kdx_decode::DecodedTx,
    rk: &str,
    account: &str,
    ns: &str,
) -> RowVerdict {
    if let Err(w) = payload_output(tx, rk) {
        return RowVerdict::Unchecked(w);
    }
    match v1tx_row_proof(r, p, hd, tx, account, ns) {
        Ok(()) => RowVerdict::Match(Selection::Selected),
        Err(w) => RowVerdict::Mismatch(w),
    }
}

impl RowVerdict {
    /// A failed read: [`RowVerdict::Budget`] when a read cap or budget refused it
    /// ([`Ctx::h7_take`] and [`Ctx::rows_take`] say `read cap is reached` or `node reads per`),
    /// else [`RowVerdict::Unavailable`].
    pub(crate) fn read_failed(w: String) -> RowVerdict {
        if is_budget(&w) {
            RowVerdict::Budget(w)
        } else {
            RowVerdict::Unavailable(w)
        }
    }

    /// A proven row and its selection.
    fn proven(sel: Selection) -> RowVerdict {
        match sel {
            Selection::Excluded(w) => RowVerdict::Mismatch(w),
            sel => RowVerdict::Match(sel),
        }
    }
}

/// Whether a read error is a cap or budget refusal rather than a failed read.
pub(crate) fn is_budget(w: &str) -> bool {
    w.contains("read cap is reached") || w.contains("node reads per")
}

/// The class of an item from its stats.
pub(crate) fn rows_class(st: &RowStats) -> &'static str {
    if st.mismatched > 0 || st.window_missing > 0 {
        NODE_DIFF
    } else if st.unavailable > 0 || st.window.as_deref() == Some("unavailable") {
        NODE_UNREACHABLE
    } else if st.budget > 0
        || st.window.as_deref() == Some("budget")
        || st.ours_status.is_some()
        || (st.checked == 0 && st.window_blocks == 0)
    {
        NODE_UNPROVABLE
    } else {
        "match"
    }
}

fn s<'a>(r: &'a Value, k: &str) -> Option<&'a str> {
    r.get(k).and_then(Value::as_str)
}

fn non_null(r: &Value, k: &str) -> bool {
    r.get(k).is_some_and(|v| !v.is_null())
}

/// The block check every row passes first: `/poll` knows the tx (it is in the node's
/// canonical chain) in the row's block at the row's height.
pub(crate) fn row_in_block(r: &Value, p: Option<&Value>) -> Result<(), String> {
    let rk = s(r, "requestKey").unwrap_or("");
    let p = p.ok_or_else(|| format!("the node's /poll does not know {rk}"))?;
    if p.pointer("/metaData/blockHash").and_then(Value::as_str) != s(r, "blockHash") {
        return Err(format!("the node's /poll puts {rk} in another block"));
    }
    if p.pointer("/metaData/blockHeight").and_then(Value::as_u64) != row_height(r) {
        return Err(format!("the node's /poll puts {rk} at another height"));
    }
    Ok(())
}

/// A field of ours' row its route does not list: ours breaks its contract.
fn extra_field(r: &Value, proven: &[&str]) -> Option<String> {
    r.as_object().and_then(|m| {
        m.keys()
            .find(|k| !INTRINSIC.contains(&k.as_str()) && !proven.contains(&k.as_str()))
            .cloned()
    })
}

/// An account row after the block check.
pub(crate) fn account_row(req: &Request, r: &Value, p: &Value, account: &str) -> RowVerdict {
    let rk = s(r, "requestKey").unwrap_or("");
    if account.is_empty() {
        return RowVerdict::Unchecked("no queried account".into());
    }
    if s(r, "fromAccount") != Some(account) && s(r, "toAccount") != Some(account) {
        return RowVerdict::Mismatch(format!("ours' row {rk} does not name {account}"));
    }
    if let Some(k) = extra_field(r, TRANSFER_PROVEN) {
        return RowVerdict::Mismatch(format!("ours' row {rk} has field {k}, not in its route"));
    }
    if r.get("idx").is_none_or(Value::is_null) {
        return RowVerdict::Mismatch(format!("ours' row {rk} has no idx"));
    }
    match orphan_rows::account_row_on_poll(r, p) {
        Ok(()) => RowVerdict::proven(account_selection(req, r, account)),
        Err(w) => RowVerdict::Mismatch(w),
    }
}

/// An event row after the block check.
pub(crate) fn event_row(path_and_query: &str, r: &Value, p: &Value) -> RowVerdict {
    let rk = s(r, "requestKey").unwrap_or("");
    if let Some(k) = extra_field(r, EVENT_PROVEN) {
        return RowVerdict::Mismatch(format!("ours' row {rk} has field {k}, not in its route"));
    }
    let Some(idx) = r.get("idx").and_then(Value::as_u64) else {
        return RowVerdict::Mismatch(format!("ours' row {rk} has no idx"));
    };
    if !block_time_is(
        s(r, "blockTime"),
        p.pointer("/metaData/blockTime").and_then(Value::as_u64),
    ) {
        return RowVerdict::Mismatch(format!("ours' blockTime of {rk} is not the node's"));
    }
    match event_matches_node(r, p, idx) {
        Ok(()) => RowVerdict::proven(event_selection(path_and_query, r)),
        Err(EventNodeDiff::NodeNoModuleHash) => {
            RowVerdict::Unchecked(format!("the node's event {rk}/{idx} has no moduleHash"))
        }
        Err(EventNodeDiff::NoEvent) => {
            RowVerdict::Mismatch(format!("the node's tx {rk} has no event {idx}"))
        }
        Err(EventNodeDiff::NameParams) => RowVerdict::Mismatch(format!(
            "ours' event {rk}/{idx} is not the node's (name, params)"
        )),
        Err(EventNodeDiff::OursNoModuleHash) => {
            RowVerdict::Mismatch(format!("ours' event {rk}/{idx} has no moduleHash"))
        }
        Err(EventNodeDiff::ModuleHash) => {
            RowVerdict::Mismatch(format!("ours' moduleHash of {rk}/{idx} is not the node's"))
        }
    }
}

/// `/txs/search`: whether the query selects the row, on its proven code and height. `Err`: it
/// provably does not; `Ok(false)`: not provable here.
pub(crate) fn search_selects(path_and_query: &str, r: &Value) -> Result<bool, String> {
    let rk = s(r, "requestKey").unwrap_or("");
    let q = path_and_query.split_once('?').map_or("", |(_, q)| q);
    let h = row_height(r);
    let mut provable = !q.contains('+');
    let mut terms = Vec::new();
    for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
        match k.as_ref() {
            "search" => terms.push(v.to_string()),
            "minheight" | "maxheight" => match (v.parse::<u64>(), h) {
                (Ok(m), Some(h)) if (k == "minheight" && h < m) || (k == "maxheight" && h > m) => {
                    return Err(format!("ours' row {rk} at {h} is outside {k}={m}"))
                }
                (Ok(_), Some(_)) => {}
                _ => provable = false,
            },
            "limit" | "offset" | "next" => {}
            _ => provable = false,
        }
    }
    match terms.as_slice() {
        [t] if !t.contains(['%', '_', '\\']) && !q.contains('+') => {
            if s(r, "code").is_some_and(|c| c.contains(t.as_str())) {
                Ok(provable)
            } else {
                Err(format!("ours' code of {rk} does not hold the search term"))
            }
        }
        _ => Ok(false),
    }
}

impl Ctx {
    /// One node read of an item's budget: its own cap, then [`Ctx::h7_take`].
    pub(crate) fn rows_take(&self, st: &mut crate::graphql_window::Reads) -> Result<(), String> {
        let cap = self.cfg.node_rows_item_reads;
        if st.node >= cap {
            return Err(format!("the cap of {cap} node reads per item is reached"));
        }
        self.h7_take(st)
    }

    /// Takes one read from the REST node rows budget ([`Ctx::rows_budget`]); false once it is
    /// spent. [`Ctx::h7_take`] calls it for [`Reads::rows`](crate::graphql_window::Reads::rows) reads.
    pub(crate) fn take_rows_read(&self) -> bool {
        self.rows_budget
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
    }

    /// Room for `k` more reads within the item's own cap.
    fn rows_room(&self, st: &crate::graphql_window::Reads, k: usize) -> bool {
        st.node + k <= self.cfg.node_rows_item_reads
    }

    /// The canonical header at the row's place and the row's signed tx from its payload.
    async fn rows_block_tx(
        &self,
        c: u8,
        h: u64,
        bh: &str,
        rk: &str,
        st: &mut crate::graphql_window::Reads,
    ) -> Result<(Value, kdx_decode::DecodedTx), RowVerdict> {
        if !self.rows_room(st, 2) {
            return Err(RowVerdict::Budget(
                "the item's node read cap is reached".into(),
            ));
        }
        let hd = match self.h7_canonical(c, h, st).await {
            Ok(Some(hd)) => hd,
            Ok(None) => {
                return Err(RowVerdict::Unavailable(format!(
                    "no canonical header at chain {c} height {h}"
                )))
            }
            Err(w) => return Err(RowVerdict::read_failed(w)),
        };
        if s(&hd, "hash") != Some(bh) {
            return Err(RowVerdict::Mismatch(format!(
                "the node's canonical block at chain {c} height {h} is not ours' {bh}"
            )));
        }
        let tx = self
            .node_payload_tx(c, &hd, rk, st)
            .await
            .map_err(RowVerdict::read_failed)?;
        Ok((hd, tx))
    }

    /// A row's route proof after the block check.
    #[allow(clippy::too_many_arguments)]
    async fn rows_route_proof(
        &self,
        req: &Request,
        r: &Value,
        p: &Value,
        (c, h, bh, rk): (u8, u64, &str, &str),
        account: &str,
        ns: &str,
        st: &mut crate::graphql_window::Reads,
    ) -> RowVerdict {
        match req.route {
            RouteKind::Account => account_row(req, r, p, account),
            RouteKind::Events => {
                // The event is proven on the canonical block's payload output, never on
                // /poll's re-rendering of it (a module reference's `refSpec` sorted).
                let (_, tx) = match self.rows_block_tx(c, h, bh, rk, st).await {
                    Ok(x) => x,
                    Err(v) => return v,
                };
                match orphan_rows::with_payload_events(p, &tx, rk) {
                    Ok(q) => event_row(&req.path_and_query, r, &q),
                    Err(w) => RowVerdict::Unchecked(w),
                }
            }
            RouteKind::V1Txs | RouteKind::Search | RouteKind::Recent => {
                let hist: &[&str] = if req.route == RouteKind::V1Txs {
                    &[
                        "pactId",
                        "step",
                        "rollback",
                        "proof",
                        "initialCode",
                        "previousSteps",
                    ]
                } else {
                    &["initialCode", "previousSteps"]
                };
                if let Some(k) = hist.iter().find(|k| non_null(r, k)) {
                    return RowVerdict::Unchecked(format!(
                        "{rk} is a continuation ({k}): its history is not node-provable"
                    ));
                }
                let (hd, tx) = match self.rows_block_tx(c, h, bh, rk, st).await {
                    Ok(x) => x,
                    Err(v) => return v,
                };
                if let Err(w) = exec_cmd(&tx) {
                    return RowVerdict::Unchecked(w);
                }
                if req.route == RouteKind::V1Txs {
                    return v1tx_verdict(r, p, &hd, &tx, rk, account, ns);
                }
                if let Err(w) = summary_row_proof(r, p, Some(&hd), None, &tx) {
                    return RowVerdict::Mismatch(w);
                }
                if req.route == RouteKind::Recent {
                    return RowVerdict::Match(Selection::Selected);
                }
                match search_selects(&req.path_and_query, r) {
                    Ok(true) => RowVerdict::Match(Selection::Selected),
                    Ok(false) => RowVerdict::Match(Selection::NotProvable(
                        "the search query's selection".into(),
                    )),
                    Err(w) => RowVerdict::Mismatch(w),
                }
            }
            _ => RowVerdict::Unchecked("not a row route".into()),
        }
    }

    /// The node pair of a row route (module notes). `pa` is ours' answer (below 500).
    pub(super) async fn rows_vs_node(&self, req: &Request, ta: &Target, pa: &Paged) -> Outcome {
        self.rows_vs_node_stats(req, ta, pa).await.0
    }

    /// [`Ctx::rows_vs_node`] and what it saw.
    pub(super) async fn rows_vs_node_stats(
        &self,
        req: &Request,
        ta: &Target,
        pa: &Paged,
    ) -> (Outcome, RowStats) {
        let rows: Vec<Value> = pa.items.as_array().cloned().unwrap_or_default();
        let mut stats = RowStats {
            listed: rows.len(),
            ..RowStats::default()
        };
        let status = pa.pages[0].status;
        if !(200..300).contains(&status) {
            stats.ours_status = Some(status);
            return self.rows_outcome(req, ta, pa, Vec::new(), stats);
        }
        if !pa.items.is_array() {
            return self.rows_outcome(req, ta, pa, Vec::new(), stats);
        }
        let mut st = crate::graphql_window::Reads::labelled(req.route.as_str());
        st.rows = true;
        let account = query_account(req);
        let ns = crate::via_cwd::parse(&req.path_and_query).namespace;
        let mut verdicts: Vec<(usize, RowVerdict)> = Vec::new();
        let mut by_chain: BTreeMap<u8, Vec<usize>> = BTreeMap::new();
        // Reads per row at most: a `/poll` each, and the header and payload of its block
        // where the route's proof needs the signed command or the payload output's events.
        let per_row = if req.route == RouteKind::Account {
            1
        } else {
            3
        };
        // One read of slack: the first header read of an item can take one more.
        let k = NODE_ROWS_PER_ITEM.min(self.cfg.node_rows_item_reads.saturating_sub(1) / per_row);
        let idx = sample_rows(rows.len(), k);
        stats.sampled = idx.len();
        for i in idx {
            let r = &rows[i];
            match (
                s(r, "requestKey"),
                row_chain(r),
                row_height(r),
                s(r, "blockHash"),
            ) {
                (Some("<coinbase>"), ..) => {
                    verdicts.push((i, RowVerdict::Unchecked("a coinbase row".into())));
                }
                (Some(_), Some(c), Some(_), Some(_)) => {
                    by_chain.entry(c).or_default().push(i);
                }
                _ => verdicts.push((
                    i,
                    RowVerdict::Mismatch(format!(
                        "ours' row {i} has no request key, chain, height or blockHash"
                    )),
                )),
            }
        }
        // Batched /poll per chain, kept by (chain, request key): a genesis tx repeats its key
        // on several chains, each with its own block.
        let mut polls: HashMap<(u8, String), Value> = HashMap::new();
        let mut failed: HashMap<(u8, String), String> = HashMap::new();
        for (c, is) in &by_chain {
            let mut rks: Vec<String> = is
                .iter()
                .filter_map(|&i| s(&rows[i], "requestKey").map(str::to_string))
                .collect();
            rks.sort();
            rks.dedup();
            for chunk in rks.chunks(NODE_POLL_CHUNK) {
                let got = match self.rows_take(&mut st) {
                    Ok(()) => self
                        .node
                        .poll(*c, chunk)
                        .await
                        .map_err(|e| format!("poll failed: {e}")),
                    Err(w) => Err(w),
                };
                match got {
                    Ok(m) => {
                        for rk in chunk {
                            if let Some(v) = m.get(rk) {
                                polls.insert((*c, rk.clone()), v.clone());
                            }
                        }
                    }
                    Err(w) => {
                        for rk in chunk {
                            failed.insert((*c, rk.clone()), w.clone());
                        }
                    }
                }
            }
        }
        for (c, is) in &by_chain {
            for &i in is {
                let r = &rows[i];
                let rk = s(r, "requestKey").unwrap_or("");
                let key = (*c, rk.to_string());
                let v = if let Some(w) = failed.get(&key) {
                    RowVerdict::read_failed(w.clone())
                } else if let Err(w) = row_in_block(r, polls.get(&key)) {
                    RowVerdict::Mismatch(w)
                } else {
                    let (h, bh) = (row_height(r).unwrap_or(0), s(r, "blockHash").unwrap_or(""));
                    let p = &polls[&key];
                    self.rows_route_proof(req, r, p, (*c, h, bh, rk), &account, &ns, &mut st)
                        .await
                };
                verdicts.push((i, v));
            }
        }
        let mut diff = Vec::new();
        verdicts.sort_by_key(|(i, _)| *i);
        for (i, v) in verdicts {
            match v {
                RowVerdict::Match(Selection::Selected) => stats.checked += 1,
                RowVerdict::Match(_) => {
                    stats.unchecked += 1;
                    stats.selection_unchecked += 1;
                }
                RowVerdict::Unchecked(_) => stats.unchecked += 1,
                RowVerdict::Unavailable(_) => stats.unavailable += 1,
                RowVerdict::Budget(_) => stats.budget += 1,
                RowVerdict::Mismatch(why) => {
                    stats.mismatched += 1;
                    diff.push(DiffEntry {
                        path: format!("/{i}/~node-row"),
                        kind: DiffKind::Changed,
                        a: rows[i].get("requestKey").cloned(),
                        b: Some(Value::String(why)),
                    });
                }
            }
        }
        if req.route == RouteKind::Recent {
            self.recent_window(&rows, &mut st, &mut stats, &mut diff)
                .await;
        }
        self.rows_outcome(req, ta, pa, diff, stats)
    }

    /// `/txs/recent` completeness (module notes).
    async fn recent_window(
        &self,
        rows: &[Value],
        st: &mut crate::graphql_window::Reads,
        stats: &mut RowStats,
        diff: &mut Vec<DiffEntry>,
    ) {
        let hs: Vec<u64> = rows.iter().filter_map(row_height).collect();
        let (Some(&lo), Some(&hi)) = (hs.iter().min(), hs.iter().max()) else {
            stats.window = Some("none".into());
            return;
        };
        if hs.len() != rows.len() {
            stats.window = Some("unavailable".into());
            return;
        }
        if hi == lo {
            stats.window = Some("none".into());
            return;
        }
        if hi - lo > RECENT_WINDOW_HEIGHTS {
            stats.window = Some("wide".into());
            return;
        }
        let cut = match self.rows_take(st) {
            Ok(()) => self.node.cut().await.map_err(|e| format!("{e}")),
            Err(w) => Err(w),
        };
        let cut = match cut {
            Ok(c) => c,
            Err(w) => {
                stats.window = Some(window_failed(&w).into());
                return;
            }
        };
        let mut places = Vec::new();
        for h in lo + 1..=hi {
            for &c in self.graph.chains_at(h) {
                let top = cut.hashes.get(&c).map(|e| e.height);
                if top.is_none_or(|t| h.saturating_add(REPLICA_TIP_MARGIN) > t) {
                    stats.window = Some("tip".into());
                    return;
                }
                places.push((c, h));
            }
        }
        if !self.rows_room(st, 2 * places.len()) {
            stats.window = Some("cap".into());
            return;
        }
        let ours: HashSet<&str> = rows.iter().filter_map(|r| s(r, "requestKey")).collect();
        let mut missing = Vec::new();
        for (c, h) in places {
            let hd = match self.h7_canonical(c, h, st).await {
                Ok(Some(hd)) => hd,
                Ok(None) => {
                    stats.window = Some("unavailable".into());
                    return;
                }
                Err(w) => {
                    stats.window = Some(window_failed(&w).into());
                    return;
                }
            };
            let Some(ph) = s(&hd, "payloadHash") else {
                stats.window = Some("unavailable".into());
                return;
            };
            let block = match self.h7_payload(c, ph, st).await.and_then(|p| {
                crate::gen::random::decode_checked(&hd, &p).map_err(|e| format!("{e:#}"))
            }) {
                Ok(b) => b,
                Err(w) => {
                    stats.window = Some(window_failed(&w).into());
                    return;
                }
            };
            stats.window_blocks += 1;
            for t in block.txs {
                let rk = t.hash.to_b64url();
                if !ours.contains(rk.as_str()) {
                    missing.push((c, h, rk));
                }
            }
        }
        stats.window = Some("checked".into());
        stats.window_missing = missing.len();
        for (c, h, rk) in missing {
            diff.push(DiffEntry {
                path: "/~node-recent-missing".into(),
                kind: DiffKind::Missing,
                a: None,
                b: Some(json!({"chain": c, "height": h, "requestKey": rk})),
            });
        }
    }

    fn rows_outcome(
        &self,
        req: &Request,
        ta: &Target,
        pa: &Paged,
        diff: Vec<DiffEntry>,
        stats: RowStats,
    ) -> (Outcome, RowStats) {
        let o = self.rows_outcome_as(req, ta, pa, diff, &stats, rows_class(&stats));
        (o, stats)
    }

    /// The outcome of a row check with `stats`, as `class`.
    pub(super) fn rows_outcome_as(
        &self,
        req: &Request,
        ta: &Target,
        pa: &Paged,
        diff: Vec<DiffEntry>,
        stats: &RowStats,
        class: &str,
    ) -> Outcome {
        let note = format!(
            "{NODE_ROWS_NOTE}{}",
            serde_json::to_string(stats).unwrap_or_default()
        );
        let rec = self.record(
            req,
            ta,
            "node",
            Some(pa),
            None,
            String::new(),
            diff,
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
}

/// The window outcome of a failed read: `budget` for a cap or budget refusal.
fn window_failed(w: &str) -> &'static str {
    if is_budget(w) {
        "budget"
    } else {
        "unavailable"
    }
}

/// The stats of a node-rows record, when it is one.
pub(crate) fn rows_stats(rec: &DiffRecord) -> Option<Value> {
    rec.note
        .as_deref()
        .and_then(|n| n.strip_prefix(NODE_ROWS_NOTE))
        .and_then(|j| serde_json::from_str(j).ok())
}
