//! The GraphQL replica pair: a logged GraphQL request replayed against ours (A) and a peer
//! (B), another host running our own build (`kda_indexer_graphql` as B; the config refuses a
//! peer on A's own host by its URL, and every run checks the instance id below).
//!
//! Two copies of the same build must give the same answer, so the pair has no allowlist (but
//! for two refusals, below), no field rules and no normalisers: the bodies compare exactly,
//! cursors included (our cursors are portable across instances). The only effects it removes
//! are the tip's:
//!
//! - **Tip clamp.** Root list rows above `min(tip A, tip B) - REPLICA_TIP_MARGIN` are dropped
//!   on both sides, as in the REST replica pair, and the pages are cut to their common prefix
//!   where a side's page reached further down only because the other dropped more rows. The
//!   root `pageInfo` is then set aside on both sides (its cursors point at dropped rows). An
//!   otherwise equal answer where the clamp dropped rows while the tips stood more than
//!   [`MAX_TIP_SKEW`] apart is [`REPLICA_TIP_SKEW`], not `match`.
//! - **Re-check.** A tip is `lastBlockHeight` with `networkInfo.totalDifficulty` (the sum of
//!   the 20 chain tips' weights, so a new block on any chain changes it). Each side's tip is
//!   read before and after the fetch. A difference with all four readings equal is a
//!   difference at one stable tip: `replica-diff`, not re-checked (but for balances, below).
//!   Otherwise the tips moved or the sides stood at different tips: the compare waits for both sides to show the same
//!   tip and runs again (at most [`RECHECKS`] times). A difference of balances alone at one
//!   stable tip runs again too, [`BALANCE_RECHECKS`] times with a pause: a host may count a
//!   block's reward a few seconds after its peer. A re-check that ends without a completed
//!   comparison (a side fails, times out or throttles, a node read stays incomplete, the tips
//!   keep moving) settles nothing: the first such difference is kept and refereed. Equal
//!   answers then are [`REPLICA_SETTLED`] (the first round's difference kept on the record); a
//!   difference at a stable common tip is `replica-diff`; tips that never settle leave
//!   `replica-tip-unsettled` with the last difference. Both classes are unexplained.
//!
//! What is never `match`:
//!
//! - **The same instance.** Every response of our API carries `x-kdx-instance`, a random id
//!   drawn once per process (`kdx_api::server::INSTANCE`). Each tip reading reads it on both
//!   sides. The first reading of an item must show two ids that differ; a peer that shows
//!   ours' id is ours reached by another address (its private IP, its DNS name, a balancer),
//!   so the pair is refused for the rest of the run ([`REPLICA_SAME_INSTANCE`], one error
//!   line in the log). An id that cannot be read refuses the item, by side: a tip answered
//!   without the id header is [`REPLICA_IDENTITY_UNREAD`] (a setup fault: a proxy that drops
//!   the header, or not our build); ours' tip answered but unread on an item's first reading
//!   (no `lastBlockHeight`, e.g. ours' own read cut by its deadline during a storage stall)
//!   is [`REPLICA_IDENTITY_UNREAD_OURS`] (not compared in the hourly check, never a
//!   pass); the peer's tip unread is [`REPLICA_IDENTITY_UNREAD_PEER`] (peer-error in the
//!   hourly check). Ours not answering its tip at all is `a-error`; a peer that does not
//!   answer is [`PEER_ERROR`].
//! - **A fault on both sides.** Two hosts of one build answer a store or read fault with the
//!   same body. When both answer a server fault ([`server_fault`]) the item is
//!   [`REPLICA_BOTH_FAULT`]: never equal (the hourly check fails it as unexplained). A fault
//!   on one side only is a difference.
//! - **A degraded read.** A side whose answer carries `extensions.nodeReadIncomplete: true`
//!   (docs/graphql.md) served what it had after a node read failed. The flag is set aside and
//!   the data compared. Equal data with the flag is never accepted as equal in a round: it is
//!   kept like a difference, so the re-check rounds fetch again, and equal data with no flag
//!   in a later round is [`REPLICA_SETTLED`] (the read was transient). Still flagged after the
//!   last round: only the peer flagged is [`PEER_ERROR`] (a read it could not make, not
//!   compared); ours flagged, alone or with the peer, is [`A_NODE_INCOMPLETE`], never a pass,
//!   which the hourly check asks again after its delay (as for `a-throttled`) and fails as
//!   ours-error only when ours is still flagged then. Different data stays a difference, the
//!   flag only noted. A peer-only flag whose data equal ours' says nothing about a gap both
//!   share, so it is shown but not judged.
//! - **Another build.** A difference while the two sides report different
//!   `graphConfiguration.version` strings is [`PEER_NOT_OUR_BUILD`] (unexplained), so a peer
//!   pointed at stock or caught mid-rollout is not read as a data defect.
//!
//! The allowlisted answers are refusals, not differences. One: both sides refuse a document at
//! validation that the stock schema and our own refuse too (`graphql::stock_invalid_query`);
//! it stays ours' `diff` when the peer answers anything else or nothing. The other: both sides refuse
//! the document as stock refuses one over its complexity limit (HTTP 500), and the checker's own cost of it is
//! over that limit (`Ctx::gql_refused_as_stock`). Nothing is compared then, and the hourly check
//! does not count it as compared. Such a refusal of ours stays `a-error` when the cost is not
//! over the limit or the peer answers anything else or nothing.
//!
//! Who of the two is wrong: a `replica-diff` (a difference at one stable tip) goes to the node
//! referee (`run::replica_referee`), which names the host the node shows wrong
//! (`host-divergence:a` or `host-divergence:peer`) or says it cannot (`node-undecided`), so a
//! difference at one stable tip is no longer returned as `replica-diff`. `replica-diff` is
//! still returned, not refereed and unexplained, when the peer answers a page fault that ours
//! did not. A balance-bearing operation is not compared while the peer lags the node
//! (`peer-lagging`).

use std::time::Duration;

use serde_json::{json, Map, Value};

use crate::graphql::{
    drop_above, edges_len, fetch_stop_entry, has_next, root_connection, root_response_keys,
    stock_invalid_query, truncate_edges, Answer, GqlOp,
};
use crate::report::{DiffEntry, DiffKind};
use crate::run::replica_referee::PEER_LAGGING;
use crate::run::{replica_clamp, Ctx, Outcome};
use crate::target::Target;

/// A difference between ours and the peer at one stable tip (unexplained).
pub const REPLICA_DIFF: &str = "replica-diff";
/// A difference while the tips kept moving: no stable common tip was seen in
/// [`RECHECKS`] re-checks (unexplained; not shown to be a tip effect).
pub const REPLICA_TIP_UNSETTLED: &str = "replica-tip-unsettled";
/// Ours still answered `extensions.nodeReadIncomplete` (a node read of its own failed) on the
/// last round, the data equal to the peer's. Not a pass; the hourly check asks again.
pub const A_NODE_INCOMPLETE: &str = "a-node-incomplete";
/// The peer did not answer (transport error, timeout, 5xx, 408 or 429): no compare.
pub const PEER_ERROR: &str = "peer-error";
/// A first difference that a re-check at a stable common tip found equal: the tip's. The
/// record keeps the first round's difference, so a recurring one shows (the hourly check's
/// timing, never equal).
pub const REPLICA_SETTLED: &str = "replica-settled";
/// Both sides answered a server fault ([`server_fault`]): never equal; unexplained hourly.
pub const REPLICA_BOTH_FAULT: &str = "replica-both-fault";
/// Equal answers after the clamp dropped rows while the tips stood more than
/// [`MAX_TIP_SKEW`] apart: a lagging side's newest rows were not compared.
pub const REPLICA_TIP_SKEW: &str = "replica-tip-skew";
/// A difference while the sides report different builds (`graphConfiguration.version`):
/// unexplained, but not read as a data defect of ours.
pub const PEER_NOT_OUR_BUILD: &str = "peer-not-our-build";
/// The peer answered with ours' instance id: the pair is refused for the rest of the run.
pub const REPLICA_SAME_INSTANCE: &str = "replica-same-instance";
/// A side answered its tip without its instance id: the item is refused, never compared.
pub const REPLICA_IDENTITY_UNREAD: &str = "replica-identity-unread";
/// Ours answered its tip but no tip could be read from it, on an item's first reading: the
/// item is refused, never compared (a passing stall of ours, not a setup fault).
pub const REPLICA_IDENTITY_UNREAD_OURS: &str = "replica-identity-unread-ours";
/// The peer answered its tip but no tip could be read from it, on an item's first reading:
/// the item is refused, never compared (a coverage loss on the peer, as [`PEER_ERROR`]).
pub const REPLICA_IDENTITY_UNREAD_PEER: &str = "replica-identity-unread-peer";

/// The response header with the process's instance id (`kdx_api::server::INSTANCE`).
pub const INSTANCE_HEADER: &str = "x-kdx-instance";
/// The widest tip gap (blocks) at which a clamped, otherwise equal answer is still `match`:
/// the indexer's default `ready_max_lag`.
pub const MAX_TIP_SKEW: u64 = 20;

/// Re-checks after a first difference that was not at one stable tip.
pub const RECHECKS: usize = 4;
/// Tip readings per re-check while waiting for both sides to show the same tip.
pub const TIP_POLLS: usize = 20;
/// Times a pair whose balances alone differ at one stable tip is compared again, each after
/// [`BALANCE_PAUSE`], before the difference stands.
pub const BALANCE_RECHECKS: usize = 3;
/// Pause between two tip readings of that wait.
const TIP_POLL_PAUSE: Duration = if cfg!(test) {
    Duration::from_millis(5)
} else {
    Duration::from_millis(500)
};

/// Pause before a balance re-check ([`BALANCE_RECHECKS`]): a host counts a block's reward
/// within a few seconds of its peer.
const BALANCE_PAUSE: Duration = if cfg!(test) {
    Duration::from_millis(5)
} else {
    Duration::from_secs(3)
};

/// The tip reading: one small document, the same on both sides.
pub const TIP_QUERY: &str =
    "{ lastBlockHeight networkInfo { totalDifficulty } graphConfiguration { version } }";

/// One side's tip as [`TIP_QUERY`] reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct PeerTip {
    pub height: u64,
    /// `networkInfo.totalDifficulty` (null when not answered).
    pub mark: Value,
    /// `graphConfiguration.version`.
    pub version: Option<String>,
    /// The [`INSTANCE_HEADER`] of the answer (`None`: absent or empty).
    pub instance: Option<String>,
}

impl PeerTip {
    /// Parses a [`TIP_QUERY`] answer; `None` without a `lastBlockHeight`.
    pub fn parse(v: &Value) -> Option<PeerTip> {
        let d = v.get("data")?;
        let h = d.get("lastBlockHeight")?;
        let height = h
            .as_u64()
            .or_else(|| h.as_str().and_then(|s| s.parse().ok()))?;
        Some(PeerTip {
            height,
            mark: d
                .pointer("/networkInfo/totalDifficulty")
                .cloned()
                .unwrap_or(Value::Null),
            version: d
                .pointer("/graphConfiguration/version")
                .and_then(Value::as_str)
                .map(str::to_string),
            instance: None,
        })
    }

    /// The same cut: the same height and the same chain-tip weight sum.
    pub fn same_cut(&self, o: &PeerTip) -> bool {
        self.height == o.height && self.mark == o.mark
    }

    fn show(t: Option<&PeerTip>) -> String {
        t.map_or_else(|| "unread".into(), |t| format!("{}/{}", t.height, t.mark))
    }
}

/// Why a side's tip was not read.
#[derive(Debug, Clone, PartialEq)]
pub enum TipMiss {
    /// No answer: transport error, timeout, 5xx, 408 or 429.
    Unanswered(String),
    /// An answer without a tip (another status, or no `lastBlockHeight`).
    Unread(String),
}

/// Both sides' tips at one moment.
#[derive(Debug, Clone, Default)]
pub struct PairTips {
    pub a: Option<PeerTip>,
    pub b: Option<PeerTip>,
    /// Why `a` (`b`) is `None`.
    pub a_miss: Option<TipMiss>,
    pub b_miss: Option<TipMiss>,
}

/// What one tip reading says about the two instances.
#[derive(Debug, Clone, PartialEq)]
pub enum Identity {
    /// Two ids, and they differ.
    Distinct,
    /// The same id on both sides: the peer is ours.
    Same(String),
    /// A side answered its tip without an id, and why.
    Unread(String),
    /// Ours' tip was not read (strict readings only), and why.
    OursUnread(String),
    /// The peer's tip was not read (strict readings only), and why.
    PeerUnread(String),
}

impl PairTips {
    /// Both read and on the same cut.
    pub fn same(&self) -> bool {
        matches!((&self.a, &self.b), (Some(x), Some(y)) if x.same_cut(y))
    }

    /// The instance ids of this reading. A side that answered its tip must carry an id. With
    /// `strict` (an item's first reading) both sides must have answered; otherwise a side
    /// that did not answer this reading is no evidence either way.
    pub fn identity(&self, strict: bool) -> Identity {
        fn id(t: &Option<PeerTip>) -> Option<Option<&str>> {
            t.as_ref().map(|t| t.instance.as_deref())
        }
        let miss =
            |m: &Option<TipMiss>| m.as_ref().map_or_else(String::new, |m| format!(" ({m:?})"));
        match (id(&self.a), id(&self.b)) {
            (Some(Some(x)), Some(Some(y))) if x == y => Identity::Same(x.to_string()),
            (Some(Some(_)), Some(Some(_))) => Identity::Distinct,
            (Some(None), _) => {
                Identity::Unread(format!("ours answered its tip without {INSTANCE_HEADER}"))
            }
            (_, Some(None)) => Identity::Unread(format!(
                "the peer answered its tip without {INSTANCE_HEADER}"
            )),
            _ if !strict => Identity::Distinct,
            (None, _) => Identity::OursUnread(format!("ours' tip unread{}", miss(&self.a_miss))),
            (_, None) => {
                Identity::PeerUnread(format!("the peer's tip unread{}", miss(&self.b_miss)))
            }
        }
    }

    /// The gap between the two sides' lowest heights in this reading (`None` unless both read).
    fn skew(&self, o: &PairTips) -> Option<u64> {
        let low = |x: &Option<PeerTip>, y: &Option<PeerTip>| {
            [x, y].into_iter().flatten().map(|t| t.height).min()
        };
        Some(low(&self.a, &o.a)?.abs_diff(low(&self.b, &o.b)?))
    }
}

/// A server fault in an answer: `errors` that hold any error not coded
/// `BAD_USER_INPUT` (uncoded included), with `data` absent or null, a requested root
/// missing or null, or any error coded `INTERNAL_SERVER_ERROR` or uncoded. A document whose
/// roots cannot be read counts every error as a fault. Errors that are all `BAD_USER_INPUT`
/// (a refused argument, the same on every host) are not a fault, and nor is a field nulled in
/// place by our own limit codes while every root holds data.
pub fn server_fault(a: &Answer, op: &GqlOp) -> bool {
    let errors = a
        .body
        .get("errors")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if errors == 0 {
        return false;
    }
    let codes = a.error_codes();
    if codes.len() == errors && codes.iter().all(|c| c == "BAD_USER_INPUT") {
        return false;
    }
    let roots_hold_data = match (
        a.body.get("data").and_then(Value::as_object),
        root_response_keys(op),
    ) {
        (Some(d), Some(keys)) => {
            !keys.is_empty() && keys.iter().all(|k| d.get(k).is_some_and(|v| !v.is_null()))
        }
        _ => false,
    };
    !roots_hold_data || codes.len() < errors || codes.iter().any(|c| c == "INTERNAL_SERVER_ERROR")
}

/// Removes a `true` `extensions.nodeReadIncomplete` from an answer body (and `extensions`
/// when that leaves it empty) and says whether it was set. Other extension members stay.
fn take_node_read_incomplete(body: &mut Value) -> bool {
    let Some(ext) = body.get_mut("extensions").and_then(Value::as_object_mut) else {
        return false;
    };
    let flagged = ext.get("nodeReadIncomplete") == Some(&Value::Bool(true));
    if flagged {
        ext.remove("nodeReadIncomplete");
        if ext.is_empty() {
            body.as_object_mut().map(|o| o.remove("extensions"));
        }
    }
    flagged
}

/// Whether every entry of a difference is a balance (`balance`, `totalBalance`).
fn balances_only(d: &[DiffEntry]) -> bool {
    let balance = |e: &DiffEntry| {
        let field = e.path.rsplit('/').next();
        e.path.starts_with("/data/") && matches!(field, Some("balance" | "totalBalance"))
    };
    !d.is_empty() && d.iter().all(balance)
}

/// Every reading of both sides before and after the fetch is the same cut.
pub fn stable(pre: &PairTips, post: &PairTips) -> bool {
    pre.same() && post.same() && matches!((&pre.a, &post.a), (Some(x), Some(y)) if x.same_cut(y))
}

/// The clamp height: the lowest tip read on either side, less the margin; `None` when no
/// tip was read.
pub fn clamp_of(pre: &PairTips, post: &PairTips) -> Option<u64> {
    let side = |x: &Option<PeerTip>, y: &Option<PeerTip>| {
        [x, y].into_iter().flatten().map(|t| t.height).min()
    };
    match (side(&pre.a, &post.a), side(&pre.b, &post.b)) {
        (Some(x), Some(y)) => Some(replica_clamp(x, y)),
        (Some(x), None) | (None, Some(x)) => Some(replica_clamp(x, x)),
        (None, None) => None,
    }
}

/// The replica compare of two answer bodies: the tip clamp on the root list (rows above
/// `clamp` dropped on both sides, pages cut to their common prefix where one side reached
/// further down only by the page limit, root `pageInfo` set aside), then an exact diff.
/// Returns the diff and the number of rows the clamp dropped.
pub fn replica_compare(
    a: &mut Value,
    b: &mut Value,
    clamp: Option<u64>,
) -> (Vec<DiffEntry>, usize) {
    let mut dropped = 0;
    if let (Some(cap), Some(da), Some(db)) = (
        clamp,
        a.get_mut("data").filter(|d| d.is_object()),
        b.get_mut("data").filter(|d| d.is_object()),
    ) {
        dropped = drop_above(da, cap) + drop_above(db, cap);
        if dropped > 0 {
            let (la, lb) = (edges_len(da), edges_len(db));
            if (la < lb && has_next(da)) || (lb < la && has_next(db)) {
                truncate_edges(da, la.min(lb));
                truncate_edges(db, la.min(lb));
            }
            for d in [da, db] {
                if let Some(c) = root_connection(d).and_then(Value::as_object_mut) {
                    c.remove("pageInfo");
                }
            }
        }
    }
    (exact_diff(a, b), dropped)
}

/// Exact structural diff: values equal only when equal as JSON (numbers by their text, no
/// float or time tolerance, arrays by position, objects by key).
pub fn exact_diff(a: &Value, b: &Value) -> Vec<DiffEntry> {
    let mut out = Vec::new();
    walk(a, b, &mut String::new(), &mut out);
    out
}

fn walk(a: &Value, b: &Value, path: &mut String, out: &mut Vec<DiffEntry>) {
    if out.len() >= crate::diff::MAX_ENTRIES {
        return;
    }
    let push = |out: &mut Vec<DiffEntry>, p: &str, kind, a: Option<&Value>, b: Option<&Value>| {
        if out.len() < crate::diff::MAX_ENTRIES {
            out.push(DiffEntry {
                path: if p.is_empty() { "/".into() } else { p.into() },
                kind,
                a: a.cloned(),
                b: b.cloned(),
            });
        }
    };
    match (a, b) {
        (Value::Object(ma), Value::Object(mb)) => {
            for (k, va) in ma {
                let len = path.len();
                path.push('/');
                path.push_str(&k.replace('~', "~0").replace('/', "~1"));
                match mb.get(k) {
                    Some(vb) => walk(va, vb, path, out),
                    None => push(out, path, DiffKind::Extra, Some(va), None),
                }
                path.truncate(len);
            }
            for (k, vb) in mb {
                if !ma.contains_key(k) {
                    let p = format!("{path}/{}", k.replace('~', "~0").replace('/', "~1"));
                    push(out, &p, DiffKind::Missing, None, Some(vb));
                }
            }
        }
        (Value::Array(xa), Value::Array(xb)) => {
            for i in 0..xa.len().max(xb.len()) {
                let len = path.len();
                path.push('/');
                path.push_str(&i.to_string());
                match (xa.get(i), xb.get(i)) {
                    (Some(va), Some(vb)) => walk(va, vb, path, out),
                    (Some(va), None) => push(out, path, DiffKind::Extra, Some(va), None),
                    (None, Some(vb)) => push(out, path, DiffKind::Missing, None, Some(vb)),
                    (None, None) => {}
                }
                path.truncate(len);
            }
        }
        _ if a == b => {}
        _ => push(out, path, DiffKind::Changed, Some(a), Some(b)),
    }
}

/// A status at which the side did not answer the request (no compare).
fn unanswered(status: u16) -> bool {
    status >= 500 || status == 408 || status == 429
}

/// A round that left a difference: both answers (as compared), the diff, the note and A's
/// tip after the fetch.
#[derive(Clone)]
struct Compared {
    a: Answer,
    b: Answer,
    d: Vec<DiffEntry>,
    note: String,
    a_tip: Option<u64>,
}

/// One fetch round's result.
enum Round {
    /// Both sides answered: the two answers.
    Both(Box<(Answer, Answer)>),
    /// A side did not answer or faulted: the outcome as it stands.
    Done(Box<Outcome>),
}

impl Ctx {
    /// One side's tip ([`TIP_QUERY`]) with its instance id, or why it was not read.
    pub(crate) async fn replica_tip(&self, t: &Target) -> Result<PeerTip, TipMiss> {
        self.count_request("graphql:replica-tip", &t.name, 1);
        let cap = t
            .post_json(&json!({ "query": TIP_QUERY }))
            .await
            .map_err(|e| TipMiss::Unanswered(format!("{e:#}")))?;
        if unanswered(cap.status) {
            return Err(TipMiss::Unanswered(format!("HTTP {}", cap.status)));
        }
        if cap.status != 200 {
            return Err(TipMiss::Unread(format!("HTTP {}", cap.status)));
        }
        let mut tip = serde_json::from_slice::<Value>(&cap.body)
            .ok()
            .and_then(|v| PeerTip::parse(&v))
            .ok_or_else(|| TipMiss::Unread("no lastBlockHeight in the answer".into()))?;
        tip.instance = cap
            .header(INSTANCE_HEADER)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        Ok(tip)
    }

    async fn replica_tips(&self, ta: &Target, tb: &Target) -> PairTips {
        let (a, b) = tokio::join!(self.replica_tip(ta), self.replica_tip(tb));
        let (a, a_miss) = match a {
            Ok(t) => (Some(t), None),
            Err(m) => (None, Some(m)),
        };
        let (b, b_miss) = match b {
            Ok(t) => (Some(t), None),
            Err(m) => (None, Some(m)),
        };
        PairTips {
            a,
            b,
            a_miss,
            b_miss,
        }
    }

    /// Waits for both sides to show the same tip: that reading, or `None` after
    /// [`TIP_POLLS`] readings. A reading whose instance ids are not distinct is returned at
    /// once, for the caller's [`Ctx::replica_gate`].
    async fn replica_same_tip(&self, ta: &Target, tb: &Target) -> Option<PairTips> {
        for i in 0..TIP_POLLS {
            if i > 0 {
                tokio::time::sleep(TIP_POLL_PAUSE).await;
            }
            let t = self.replica_tips(ta, tb).await;
            if t.same() || t.identity(false) != Identity::Distinct {
                return Some(t);
            }
        }
        None
    }

    /// The identity check of one tip reading (module notes): `None` when the two instances
    /// differ, else the refusal. The same instance refuses the pair for the rest of the run,
    /// with one error line.
    #[allow(clippy::too_many_arguments)]
    fn replica_gate(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        tb: &Target,
        tips: &PairTips,
        strict: bool,
    ) -> Option<Outcome> {
        if strict {
            if let Some(TipMiss::Unanswered(e)) = &tips.a_miss {
                return Some(self.gql_a_error(op, vars, ta, &tb.name, &format!("tip: {e}")));
            }
            if let Some(TipMiss::Unanswered(e)) = &tips.b_miss {
                return Some(self.replica_refusal(
                    op,
                    vars,
                    ta,
                    tb,
                    PEER_ERROR,
                    format!("peer tip: {e}"),
                ));
            }
        }
        match tips.identity(strict) {
            Identity::Distinct => None,
            Identity::Same(id) => {
                let first = self
                    .replica_refused
                    .lock()
                    .expect("replica_refused")
                    .insert((ta.name.clone(), tb.name.clone()));
                if first {
                    tracing::error!(
                        a = %ta.name,
                        peer = %tb.name,
                        "GraphQL replica pair refused for this run: the peer answers as the same \
                         instance as ours ({INSTANCE_HEADER} {id}), so it is not another host; fix \
                         the peer's url"
                    );
                }
                Some(self.replica_refusal(
                    op,
                    vars,
                    ta,
                    tb,
                    REPLICA_SAME_INSTANCE,
                    format!("the peer answers as ours' own instance ({INSTANCE_HEADER} {id}): pair refused for this run"),
                ))
            }
            Identity::Unread(why) => Some(self.replica_refusal(
                op,
                vars,
                ta,
                tb,
                REPLICA_IDENTITY_UNREAD,
                format!("instance not verified, not compared: {why}"),
            )),
            Identity::OursUnread(why) => Some(self.replica_refusal(
                op,
                vars,
                ta,
                tb,
                REPLICA_IDENTITY_UNREAD_OURS,
                format!("instance not verified, not compared: {why}"),
            )),
            Identity::PeerUnread(why) => Some(self.replica_refusal(
                op,
                vars,
                ta,
                tb,
                REPLICA_IDENTITY_UNREAD_PEER,
                format!("instance not verified, not compared: {why}"),
            )),
        }
    }

    fn replica_refusal(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        tb: &Target,
        class: &str,
        note: String,
    ) -> Outcome {
        self.gql_record(
            op,
            vars,
            ta,
            &tb.name,
            None,
            None,
            "",
            Vec::new(),
            class,
            &[],
            Some(note),
        )
    }

    /// Both fetches at once; a side that did not answer ends the compare.
    async fn replica_round(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        depth: u32,
    ) -> Round {
        let (ra, rb) = tokio::join!(
            self.gql_fetch(ta, op, vars, depth, true),
            self.gql_fetch(tb, op, vars, depth, true)
        );
        let done = |o: Outcome| Round::Done(Box::new(o));
        let a = match ra {
            Ok(a) if unanswered(a.status) => {
                // Stock's complexity refusal from both sides, the cost checked here, is no
                // fault (module notes). A peer that did not answer confirms nothing.
                let refused = match &rb {
                    Ok(b) => self.gql_refused_as_stock(op, vars, ta, &tb.name, &a, Some(b)),
                    Err(e) => Err(format!("HTTP {}; peer: {e:#}", a.status)),
                };
                return done(
                    refused.unwrap_or_else(|why| self.gql_a_error(op, vars, ta, &tb.name, &why)),
                );
            }
            Ok(a) => a,
            // Ours' follow-page fault, first-page fault or the merged-bytes cap: ours' diff,
            // but for a document both sides refuse at validation, invalid on stock's schema
            // and on ours.
            Err(e) => {
                let peer_refused = rb
                    .as_ref()
                    .is_err_and(|p| stock_invalid_query(op, p).is_some());
                if let Some(d) = stock_invalid_query(op, &e).filter(|_| peer_refused) {
                    return done(self.gql_fetch_stop(op, vars, ta, &tb.name, None, d, &e));
                }
                return done(match fetch_stop_entry(&e, true) {
                    Some(d) => self.gql_record(
                        op,
                        vars,
                        ta,
                        &tb.name,
                        None,
                        None,
                        "",
                        vec![d],
                        "diff",
                        &[],
                        Some(format!("{e:#}")),
                    ),
                    None => self.gql_a_error(op, vars, ta, &tb.name, &format!("{e:#}")),
                });
            }
        };
        let b = match rb {
            Ok(b) if unanswered(b.status) => {
                return done(self.gql_record(
                    op,
                    vars,
                    ta,
                    &tb.name,
                    Some(&a),
                    Some(b.status),
                    &b.raw,
                    Vec::new(),
                    PEER_ERROR,
                    &[],
                    Some(format!("peer HTTP {}", b.status)),
                ))
            }
            Ok(b) => b,
            Err(e) => {
                // The peer runs our build: its page faults are a difference from ours, which
                // answered; transport errors and timeouts are `peer-error`.
                let (class, d) = match fetch_stop_entry(&e, true) {
                    Some(mut d) => {
                        std::mem::swap(&mut d.a, &mut d.b);
                        (REPLICA_DIFF, vec![d])
                    }
                    None => (PEER_ERROR, Vec::new()),
                };
                return done(self.gql_record(
                    op,
                    vars,
                    ta,
                    &tb.name,
                    Some(&a),
                    None,
                    "",
                    d,
                    class,
                    &[],
                    Some(format!("peer: {e:#}")),
                ));
            }
        };
        if a.throttled() {
            return done(self.gql_a_throttled(op, vars, ta, &tb.name, &a));
        }
        if b.throttled() {
            // The peer (our build) throttled the checker's client: no answer to compare.
            return done(self.gql_record(
                op,
                vars,
                ta,
                &tb.name,
                Some(&a),
                Some(b.status),
                &b.raw,
                Vec::new(),
                PEER_ERROR,
                &[],
                Some("peer throttled this client after retries".into()),
            ));
        }
        Round::Both(Box::new((a, b)))
    }

    /// GraphQL ours vs a peer of our own build (module notes): exact answers at a common
    /// tip, with the tip clamp and the re-check, behind the identity check. A balance
    /// difference whose re-check was not completed stands, refereed, whatever ended it.
    pub(crate) async fn gql_vs_replica(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Outcome {
        let mut open = None;
        let o = self.replica_rounds(ta, tb, op, vars, &mut open).await;
        let Some((mut c, tips)) = open else {
            return o;
        };
        let (class, why) = self
            .gql_replica_referee(ta, tb, op, vars, (&c.a, &c.b), &tips)
            .await;
        let end = o.record.and_then(|r| r.note).unwrap_or_default();
        c.note.push_str(&format!(
            "; re-check not completed: {}: {end}; referee: {why}",
            o.class
        ));
        self.replica_record(op, vars, ta, tb, c, class)
    }

    /// The rounds of [`Ctx::gql_vs_replica`]. `open` is left holding the first balance
    /// difference seen at one stable tip (with that tip) when no later round completed a
    /// comparison: only equal answers, or a difference at a stable tip, clear it.
    async fn replica_rounds(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        open: &mut Option<(Compared, PairTips)>,
    ) -> Outcome {
        let pair = (ta.name.clone(), tb.name.clone());
        if self
            .replica_refused
            .lock()
            .expect("replica_refused")
            .contains(&pair)
        {
            return self.replica_refusal(
                op,
                vars,
                ta,
                tb,
                REPLICA_SAME_INSTANCE,
                "pair refused for this run: the peer answered as ours' own instance".into(),
            );
        }
        let depth = if crate::graphql_scope::root_scoped(&op.roots, vars) {
            self.cfg
                .follow_depth
                .max(crate::graphql_scope::MAX_PAGES as u32 - 1)
        } else {
            self.cfg.follow_depth
        };
        let mut last: Option<Compared> = None;
        let mut first: Option<Compared> = None;
        // Which sides flagged `nodeReadIncomplete` in the round held in `last` (equal data).
        let mut last_flag = (false, false);
        let mut balance_rechecks = 0;
        for round in 0..=RECHECKS {
            let pre = if round == 0 {
                let t = self.replica_tips(ta, tb).await;
                if let Some(o) = self.replica_gate(op, vars, ta, tb, &t, true) {
                    return o;
                }
                // Peer health: a balance-bearing answer of a peer lagging the node is not
                // compared.
                if let Some(why) = self.peer_lag_gate(op, t.b.as_ref().map(|x| x.height)).await {
                    return self.replica_refusal(op, vars, ta, tb, PEER_LAGGING, why);
                }
                t
            } else {
                match self.replica_same_tip(ta, tb).await {
                    Some(t) => {
                        if let Some(o) = self.replica_gate(op, vars, ta, tb, &t, false) {
                            return o;
                        }
                        t
                    }
                    None => {
                        if let Some(l) = last.as_mut() {
                            l.note.push_str(&format!(
                                "; tips never the same in {TIP_POLLS} readings"
                            ));
                        }
                        break;
                    }
                }
            };
            let (mut a, mut b) = match self.replica_round(ta, tb, op, vars, depth).await {
                Round::Both(x) => *x,
                Round::Done(o) => return *o,
            };
            let post = self.replica_tips(ta, tb).await;
            if let Some(o) = self.replica_gate(op, vars, ta, tb, &post, false) {
                return o;
            }
            let mut note = format!(
                "round {round}: tips A {} -> {}, B {} -> {}",
                PeerTip::show(pre.a.as_ref()),
                PeerTip::show(post.a.as_ref()),
                PeerTip::show(pre.b.as_ref()),
                PeerTip::show(post.b.as_ref()),
            );
            // A fault on both sides is not compared (module notes); one side's is a difference.
            if server_fault(&a, op) && server_fault(&b, op) {
                note.push_str(&format!(
                    "; both answered a server fault (ours {:?}, peer {:?}): not compared",
                    a.error_codes(),
                    b.error_codes()
                ));
                let d = exact_diff(&a.body, &b.body);
                let a_tip = post.a.as_ref().map(|t| t.height);
                let c = Compared {
                    a,
                    b,
                    d,
                    note,
                    a_tip,
                };
                return self.replica_record(op, vars, ta, tb, c, REPLICA_BOTH_FAULT);
            }
            // A side that flagged `extensions.nodeReadIncomplete` served a degraded read; the
            // flag is set aside for the data compare and acted on below.
            let (a_flag, b_flag) = (
                take_node_read_incomplete(&mut a.body),
                take_node_read_incomplete(&mut b.body),
            );
            for (flag, who) in [(a_flag, "ours"), (b_flag, "peer")] {
                if flag {
                    note.push_str(&format!("; {who} answered nodeReadIncomplete"));
                }
            }
            let clamp = clamp_of(&pre, &post);
            let (d, dropped) = replica_compare(&mut a.body, &mut b.body, clamp);
            if let Some(c) = clamp.filter(|_| dropped > 0) {
                note.push_str(&format!("; clamp dropped {dropped} rows above {c}"));
            }
            let a_tip = post.a.as_ref().map(|t| t.height);
            if d.is_empty() {
                // Equal data from a degraded read is not a pass, in no round: it is kept as
                // `first`/`last` and fetched again; a later clean round settles it.
                if a_flag || b_flag {
                    if let Some(f) = &first {
                        note.push_str(&format!("; first: {}", f.note));
                    }
                    let c = Compared {
                        a,
                        b,
                        d,
                        note,
                        a_tip,
                    };
                    if first.is_none() {
                        first = Some(c.clone());
                    }
                    last = Some(c);
                    last_flag = (a_flag, b_flag);
                    continue;
                }
                if let Some(mut c) = first.take() {
                    // Equal at a stable common tip after a first difference: the tip's.
                    *open = None;
                    c.note = format!("settled: {note}; first: {}", c.note);
                    return self.replica_record(op, vars, ta, tb, c, REPLICA_SETTLED);
                }
                let skew = pre.skew(&post).unwrap_or(0);
                if dropped > 0 && skew > MAX_TIP_SKEW {
                    note.push_str(&format!(
                        "; tips {skew} blocks apart (> {MAX_TIP_SKEW}): the newest rows of the side ahead were not compared"
                    ));
                    let c = Compared {
                        a,
                        b,
                        d,
                        note,
                        a_tip,
                    };
                    return self.replica_record(op, vars, ta, tb, c, REPLICA_TIP_SKEW);
                }
                return Outcome {
                    allowlist_ids: Vec::new(),
                    class: "match".into(),
                    record: None,
                };
            }
            let version = |x: &Option<PeerTip>, y: &Option<PeerTip>| {
                [x, y].into_iter().flatten().find_map(|t| t.version.clone())
            };
            let builds_differ = match (version(&pre.a, &post.a), version(&pre.b, &post.b)) {
                (Some(va), Some(vb)) if va != vb => {
                    note.push_str(&format!("; builds differ: A {va}, B {vb}"));
                    true
                }
                _ => false,
            };
            if let Some(f) = &first {
                note.push_str(&format!("; first: {}", f.note));
            }
            let mut c = Compared {
                a,
                b,
                d,
                note,
                a_tip,
            };
            let stable = stable(&pre, &post);
            // The tip says a block is indexed, not that its reward is in the balances: a host
            // may count it seconds after its peer. Balances get that time, a bounded number
            // of times; a difference that is still there stands.
            let recheck = stable
                && !builds_differ
                && balances_only(&c.d)
                && balance_rechecks < BALANCE_RECHECKS
                && round < RECHECKS;
            if recheck {
                balance_rechecks += 1;
                c.note.push_str("; balances differ: compared again");
                open.get_or_insert_with(|| (c.clone(), post));
                tokio::time::sleep(BALANCE_PAUSE).await;
            } else if stable {
                *open = None;
                // A difference at one stable tip: the node names the wrong host, or says
                // it cannot (`run::replica_referee`).
                let class = if builds_differ {
                    PEER_NOT_OUR_BUILD
                } else {
                    let (class, why) = self
                        .gql_replica_referee(ta, tb, op, vars, (&c.a, &c.b), &post)
                        .await;
                    c.note.push_str(&format!("; referee: {why}"));
                    class
                };
                return self.replica_record(op, vars, ta, tb, c, class);
            }
            if first.is_none() {
                first = Some(c.clone());
            }
            last = Some(c);
            last_flag = (false, false);
        }
        let c = last.expect("a round ran");
        let class = if last_flag.0 {
            A_NODE_INCOMPLETE
        } else if last_flag.1 {
            PEER_ERROR
        } else if c.note.contains("; builds differ: ") {
            PEER_NOT_OUR_BUILD
        } else {
            REPLICA_TIP_UNSETTLED
        };
        self.replica_record(op, vars, ta, tb, c, class)
    }

    fn replica_record(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        tb: &Target,
        c: Compared,
        class: &str,
    ) -> Outcome {
        let mut o = self.gql_record(
            op,
            vars,
            ta,
            &tb.name,
            Some(&c.a),
            Some(c.b.status),
            &c.b.raw,
            c.d,
            class,
            &[],
            Some(c.note),
        );
        if let Some(r) = o.record.as_mut() {
            r.a_tip_height = c.a_tip;
        }
        o
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tip(h: u64, m: u64) -> Option<PeerTip> {
        Some(PeerTip {
            height: h,
            mark: json!(m),
            version: None,
            instance: None,
        })
    }

    #[test]
    fn tips_parse_and_settle_only_on_one_cut() {
        let t = PeerTip::parse(&json!({"data": {"lastBlockHeight": 7,
            "networkInfo": {"totalDifficulty": 1.5}, "graphConfiguration": {"version": "0.1.0"}}}))
        .unwrap();
        assert_eq!((t.height, t.version.as_deref()), (7, Some("0.1.0")));
        assert!(PeerTip::parse(&json!({"data": {"lastBlockHeight": null}})).is_none());
        assert_eq!(
            PeerTip::parse(&json!({"data": {"lastBlockHeight": "9"}}))
                .unwrap()
                .height,
            9
        );
        let same = PairTips {
            a: tip(10, 1),
            b: tip(10, 1),
            ..Default::default()
        };
        // Same height, another chain moved: not the same cut.
        let moved = PairTips {
            a: tip(10, 1),
            b: tip(10, 2),
            ..Default::default()
        };
        assert!(stable(&same, &same));
        assert!(!stable(&same, &moved) && !stable(&moved, &same));
        assert!(!stable(
            &same,
            &PairTips {
                a: tip(10, 1),
                b: None,
                ..Default::default()
            }
        ));
        assert!(!stable(
            &same,
            &PairTips {
                a: tip(11, 3),
                b: tip(11, 3),
                ..Default::default()
            }
        ));
        assert_eq!(
            clamp_of(
                &same,
                &PairTips {
                    a: tip(12, 4),
                    b: tip(9, 0),
                    ..Default::default()
                }
            ),
            Some(4)
        );
        assert_eq!(clamp_of(&PairTips::default(), &PairTips::default()), None);
    }

    fn page(heights: &[u64], more: bool, count: u64) -> Value {
        let edges: Vec<Value> = heights
            .iter()
            .map(|h| json!({"cursor": format!("c{h}"), "node": {"height": h}}))
            .collect();
        json!({"data": {"blocks": {"totalCount": count, "edges": edges,
            "pageInfo": {"hasNextPage": more, "endCursor": "x"}}}})
    }

    #[test]
    fn clamp_drops_top_rows_and_cuts_to_the_common_prefix() {
        // A one block ahead: its page is shifted down by one row.
        let (mut a, mut b) = (
            page(&[21, 20, 19, 18], true, 9),
            page(&[20, 19, 18, 17], true, 9),
        );
        let (d, dropped) = replica_compare(&mut a, &mut b, Some(19));
        assert_eq!((d.len(), dropped), (0, 3));
        // No clamp: the same pages differ.
        let (mut a, mut b) = (
            page(&[21, 20, 19, 18], true, 9),
            page(&[20, 19, 18, 17], true, 9),
        );
        assert!(!replica_compare(&mut a, &mut b, None).0.is_empty());
        // Below the clamp a missing row stays a diff, and so does a count.
        let (mut a, mut b) = (page(&[18, 17, 16], false, 3), page(&[18, 16], false, 2));
        let (d, _) = replica_compare(&mut a, &mut b, Some(19));
        assert!(d.iter().any(|e| e.path == "/data/blocks/totalCount"));
        assert!(d.iter().any(|e| e.path.starts_with("/data/blocks/edges/1")));
    }

    #[test]
    fn exact_diff_has_no_tolerance() {
        let d = exact_diff(
            &json!({"t": "2024-01-01T00:00:00.000Z", "f": 1.0}),
            &json!({"t": "2024-01-01T00:00:00Z", "f": 1}),
        );
        assert_eq!(d.len(), 2, "{d:?}");
        assert!(exact_diff(
            &json!({"a": [1, {"b": null}]}),
            &json!({"a": [1, {"b": null}]})
        )
        .is_empty());
        let d = exact_diff(&json!({"a/b": 1}), &json!({"c": 1}));
        assert_eq!(d[0].path, "/a~1b");
        assert_eq!(d[0].kind, DiffKind::Extra);
        assert_eq!(d[1].kind, DiffKind::Missing);
    }

    fn id_tip(id: Option<&str>) -> Option<PeerTip> {
        let mut t = tip(10, 1);
        if let Some(t) = t.as_mut() {
            t.instance = id.map(str::to_string);
        }
        t
    }

    #[test]
    fn identity_needs_two_distinct_ids() {
        let r = |a, b| PairTips {
            a,
            b,
            ..Default::default()
        };
        assert_eq!(
            r(id_tip(Some("x")), id_tip(Some("y"))).identity(true),
            Identity::Distinct
        );
        assert_eq!(
            r(id_tip(Some("x")), id_tip(Some("x"))).identity(false),
            Identity::Same("x".into())
        );
        // An answered tip without an id refuses, strict or not.
        for strict in [true, false] {
            assert!(matches!(
                r(id_tip(Some("x")), id_tip(None)).identity(strict),
                Identity::Unread(_)
            ));
            assert!(matches!(
                r(id_tip(None), id_tip(Some("y"))).identity(strict),
                Identity::Unread(_)
            ));
        }
        // A side not read: refused on an item's first reading, by side; no evidence later.
        assert!(matches!(
            r(id_tip(Some("x")), None).identity(true),
            Identity::PeerUnread(_)
        ));
        assert!(matches!(
            r(None, id_tip(Some("y"))).identity(true),
            Identity::OursUnread(_)
        ));
        assert_eq!(
            r(None, id_tip(Some("y"))).identity(false),
            Identity::Distinct
        );
        assert_eq!(
            r(id_tip(Some("x")), None).identity(false),
            Identity::Distinct
        );
    }

    fn answer(body: Value) -> Answer {
        Answer {
            body,
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    }

    #[test]
    fn node_read_incomplete_is_taken_off_the_body() {
        let mut v = json!({"data": null, "extensions": {"nodeReadIncomplete": true}});
        assert!(take_node_read_incomplete(&mut v));
        assert_eq!(v, json!({"data": null}));
        let mut v =
            json!({"extensions": {"nodeReadIncomplete": true, "totalCountLowerBound": true}});
        assert!(take_node_read_incomplete(&mut v));
        assert_eq!(v, json!({"extensions": {"totalCountLowerBound": true}}));
        for mut v in [
            json!({"extensions": {"nodeReadIncomplete": false}}),
            json!({"extensions": {"other": true}}),
            json!({"data": null}),
        ] {
            let before = v.clone();
            assert!(!take_node_read_incomplete(&mut v));
            assert_eq!(v, before);
        }
    }

    #[test]
    fn server_faults() {
        let op = crate::graphql::replay_op(
            "query Q($h: Int) { block(height: $h) { hash } lastBlockHeight }",
            None,
        )
        .unwrap();
        let err = |code: Option<&str>| match code {
            Some(c) => json!([{"message": "x", "extensions": {"code": c}}]),
            None => json!([{"message": "x"}]),
        };
        let fault = |v: Value| server_fault(&answer(v), &op);
        assert!(fault(
            json!({"data": null, "errors": err(Some("INTERNAL_SERVER_ERROR"))})
        ));
        assert!(fault(json!({"errors": err(Some("INTERNAL_SERVER_ERROR"))})));
        // A root nulled by any non-input error, or an internal or uncoded error anywhere.
        assert!(fault(json!({"data": {"block": null, "lastBlockHeight": 5},
            "errors": err(Some("TIMEOUT"))})));
        assert!(fault(
            json!({"data": {"block": {"hash": null}, "lastBlockHeight": 5},
            "errors": err(Some("INTERNAL_SERVER_ERROR"))})
        ));
        assert!(fault(
            json!({"data": {"block": {"hash": null}, "lastBlockHeight": 5},
            "errors": err(None)})
        ));
        // Not faults: no errors, refused input, a field nulled in place under full roots.
        assert!(!fault(
            json!({"data": {"block": null, "lastBlockHeight": 5}})
        ));
        assert!(!fault(
            json!({"data": {"block": null, "lastBlockHeight": null},
            "errors": err(Some("BAD_USER_INPUT"))})
        ));
        assert!(!fault(
            json!({"data": {"block": {"hash": null}, "lastBlockHeight": 5},
            "errors": err(Some("LIMIT"))})
        ));
    }
}
