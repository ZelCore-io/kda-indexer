//! The node as referee of a replica difference: ours (A) and a peer host of our build
//! answered one request differently, so one of the two hosts is wrong. The referee asks the
//! chainweb node which, with the node proofs the harness already has, never a weaker one:
//!
//! - **REST** (`/txs/tx` and `/txs/txs` by request key): each side's answer goes through the
//!   node pair's own compare ([`Ctx::poll_compare`]: `/poll`, the canonical header and the
//!   signed command of the block's payload, field by field). Both answers are read once more
//!   for this, and they must still differ. A side matches the node only when that compare is
//!   `match` for a row it lists. The rows may differ only in fields that compare projects (a
//!   difference in any other field is the node's blind spot), and a `/txs/txs` answer of more
//!   than one row is not refereed (the node proves one canonical row, not the others' fields).
//! - **GraphQL** (a root connection): the rows each side lists are proven as the window
//!   referee proves an ours-only row ([`decide`] with every node check: canonicity, every
//!   selected field, `cmd`, `creationTime`, signers, cross-chain legs, the query's filter,
//!   duplicates). The answers may differ only in their rows: a difference in `totalCount`,
//!   `pageInfo`, row order or another root is the node's blind spot.
//!
//! A side is right only when the node proves it ([`Proof::Proven`]). The other is wrong when
//! the node refutes it, or when it lacks rows the node proves and otherwise lists the same.
//! Anything else (a read that fails or is capped, an unchecked field, a host lagging the node
//! by more than [`MAX_TIP_SKEW`], a route the node cannot prove) is [`NODE_UNDECIDED`]. Every
//! class here is unexplained: the referee names the host, it never explains a difference.
//!
//! Peer health: a balance-bearing GraphQL operation is not compared at all while the peer
//! lags the node by more than [`MAX_TIP_SKEW`] ([`PEER_LAGGING`], a coverage loss).

use serde_json::{json, Map, Value};

use super::{Ctx, Outcome};
use crate::diff::{diff_route, Paged};
use crate::gen::{OracleRef, Request, CHAIN_FROM_A};
use crate::graphql::{Answer, GqlOp};
use crate::graphql_replica::{PairTips, MAX_TIP_SKEW};
use crate::graphql_window::{
    decide, payload_members, prepare_in, root_selection, Filter, Reads, Rejection, Window,
};
use crate::normalize::{normalize, RouteKind};
use crate::oracle::CMD_FIELDS;
use crate::target::Target;

/// The node proves the peer's answer wrong and ours' right (unexplained).
pub const HOST_DIVERGENCE_PEER: &str = "host-divergence:peer";
/// The node proves ours' answer wrong and the peer's right (unexplained).
pub const HOST_DIVERGENCE_A: &str = "host-divergence:a";
/// The node cannot say which host is right (unexplained).
pub const NODE_UNDECIDED: &str = "node-undecided";
/// A balance-bearing operation not compared: the peer lags the node (not compared).
pub const PEER_LAGGING: &str = "peer-lagging";

/// REST replica differences the node referee checks in one run at most. Each check costs at
/// most seven node reads (the cut, then `/poll`, the header and the payload for each side)
/// and four reads of the two hosts, so a peer that differs on every request cannot multiply
/// the node's load. As the GraphQL side's [`crate::graphql_window::NODE_READS`] bounds one
/// compare, this bounds the run. Past it a difference stays [`NODE_UNDECIDED`] (unexplained).
pub const REST_REFEREE_RUN_CHECKS: usize = 200;

/// The referee's classes: each is a difference left unexplained, as `diff` is.
pub const REFEREE_CLASSES: [&str; 3] = [HOST_DIVERGENCE_A, HOST_DIVERGENCE_PEER, NODE_UNDECIDED];

/// Whether a record's class is an unexplained difference: `diff` or a referee class.
pub fn unexplained_class(c: &str) -> bool {
    c == "diff" || REFEREE_CLASSES.contains(&c)
}

/// Roots whose answers carry balances: a lagging peer's answer is not compared.
pub const BALANCE_ROOTS: &[&str] = &[
    "fungibleAccount",
    "fungibleChainAccount",
    "fungibleChainAccounts",
    "fungibleAccountsByPublicKey",
    "nonFungibleAccount",
    "nonFungibleChainAccount",
];

/// Request metrics label of the referee's reads.
const ROUTE: &str = "replica-referee";

/// What the node says of one side's answer.
#[derive(Debug, Clone, PartialEq)]
pub enum Proof {
    /// Every differing field the node holds, and it agrees.
    Proven,
    /// The node disagrees with the side (why).
    Refuted(String),
    /// The node cannot say (why).
    Undecided(String),
}

impl Proof {
    fn show(&self) -> String {
        match self {
            Proof::Proven => "matches the node".into(),
            Proof::Refuted(w) => format!("the node disagrees: {w}"),
            Proof::Undecided(w) => format!("not settled: {w}"),
        }
    }
}

/// The referee's class from the two sides' proofs. `a_only` (`b_only`): the side lists rows
/// the other does not. A side lacking rows is wrong only when the other's are all proven.
pub fn verdict(a: &Proof, b: &Proof, a_only: bool, b_only: bool) -> (&'static str, String) {
    let why = format!("ours {}; peer {}", a.show(), b.show());
    let wrong = |x: &Proof, x_only: bool, y_only: bool| {
        matches!(x, Proof::Refuted(_)) || (!x_only && y_only)
    };
    if *a == Proof::Proven && wrong(b, b_only, a_only) {
        (HOST_DIVERGENCE_PEER, why)
    } else if *b == Proof::Proven && wrong(a, a_only, b_only) {
        (HOST_DIVERGENCE_A, why)
    } else {
        (NODE_UNDECIDED, why)
    }
}

/// Whether a host at `host` lags the node at `node` by more than the lag tolerance.
pub fn lags(host: u64, node: u64) -> bool {
    node > host.saturating_add(MAX_TIP_SKEW)
}

/// A tx row less every field the node pair's compare projects
/// ([`crate::oracle::project_tx_detail`]): what the node cannot prove. Events keep their
/// other keys.
pub fn unproven_part(row: &Value) -> Value {
    let Value::Object(m) = row else {
        return row.clone();
    };
    let mut m = m.clone();
    for k in [
        "requestKey",
        "blockHash",
        "height",
        "chain",
        "blockTime",
        "result",
        "success",
        "gas",
        "logs",
        "txid",
        "continuation",
    ]
    .iter()
    .chain(CMD_FIELDS)
    {
        m.remove(*k);
    }
    if let Some(Value::Array(evs)) = m.get_mut("events") {
        for e in evs.iter_mut() {
            if let Value::Object(x) = e {
                x.remove("name");
                x.remove("params");
            }
        }
    }
    Value::Object(m)
}

/// The tx row of a `/txs/tx` or `/txs/txs` answer: `None` for no row (404 or an empty
/// list), `Err` for another status or more than one row.
fn one_row(route: RouteKind, p: &Paged) -> Result<Option<Value>, String> {
    let s = p.pages.first().map(|c| c.status).unwrap_or(0);
    if s == 404 {
        return Ok(None);
    }
    if s != 200 {
        return Err(format!("status {s}"));
    }
    let mut v = p.items.clone();
    normalize(&route, &mut v);
    match v {
        Value::Object(_) if route == RouteKind::Tx => Ok(Some(v)),
        Value::Array(mut rows) if route == RouteKind::Txs => match rows.len() {
            0 => Ok(None),
            1 => Ok(rows.pop()),
            n => Err(format!(
                "{n} rows: the node proves one canonical row, not the others' fields"
            )),
        },
        _ => Err("not a tx answer".into()),
    }
}

/// Edges of a root connection that the other side's list does not hold (as a multiset).
fn only_in(x: &[Value], y: &[Value]) -> Vec<Value> {
    let mut rest: Vec<&Value> = y.iter().collect();
    let mut out = Vec::new();
    for e in x {
        match rest.iter().position(|r| *r == e) {
            Some(i) => {
                rest.swap_remove(i);
            }
            None => out.push(e.clone()),
        }
    }
    out
}

/// The one root connection of an answer: (response key, edges).
fn connection(body: &Value) -> Result<(String, Vec<Value>), String> {
    let data = body
        .get("data")
        .and_then(Value::as_object)
        .ok_or("no data")?;
    if data.len() != 1 {
        return Err("not a single root".into());
    }
    let (k, v) = data.iter().next().ok_or("no root")?;
    let edges = v
        .get("edges")
        .and_then(Value::as_array)
        .filter(|_| v.get("pageInfo").is_some())
        .ok_or("the root is not a connection: the node proves only connection rows")?;
    Ok((k.clone(), edges.clone()))
}

/// The answer with its root connection's rows taken out.
fn without_rows(body: &Value, root: &str) -> Value {
    let mut b = body.clone();
    if let Some(c) = b.pointer_mut(&format!("/data/{root}")) {
        c["edges"] = json!([]);
    }
    b
}

fn errors(a: &Answer) -> bool {
    a.body
        .get("errors")
        .is_some_and(|e| !e.as_array().is_some_and(Vec::is_empty))
}

impl Ctx {
    /// The node's highest chain tip, read from its cut.
    async fn node_top(&self) -> Result<u64, String> {
        self.count_request(ROUTE, "node", 1);
        let cut = self
            .node
            .cut()
            .await
            .map_err(|e| format!("node cut: {e:#}"))?;
        cut.hashes
            .values()
            .map(|e| e.height)
            .max()
            .ok_or_else(|| "node cut: no chain".into())
    }

    /// `Ok` when both hosts' tips are known and neither lags the node: the referee never
    /// decides on a lagging host.
    async fn hosts_current(&self, a: Option<u64>, b: Option<u64>) -> Result<(), String> {
        let top = self.node_top().await?;
        for (who, t) in [("ours", a), ("the peer", b)] {
            match t {
                None => return Err(format!("{who}' tip unknown")),
                Some(h) if lags(h, top) => {
                    return Err(format!(
                        "{who} at {h} lags the node at {top} by more than {MAX_TIP_SKEW}"
                    ))
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    /// Takes one check from the REST referee's run cap; false once it is spent.
    fn take_rest_referee_check(&self) -> bool {
        self.rest_referee_checks
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
    }

    /// A REST replica pair's `diff` refereed by the node: the outcome's class becomes
    /// [`HOST_DIVERGENCE_A`], [`HOST_DIVERGENCE_PEER`] or [`NODE_UNDECIDED`], with the
    /// reason on the record's note.
    pub(super) async fn rest_replica_referee(
        &self,
        req: &Request,
        ta: &Target,
        tb: &Target,
        mut o: Outcome,
    ) -> Outcome {
        let (class, why) = if !self.take_rest_referee_check() {
            (
                NODE_UNDECIDED,
                format!("the REST referee's run cap ({REST_REFEREE_RUN_CHECKS} checks) is reached"),
            )
        } else {
            match self.rest_proofs(req, ta, tb).await {
                Ok((a, b)) => verdict(&a, &b, false, false),
                Err(w) => (NODE_UNDECIDED, w),
            }
        };
        o.class = class.to_string();
        if let Some(r) = o.record.as_mut() {
            r.class = class.to_string();
            let n = format!("referee: {why}");
            r.note = Some(match r.note.take() {
                Some(x) => format!("{x}; {n}"),
                None => n,
            });
        }
        o
    }

    async fn rest_proofs(
        &self,
        req: &Request,
        ta: &Target,
        tb: &Target,
    ) -> Result<(Proof, Proof), String> {
        let (chain, rk) = match &req.oracle {
            Some(OracleRef::Poll { chain, request_key })
                if matches!(req.route, RouteKind::Tx | RouteKind::Txs)
                    && crate::gen::is_request_key(request_key) =>
            {
                (*chain, request_key.clone())
            }
            _ => return Err(
                "the node proves no field of this route (only /txs/tx and /txs/txs by request key)"
                    .into(),
            ),
        };
        let (x, y) = tokio::join!(self.oracle_tip(ta), self.oracle_tip(tb));
        self.hosts_current(x, y).await?;
        let (pa, pb) = tokio::join!(self.fetch_a(req, ta), self.fetch_a(req, tb));
        let pa = pa.map_err(|e| format!("ours, read again: {e:#}"))?;
        let pb = pb.map_err(|e| format!("the peer, read again: {e:#}"))?;
        let ra = one_row(req.route, &pa).map_err(|w| format!("ours: {w}"))?;
        let rb = one_row(req.route, &pb).map_err(|w| format!("the peer: {w}"))?;
        // The chain the node is asked on: the request's, else the rows' (which must agree).
        let chain_of = |r: &Option<Value>| {
            r.as_ref()
                .and_then(|v| v.get("chain"))
                .and_then(Value::as_u64)
        };
        let chain = if chain == CHAIN_FROM_A {
            match (chain_of(&ra), chain_of(&rb)) {
                (Some(x), Some(y)) if x != y => {
                    return Err(format!("the sides name chains {x} and {y}"))
                }
                (Some(c), _) | (None, Some(c)) => c as u8,
                (None, None) => return Err("no row names the chain".into()),
            }
        } else {
            chain
        };
        match (&ra, &rb) {
            (None, None) => return Err("neither side lists the tx on the second read".into()),
            (Some(a), Some(b)) => {
                if diff_route(&req.route, a, b).is_empty() {
                    return Err("the difference did not recur on the second read".into());
                }
                let (ua, ub) = (unproven_part(a), unproven_part(b));
                if ua != ub {
                    let d = diff_route(&req.route, &ua, &ub);
                    let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).take(5).collect();
                    return Err(format!(
                        "the sides differ in fields the node does not hold: {}",
                        paths.join(", ")
                    ));
                }
            }
            _ => {}
        }
        let oa = self.poll_compare(req, ta, &pa, chain, &rk).await;
        let ob = self.poll_compare(req, tb, &pb, chain, &rk).await;
        Ok((proof_of(&oa, ra.is_some()), proof_of(&ob, rb.is_some())))
    }

    /// A GraphQL replica difference at one stable tip (the answers as compared, clamp
    /// applied), refereed by the node: the class and why.
    pub(crate) async fn gql_replica_referee(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        (a, b): (&Answer, &Answer),
        tips: &PairTips,
    ) -> (&'static str, String) {
        match self.gql_referee_rows(ta, tb, op, vars, a, b, tips).await {
            Ok(x) => x,
            Err(w) => (NODE_UNDECIDED, w),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn gql_referee_rows(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &Answer,
        b: &Answer,
        tips: &PairTips,
    ) -> Result<(&'static str, String), String> {
        if a.status != 200 || b.status != 200 || errors(a) || errors(b) {
            return Err("a side answered an error: the node proves rows, not errors".into());
        }
        let (ka, ea) = connection(&a.body)?;
        let (kb, eb) = connection(&b.body)?;
        if ka != kb {
            return Err("the sides answer different roots".into());
        }
        if without_rows(&a.body, &ka) != without_rows(&b.body, &kb) {
            return Err(
                "the sides differ outside the rows (count, pageInfo): the node cannot say".into(),
            );
        }
        let (a_only, b_only) = (only_in(&ea, &eb), only_in(&eb, &ea));
        if a_only.is_empty() && b_only.is_empty() {
            return Err("the same rows in another order: the node cannot say".into());
        }
        let (field, aliases) =
            root_selection(&op.query, &ka).ok_or_else(|| format!("no selection for {ka}"))?;
        if !aliases.is_empty() {
            return Err(format!(
                "the row selection has an alias ({})",
                aliases.join(", ")
            ));
        }
        self.hosts_current(
            tips.a.as_ref().map(|t| t.height),
            tips.b.as_ref().map(|t| t.height),
        )
        .await?;
        let mut st = Reads::labelled(ROUTE);
        let pa = self
            .rows_on_node(ta, op, vars, &field, &ka, &ea, &mut st)
            .await;
        let pb = self
            .rows_on_node(tb, op, vars, &field, &ka, &eb, &mut st)
            .await;
        // Row-level proof: each listed row is the node's, but not that the list is complete,
        // in order or within its `first:`/`last:` limit. So it may only name a host (an
        // unexplained class, as `verdict` returns nothing else) and never clear the item.
        let (class, why) = verdict(&pa, &pb, !a_only.is_empty(), !b_only.is_empty());
        Ok((
            class,
            format!("{why} (each listed row checked on the node; the list's completeness is not proven)"),
        ))
    }

    /// One side's rows, each proven on the node as the window referee proves an ours-only
    /// row (`decide` against an empty other side, with every row check).
    #[allow(clippy::too_many_arguments)]
    async fn rows_on_node(
        &self,
        t: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        field: &str,
        root: &str,
        rows: &[Value],
        st: &mut Reads,
    ) -> Proof {
        if rows.is_empty() {
            return Proof::Undecided("no rows".into());
        }
        let q = op.query.as_str();
        let conn = |rows: Vec<Value>| json!({"edges": rows, "pageInfo": {"hasNextPage": false}});
        let mut prep = match prepare_in(&conn(rows.to_vec()), &conn(Vec::new()), field) {
            Ok(p) => p,
            Err(w) => return Proof::Undecided(w),
        };
        prep.rules = self.cfg.graphql.field_rules.clone();
        prep.root = root.to_string();
        st.payload_members = payload_members(q);
        let filter = Filter::of(Some(q), Some(root), vars);
        let mut va = Vec::new();
        for r in &prep.a {
            let mut v = self.h7_verdict(t, r, false, st).await;
            self.h7_cmd_check(r, &mut v, st).await;
            self.h7_ctime_check(r, &mut v, st).await;
            self.h7_branch_check(r, &mut v, st).await;
            self.h7_signers_check(r, &mut v, &filter, st).await;
            self.h7_xchain_source_check(r, &mut v, st).await;
            va.push(Some(v));
        }
        let w = Window {
            max: u64::MAX,
            asc: root == "blocksFromHeight",
            filter: &filter,
            prefix: None,
        };
        let d = decide(&prep, &va, &[], &w);
        // A row the harness cannot check field by field is not a refutation.
        let (unchecked, refuted): (Vec<_>, Vec<_>) =
            d.rejected.iter().partition(|x| x.3 == Rejection::Unchecked);
        let why = |xs: Vec<&(Option<Value>, Option<Value>, String, Rejection)>| {
            xs.into_iter().map(|x| x.2.clone()).collect::<Vec<_>>()
        };
        let (unchecked, refuted) = (why(unchecked), why(refuted));
        let mut open = d.undecided.clone();
        open.extend(unchecked);
        if !open.is_empty() {
            return Proof::Undecided(open.join("; "));
        }
        if !refuted.is_empty() {
            return Proof::Refuted(refuted.join("; "));
        }
        if !d.grouped || d.ours.len() != prep.a.len() {
            return Proof::Undecided(format!("{} of {} rows settled", d.ours.len(), prep.a.len()));
        }
        Proof::Proven
    }

    /// `Some(PEER_LAGGING reason)` when `op` is balance-bearing and the peer at `peer_tip`
    /// lags the node. A node that cannot be read gates nothing (a difference then stays
    /// [`NODE_UNDECIDED`]).
    ///
    /// Lag only, for now: [`PEER_LAGGING`] is a coverage loss (not compared), not a wrong
    /// answer, and nothing alerts on it yet. The design's other gates (dirty balance rows,
    /// the drain, not ready in `/metrics`) and an alert on the `peer-lagging` share come with
    /// the T5 coverage floor (docs/comparison.md, "Replica pairs").
    pub(crate) async fn peer_lag_gate(&self, op: &GqlOp, peer_tip: Option<u64>) -> Option<String> {
        if !op.roots.iter().any(|r| BALANCE_ROOTS.contains(&r.as_str())) {
            return None;
        }
        let top = self.node_top().await.ok()?;
        match peer_tip {
            Some(h) if !lags(h, top) => None,
            Some(h) => Some(format!(
                "balance-bearing operation not compared: the peer at {h} lags the node at {top} by more than {MAX_TIP_SKEW}"
            )),
            None => Some("balance-bearing operation not compared: the peer's tip unknown".into()),
        }
    }
}

/// One side's node compare outcome as a proof. A side without a row is never proven (the
/// node was asked on one chain); a row is proven only by `match`, refuted only by `diff`.
fn proof_of(o: &Outcome, has_row: bool) -> Proof {
    let note = o
        .record
        .as_ref()
        .and_then(|r| r.note.clone())
        .unwrap_or_default();
    match o.class.as_str() {
        "match" if has_row => Proof::Proven,
        "match" => Proof::Undecided("no row: an absence the node shows on one chain only".into()),
        "diff" => {
            let paths: Vec<String> = o
                .record
                .as_ref()
                .map(|r| r.diff.iter().take(5).map(|e| e.path.clone()).collect())
                .unwrap_or_default();
            Proof::Refuted(format!("{} {note}", paths.join(", ")).trim().to_string())
        }
        c => Proof::Undecided(format!("node compare {c} {note}").trim().to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verdict_names_a_host_only_on_a_proof() {
        let p = Proof::Proven;
        let r = Proof::Refuted("x".into());
        let u = Proof::Undecided("y".into());
        assert_eq!(verdict(&p, &r, true, true).0, HOST_DIVERGENCE_PEER);
        assert_eq!(verdict(&r, &p, true, true).0, HOST_DIVERGENCE_A);
        // The peer lacks rows ours lists and the node proves.
        assert_eq!(verdict(&p, &p, true, false).0, HOST_DIVERGENCE_PEER);
        assert_eq!(verdict(&p, &p, false, true).0, HOST_DIVERGENCE_A);
        // Both proven with rows of their own, both refuted, or anything unsettled.
        assert_eq!(verdict(&p, &p, true, true).0, NODE_UNDECIDED);
        assert_eq!(verdict(&r, &r, true, true).0, NODE_UNDECIDED);
        assert_eq!(verdict(&p, &u, true, true).0, NODE_UNDECIDED);
        assert_eq!(verdict(&u, &r, true, true).0, NODE_UNDECIDED);
        assert_eq!(verdict(&r, &u, true, false).0, NODE_UNDECIDED);
    }

    /// Whatever the proofs, the verdict is a referee class: unexplained. The node referee
    /// can name a host, never clear a difference (row-level proof does not prove a list
    /// complete).
    #[test]
    fn verdict_never_clears() {
        let proofs = [
            Proof::Proven,
            Proof::Refuted("x".into()),
            Proof::Undecided("y".into()),
        ];
        for a in &proofs {
            for b in &proofs {
                for (ao, bo) in [(false, false), (true, false), (false, true), (true, true)] {
                    let c = verdict(a, b, ao, bo).0;
                    assert!(REFEREE_CLASSES.contains(&c), "{c}");
                    assert!(unexplained_class(c), "{c}");
                }
            }
        }
    }

    #[test]
    fn referee_classes_count_as_unexplained() {
        for c in [
            "diff",
            HOST_DIVERGENCE_A,
            HOST_DIVERGENCE_PEER,
            NODE_UNDECIDED,
        ] {
            assert!(unexplained_class(c), "{c}");
        }
        for c in ["match", "skew", PEER_LAGGING, "allowlisted"] {
            assert!(!unexplained_class(c), "{c}");
        }
    }

    #[test]
    fn lag_tolerance_is_the_ready_max_lag() {
        assert!(!lags(100, 120));
        assert!(lags(100, 121));
        assert!(!lags(130, 100));
    }

    #[test]
    fn unproven_part_keeps_only_what_the_node_does_not_hold() {
        let a = json!({"requestKey": "k", "gas": 5, "code": "x", "metadata": 1,
            "events": [{"name": "coin.TRANSFER", "params": [], "moduleHash": "m"}]});
        assert_eq!(
            unproven_part(&a),
            json!({"metadata": 1, "events": [{"moduleHash": "m"}]})
        );
    }
}
