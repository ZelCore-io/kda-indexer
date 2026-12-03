//! Node checks of replayed GraphQL requests (`replay-batch`, the `["<ours>", "node"]` pair):
//! the answer ours served for a logged request is checked against the chainweb node, with the
//! node proofs the window referee already has and never a weaker one.
//!
//! | Root | What the node proves |
//! |---|---|
//! | `transaction(requestKey)` | the row as the window referee proves an ours-only row ([`decide`]: canonicity by `/poll` and the cut's branch, every selected field, `cmd`, `creationTime`, signers, cross-chain legs, the filter); a `null` answer by `/poll` on the asked chains (the node holds no such tx, or holds it in another block than `blockHash`) |
//! | `transactions(blockHash)` | the block's canonicity on the cut's branch first (a block off it: unprovable, its rows not refuted as orphans); then every row as above, and the list exact: the request keys of the block's payload, with a complete first page (never for `after`, `before` or `last`); `totalCount` when it is the number of rows listed |
//! | `blocksFromHeight` | every row against the canonical header at its height (every selected field, [`crate::graphql_window::block_fields`]), and the list complete only for a complete first page (never for `after`, `before` or `last`) of a range below the node's cut less [`REPLICA_TIP_MARGIN`] of at most [`BLOCKS_PAIRS_MAX`] (chain, height) pairs, on distinct chains (the request's, or the chain graph's when it names none; an empty list unprovable) each in the chain graph for the whole range: every pair listed once, a missing pair a difference only when the node's canonical header there is read (within the read cap) |
//! | `lastBlockHeight` | the node's highest chain at most [`MAX_TIP_SKEW`] above ours and at most [`LAST_HEIGHT_ABOVE`] below it; a difference is checked again after a short wait |
//! | `pactQuery` | each item's `status`, `result` and `error` against the node's own `/local` of the same code and data ([`query_cmd`]); code that reads the command's metadata is not checked, and ours' own server errors (`[ERROR][...]`, `"{}"`, [`pact_server_error`]) are unprovable, never compared as Pact errors |
//!
//! Classes: `match` only when every selected field is proven. [`NODE_DIFF`]: the node refutes
//! the answer (unexplained). [`NODE_UNREACHABLE`]: a node read failed (not compared).
//! [`NODE_UNPROVABLE`]: a field or a part of the list the node cannot prove (a cut page, a range
//! that reaches the tip, an unchecked field, the read cap): not compared, never equal. A
//! difference within [`REPLICA_TIP_MARGIN`] of the node's cut (or any `pactQuery` or
//! `lastBlockHeight` difference, which read a moving tip) is checked once more from scratch: equal
//! then is `skew` (timing), still different is [`NODE_DIFF`]. Edge cursors and
//! `pageInfo` cursors are no node facts and are left out, as the window referee leaves them.
//! The class names are shared with the REST node checks. In the hourly v2 verdict they count
//! toward node coverage only on a pair whose A side is ours.
//! A root shape not in the table gets no node outcome (the pair is not run for it). No
//! allowlist applies.

use std::collections::{BTreeSet, HashMap};

use serde_json::{json, Map, Value};

use crate::graphql::{GqlOp, VarDefault, PACT_ROOTS};
use crate::graphql_replica::MAX_TIP_SKEW;
use crate::graphql_window::{
    block_request_keys, decide, payload_members, prepare_in, root_args, same_value, Filter, Reads,
    Rejection, Verdict, Window,
};
use crate::report::{DiffEntry, DiffKind};
use crate::run::{Ctx, Outcome, REPLICA_TIP_MARGIN};
use crate::target::Target;

/// The node refutes ours' answer (hourly: unexplained).
pub const NODE_DIFF: &str = "node-diff";
/// A node read failed: not compared.
pub const NODE_UNREACHABLE: &str = "node-unreachable";
/// The node cannot prove the answer (or a part of it): not compared, never equal.
pub const NODE_UNPROVABLE: &str = "node-unprovable";
/// A near-tip difference that a second check found equal (hourly: timing).
pub const NODE_SKEW: &str = "skew";
/// Request metrics label of these reads.
const ROUTE: &str = "graphql-node-replay";
/// `pactQuery` items one request is checked for, at most (each costs one `/local`).
pub const PACT_ITEMS: usize = 10;
/// `pactQuery` code naming any of these reads the command's own metadata (time, hash,
/// sender, gas) or signatures, which ours' command and the harness's do not share: unchecked.
const PACT_META: &[&str] = &[
    "chain-data",
    "tx-hash",
    "env-",
    "read-msg",
    "read-keyset",
    "read-integer",
    "read-decimal",
    "read-string",
    "enforce-keyset",
    "enforce-guard",
    "create-user-guard",
    "keyset-ref-guard",
    "describe-keyset",
    "with-capability",
    "install-capability",
    "require-capability",
    "compose-capability",
    "create-capability-guard",
    "create-capability-pact-guard",
    "enforce-verifier",
    "pact-id",
    "yield",
    "resume",
];
/// `blocksFromHeight`: the most (chain, height) pairs a range may hold for its completeness to
/// be checked; a wider range is [`NODE_UNPROVABLE`] before any work.
pub const BLOCKS_PAIRS_MAX: u64 = 2000;
/// `blocksFromHeight`: missing pairs named in a difference, at most.
const MISSING_SAMPLES: usize = 10;
/// `lastBlockHeight`: ours may stand this many blocks above the node's highest chain (ours may
/// ingest from another node, a few seconds ahead).
pub const LAST_HEIGHT_ABOVE: u64 = 3;
/// `lastBlockHeight`: the wait before its second check, in seconds, so a node a block behind
/// catches up.
pub const LAST_HEIGHT_RECHECK_SECS: u64 = 10;
/// [`LAST_HEIGHT_RECHECK_SECS`] as the replay waits it; tests inject a shorter wait.
#[cfg(not(test))]
pub(crate) const LAST_HEIGHT_RECHECK: std::time::Duration =
    std::time::Duration::from_secs(LAST_HEIGHT_RECHECK_SECS);
#[cfg(test)]
pub(crate) const LAST_HEIGHT_RECHECK: std::time::Duration = std::time::Duration::from_millis(200);
/// `pactQuery`'s command, as ours sends it (`@kadena/client` `dirtyReadClient` defaults).
const PACT_GAS_LIMIT: u64 = 2500;
const PACT_TTL: u64 = 600;

/// The root shapes the node checks.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Shape {
    Tx,
    BlockTxs,
    Blocks,
    LastHeight,
    Pact,
    /// A shape of ours the node cannot check (why): [`NODE_UNPROVABLE`].
    Unprovable(String),
}

/// The node check of a document, from its roots and variables (`None`: no node check).
pub(crate) fn shape(op: &GqlOp, vars: &Map<String, Value>) -> Option<Shape> {
    let [root] = op.roots.as_slice() else {
        return None;
    };
    let q = Some(op.query.as_str());
    let f = Filter::of(q, Some(root), vars);
    let unchecked = |s: Shape| {
        if f.chains.as_ref().is_some_and(Vec::is_empty) {
            // An empty chain list is every chain to ours, no chain to the row filter.
            Shape::Unprovable("an empty chain list: the chains asked are not node-checkable".into())
        } else if f.unchecked.is_empty() {
            s
        } else {
            Shape::Unprovable(format!("unchecked arguments: {}", f.unchecked.join(", ")))
        }
    };
    let only_block = f.block.is_some()
        && f.account.is_none()
        && f.fungible.is_none()
        && f.event.is_none()
        && f.params.is_none()
        && f.min_height.is_none()
        && f.max_height.is_none()
        && f.rk.is_none()
        && f.public_key.is_none();
    Some(match root.as_str() {
        "transaction" if f.rk.is_some() => unchecked(Shape::Tx),
        "transactions" if only_block => unchecked(Shape::BlockTxs),
        "blocksFromHeight" if f.min_height.is_some() => unchecked(Shape::Blocks),
        "lastBlockHeight" => Shape::LastHeight,
        r if r == PACT_ROOTS[0] => Shape::Pact,
        _ => return None,
    })
}

/// One check's result: final, or a near-tip difference to check once more.
enum Check {
    Done(Box<Outcome>),
    Race(Vec<DiffEntry>, String),
}

/// The node's verdict on ours' rows of one root.
struct RowsProof {
    refuted: Vec<String>,
    open: Vec<String>,
    /// Each row's (chain, height, request key, coinbase), from the row or the node.
    rows: Vec<RowAt>,
}

/// A row's (chain, height, request key, coinbase), from the row or the node.
type RowAt = (Option<u8>, Option<u64>, Option<String>, bool);

fn entry(path: &str, kind: DiffKind, a: Option<Value>, b: Option<Value>) -> DiffEntry {
    DiffEntry {
        path: path.into(),
        kind,
        a,
        b,
    }
}

/// The class of a read that did not settle: a failed read is the node unreachable, anything
/// else (the read cap, a field, a row without a height) unprovable.
fn open_class(why: &str) -> &'static str {
    if why.contains(" failed") {
        NODE_UNREACHABLE
    } else {
        NODE_UNPROVABLE
    }
}

/// A connection's root-level fields the node does not decide (cursors aside).
fn unproven_root_fields(conn: &Map<String, Value>) -> Vec<String> {
    let mut out = Vec::new();
    for (k, v) in conn {
        match k.as_str() {
            "edges" | "totalCount" | "__typename" => {}
            "pageInfo" => {
                for pk in v.as_object().into_iter().flat_map(|m| m.keys()) {
                    if !matches!(
                        pk.as_str(),
                        "hasNextPage" | "startCursor" | "endCursor" | "__typename"
                    ) {
                        out.push(format!("pageInfo.{pk}"));
                    }
                }
            }
            other => out.push(other.to_string()),
        }
    }
    out
}

/// `pactQuery`'s `/local` body for one item, as ours builds it: an unsigned command with
/// `@kadena/client`'s `dirtyReadClient` meta, `data` as given.
pub fn query_cmd(network: &str, chain_id: &str, code: &str, data: &Value, now_secs: u64) -> Value {
    let s = |x: &str| Value::String(x.to_owned()).to_string();
    let cmd = format!(
        "{{\"payload\":{{\"exec\":{{\"code\":{code},\"data\":{data}}}}},\"nonce\":{nonce},\
         \"signers\":[],\"meta\":{{\"gasLimit\":{PACT_GAS_LIMIT},\"gasPrice\":1e-8,\"sender\":\"\",\
         \"ttl\":{PACT_TTL},\"creationTime\":{now_secs},\"chainId\":{chain}}},\"networkId\":{net}}}",
        code = s(code),
        nonce = s(&format!("kdx-node-check:{now_secs}")),
        chain = s(chain_id),
        net = s(network),
    );
    let hash = kdx_types::hash::blake2b_256(cmd.as_bytes()).to_b64url();
    json!({"hash": hash, "sigs": [], "cmd": cmd})
}

/// Whether `pactQuery` code reads anything ours' command and the harness's do not share.
pub fn pact_reads_meta(code: &str) -> bool {
    PACT_META.iter().any(|m| code.contains(m))
}

/// A root argument's value: its variable's, or a literal (numbers and strings only).
fn arg_value(op: &GqlOp, root: &str, vars: &Map<String, Value>, name: &str) -> Option<Value> {
    let (_, v) = root_args(&op.query, root)?
        .into_iter()
        .find(|(n, _)| n == name)?;
    match v.strip_prefix('$') {
        Some(var) => vars.get(var).filter(|x| !x.is_null()).cloned(),
        None => serde_json::from_str(&v).ok(),
    }
}

/// The variables as ours runs the operation: each variable not sent takes its definition's
/// default value (a variable sent as `null` stays `null`). A default not read as JSON is an
/// error (why): the request is then not node-checked.
pub(crate) fn with_defaults(
    op: &GqlOp,
    vars: &Map<String, Value>,
) -> Result<Map<String, Value>, String> {
    let mut out = vars.clone();
    for d in &op.vars {
        if out.contains_key(&d.name) {
            continue;
        }
        match &d.default {
            VarDefault::None => {}
            VarDefault::Value(v) => {
                out.insert(d.name.clone(), v.clone());
            }
            VarDefault::Unresolved => {
                return Err(format!(
                    "the default value of ${} is not resolved: a defaulted variable",
                    d.name
                ));
            }
        }
    }
    Ok(out)
}

/// Whether the request pages from a cursor or from the end (`after`, `before` or `last`, as a
/// literal or a non-null variable): its last page lists only part of the list, so the list's
/// completeness is never claimed for it.
fn paged(op: &GqlOp, root: &str, vars: &Map<String, Value>) -> bool {
    root_args(&op.query, root)
        .into_iter()
        .flatten()
        .any(|(n, v)| {
            matches!(n.as_str(), "after" | "before" | "last")
                && match v.strip_prefix('$') {
                    Some(var) => vars.get(var).is_some_and(|x| !x.is_null()),
                    None => v.trim() != "null",
                }
        })
}

/// Ours' own server error in place of a Pact result (`pactQuery`'s size limits,
/// `[ERROR][...]`, or its node call failing, `"{}"`): no Pact answer to compare.
pub fn pact_server_error(e: &str) -> bool {
    e == "{}" || e.starts_with("[ERROR][")
}

fn as_u64(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

impl Ctx {
    /// The node pair's outcome for one replayed GraphQL request (`None`: the shape gets no
    /// node check). A near-tip difference is checked once more from scratch.
    pub(crate) async fn gql_node_replay(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
    ) -> Option<Outcome> {
        // The node checks the request as ours runs it: with the operation's variable defaults.
        let (vars, sh) = match with_defaults(op, vars) {
            Ok(v) => {
                let sh = shape(op, &v)?;
                (v, sh)
            }
            Err(w) => {
                shape(op, vars)?;
                (vars.clone(), Shape::Unprovable(w))
            }
        };
        let vars = &vars;
        let first = self.node_check(ta, op, vars, &sh).await;
        let (d, why) = match first {
            Check::Done(o) => return Some(*o),
            Check::Race(d, why) => (d, why),
        };
        if sh == Shape::LastHeight {
            // The node a block or two behind ours catches up before the second check.
            tokio::time::sleep(LAST_HEIGHT_RECHECK).await;
        }
        Some(match self.node_check(ta, op, vars, &sh).await {
            Check::Done(o) if o.class == "match" => self.node_out(
                op,
                vars,
                ta,
                NODE_SKEW,
                d,
                format!("near the tip: {why}; equal when checked again"),
            ),
            Check::Done(o) => *o,
            Check::Race(d2, why2) => self.node_out(
                op,
                vars,
                ta,
                NODE_DIFF,
                d2,
                format!("near the tip: {why}; checked again: {why2}"),
            ),
        })
    }

    fn node_out(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        ta: &Target,
        class: &str,
        d: Vec<DiffEntry>,
        note: String,
    ) -> Outcome {
        if class == "match" {
            return Outcome {
                allowlist_ids: Vec::new(),
                class: "match".into(),
                record: None,
            };
        }
        self.gql_record(
            op,
            vars,
            ta,
            "node",
            None,
            None,
            "",
            d,
            class,
            &[],
            Some(note),
        )
    }

    async fn node_check(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        sh: &Shape,
    ) -> Check {
        if let Shape::Unprovable(w) = sh {
            let w = w.clone();
            return Check::Done(Box::new(self.node_out(
                op,
                vars,
                ta,
                NODE_UNPROVABLE,
                Vec::new(),
                w,
            )));
        }
        let data = match self.gql_a_data(ta, op, vars).await {
            Ok(d) => d,
            Err(o) => return Check::Done(Box::new(o)),
        };
        let mut st = Reads::labelled(ROUTE);
        // The node's cut first: the reachability probe and the tip of every near-tip rule.
        let cut = match self.h7_take(&mut st) {
            Err(w) => Err(w),
            Ok(()) => self
                .node
                .cut()
                .await
                .map(|c| {
                    c.hashes
                        .into_iter()
                        .map(|(c, e)| (c, e.height))
                        .collect::<HashMap<u8, u64>>()
                })
                .map_err(|e| format!("cut read failed: {e}")),
        };
        let cut = match cut {
            Ok(c) => c,
            Err(w) => {
                let class = open_class(&w);
                return Check::Done(Box::new(self.node_out(op, vars, ta, class, Vec::new(), w)));
            }
        };
        let r = match sh {
            Shape::Tx => self.nc_tx(ta, op, vars, &data, &cut, &mut st).await,
            Shape::BlockTxs => self.nc_block_txs(ta, op, vars, &data, &cut, &mut st).await,
            Shape::Blocks => self.nc_blocks(ta, op, vars, &data, &cut, &mut st).await,
            Shape::LastHeight => Self::nc_last_height(&data, &cut),
            Shape::Pact => self.nc_pact(op, vars, &data, &mut st).await,
            Shape::Unprovable(_) => unreachable!("handled above"),
        };
        match r {
            Ok(()) => Check::Done(Box::new(self.node_out(
                op,
                vars,
                ta,
                "match",
                Vec::new(),
                String::new(),
            ))),
            Err(Fail::Race(d, w)) => Check::Race(d, w),
            Err(Fail::Class(c, d, w)) => {
                Check::Done(Box::new(self.node_out(op, vars, ta, c, d, w)))
            }
        }
    }

    /// Ours' rows proven as the window referee proves an ours-only row. A refutation wins
    /// over anything left open: a wrong row is never hidden behind another row's open read.
    #[allow(clippy::too_many_arguments)]
    async fn nc_rows(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        root: &str,
        rows: &[Value],
        st: &mut Reads,
    ) -> RowsProof {
        let q = op.query.as_str();
        let conn = |rows: Vec<Value>| json!({"edges": rows, "pageInfo": {"hasNextPage": false}});
        let mut prep = match prepare_in(&conn(rows.to_vec()), &conn(Vec::new()), root) {
            Ok(p) => p,
            Err(w) => {
                return RowsProof {
                    refuted: Vec::new(),
                    open: vec![w],
                    rows: Vec::new(),
                }
            }
        };
        prep.rules = self.cfg.graphql.field_rules.clone();
        prep.root = root.to_string();
        st.payload_members = payload_members(q);
        let filter = Filter::of(Some(q), Some(root), vars);
        let mut va: Vec<Option<Verdict>> = Vec::new();
        for r in &prep.a {
            let mut v = self.h7_verdict(ta, r, false, st).await;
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
        let mut refuted = Vec::new();
        let mut open = d.undecided.clone();
        for x in &d.rejected {
            if x.3 == Rejection::Unchecked {
                open.push(x.2.clone());
            } else {
                refuted.push(x.2.clone());
            }
        }
        if refuted.is_empty() && open.is_empty() && (!d.grouped || d.ours.len() != prep.a.len()) {
            open.push(format!("{} of {} rows settled", d.ours.len(), prep.a.len()));
        }
        let rows = prep
            .a
            .iter()
            .zip(&va)
            .map(|(r, v)| {
                let v = v.as_ref();
                (
                    r.id.chain.or_else(|| v.and_then(|v| v.chain)),
                    r.id.height.or_else(|| v.and_then(|v| v.height)),
                    r.id.rk.clone(),
                    r.id.coinbase,
                )
            })
            .collect();
        RowsProof {
            refuted,
            open,
            rows,
        }
    }

    /// The rows' proof as a result: refuted (a race when a row sits near the node's tip),
    /// else open.
    fn nc_rows_result(p: &RowsProof, cut: &HashMap<u8, u64>, path: &str) -> Result<(), Fail> {
        if !p.refuted.is_empty() {
            let d = vec![entry(path, DiffKind::Changed, None, Some(json!(p.refuted)))];
            let near = p.rows.iter().any(|(c, h, _, _)| near_tip(cut, *c, *h));
            let why = format!("the node refutes ours: {}", p.refuted.join("; "));
            return Err(if near {
                Fail::Race(d, why)
            } else {
                Fail::Class(NODE_DIFF, d, why)
            });
        }
        if !p.open.is_empty() {
            let w = p.open.join("; ");
            return Err(Fail::Class(open_class(&w), Vec::new(), w));
        }
        Ok(())
    }

    async fn nc_tx(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        data: &Value,
        cut: &HashMap<u8, u64>,
        st: &mut Reads,
    ) -> Result<(), Fail> {
        let tx = data.get("transaction").ok_or_else(|| {
            Fail::unprovable("no `transaction` key in ours' data (an alias)".into())
        })?;
        if !tx.is_null() {
            let p = self
                .nc_rows(ta, op, vars, "transaction", &[json!({ "node": tx })], st)
                .await;
            return Self::nc_rows_result(&p, cut, "/data/transaction");
        }
        // Ours has no such transaction: neither may the node, on the chains asked.
        let f = Filter::of(Some(op.query.as_str()), Some("transaction"), vars);
        let rk = f.rk.clone().unwrap_or_default();
        let chains: Vec<u8> = match &f.chains {
            Some(c) => c.clone(),
            None => {
                let mut c: Vec<u8> = cut.keys().copied().collect();
                c.sort_unstable();
                c
            }
        };
        for c in chains {
            let p = match self.h7_poll(c, &rk, st).await {
                Ok(Some(p)) => p,
                Ok(None) => continue,
                Err(w) => return Err(Fail::Class(open_class(&w), Vec::new(), w)),
            };
            let pb = p.pointer("/metaData/blockHash").and_then(Value::as_str);
            let ph = p.pointer("/metaData/blockHeight").and_then(Value::as_u64);
            if f.block.as_deref().is_some_and(|b| Some(b) != pb) {
                continue;
            }
            let d = vec![entry(
                "/data/transaction",
                DiffKind::Missing,
                None,
                Some(json!({"chain": c, "height": ph, "blockHash": pb})),
            )];
            let why = format!(
                "ours answers null; the node holds {rk} on chain {c} at height {ph:?} in block {pb:?}"
            );
            return Err(if near_tip(cut, Some(c), ph) {
                Fail::Race(d, why)
            } else {
                Fail::Class(NODE_DIFF, d, why)
            });
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn nc_block_txs(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        data: &Value,
        cut: &HashMap<u8, u64>,
        st: &mut Reads,
    ) -> Result<(), Fail> {
        let conn = data
            .get("transactions")
            .and_then(Value::as_object)
            .ok_or_else(|| Fail::unprovable("no `transactions` connection in ours' data".into()))?;
        let extra = unproven_root_fields(conn);
        let edges: Vec<Value> = conn
            .get("edges")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if conn.get("edges").is_none() {
            return Err(Fail::unprovable("no edges selected".into()));
        }
        let p = self.nc_rows(ta, op, vars, "transactions", &edges, st).await;
        let rows_then = |p: &RowsProof, fail: Fail| -> Fail {
            // A refutation wins over a read left open; never over a non-canonical block.
            Self::nc_rows_result(p, cut, "/data/transactions/edges")
                .err()
                .unwrap_or(fail)
        };
        let f = Filter::of(Some(op.query.as_str()), Some("transactions"), vars);
        let block = f.block.clone().unwrap_or_default();
        // The block and its canonicity first: rows of a block off the node's branch are
        // refuted as orphans by block, which is no node fact against ours (not canonical,
        // nothing to prove).
        // The block's chain: the rows', the request's, else the chain that knows the hash.
        let mut chains: Vec<u8> = p.rows.iter().filter_map(|r| r.0).collect();
        chains.sort_unstable();
        chains.dedup();
        if chains.is_empty() {
            chains = match &f.chains {
                Some(c) => c.clone(),
                None => {
                    let mut c: Vec<u8> = cut.keys().copied().collect();
                    c.sort_unstable();
                    c
                }
            };
        }
        let mut at = None;
        for c in chains {
            match self.h7_block_height(c, &block, st).await {
                Ok(Some(h)) => {
                    at = Some((c, h));
                    break;
                }
                Ok(None) => {}
                Err(w) => return Err(rows_then(&p, Fail::Class(open_class(&w), Vec::new(), w))),
            }
        }
        let canon = match at {
            None => None,
            Some((chain, h)) => match self.h7_canonical(chain, h, st).await {
                Ok(Some(hd)) => {
                    if hd.get("hash").and_then(Value::as_str) != Some(block.as_str()) {
                        return Err(Fail::unprovable(
                            "the block is not canonical on the node's cut: its rows and list \
                             are not node-checkable"
                                .into(),
                        ));
                    }
                    Some((chain, h, hd))
                }
                Ok(None) => {
                    return Err(rows_then(
                        &p,
                        Fail::unprovable(format!(
                            "chain {chain} height {h}: no canonical header (above the cut)"
                        )),
                    ))
                }
                Err(w) => return Err(rows_then(&p, Fail::Class(open_class(&w), Vec::new(), w))),
            },
        };
        Self::nc_rows_result(&p, cut, "/data/transactions/edges")?;
        if !extra.is_empty() {
            return Err(Fail::unprovable(format!(
                "root fields the node does not decide: {}",
                extra.join(", ")
            )));
        }
        if paged(op, "transactions", vars) {
            return Err(Fail::unprovable(
                "every row proven; a page from a cursor or from the end (`after`, `before`, \
                 `last`) lists part of the block: the list's completeness is not claimed"
                    .into(),
            ));
        }
        if conn.get("pageInfo").and_then(|p| p.get("hasNextPage")) != Some(&Value::Bool(false)) {
            return Err(Fail::unprovable(
                "the page is cut or `hasNextPage` is not selected: the list's completeness is \
                 not node-checkable"
                    .into(),
            ));
        }
        let Some((chain, h, hd)) = canon else {
            // The node holds no such block: ours must list nothing (a listed row is refuted).
            return Ok(());
        };
        let ph = hd
            .get("payloadHash")
            .and_then(Value::as_str)
            .ok_or_else(|| Fail::unprovable("the header has no payload hash".into()))?;
        let payload = match self.h7_payload(chain, ph, st).await {
            Ok(p) => p,
            Err(w) => return Err(Fail::Class(open_class(&w), Vec::new(), w)),
        };
        let node: BTreeSet<String> = block_request_keys(&payload)
            .map_err(Fail::unprovable)?
            .into_iter()
            .collect();
        let ours: BTreeSet<String> = p
            .rows
            .iter()
            .filter(|r| !r.3)
            .filter_map(|r| r.2.clone())
            .collect();
        let missing: Vec<&String> = node.difference(&ours).collect();
        if !missing.is_empty() {
            let d = vec![entry(
                "/data/transactions/edges",
                DiffKind::Missing,
                None,
                Some(json!(missing)),
            )];
            let why = format!(
                "ours lists {} of the block's {} transactions; missing {:?}",
                ours.len(),
                node.len(),
                missing
            );
            return Err(if near_tip(cut, Some(chain), Some(h)) {
                Fail::Race(d, why)
            } else {
                Fail::Class(NODE_DIFF, d, why)
            });
        }
        if let Some(tc) = conn.get("totalCount") {
            if as_u64(tc) != Some(edges.len() as u64) {
                return Err(Fail::unprovable(format!(
                    "totalCount {tc} is not the {} rows listed: its convention is not node-checkable",
                    edges.len()
                )));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn nc_blocks(
        &self,
        ta: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        data: &Value,
        cut: &HashMap<u8, u64>,
        st: &mut Reads,
    ) -> Result<(), Fail> {
        let root = "blocksFromHeight";
        let conn = data
            .get(root)
            .and_then(Value::as_object)
            .ok_or_else(|| Fail::unprovable("no `blocksFromHeight` connection".into()))?;
        let extra = unproven_root_fields(conn);
        let Some(edges) = conn.get("edges").and_then(Value::as_array).cloned() else {
            return Err(Fail::unprovable("no edges selected".into()));
        };
        let p = self.nc_rows(ta, op, vars, root, &edges, st).await;
        Self::nc_rows_result(&p, cut, "/data/blocksFromHeight/edges")?;
        if !extra.is_empty() {
            return Err(Fail::unprovable(format!(
                "root fields the node does not decide: {}",
                extra.join(", ")
            )));
        }
        let start = arg_value(op, root, vars, "startHeight").and_then(|v| as_u64(&v));
        let end = arg_value(op, root, vars, "endHeight").and_then(|v| as_u64(&v));
        let (Some(start), Some(end)) = (start, end) else {
            return Err(Fail::unprovable(
                "no `endHeight`: the range reaches ours' tip, its completeness is not \
                 node-checkable"
                    .into(),
            ));
        };
        if end < start {
            return Err(Fail::unprovable("endHeight below startHeight".into()));
        }
        if paged(op, root, vars) {
            return Err(Fail::unprovable(
                "every row proven; a page from a cursor or from the end (`after`, `before`, \
                 `last`) lists part of the range: its completeness is not claimed"
                    .into(),
            ));
        }
        if conn.get("pageInfo").and_then(|p| p.get("hasNextPage")) != Some(&Value::Bool(false)) {
            return Err(Fail::unprovable(
                "the page is cut or `hasNextPage` is not selected".into(),
            ));
        }
        // The chains, once each, every one in the chain graph for the whole range.
        let graph_start = self.graph.chains_at(start);
        let graph_end = self.graph.chains_at(end);
        let mut chains: Vec<u8> = match arg_value(op, root, vars, "chainIds") {
            Some(Value::Array(cs)) => {
                let mut out = Vec::with_capacity(cs.len().min(256));
                for c in &cs {
                    match as_u64(c).and_then(|c| u8::try_from(c).ok()) {
                        Some(c) => out.push(c),
                        None => return Err(Fail::unprovable(format!("unreadable chain id {c}"))),
                    }
                }
                out
            }
            Some(_) => return Err(Fail::unprovable("unreadable `chainIds`".into())),
            None if graph_start == graph_end => graph_start.to_vec(),
            None => {
                return Err(Fail::unprovable(
                    "the range spans a chain-graph change".into(),
                ))
            }
        };
        chains.sort_unstable();
        chains.dedup();
        if chains.is_empty() {
            return Err(Fail::unprovable(
                "an empty `chainIds`: the chains asked are not node-checkable".into(),
            ));
        }
        if let Some(c) = chains
            .iter()
            .find(|c| !graph_start.contains(c) || !graph_end.contains(c))
        {
            return Err(Fail::unprovable(format!(
                "chain {c} is not in the chain graph for the whole range {start}..={end}"
            )));
        }
        // Bounded before any work: a wide range is not proven complete.
        let pairs = (u128::from(end - start) + 1) * chains.len() as u128;
        if pairs > u128::from(BLOCKS_PAIRS_MAX) {
            return Err(Fail::unprovable(format!(
                "{pairs} (chain, height) pairs, more than the {BLOCKS_PAIRS_MAX} a range is \
                 proven complete for"
            )));
        }
        if chains
            .iter()
            .any(|c| near_tip(cut, Some(*c), Some(end)) || !cut.contains_key(c))
        {
            return Err(Fail::unprovable(format!(
                "the range reaches the node's cut less {REPLICA_TIP_MARGIN}: its completeness \
                 is not node-checkable"
            )));
        }
        let mut seen = BTreeSet::new();
        for (c, h, _, _) in &p.rows {
            let (Some(c), Some(h)) = (c, h) else {
                return Err(Fail::unprovable("a row without its chain or height".into()));
            };
            if !chains.contains(c) || *h < start || *h > end || !seen.insert((*c, *h)) {
                let d = vec![entry(
                    "/data/blocksFromHeight/edges",
                    DiffKind::Extra,
                    Some(json!({"chain": c, "height": h})),
                    None,
                )];
                return Err(Fail::Class(
                    NODE_DIFF,
                    d,
                    format!("ours lists chain {c} height {h} outside the range or twice"),
                ));
            }
        }
        // Each missing pair is a difference only once the node's canonical header there is
        // read (within the read cap); counted, never collected beyond the samples.
        let (mut missing, mut proven) = (0u64, 0u64);
        let mut samples = Vec::new();
        let mut open: Option<String> = None;
        let mut stop = false;
        for c in &chains {
            for h in start..=end {
                if seen.contains(&(*c, h)) {
                    continue;
                }
                missing += 1;
                if stop {
                    continue;
                }
                match self.h7_canonical(*c, h, st).await {
                    Ok(Some(_)) => {
                        proven += 1;
                        samples.push(json!({"chain": c, "height": h}));
                        // One proven gap decides; the samples are enough for the note.
                        stop = samples.len() >= MISSING_SAMPLES;
                    }
                    Ok(None) => {
                        open.get_or_insert_with(|| {
                            format!("chain {c} height {h}: the node holds no canonical header")
                        });
                    }
                    Err(w) => {
                        // The cap or a failed read: no more reads, the rest stays unproven.
                        stop = true;
                        open = Some(w);
                    }
                }
            }
        }
        if proven > 0 {
            let rest = missing - proven;
            let more = match &open {
                _ if rest == 0 => String::new(),
                Some(w) => format!("; {rest} more not proven ({w})"),
                None => format!("; {rest} more not read"),
            };
            return Err(Fail::Class(
                NODE_DIFF,
                vec![entry(
                    "/data/blocksFromHeight/edges",
                    DiffKind::Missing,
                    None,
                    Some(json!(samples)),
                )],
                format!(
                    "ours lacks {proven} canonical block(s) of the range, each read from the \
                     node{more}"
                ),
            ));
        }
        if missing > 0 {
            let w = open.unwrap_or_default();
            return Err(Fail::Class(
                open_class(&w),
                Vec::new(),
                format!(
                    "ours lacks {missing} (chain, height) pair(s) the node does not prove: {w}"
                ),
            ));
        }
        if let Some(tc) = conn.get("totalCount") {
            if as_u64(tc) != Some(edges.len() as u64) {
                return Err(Fail::unprovable(format!(
                    "totalCount {tc} is not the {} rows listed",
                    edges.len()
                )));
            }
        }
        Ok(())
    }

    fn nc_last_height(data: &Value, cut: &HashMap<u8, u64>) -> Result<(), Fail> {
        let ours = data
            .get("lastBlockHeight")
            .and_then(as_u64)
            .ok_or_else(|| Fail::unprovable("no `lastBlockHeight` number in ours' data".into()))?;
        let top = cut
            .values()
            .copied()
            .max()
            .ok_or_else(|| Fail::unprovable("the node's cut has no chain".into()))?;
        if ours > top.saturating_add(LAST_HEIGHT_ABOVE) || top.saturating_sub(ours) > MAX_TIP_SKEW {
            let d = vec![entry(
                "/data/lastBlockHeight",
                DiffKind::Changed,
                Some(json!(ours)),
                Some(json!(top)),
            )];
            return Err(Fail::Race(
                d,
                format!(
                    "ours {ours}, the node's highest chain {top} (tolerance: ours at most \
                     {MAX_TIP_SKEW} below and {LAST_HEIGHT_ABOVE} above)"
                ),
            ));
        }
        Ok(())
    }

    async fn nc_pact(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        data: &Value,
        st: &mut Reads,
    ) -> Result<(), Fail> {
        let root = PACT_ROOTS[0];
        let Some(Value::Array(items)) = arg_value(op, root, vars, root) else {
            return Err(Fail::unprovable(
                "the items are not a variable the harness can read".into(),
            ));
        };
        let ours = data
            .get(root)
            .and_then(Value::as_array)
            .ok_or_else(|| Fail::unprovable("no `pactQuery` list in ours' data".into()))?;
        if ours.len() != items.len() {
            return Err(Fail::Class(
                NODE_DIFF,
                vec![entry(
                    "/data/pactQuery",
                    DiffKind::Changed,
                    Some(json!(ours.len())),
                    Some(json!(items.len())),
                )],
                format!("{} answers to {} items", ours.len(), items.len()),
            ));
        }
        if items.len() > PACT_ITEMS {
            return Err(Fail::unprovable(format!(
                "{} items, more than the {PACT_ITEMS} checked",
                items.len()
            )));
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        for (i, (it, a)) in items.iter().zip(ours).enumerate() {
            let path = format!("/data/pactQuery/{i}");
            let code = it.get("code").and_then(Value::as_str).unwrap_or("");
            let chain_id = it.get("chainId").and_then(Value::as_str).unwrap_or("");
            let Some(a) = a.as_object() else {
                return Err(Fail::unprovable(format!("{path}: not an object")));
            };
            // The echo of the request.
            for (k, want) in [("code", code), ("chainId", chain_id)] {
                if let Some(x) = a.get(k) {
                    if x.as_str() != Some(want) {
                        return Err(Fail::Class(
                            NODE_DIFF,
                            vec![entry(
                                &format!("{path}/{k}"),
                                DiffKind::Changed,
                                Some(x.clone()),
                                Some(json!(want)),
                            )],
                            format!("{path}/{k} is not the request's"),
                        ));
                    }
                }
            }
            if let Some(k) = a.keys().find(|k| {
                !matches!(
                    k.as_str(),
                    "code" | "chainId" | "status" | "result" | "error" | "__typename"
                )
            }) {
                return Err(Fail::unprovable(format!("{path}/{k}: an unchecked field")));
            }
            if pact_reads_meta(code) {
                return Err(Fail::unprovable(format!(
                    "{path}: the code reads the command's metadata or signatures"
                )));
            }
            if let Some(e) = a
                .get("error")
                .and_then(Value::as_str)
                .filter(|e| pact_server_error(e))
            {
                return Err(Fail::unprovable(format!(
                    "{path}: ours' server error {e:?}, not a Pact result"
                )));
            }
            let Some(chain) = chain_id
                .parse::<u8>()
                .ok()
                .filter(|c| self.graph.chains_at(u64::MAX).contains(c))
            else {
                return Err(Fail::unprovable(format!(
                    "{path}: chain {chain_id:?} is not a chain"
                )));
            };
            let mut d = Map::new();
            for kv in it
                .get("data")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let (Some(k), Some(v)) = (
                    kv.get("key").and_then(Value::as_str),
                    kv.get("value").and_then(Value::as_str),
                ) {
                    d.insert(k.to_string(), json!(v));
                } else {
                    return Err(Fail::unprovable(format!("{path}: unreadable data")));
                }
            }
            if let Err(w) = self.h7_take(st) {
                return Err(Fail::unprovable(w));
            }
            let body = query_cmd(self.node.network(), chain_id, code, &Value::Object(d), now);
            let n = match self.node.local(chain, &body).await {
                Ok(n) => n,
                Err(e) => {
                    return Err(Fail::Class(
                        NODE_UNREACHABLE,
                        Vec::new(),
                        format!("local read failed: {e}"),
                    ))
                }
            };
            let ns = n.pointer("/result/status").and_then(Value::as_str);
            let race = |k: &str, x: Option<&Value>, y: Option<Value>| {
                Fail::Race(
                    vec![entry(
                        &format!("{path}/{k}"),
                        DiffKind::Changed,
                        x.cloned(),
                        y.clone(),
                    )],
                    format!("{path}/{k}: ours {x:?}, the node {y:?}"),
                )
            };
            let want_status = match ns {
                Some("success") => "success",
                Some("failure") => "error",
                _ => return Err(Fail::unprovable(format!("{path}: no node status"))),
            };
            match a.get("status").and_then(Value::as_str) {
                Some("timeout") => {
                    return Err(Fail::unprovable(format!("{path}: ours timed out")));
                }
                Some(s) if s != want_status => {
                    return Err(race("status", a.get("status"), Some(json!(want_status))));
                }
                _ => {}
            }
            if want_status == "success" {
                if let Some(r) = a.get("result") {
                    let nd = n.pointer("/result/data").cloned().unwrap_or(Value::Null);
                    let same = r
                        .as_str()
                        .and_then(|t| serde_json::from_str::<Value>(t).ok())
                        .is_some_and(|x| same_value(&x, &nd, true));
                    if !same {
                        return Err(race("result", Some(r), Some(nd)));
                    }
                }
                if let Some(e) = a.get("error").filter(|e| !e.is_null()) {
                    return Err(race("error", Some(e), None));
                }
            } else {
                let msg = n.pointer("/result/error/message").cloned();
                if let Some(e) = a.get("error") {
                    if msg.is_none() || Some(e) != msg.as_ref() {
                        return Err(race("error", Some(e), msg));
                    }
                }
                if let Some(r) = a.get("result").filter(|r| !r.is_null()) {
                    return Err(race("result", Some(r), None));
                }
            }
        }
        Ok(())
    }
}

/// Why a node check is not `match`.
enum Fail {
    /// A final class, its diff and why.
    Class(&'static str, Vec<DiffEntry>, String),
    /// A difference that a moving tip may explain: checked once more.
    Race(Vec<DiffEntry>, String),
}

impl Fail {
    fn unprovable(why: String) -> Fail {
        Fail::Class(NODE_UNPROVABLE, Vec::new(), why)
    }
}

/// Whether a row at height `h` on chain `c` is within [`REPLICA_TIP_MARGIN`] of the node's
/// cut (or above it, or on a chain the cut lacks).
fn near_tip(cut: &HashMap<u8, u64>, c: Option<u8>, h: Option<u64>) -> bool {
    match (c.and_then(|c| cut.get(&c)), h) {
        (Some(top), Some(h)) => h.saturating_add(REPLICA_TIP_MARGIN) > *top,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(q: &str) -> GqlOp {
        crate::graphql::replay_op(q, None).unwrap()
    }

    fn vars(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn shapes_by_root_and_filter() {
        let tx =
            op("query($requestKey: String!) { transaction(requestKey: $requestKey) { hash } }");
        assert_eq!(
            shape(&tx, &vars(json!({"requestKey": "k"}))),
            Some(Shape::Tx)
        );
        let bt = op("query($blockHash: String!) { transactions(blockHash: $blockHash) { edges { node { hash } } } }");
        assert_eq!(
            shape(&bt, &vars(json!({"blockHash": "b"}))),
            Some(Shape::BlockTxs)
        );
        // An account list is no block-scoped list: no node check here.
        let acct = op("query($accountName: String!) { transactions(accountName: $accountName) { edges { node { hash } } } }");
        assert_eq!(shape(&acct, &vars(json!({"accountName": "a"}))), None);
        let two = op("{ lastBlockHeight networkInfo { networkHost } }");
        assert_eq!(shape(&two, &Map::new()), None);
        assert_eq!(
            shape(&op("{ lastBlockHeight }"), &Map::new()),
            Some(Shape::LastHeight)
        );
        let deep = op("query($requestKey: String!, $d: Int) { transaction(requestKey: $requestKey, minimumDepth: $d) { hash } }");
        assert!(matches!(
            shape(&deep, &vars(json!({"requestKey": "k", "d": 3}))),
            Some(Shape::Unprovable(_))
        ));
    }

    #[test]
    fn near_tip_is_within_the_margin_or_unknown() {
        let cut: HashMap<u8, u64> = [(0, 100)].into();
        assert!(!near_tip(&cut, Some(0), Some(100 - REPLICA_TIP_MARGIN)));
        assert!(near_tip(&cut, Some(0), Some(101 - REPLICA_TIP_MARGIN)));
        assert!(near_tip(&cut, Some(1), Some(10)));
        assert!(near_tip(&cut, None, Some(10)));
    }

    #[test]
    fn pact_meta_code_and_the_command_shape() {
        assert!(pact_reads_meta("(at 'block-time (chain-data))"));
        assert!(!pact_reads_meta("(coin.get-balance \"k:a\")"));
        // L2: defpact state, yields and the guards built from the command's context.
        for code in [
            "(pact-id)",
            "(yield { 'a: 1 })",
            "(resume { 'a := a } a)",
            "(create-capability-guard (free.m.CAP))",
            "(create-capability-pact-guard (free.m.CAP))",
            "(enforce-verifier 'allow)",
        ] {
            assert!(pact_reads_meta(code), "{code}");
        }
        assert!(pact_server_error("[ERROR][RAW_QUERY][LIMIT] too big"));
        assert!(pact_server_error("{}"));
        assert!(!pact_server_error("with-read: row not found"));
        assert_eq!(LAST_HEIGHT_ABOVE, 3);
        assert_eq!(LAST_HEIGHT_RECHECK_SECS, 10);
        assert_eq!(BLOCKS_PAIRS_MAX, 2000);
        let b = query_cmd("mainnet01", "1", "(+ 1 2)", &json!({}), 7);
        let cmd: Value = serde_json::from_str(b["cmd"].as_str().unwrap()).unwrap();
        assert_eq!(cmd["meta"]["gasLimit"], json!(PACT_GAS_LIMIT));
        assert_eq!(cmd["meta"]["chainId"], json!("1"));
        assert_eq!(cmd["payload"]["exec"]["code"], json!("(+ 1 2)"));
        assert_eq!(
            b["hash"],
            json!(kdx_types::hash::blake2b_256(b["cmd"].as_str().unwrap().as_bytes()).to_b64url())
        );
    }

    #[test]
    fn variable_defaults() {
        // M4: a variable not sent takes its default; a sent one (null included) keeps its value.
        let o = op(
            r#"query Q($a: Int = 5, $b: String = "x", $c: [String!] = ["0"], $d: Int) { lastBlockHeight }"#,
        );
        let v = with_defaults(&o, &vars(json!({"b": null}))).unwrap();
        assert_eq!(Value::Object(v), json!({"a": 5, "b": null, "c": ["0"]}));
        let v = with_defaults(&o, &vars(json!({"a": 7, "c": ["1"]}))).unwrap();
        assert_eq!(Value::Object(v), json!({"a": 7, "b": "x", "c": ["1"]}));
        // A default not read as JSON: an error, so the request is node-unprovable.
        let t = crate::graphql::parse_op("t", "query Q($a: Int = 5) { lastBlockHeight }", false)
            .unwrap();
        assert!(with_defaults(&t, &vars(json!({}))).is_err());
        assert!(with_defaults(&t, &vars(json!({"a": 1}))).is_ok());
    }

    #[test]
    fn root_fields_outside_the_nodes_facts() {
        let c = json!({"edges": [], "totalCount": 1,
            "pageInfo": {"hasNextPage": false, "endCursor": "x", "hasPreviousPage": false}});
        assert_eq!(
            unproven_root_fields(c.as_object().unwrap()),
            vec!["pageInfo.hasPreviousPage".to_string()]
        );
    }
}
