//! Ours' rows whose only stock copy is in an orphaned block, proven field by field on the
//! node before they leave the compare (`oracle-orphan-rows` on account, event and `/v1/txs`
//! answers; the oracle-gap arm of `/txs/search`).
//!
//! Stock's copy of a tx in an orphaned block is the orphan's execution. Proving only that
//! ours' block is canonical says nothing about the rest of ours' row: after a reorg the tx's
//! canonical execution can move another amount, fail, or emit no such transfer at all, and a
//! row ours carried over from the orphan would keep the orphan's values under the canonical
//! block's hash. So ours' row is paired with stock's orphan copy by its key and:
//! - the fields intrinsic to the row's identity (`requestKey`, `chain`, `idx`) must equal
//!   stock's copy exactly;
//! - every field that depends on the block is proven on the node: `blockHash` and `height`
//!   by the node's `/poll` (`metaData.blockHash`, and `metaData.blockHeight`) and by the
//!   canonical header at that (chain, height) on the branch of a cut read fresh for the
//!   compare ([`Ctx::canon_header`]); `blockTime` as that header's `creationTime` to the
//!   microsecond ([`offset_shift::block_time_is`]); a transfer row's `token`, `fromAccount`,
//!   `toAccount` and `amount` as the `/poll` event at the row's `idx` (`<token>.TRANSFER`,
//!   params from, to, amount; the amount as an exact decimal, never through f64), and its
//!   `crossChainAccount` and `crossChainId` as derived from the `/poll` events the way
//!   chainweb-data joins them; an event row's `name`, `params` and `moduleHash` as the `/poll`
//!   event at its `idx` (strict JSON equality).
//! - any other field on either side refuses (an unknown field could depend on the block).
//!
//! Every key of ours' rows of the request key must pair with exactly one stock orphan copy
//! and the other way round. Event coinbase rows (no request key to poll) are refused. A
//! `/v1/txs` row pairs one to one with stock's copy, which needs only the same request key,
//! chain and height in another block: stock's copy is the orphan execution's, so it proves
//! nothing of ours. The canonical header at the row's (chain, height) must be ours' block,
//! not stock's, with ours' `blockTime` as its `creationTime`, and ours' row is proven whole on
//! the node as a row only ours lists is ([`v1tx_row_proof`]: the canonical block's payload
//! output, `/poll` and the signed command; [`v1tx_orphan_pair`]). A refusal keeps ours' rows and stock's copies in the compare,
//! so the difference fails the record. Reads go through the compare's node read cap, the run's
//! node budget and the node client's limiter ([`Ctx::h7_poll`], [`Ctx::canon_header`]).

use kdx_decode::DecodedTx;

use super::offset_shift::block_time_is;
use super::*;

/// Ours' rows one compare proves at most against stock's orphan copies; past it, refused.
pub(crate) const ORPHAN_PAIR_ROWS: usize = 50;

/// Prefix of a refusal a node read caused (the read failed, or a canonical lookup found
/// nothing): [`log_refusal`] logs those at warn, so a live refusal is explained.
pub(crate) const NODE_READ: &str = "node read: ";

/// One line per refusal of an orphan rule (`rule`, on `route`, for request key `rk`): warn
/// when a node read caused it ([`NODE_READ`]), else debug.
pub(crate) fn log_refusal(rule: &str, route: &str, rk: &str, why: &str) {
    if why.starts_with(NODE_READ) {
        tracing::warn!(rule, route, rk, %why, "orphan rule refused on a node read");
    } else {
        tracing::debug!(rule, route, rk, %why, "orphan rule refused");
    }
}

/// One warn line when an `oracle-orphan-rows` candidate's canonical lookup
/// ([`Ctx::canon_cached`]) found nothing: the stock copy stays, and the record says why.
pub(crate) fn canon_none_warn(canon: &Option<Option<String>>, route: &str, c: u8, h: u64) {
    if !matches!(canon, Some(Some(_))) {
        let why = if canon.is_none() {
            "read failed or cap spent"
        } else {
            "none on the cut's branch"
        };
        tracing::warn!(
            rule = "oracle-orphan-rows",
            route,
            chain = c,
            height = h,
            "orphan rule refused on a node read: canonical header {why}"
        );
    }
}

/// Account transfer rows: the block-dependent fields, each proven on the node.
pub(super) const TRANSFER_PROVEN: &[&str] = &[
    "blockHash",
    "height",
    "blockTime",
    "token",
    "fromAccount",
    "toAccount",
    "amount",
    "crossChainAccount",
    "crossChainId",
];
/// Event rows: the block-dependent fields, each proven on the node.
pub(super) const EVENT_PROVEN: &[&str] = &[
    "blockHash",
    "height",
    "blockTime",
    "name",
    "params",
    "moduleHash",
];
/// The row's identity: equal to stock's copy exactly.
pub(super) const INTRINSIC: &[&str] = &["requestKey", "chain", "idx"];

/// `/txs/search` rows (`TxSummary`): the fields the node's `/poll` and branch prove.
const SEARCH_PROVEN: &[&str] = &["blockHash", "height", "blockTime", "result", "continuation"];
/// `/txs/search` rows: the tx's own command, equal to stock's orphan copy when stock lists
/// one (no reorg changes them).
const SEARCH_INTRINSIC: &[&str] = &[
    "requestKey",
    "chain",
    "code",
    "sender",
    "creationTime",
    "initialCode",
    "previousSteps",
];

fn s<'a>(r: &'a Value, k: &str) -> Option<&'a str> {
    r.get(k).and_then(Value::as_str)
}

/// A decimal written as a JSON number, a string, or Pact's `{"decimal": ..}` / `{"int": ..}`:
/// its exact value ([`crate::diff::decimal_canon`]).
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

/// A param as chainweb-data's `params->>i` reads it: a string as is, anything else as text.
fn param_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(x) => Some(x.clone()),
        Value::Null => None,
        Value::Number(n) => Some(n.to_string()),
        Value::Object(m) if m.len() == 1 => match m.get("int").or_else(|| m.get("decimal")) {
            Some(Value::String(x)) => Some(x.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
            _ => Some(v?.to_string()),
        },
        other => Some(other.to_string()),
    }
}

/// The cross-chain account and chain of the coin transfer at `idx` of the `/poll` events
/// `evs` (qualified names, as [`oracle::v1txs_events`] writes them), joined as chainweb-data
/// joins them: a burn (`to` empty) takes the `coin.TRANSFER_XCHAIN` event just before it from
/// the same account; a mint (`from` empty) takes the `pact.X_RESUME` of
/// `coin.transfer-crosschain` to the same account. `None` when a value does not read.
fn xchain(evs: &[Value], idx: usize, token: &str, from: &str, to: &str) -> Option<(Value, Value)> {
    let none = (Value::Null, Value::Null);
    if token != "coin" {
        return Some(none);
    }
    let name = |e: &Value| s(e, "name").map(str::to_string);
    let p = |e: &Value, i: usize| e.get("params").and_then(|p| p.get(i)).cloned();
    let chain_id = |v: Option<Value>| -> Option<Value> {
        let t = param_text(v.as_ref())?;
        Some(Value::from(t.trim().parse::<i64>().ok()?))
    };
    if to.is_empty() {
        if let Some(e) = idx.checked_sub(1).and_then(|i| evs.get(i)) {
            if name(e).as_deref() == Some("coin.TRANSFER_XCHAIN")
                && param_text(p(e, 0).as_ref()).as_deref() == Some(from)
            {
                let acct = param_text(p(e, 1).as_ref()).map_or(Value::Null, Value::String);
                return Some((acct, chain_id(p(e, 3))?));
            }
        }
    }
    if from.is_empty() {
        let dst = evs.iter().find(|e| {
            name(e).as_deref() == Some("pact.X_RESUME")
                && param_text(p(e, 1).as_ref()).as_deref() == Some("coin.transfer-crosschain")
                && param_text(p(e, 2).and_then(|a| a.get(1).cloned()).as_ref()).as_deref()
                    == Some(to)
        });
        if let Some(e) = dst {
            let acct = param_text(
                p(e, 2)
                    .and_then(|a| a.as_array().and_then(|x| x.first()).cloned())
                    .as_ref(),
            )
            .map_or(Value::Null, Value::String);
            return Some((acct, chain_id(p(e, 0))?));
        }
    }
    Some(none)
}

/// The key ours' row pairs with stock's copy by: its `idx`.
fn pair_idx(r: &Value) -> Option<u64> {
    r.get("idx").and_then(Value::as_u64)
}

impl Ctx {
    /// Ours' rows `ours` of request key `rk`, whose only stock copies `copies` are in orphaned
    /// blocks (module notes): `Ok` when every row pairs with one copy and is proven on the
    /// node field by field; `Err` (why) otherwise. `budget`: rows left to prove this compare.
    /// `path`: the request's path and query (a `/v1/txs` row must be on its page).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn orphan_pair_proof(
        &self,
        route: &RouteKind,
        path: &str,
        rk: &str,
        ours: &[&Value],
        copies: &[&Value],
        cache: &mut CanonCache,
        checks: &mut usize,
        budget: &mut usize,
    ) -> Result<(), String> {
        let proven: &[&str] = match route {
            RouteKind::Account => TRANSFER_PROVEN,
            RouteKind::Events => EVENT_PROVEN,
            RouteKind::V1Txs => {
                let q = crate::via_cwd::parse(path);
                return self
                    .v1tx_orphan_pair_proof(
                        rk,
                        &q.account,
                        &q.namespace,
                        ours,
                        copies,
                        cache,
                        checks,
                        budget,
                    )
                    .await;
            }
            r => return Err(format!("no field proof for {} rows", r.as_str())),
        };
        let coinbase = rk == "<coinbase>";
        if coinbase && *route != RouteKind::Account {
            return Err("a coinbase event row has no request key to poll".into());
        }
        if ours.len() != copies.len() {
            return Err(format!(
                "ours lists {} rows of {rk}, stock's orphan copies {}",
                ours.len(),
                copies.len()
            ));
        }
        *budget = budget
            .checked_sub(ours.len())
            .ok_or_else(|| format!("over {ORPHAN_PAIR_ROWS} rows to prove in one compare"))?;
        let mut pairs: Vec<(&Value, &Value)> = Vec::new();
        for ra in ours {
            let k = pair_idx(ra).ok_or("ours' row has no idx")?;
            let mut m = copies.iter().filter(|rb| pair_idx(rb) == Some(k));
            let (Some(rb), None) = (m.next(), m.next()) else {
                return Err(format!(
                    "ours' row {rk}/{k} pairs with no single stock copy"
                ));
            };
            if ours.iter().filter(|x| pair_idx(x) == Some(k)).count() != 1 {
                return Err(format!("ours lists {rk}/{k} twice"));
            }
            pairs.push((ra, rb));
        }
        // The fields: each one known; the identity equal to stock's copy; ours carries every
        // block-dependent field either side has.
        for (ra, rb) in &pairs {
            let keys = |r: &Value| -> Vec<String> {
                r.as_object()
                    .map(|m| m.keys().cloned().collect())
                    .unwrap_or_default()
            };
            for k in keys(ra).into_iter().chain(keys(rb)) {
                if INTRINSIC.contains(&k.as_str()) {
                    let eq = match (ra.get(&k), rb.get(&k)) {
                        (Some(x), Some(y)) => crate::diff::json_exact_eq(x, y),
                        _ => false,
                    };
                    if !eq {
                        return Err(format!("ours' {k} differs from stock's copy of {rk}"));
                    }
                } else if proven.contains(&k.as_str()) {
                    if ra.get(&k).is_none() {
                        return Err(format!("ours' row of {rk} has no {k}"));
                    }
                } else {
                    return Err(format!("a field {k} the proof does not cover"));
                }
            }
        }
        // The node: the tx in ours' block at ours' height, that block canonical, its time.
        let ra0 = pairs[0].0;
        let (Some(c), Some(h), Some(bh)) = (row_chain(ra0), row_height(ra0), s(ra0, "blockHash"))
        else {
            return Err("ours' row has no chain, height or block".into());
        };
        if pairs.iter().any(|(ra, _)| {
            row_chain(ra) != Some(c) || row_height(ra) != Some(h) || s(ra, "blockHash") != Some(bh)
        }) {
            return Err(format!("ours lists {rk} in more than one block"));
        }
        if coinbase {
            return self
                .coinbase_pair_proof(&pairs, (c, h, bh), cache, checks)
                .await;
        }
        let p = self
            .h7_poll(c, rk, &mut cache.st)
            .await
            .map_err(|e| format!("{NODE_READ}/poll of {rk} at chain {c} height {h}: {e}"))?
            .ok_or_else(|| format!("the node's /poll does not know {rk} on chain {c}"))?;
        if p.pointer("/metaData/blockHash").and_then(Value::as_str) != Some(bh) {
            return Err(format!(
                "the node's /poll puts {rk} in another block than ours'"
            ));
        }
        if p.pointer("/metaData/blockHeight").and_then(Value::as_u64) != Some(h) {
            return Err(format!("the node's /poll does not put {rk} at height {h}"));
        }
        let hd = self
            .canon_header(cache, checks, c, h)
            .await
            .flatten()
            .ok_or_else(|| {
                format!(
                    "{NODE_READ}canonical header at chain {c} height {h}: none (read failed, \
                     cap spent or above the cut)"
                )
            })?;
        if s(&hd, "hash") != Some(bh) {
            return Err(format!(
                "ours' block {bh} is not canonical at chain {c} height {h}"
            ));
        }
        let created = hd.get("creationTime").and_then(Value::as_u64);
        // The events: the canonical block payload output's, never /poll's re-rendering.
        let tx = self.node_payload_tx(c, &hd, rk, &mut cache.st).await?;
        let mut p = with_payload_events(&p, &tx, rk)?;
        // A modref's `refSpec` compares as a set on both sides, as the pair compare
        // normalized ours' row (`normalize`).
        crate::normalize::refspec_as_set(&mut p["events"]);
        let evs = oracle::v1txs_events(&p);
        let evs = evs.as_array().cloned().unwrap_or_default();
        for (ra, _) in &pairs {
            if !block_time_is(s(ra, "blockTime"), created) {
                return Err(format!(
                    "ours' blockTime of {rk} is not the canonical header's"
                ));
            }
            let idx = pair_idx(ra).expect("paired") as usize;
            let ev = evs
                .get(idx)
                .ok_or_else(|| format!("the node's tx {rk} has no event {idx}"))?;
            match route {
                RouteKind::Account => transfer_is(ra, ev, &evs, idx)?,
                _ => {
                    let mut want = json!({"name": ra.get("name"), "params": ra.get("params")});
                    crate::normalize::refspec_as_set(&mut want);
                    if !crate::diff::json_exact_eq(&want, ev) {
                        return Err(format!("ours' event {rk}/{idx} is not the node's"));
                    }
                    if ra.get("moduleHash").is_some() {
                        let node = p
                            .get("events")
                            .and_then(|e| e.get(idx))
                            .and_then(|e| e.get("moduleHash"));
                        if node.is_none() || node != ra.get("moduleHash") {
                            return Err(format!(
                                "ours' moduleHash of {rk}/{idx} is not the node's"
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Ours' `/v1/txs` row of `rk` and stock's one orphan copy of it (kda-txs): the canonical
    /// header at ours' (chain, height) on the cut's branch ([`Ctx::canon_header`], counted in
    /// `checks`) and that block's payload tx `rk` ([`Ctx::node_payload_tx`], its bytes
    /// recomputed up to the header's `payloadHash`) and its `/poll` entry ([`Ctx::h7_poll`]),
    /// then [`v1tx_orphan_pair`] on the page of `account` and `namespace`. No header, `/poll`
    /// or payload read (a failed read, a spent cap) refuses. One row of `budget`.
    #[allow(clippy::too_many_arguments)]
    async fn v1tx_orphan_pair_proof(
        &self,
        rk: &str,
        account: &str,
        namespace: &str,
        ours: &[&Value],
        copies: &[&Value],
        cache: &mut CanonCache,
        checks: &mut usize,
        budget: &mut usize,
    ) -> Result<(), String> {
        let ([ra], [rb]) = (ours, copies) else {
            return Err(format!(
                "ours lists {} /v1/txs rows of {rk}, stock's orphan copies {}",
                ours.len(),
                copies.len()
            ));
        };
        *budget = budget
            .checked_sub(1)
            .ok_or_else(|| format!("over {ORPHAN_PAIR_ROWS} rows to prove in one compare"))?;
        let (Some(c), Some(h)) = (row_chain(ra), row_height(ra)) else {
            return Err(format!("ours' /v1/txs row {rk} has no chain or height"));
        };
        let hd = self
            .canon_header(cache, checks, c, h)
            .await
            .flatten()
            .ok_or_else(|| {
                format!(
                    "{NODE_READ}canonical header at chain {c} height {h}: none (read failed, \
                     cap spent or above the cut)"
                )
            })?;
        // Before the /poll and payload reads: a row the header refuses costs no more reads.
        v1tx_orphan_block(ra, rb, &hd, rk)?;
        let p = self
            .h7_poll(c, rk, &mut cache.st)
            .await
            .map_err(|e| format!("{NODE_READ}/poll of {rk} at chain {c} height {h}: {e}"))?
            .ok_or_else(|| format!("the node's /poll does not know {rk}"))?;
        let tx = self.node_payload_tx(c, &hd, rk, &mut cache.st).await?;
        v1tx_orphan_pair(ra, rb, &hd, &p, &tx, rk, account, namespace)
    }

    /// Whether the canonical block at `(c, h)` may hold tx `rk` touching `account` (a stock
    /// row of `rk` there in another block, with no row of ours at that (chain, height), must
    /// then stay in the compare: ours may lack the canonical row). `false` only when the
    /// canonical header ([`Ctx::canon_header`], counted in `checks`) and its payload
    /// ([`Ctx::h7_payload`], its outputs recomputed up to the header's `payloadHash`) read and
    /// the block has no tx `rk`, or its output's events name `account` in no param. A failed
    /// read or a spent cap is `true`: the stock row stays and the difference fails the record.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn canon_block_may_list(
        &self,
        cache: &mut CanonCache,
        checks: &mut usize,
        c: u8,
        h: u64,
        rk: &str,
        account: &str,
        route: &str,
    ) -> bool {
        let Some(hd) = self.canon_header(cache, checks, c, h).await.flatten() else {
            tracing::warn!(
                rule = "oracle-orphan-rows",
                route,
                chain = c,
                height = h,
                rk,
                "orphan rule refused on a node read: canonical header none (read failed, cap \
                 spent or above the cut)"
            );
            return true;
        };
        let Some(ph) = s(&hd, "payloadHash") else {
            return true;
        };
        let payload = match self.h7_payload(c, ph, &mut cache.st).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(
                    rule = "oracle-orphan-rows",
                    route,
                    chain = c,
                    height = h,
                    rk,
                    error = %e,
                    "orphan rule refused on a node read: payload"
                );
                return true;
            }
        };
        let Ok(b) = crate::gen::random::decode_checked(&hd, &payload) else {
            return true;
        };
        if crate::gen::random::outputs_committed(&b).is_err() {
            return true;
        }
        let Some(tx) = b.txs.iter().find(|t| t.hash.to_b64url() == rk) else {
            return false;
        };
        let Ok(out) = payload_output(tx, rk) else {
            return true;
        };
        out_names_account(out, account)
    }

    /// Ours' coinbase transfer rows (no request key to poll) at `(c, h)` in block `bh`, paired
    /// with stock's orphan copies: the block is the canonical header there, its
    /// `creationTime` ours' `blockTime`, and its payload's coinbase output pays the row's
    /// `toAccount` exactly the row's amount from the empty account
    /// ([`super::compose::coinbase_row_matches`]); the row is idx 0 of `coin`, with no
    /// cross-chain side.
    async fn coinbase_pair_proof(
        &self,
        pairs: &[(&Value, &Value)],
        (c, h, bh): (u8, u64, &str),
        cache: &mut CanonCache,
        checks: &mut usize,
    ) -> Result<(), String> {
        let hd = self
            .canon_header(cache, checks, c, h)
            .await
            .flatten()
            .ok_or_else(|| {
                format!(
                    "{NODE_READ}canonical header at chain {c} height {h}: none (read failed, \
                     cap spent or above the cut)"
                )
            })?;
        if s(&hd, "hash") != Some(bh) {
            return Err(format!(
                "ours' block {bh} is not canonical at chain {c} height {h}"
            ));
        }
        let ph = s(&hd, "payloadHash").ok_or("the canonical header has no payloadHash")?;
        let payload = self
            .h7_payload(c, ph, &mut cache.st)
            .await
            .map_err(|e| format!("{NODE_READ}payload at chain {c} height {h}: {e}"))?;
        let created = hd.get("creationTime").and_then(Value::as_u64);
        for (ra, _) in pairs {
            if !block_time_is(s(ra, "blockTime"), created) {
                return Err("ours' coinbase blockTime is not the canonical header's".into());
            }
            let plain = pair_idx(ra) == Some(0)
                && s(ra, "token") == Some("coin")
                && ra.get("crossChainAccount") == Some(&Value::Null)
                && ra.get("crossChainId") == Some(&Value::Null);
            if !plain {
                return Err(
                    "ours' coinbase row is not idx 0 of coin without a cross-chain side".into(),
                );
            }
            super::compose::coinbase_row_matches(&payload, ra)
                .map_err(|w| format!("ours' coinbase row: {w}"))?;
        }
        Ok(())
    }

    /// A `/txs/search` row only ours lists (the oracle-gap arm), its node-checked fields
    /// against the node's `/poll` entry `p` for it and the canonical header `hd` at its
    /// (chain, height) (module notes), its command fields (`code`, `sender`,
    /// `creationTime`) against the node's signed command `tx` from that block's payload
    /// ([`exec_cmd`]; a continuation, or a row with `initialCode` or `previousSteps`,
    /// refuses), the query `path_and_query` selecting it ([`search_row_fits_query`]), and
    /// its command fields against stock's orphan copy `copy` when stock lists one.
    pub(crate) fn search_row_proof(
        r: &Value,
        p: &Value,
        hd: Option<&Value>,
        copy: Option<&Value>,
        tx: &DecodedTx,
        path_and_query: &str,
    ) -> Result<(), String> {
        let rk = s(r, "requestKey").unwrap_or("");
        if !search_row_fits_query(path_and_query, r) {
            return Err(format!(
                "the query does not provably select ours' row {rk} (module notes)"
            ));
        }
        summary_row_proof(r, p, hd, copy, tx)
    }
}

/// A `TxSummary` row (`/txs/search`, `/txs/recent`) against the node, without the query: the
/// checks of [`Ctx::search_row_proof`] after its query fit.
pub(super) fn summary_row_proof(
    r: &Value,
    p: &Value,
    hd: Option<&Value>,
    copy: Option<&Value>,
    tx: &DecodedTx,
) -> Result<(), String> {
    let rk = s(r, "requestKey").unwrap_or("");
    if tx.hash.to_b64url() != rk {
        return Err(format!("the node's payload tx is not {rk}"));
    }
    let (c, exec) = exec_cmd(tx)?;
    let meta = c.get("meta").unwrap_or(&Value::Null);
    for k in ["initialCode", "previousSteps"] {
        if r.get(k).is_some_and(|v| !v.is_null()) {
            return Err(format!("ours' {k} of {rk} (a continuation's history)"));
        }
    }
    let code = exec.get("code").filter(|v| v.is_string());
    if !r.get("code").zip(code).is_some_and(|(x, y)| x == y) {
        return Err(format!(
            "ours' code of {rk} is not the node's signed command's"
        ));
    }
    let sender = meta.get("sender").unwrap_or(&Value::Null);
    if !r
        .get("sender")
        .is_some_and(|x| crate::diff::json_exact_eq(x, sender))
    {
        return Err(format!(
            "ours' sender of {rk} is not the node's signed command's"
        ));
    }
    if r.get("creationTime").and_then(Value::as_str) != cmd_creation_time(meta).as_deref() {
        return Err(format!(
            "ours' creationTime of {rk} is not the node's signed command's"
        ));
    }
    let keys: Vec<&String> = r
        .as_object()
        .map(|m| m.keys().collect())
        .unwrap_or_default();
    for k in &keys {
        if !SEARCH_PROVEN.contains(&k.as_str()) && !SEARCH_INTRINSIC.contains(&k.as_str()) {
            return Err(format!("a field {k} the proof does not cover"));
        }
    }
    if let Some(ph) = p.pointer("/metaData/blockHeight") {
        if ph.as_u64() != row_height(r) {
            return Err(format!("the node's /poll puts {rk} at another height"));
        }
    }
    let want = match p.pointer("/result/status").and_then(Value::as_str) {
        Some("success") => "TxSucceeded",
        Some("failure") => "TxFailed",
        _ => return Err(format!("the node's /poll gives no result status for {rk}")),
    };
    if s(r, "result") != Some(want) {
        return Err(format!(
            "ours' result of {rk} is not the node's /poll outcome {want}"
        ));
    }
    if let Some(x) = r.get("continuation") {
        let node = p.get("continuation").unwrap_or(&Value::Null);
        if !crate::diff::json_exact_eq(x, node) {
            return Err(format!("ours' continuation of {rk} is not the node's"));
        }
    }
    if r.get("blockTime").is_some() {
        let us = hd
            .and_then(|h| h.get("creationTime"))
            .and_then(Value::as_u64);
        if !block_time_is(s(r, "blockTime"), us) {
            return Err(format!(
                "ours' blockTime of {rk} is not the canonical header's"
            ));
        }
    }
    if let Some(b) = copy {
        for k in SEARCH_INTRINSIC {
            let eq = match (r.get(*k), b.get(*k)) {
                (None, None) => true,
                (Some(x), Some(y)) => crate::diff::json_exact_eq(x, y),
                _ => false,
            };
            if !eq {
                return Err(format!(
                    "ours' {k} of {rk} differs from stock's orphan copy"
                ));
            }
        }
    }
    Ok(())
}

/// The node's signed exec command of `tx` and its `payload.exec`: the command hashes to the
/// request key (so every field of it is the signed one), parses, and is an exec. A
/// continuation refuses: its row's `initialCode` and `previousSteps` come from the
/// defpact's earlier txs (possibly on another chain), which no read here proves.
pub(super) fn exec_cmd(tx: &DecodedTx) -> Result<(&Value, &Value), String> {
    let rk = tx.hash.to_b64url();
    if !oracle::cmd_hashes(tx) {
        return Err(format!("the node's command of {rk} does not hash to it"));
    }
    let c = tx
        .cmd_parsed
        .as_ref()
        .ok_or_else(|| format!("the node's command of {rk} does not parse"))?;
    if c.pointer("/payload/cont").is_some_and(|v| !v.is_null()) {
        return Err(format!(
            "{rk} is a continuation: its initialCode and previousSteps are not proven"
        ));
    }
    let exec = c
        .pointer("/payload/exec")
        .filter(|v| v.is_object())
        .ok_or_else(|| format!("the node's command of {rk} has no exec payload"))?;
    Ok((c, exec))
}

/// The signed command's `meta.creationTime` as chainweb-data shows it (whole seconds,
/// `YYYY-MM-DDTHH:MM:SSZ`). It is a Pact `ParsedInteger`: a JSON number, a string holding
/// one, or `{"int": ...}`; a fraction rounds like Haskell `round`, nearest with ties to
/// even (the creationTime-fraction rule: 1745562950.608 shows as `...:51Z`), as ours' REST
/// API does (kdx-api `compat::shapes::parsed_integer`). `None` for any other form or a
/// negative time.
fn cmd_creation_time(meta: &Value) -> Option<String> {
    parsed_secs(meta.get("creationTime")?).map(crate::report::iso_secs)
}

/// A Pact `ParsedInteger` that is not negative, rounded half to even to whole units, read
/// from the decimal text (no f64 step).
fn parsed_secs(v: &Value) -> Option<u64> {
    let text = match v {
        Value::Number(n) => n.to_string(),
        Value::String(t) => t.trim().to_owned(),
        Value::Object(o) => {
            return match o.get("int") {
                Some(i @ (Value::Number(_) | Value::String(_))) => parsed_secs(i),
                _ => None,
            }
        }
        _ => return None,
    };
    let (neg, digits, exp) = kdx_decode::rows::parse_decimal(&text)?;
    if digits.is_empty() {
        return Some(0);
    }
    if neg {
        return None;
    }
    let (int, frac): (String, &str) = if exp >= 0 {
        if digits.len() as i64 + exp > 20 {
            return None;
        }
        let mut d = digits.clone();
        d.extend(std::iter::repeat_n('0', exp as usize));
        (d, "")
    } else {
        let cut = digits.len() as i64 + exp;
        if cut < 0 {
            // value = 0.0…ddd, below one half.
            ("0".into(), "0")
        } else {
            let cut = cut as usize;
            let int = if cut == 0 {
                "0".into()
            } else {
                digits[..cut].to_owned()
            };
            (int, &digits[cut..])
        }
    };
    let n: u64 = int.parse().ok()?;
    let mut f = frac.bytes();
    let up = match f.next() {
        Some(d) if d > b'5' => true,
        Some(b'5') => f.any(|d| d != b'0') || n % 2 == 1,
        _ => false,
    };
    if up {
        n.checked_add(1)
    } else {
        Some(n)
    }
}

/// A `meta` integer (`gasLimit`, `ttl`) written as a JSON integer or a decimal integer
/// string; anything else (a float, `{"int": ..}`) is `None` (refuses).
fn meta_int(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(t) => t.parse().ok(),
        _ => None,
    }
}

/// A SQL `LIKE '%term%'` term that is a plain substring: no `%` or `_` wildcard and no `\`
/// escape. Then the match is exactly a case-sensitive substring test (Postgres `LIKE`,
/// kdx-api's `Like`); any other term is ambiguous here and refuses.
fn like_is_plain(term: &str) -> bool {
    !term.contains(['%', '_', '\\'])
}

/// Whether the `/txs/search` query `path_and_query` provably selects ours' row `r` under
/// stock's semantics (chainweb-data `searchTxs`, kdx-api `compat/search.rs`): `search` is
/// a `LIKE '%term%'` on the exec code. Accepted only where that reading is exact: exactly
/// one `search`, a plain term ([`like_is_plain`]) the row's code holds (the caller proves
/// the code on the node's signed command); `minheight`/`maxheight` bound the row's height;
/// `limit`, `offset` and `next` select no row. Anything else refuses: `pactid` (a
/// continuation's pact; such rows refuse anyway), a `+` in the query (form decoding reads
/// it as a space, which stock's server need not), and every other parameter.
pub(crate) fn search_row_fits_query(path_and_query: &str, r: &Value) -> bool {
    let q = path_and_query.split_once('?').map_or("", |(_, q)| q);
    if q.contains('+') {
        return false;
    }
    let code = r.get("code").and_then(Value::as_str);
    let h = row_height(r);
    let mut searches = 0;
    let all = url::form_urlencoded::parse(q.as_bytes()).all(|(k, v)| match k.as_ref() {
        "search" => {
            searches += 1;
            like_is_plain(&v) && code.is_some_and(|c| c.contains(v.as_ref()))
        }
        "minheight" => v.parse::<u64>().is_ok_and(|m| h.is_some_and(|h| h >= m)),
        "maxheight" => v.parse::<u64>().is_ok_and(|m| h.is_some_and(|h| h <= m)),
        "limit" | "offset" | "next" => true,
        _ => false,
    });
    all && searches == 1
}

/// Every key of ours' `/v1/txs` row (a `TxDetail`, kdx-api `compat/schemas.rs`).
const V1TX_FIELDS: &[&str] = &[
    "blockHash",
    "blockTime",
    "chain",
    "code",
    "continuation",
    "creationTime",
    "data",
    "events",
    "gas",
    "gasLimit",
    "gasPrice",
    "height",
    "initialCode",
    "logs",
    "metadata",
    "nonce",
    "pactId",
    "previousSteps",
    "proof",
    "requestKey",
    "result",
    "rollback",
    "sender",
    "signers",
    "sigs",
    "step",
    "success",
    "ttl",
    "txid",
];

/// Tx `rk`'s block payload output, as the node committed it: `Err` (not compared, never a
/// match) when the output does not read (`Null`, an unrepresentable output) or is not `rk`'s.
pub(crate) fn payload_output<'a>(tx: &'a DecodedTx, rk: &str) -> Result<&'a Value, String> {
    if !tx.output.is_object() {
        return Err(format!("the node's payload output of {rk} does not read"));
    }
    if tx.out_req_key.as_deref() != Some(rk) {
        return Err(format!("the node's payload output is not {rk}'s"));
    }
    Ok(&tx.output)
}

/// The node's `/poll` entry `p` for `rk` with its `events` replaced by the block payload
/// output's ([`payload_output`]: the caller read `tx` from the canonical block's payload, its
/// bytes recomputed up to the header's `payloadHash`). `/poll` re-renders event params (seen
/// live: a module reference's `refSpec` sorted, where the payload output keeps the order the
/// node committed), so ours' events are proven on the payload, never on `/poll`. `Err` (not
/// compared, never a match) when the output does not read or is not `rk`'s.
pub(crate) fn with_payload_events(p: &Value, tx: &DecodedTx, rk: &str) -> Result<Value, String> {
    let out = payload_output(tx, rk)?;
    let evs = match out.get("events") {
        Some(a @ Value::Array(_)) => a.clone(),
        None | Some(Value::Null) => Value::Array(Vec::new()),
        Some(_) => {
            return Err(format!(
                "the payload output's events of {rk} are not a list"
            ))
        }
    };
    let mut q = p.clone();
    match q.as_object_mut() {
        Some(m) => {
            m.insert("events".into(), evs);
        }
        None => return Err(format!("the node's /poll entry of {rk} is not an object")),
    }
    Ok(q)
}

/// A `/v1/txs` row only ours lists (`kdatxs-gap`, `kdatxs-missing-node`), every field
/// proven on the node with strict JSON equality ([`crate::diff::json_exact_eq`]): against
/// its `/poll` entry `p` (`requestKey`, `blockHash` and `height` in `metaData`, `gas`,
/// `logs`, `txid`, `continuation`), the
/// canonical header `hd` at its (chain, height) on the cut's branch (`blockHash`, `height`,
/// `chain`, `blockTime` to the microsecond), and the signed command `tx` of that block's
/// payload ([`exec_cmd`]: `code`, `data`, `nonce`, `sender`, `gasLimit`, `gasPrice`, `ttl`,
/// `creationTime`, `signers`, `sigs`) with its output ([`payload_output`]: `success` and
/// `result` from `result`, `events` by qualified name and exact params, and `metadata`),
/// whose bytes the caller's read recomputes up to the header's `payloadHash`. `/poll` does
/// not prove `result` or `events`: for older txs it is a lossy re-rendering of the payload
/// output, and it re-renders module-reference params (a modref's `refSpec` sorted). A continuation, or a row with a non-null `pactId`,
/// `step`, `rollback`, `proof`, `initialCode` or `previousSteps`, refuses (the defpact's
/// history is not proven). The row must also be on the page: one of the node's events is a
/// `{namespace}.TRANSFER` or `coin.TRANSFER` naming `account` as sender or receiver (the
/// `/v1/txs` selection, [`crate::via_cwd`]). A field missing or not in [`V1TX_FIELDS`]
/// refuses.
pub(crate) fn v1tx_row_proof(
    r: &Value,
    p: &Value,
    hd: &Value,
    tx: &DecodedTx,
    account: &str,
    namespace: &str,
) -> Result<(), String> {
    let rk = s(r, "requestKey").ok_or("ours' row has no request key")?;
    let evs = txdetail_row_proof(r, p, hd, tx)?;
    // On the page: the account's transfer of the namespace (or coin).
    let names = [format!("{namespace}.TRANSFER"), "coin.TRANSFER".to_string()];
    let on_page = !account.is_empty()
        && evs.as_array().is_some_and(|a| {
            a.iter().any(|e| {
                names.iter().any(|n| s(e, "name") == Some(n.as_str()))
                    && e.get("params")
                        .and_then(Value::as_array)
                        .is_some_and(|ps| ps.iter().take(2).any(|x| x.as_str() == Some(account)))
            })
        });
    if !on_page {
        return Err(format!(
            "no {namespace}.TRANSFER or coin.TRANSFER of {rk} names {account} as sender or receiver"
        ));
    }
    Ok(())
}

/// A `TxDetail` row of ours (`/txs/tx`, `/txs/txs`, `/v1/txs`: kdx-api `compat/schemas.rs`)
/// proven whole on the node, every key of [`V1TX_FIELDS`] present and no other: the checks of
/// [`v1tx_row_proof`] without its page selection. `Ok` gives the payload output's events as
/// ours' row lists them. No field of a `TxDetail` is left unproven: the continuation fields
/// (`pactId`, `step`, `rollback`, `proof`, `initialCode`, `previousSteps`) are not derivable
/// from the block's own payload, so they must be null and a continuation refuses.
pub(crate) fn txdetail_row_proof(
    r: &Value,
    p: &Value,
    hd: &Value,
    tx: &DecodedTx,
) -> Result<Value, String> {
    let rk = s(r, "requestKey").ok_or("ours' row has no request key")?;
    let m = r.as_object().ok_or("ours' row is not an object")?;
    if let Some(k) = m.keys().find(|k| !V1TX_FIELDS.contains(&k.as_str())) {
        return Err(format!("a field {k} the proof does not cover"));
    }
    if let Some(k) = V1TX_FIELDS.iter().find(|k| !m.contains_key(**k)) {
        return Err(format!("ours' row {rk} has no {k}"));
    }
    let null = Value::Null;
    let eq = |k: &str, want: &Value| crate::diff::json_exact_eq(&r[k], want);
    let not = |k: &str, by: &str| Err(format!("ours' {k} of {rk} is not {by}"));
    if tx.hash.to_b64url() != rk || s(p, "reqKey") != Some(rk) {
        return Err(format!("the node's /poll or payload tx is not {rk}"));
    }
    // The block: /poll's, and the canonical one at the row's (chain, height).
    let hash = s(hd, "hash");
    if hash.is_none()
        || s(r, "blockHash") != hash
        || p.pointer("/metaData/blockHash").and_then(Value::as_str) != hash
    {
        return not("blockHash", "the canonical block /poll puts it in");
    }
    let height = hd.get("height").and_then(Value::as_u64);
    if height.is_none()
        || row_height(r) != height
        || p.pointer("/metaData/blockHeight").and_then(Value::as_u64) != height
    {
        return not("height", "the node's");
    }
    let chain = hd.get("chainId").and_then(Value::as_u64);
    if chain.is_none() || r["chain"].as_u64() != chain {
        return not("chain", "the node's");
    }
    if !block_time_is(
        s(r, "blockTime"),
        hd.get("creationTime").and_then(Value::as_u64),
    ) {
        return not("blockTime", "the canonical header's creationTime");
    }
    // The outcome: the block payload's output (its bytes recomputed up to the canonical
    // header's payloadHash by the caller's read, [`crate::gen::random::payload_tx_committed`]).
    // Not /poll: for older txs the node's /poll re-renders the result lossily (seen live: a
    // guard argument without its `refInfo`; a failure with `callStack: []` and `info:
    // "<toplevel>:0"` where the payload output has the real call stack and position).
    let out = payload_output(tx, rk)?;
    let ok = match out.pointer("/result/status").and_then(Value::as_str) {
        Some("success") => true,
        Some("failure") => false,
        _ => {
            return Err(format!(
                "the node's payload output gives no result status for {rk}"
            ))
        }
    };
    if r["success"] != Value::Bool(ok) {
        return not("success", "the payload output's outcome");
    }
    let res = out
        .pointer(if ok { "/result/data" } else { "/result/error" })
        .unwrap_or(&null);
    if !eq("result", res) {
        return not("result", "the payload output's result");
    }
    if !eq("gas", p.get("gas").unwrap_or(&null)) {
        return not("gas", "the node's");
    }
    let logs = match p.get("logs") {
        Some(Value::String(l)) => l.as_str(),
        None | Some(Value::Null) => "",
        Some(_) => return Err(format!("the node's logs of {rk} are not text")),
    };
    if s(r, "logs") != Some(logs) {
        return not("logs", "the node's");
    }
    let txid_ok = match p.get("txId") {
        Some(n @ Value::Number(_)) => eq("txid", n),
        None | Some(Value::Null) => eq("txid", &json!(0)),
        Some(_) => false,
    };
    if !txid_ok {
        return not("txid", "the node's");
    }
    if !eq("continuation", p.get("continuation").unwrap_or(&null)) {
        return not("continuation", "the node's");
    }
    // The events: the payload output's too. /poll re-renders module-reference params (seen
    // live: a modref's `refSpec` sorted, where the payload output keeps the module's order).
    let raw = match out.get("events") {
        Some(Value::Array(a)) => a.as_slice(),
        None | Some(Value::Null) => &[],
        Some(_) => {
            return Err(format!(
                "the payload output's events of {rk} are not a list"
            ))
        }
    };
    if raw
        .iter()
        .any(|e| !e.get("params").is_some_and(Value::is_array))
    {
        return Err(format!("a payload output event of {rk} has no params list"));
    }
    let evs = oracle::v1txs_events(out);
    if !eq("events", &evs) {
        return not("events", "the payload output's (name, module and params)");
    }
    if !eq("metadata", out.get("metaData").unwrap_or(&null)) {
        return not("metadata", "the payload output's");
    }
    // The signed command (payloadWithOutputs, hashing to the request key).
    let (c, exec) = exec_cmd(tx)?;
    let meta = c.get("meta").unwrap_or(&null);
    for k in [
        "pactId",
        "rollback",
        "step",
        "proof",
        "initialCode",
        "previousSteps",
    ] {
        if !r[k].is_null() {
            return Err(format!("ours' {k} of {rk} is set (a continuation's field)"));
        }
    }
    if !exec
        .get("code")
        .is_some_and(|x| x.is_string() && eq("code", x))
    {
        return not("code", "the signed command's");
    }
    if !eq("data", exec.get("data").unwrap_or(&null)) {
        return not("data", "the signed command's");
    }
    if !eq("nonce", c.get("nonce").unwrap_or(&null)) {
        return not("nonce", "the signed command's");
    }
    if !eq("sender", meta.get("sender").unwrap_or(&null)) {
        return not("sender", "the signed command's");
    }
    for k in ["gasLimit", "ttl"] {
        let want = meta.get(k).and_then(meta_int);
        if want.is_none() || r[k].as_u64() != want {
            return not(k, "the signed command's");
        }
    }
    // ours writes gasPrice as a double (chainweb-data's aeson Double): the double nearest
    // the signed text, compared as doubles.
    let gp = meta
        .get("gasPrice")
        .and_then(|v| oracle::meta_num(v.clone()).as_f64());
    if gp.is_none() || r["gasPrice"].as_f64() != gp {
        return not("gasPrice", "the signed command's");
    }
    if s(r, "creationTime").is_none() || s(r, "creationTime") != cmd_creation_time(meta).as_deref()
    {
        return not("creationTime", "the signed command's");
    }
    let signers = oracle::signers_with_clist(c.get("signers").cloned().unwrap_or(Value::Null));
    if signers.as_array().map(Vec::len) != Some(tx.sigs.len()) || !eq("signers", &signers) {
        return not("signers", "the signed command's");
    }
    if !eq("sigs", &Value::Array(tx.sigs.clone())) {
        return not("sigs", "the payload tx's");
    }
    Ok(evs)
}

/// The block half of [`v1tx_orphan_pair`]: the identity (`requestKey`, `chain`, `height`)
/// equal on both rows and present; `hd`, the canonical header at that (chain, height) on the
/// cut's branch, is ours' `blockHash` and not stock's, and its `creationTime` is ours'
/// `blockTime` to the microsecond ([`block_time_is`]).
fn v1tx_orphan_block(ra: &Value, rb: &Value, hd: &Value, rk: &str) -> Result<(), String> {
    for k in ["requestKey", "chain", "height"] {
        let eq = match (ra.get(k), rb.get(k)) {
            (Some(x), Some(y)) => !x.is_null() && crate::diff::json_exact_eq(x, y),
            _ => false,
        };
        if !eq {
            return Err(format!("ours' {k} differs from stock's copy of {rk}"));
        }
    }
    if s(ra, "requestKey") != Some(rk) {
        return Err(format!("ours' row is not {rk}'s"));
    }
    let canon = s(hd, "hash").ok_or("the canonical header has no hash")?;
    if hd.get("chainId").and_then(Value::as_u64) != row_chain(ra).map(u64::from)
        || hd.get("height").and_then(Value::as_u64) != row_height(ra)
    {
        return Err(format!(
            "the canonical header is not at ours' chain and height of {rk}"
        ));
    }
    if s(ra, "blockHash") != Some(canon) {
        return Err(format!("ours' block of {rk} is not the canonical {canon}"));
    }
    if s(rb, "blockHash").is_none_or(|b| b == canon) {
        return Err(format!("stock's copy of {rk} is not in another block"));
    }
    if !block_time_is(
        s(ra, "blockTime"),
        hd.get("creationTime").and_then(Value::as_u64),
    ) {
        return Err(format!(
            "ours' blockTime of {rk} is not the canonical header's creationTime"
        ));
    }
    Ok(())
}

/// Ours' `/v1/txs` row `ra` against stock's orphan copy `rb` of request key `rk`, both
/// normalized for the compare: [`v1tx_orphan_block`] on the canonical header `hd` (stock's
/// copy needs only the same request key, chain and height, in another block), then ours'
/// row proven whole on the node by [`v1tx_row_proof`] (the `/poll` entry `p`, `hd`, and the
/// canonical block's payload tx `tx`: `success`, `result`, `events` in order with their
/// params and `metadata` from its output, `gas`, `logs`, `txid` and `continuation` from
/// `/poll`, the signed command, on the page of `account` and `namespace`). Stock's copy is
/// the orphan execution's and proves nothing of ours: its fields are not compared. The
/// payload output's module references get their `refSpec` as a set, as the compare
/// normalized ours ([`crate::normalize::refspec_as_set`]). Any `Err` keeps both rows in the
/// compare.
#[allow(clippy::too_many_arguments)]
pub(crate) fn v1tx_orphan_pair(
    ra: &Value,
    rb: &Value,
    hd: &Value,
    p: &Value,
    tx: &DecodedTx,
    rk: &str,
    account: &str,
    namespace: &str,
) -> Result<(), String> {
    v1tx_orphan_block(ra, rb, hd, rk)?;
    let mut t = tx.clone();
    if let Some(e) = t.output.get_mut("events") {
        crate::normalize::refspec_as_set(e);
    }
    v1tx_row_proof(ra, p, hd, &t, account, namespace)
}

/// Whether one of payload output `out`'s events names `account` in a param (an account
/// string, at any position). An output whose events are not a list of events with params
/// counts as naming it (not readable as no).
pub(crate) fn out_names_account(out: &Value, account: &str) -> bool {
    match out.get("events") {
        None | Some(Value::Null) => false,
        Some(Value::Array(a)) => a.iter().any(|e| match e.get("params") {
            Some(Value::Array(ps)) => ps.iter().any(|x| x.as_str() == Some(account)),
            _ => true,
        }),
        Some(_) => true,
    }
}

/// A transfer row only ours lists, with no stock copy to pair it with (the `cwd-missing-node`
/// class, [`Ctx::node_confirms`]), against the node's `/poll` entry `p` for its request key
/// alone, with no other read: `p` puts the tx in the row's block at the row's height, the
/// block's `blockTime` is the row's to the microsecond, and the event at the row's `idx` is
/// its transfer ([`transfer_is`]). Every field of the row is one of these or its identity
/// (`requestKey`, polled; `chain`, the chain polled; `idx`); any other field refuses.
/// Coinbase rows (no request key to poll) refuse.
pub(crate) fn account_row_on_poll(r: &Value, p: &Value) -> Result<(), String> {
    let rk = s(r, "requestKey").ok_or("ours' row has no request key")?;
    if rk == "<coinbase>" {
        return Err("a coinbase row has no request key to poll".into());
    }
    if let Some(m) = r.as_object() {
        if let Some(k) = m
            .keys()
            .find(|k| !INTRINSIC.contains(&k.as_str()) && !TRANSFER_PROVEN.contains(&k.as_str()))
        {
            return Err(format!("a field {k} the proof does not cover"));
        }
    }
    if p.pointer("/metaData/blockHash").and_then(Value::as_str) != s(r, "blockHash") {
        return Err(format!(
            "the node's /poll puts {rk} in another block than ours'"
        ));
    }
    if p.pointer("/metaData/blockHeight").and_then(Value::as_u64) != row_height(r) {
        return Err(format!("the node's /poll puts {rk} at another height"));
    }
    let created = p.pointer("/metaData/blockTime").and_then(Value::as_u64);
    if !block_time_is(s(r, "blockTime"), created) {
        return Err(format!(
            "ours' blockTime of {rk} is not the node's block time"
        ));
    }
    let idx = pair_idx(r).ok_or("ours' row has no idx")?;
    let idx = usize::try_from(idx).map_err(|_| "ours' idx does not fit".to_string())?;
    let evs = oracle::v1txs_events(p);
    let evs = evs.as_array().cloned().unwrap_or_default();
    let ev = evs
        .get(idx)
        .ok_or_else(|| format!("the node's tx {rk} has no event {idx}"))?;
    transfer_is(r, ev, &evs, idx)
}

/// A transfer row against the node's `/poll` event `ev` at its `idx` (`evs`: all of the tx's
/// events, qualified names).
fn transfer_is(r: &Value, ev: &Value, evs: &[Value], idx: usize) -> Result<(), String> {
    let rk = s(r, "requestKey").unwrap_or("");
    let token = s(r, "token").ok_or("ours' row has no token")?;
    if s(ev, "name") != Some(format!("{token}.TRANSFER").as_str()) {
        return Err(format!(
            "the node's event {rk}/{idx} is not a {token}.TRANSFER"
        ));
    }
    let params = ev
        .get("params")
        .and_then(Value::as_array)
        .filter(|p| p.len() == 3)
        .ok_or_else(|| format!("the node's TRANSFER {rk}/{idx} has no (from, to, amount)"))?;
    let (from, to) = (s(r, "fromAccount"), s(r, "toAccount"));
    let (Some(node_from), Some(node_to)) = (params[0].as_str(), params[1].as_str()) else {
        return Err(format!(
            "the node's TRANSFER {rk}/{idx} does not name its accounts as strings"
        ));
    };
    if Some(node_from) != from || Some(node_to) != to {
        return Err(format!(
            "ours' accounts of {rk}/{idx} are not the node's TRANSFER's"
        ));
    }
    let ours = r.get("amount").and_then(exact_decimal);
    if ours.is_none() || ours != exact_decimal(&params[2]) {
        return Err(format!(
            "ours' amount of {rk}/{idx} is not the node's TRANSFER amount"
        ));
    }
    let (xa, xc) = xchain(evs, idx, token, from.unwrap_or(""), to.unwrap_or(""))
        .ok_or_else(|| format!("the node's cross-chain event of {rk}/{idx} does not read"))?;
    let eq = |k: &str, want: &Value| {
        r.get(k)
            .is_some_and(|v| crate::diff::json_exact_eq(v, want))
    };
    if !eq("crossChainAccount", &xa) || !eq("crossChainId", &xc) {
        return Err(format!(
            "ours' cross-chain fields of {rk}/{idx} are not the node's"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cmd_creation_time_rounds_a_fraction_half_to_even() {
        let t = |v: Value| cmd_creation_time(&json!({ "creationTime": v }));
        // Live 2026-12-12: /txs/search?search=babena, chain 1 height 5769809.
        let live: Value = serde_json::from_str("1745562950.608").unwrap();
        assert_eq!(t(live).as_deref(), Some("2025-04-25T06:35:51Z"));
        assert_eq!(
            t(json!(1745562950)).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        let n = |x: &str| serde_json::from_str::<Value>(x).unwrap();
        assert_eq!(
            t(n("1745562950.4")).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        // Ties go to the even second: ...50.5 stays at 50, ...51.5 goes to 52.
        assert_eq!(
            t(n("1745562950.5")).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        assert_eq!(
            t(n("1745562951.5")).as_deref(),
            Some("2025-04-25T06:35:52Z")
        );
        assert_eq!(
            t(n("1745562950.50001")).as_deref(),
            Some("2025-04-25T06:35:51Z")
        );
        assert_eq!(
            t(json!("1745562950")).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        assert_eq!(
            t(json!(" 1745562950.608 ")).as_deref(),
            Some("2025-04-25T06:35:51Z")
        );
        assert_eq!(
            t(json!({"int": 1745562950})).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        assert_eq!(
            t(json!({"int": "1745562950"})).as_deref(),
            Some("2025-04-25T06:35:50Z")
        );
        assert_eq!(
            t(n("1.745562950608e9")).as_deref(),
            Some("2025-04-25T06:35:51Z")
        );
        assert_eq!(t(n("0.4")).as_deref(), Some("1970-01-01T00:00:00Z"));
        assert_eq!(t(n("0.6")).as_deref(), Some("1970-01-01T00:00:01Z"));
        assert_eq!(t(n("0.0004")).as_deref(), Some("1970-01-01T00:00:00Z"));
        assert_eq!(t(n("-5")), None);
        assert_eq!(t(json!("soon")), None);
        assert_eq!(t(json!(null)), None);
        assert_eq!(t(json!({"decimal": "1"})), None);
        assert_eq!(cmd_creation_time(&json!({})), None);
    }

    #[test]
    fn exact_decimal_reads_every_form_exactly() {
        let n = |t: &str| serde_json::from_str::<Value>(t).unwrap();
        assert_eq!(exact_decimal(&n("1.50")), exact_decimal(&n("1.5")));
        assert_eq!(
            exact_decimal(&json!({"decimal": "1.5"})),
            exact_decimal(&n("1.5"))
        );
        assert_eq!(exact_decimal(&json!({"int": 3})), exact_decimal(&n("3")));
        assert_ne!(
            exact_decimal(&n("0.000000000001")),
            exact_decimal(&n("0.000000000002"))
        );
        assert_eq!(exact_decimal(&json!(null)), None);
    }

    /// A TRANSFER whose sender param is not a string (a malformed event) never equals ours'
    /// missing sender. RED with the string check reverted (None == None).
    #[test]
    fn transfer_is_needs_string_accounts_on_the_node() {
        let r = json!({"requestKey": "t1", "token": "coin", "fromAccount": null,
            "toAccount": "k:b", "amount": 1.0, "crossChainAccount": null, "crossChainId": null});
        let ev = json!({"name": "coin.TRANSFER", "params": [{"int": 5}, "k:b", 1.0]});
        let evs = vec![ev.clone()];
        assert!(transfer_is(&r, &ev, &evs, 0).is_err());
        let mut ok = r.clone();
        ok["fromAccount"] = json!("k:a");
        let ev = json!({"name": "coin.TRANSFER", "params": ["k:a", "k:b", 1.0]});
        assert_eq!(transfer_is(&ok, &ev, std::slice::from_ref(&ev), 0), Ok(()));
    }

    #[test]
    fn xchain_joins_as_chainweb_data() {
        let evs = vec![
            json!({"name": "coin.TRANSFER_XCHAIN", "params": ["k:a", "k:b", 1.0, "3"]}),
            json!({"name": "coin.TRANSFER", "params": ["k:a", "", 1.0]}),
        ];
        assert_eq!(
            xchain(&evs, 1, "coin", "k:a", ""),
            Some((json!("k:b"), json!(3)))
        );
        assert_eq!(
            xchain(&evs, 1, "coin", "k:c", ""),
            Some((Value::Null, Value::Null))
        );
        let mint = vec![
            json!({"name": "pact.X_RESUME", "params": ["2", "coin.transfer-crosschain", ["k:a", "k:b", 1.0]]}),
            json!({"name": "coin.TRANSFER", "params": ["", "k:b", 1.0]}),
        ];
        assert_eq!(
            xchain(&mint, 1, "coin", "", "k:b"),
            Some((json!("k:a"), json!(2)))
        );
    }

    /// A synthetic `/v1/txs` row with the node's `/poll` entry, canonical header and payload
    /// tx, every field consistent; `out_result` is the payload output's `result`, `poll_result`
    /// the `/poll` one, and ours' `success`/`result` are the payload output's.
    fn v1tx_fixture(out_result: Value, poll_result: Value) -> (Value, Value, Value, DecodedTx) {
        v1tx_fixture_signed(out_result, poll_result, r#"[{"pubKey":"aa"}]"#)
    }

    /// [`v1tx_fixture`] whose signed command carries `signers` (JSON text); ours' row keeps
    /// `[{"pubKey": "aa", "clist": []}]`.
    fn v1tx_fixture_signed(
        out_result: Value,
        poll_result: Value,
        signers: &str,
    ) -> (Value, Value, Value, DecodedTx) {
        let cmd = format!(
            r#"{{"networkId":"testnet04","payload":{{"exec":{{"data":{{}},"code":"(coin.transfer \"k:a\" \"k:b\" 1.0)"}}}},"signers":{signers},"meta":{{"creationTime":1700000000,"ttl":600,"gasLimit":1000,"chainId":"3","gasPrice":1.0e-8,"sender":"k:a"}},"nonce":"n-1"}}"#
        );
        let cmd = cmd.as_str();
        let hash = kdx_types::blake2b_256(cmd.as_bytes());
        let rk = hash.to_b64url();
        let events = json!([{"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
            "params": ["k:a", "k:b", 1.0], "moduleHash": "mh"}]);
        let output = json!({"gas": 10, "result": out_result, "reqKey": rk, "logs": "lg",
            "events": events, "metaData": null, "continuation": null, "txId": 7});
        let p = json!({"gas": 10, "result": poll_result, "reqKey": rk, "logs": "lg",
            "events": events, "metaData": {"blockHash": "bh-1", "blockHeight": 100},
            "continuation": null, "txId": 7});
        let hd = json!({"hash": "bh-1", "height": 100, "chainId": 3,
            "creationTime": 1_700_000_000_000_000u64});
        let ok = out_result["status"] == "success";
        let r = json!({"blockHash": "bh-1", "blockTime": "2023-11-14T22:13:20Z", "chain": 3,
            "code": "(coin.transfer \"k:a\" \"k:b\" 1.0)", "continuation": null,
            "creationTime": "2023-11-14T22:13:20Z", "data": {},
            "events": oracle::v1txs_events(&p), "gas": 10, "gasLimit": 1000, "gasPrice": 1.0e-8,
            "height": 100, "initialCode": null, "logs": "lg", "metadata": null, "nonce": "n-1",
            "pactId": null, "previousSteps": null, "proof": null, "requestKey": rk,
            "result": out_result[if ok { "data" } else { "error" }].clone(), "rollback": null,
            "sender": "k:a", "signers": [{"pubKey": "aa", "clist": []}],
            "sigs": [{"sig": "00"}], "step": null, "success": ok, "ttl": 600, "txid": 7});
        let tx = DecodedTx {
            hash,
            sigs: vec![json!({"sig": "00"})],
            cmd: cmd.to_string(),
            cmd_parsed: serde_json::from_str(cmd).ok(),
            output,
            out_req_key: Some(rk),
            tx_bytes: Vec::new(),
            output_bytes: Vec::new(),
            flags: Default::default(),
        };
        (r, p, hd, tx)
    }

    /// The payload output of an older tx with its full failure, and `/poll` re-rendering it
    /// without the call stack and with `info: "<toplevel>:0"`; and a success whose guard
    /// argument `/poll` gives without `refInfo`. Ours equals the payload output: a match.
    /// RED with result/success proven on `/poll` again.
    #[test]
    fn v1tx_result_is_the_payload_outputs_not_a_cut_down_poll() {
        let full = json!({"status": "failure", "error": {"callStack": ["<interactive>:0:12"],
            "type": "TxFailure", "message": "boom", "info": "<interactive>:0:12"}});
        let cut = json!({"status": "failure", "error": {"callStack": [],
            "type": "TxFailure", "message": "boom", "info": "<toplevel>:0"}});
        let (r, p, hd, tx) = v1tx_fixture(full, cut);
        assert_eq!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin"), Ok(()));

        let guard = |refinfo: bool| {
            let mut a = json!({"refSpec": [{"name": "fungible-v2", "namespace": null}],
                "refName": {"name": "flux", "namespace": "ns"}});
            if refinfo {
                a["refInfo"] = json!({"refSpec": ["fungible-v2"]});
            }
            json!({"status": "success", "data": {"guard": {"fun": "f", "args": ["k:a", a]}}})
        };
        let (r, p, hd, tx) = v1tx_fixture(guard(true), guard(false));
        assert_eq!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin"), Ok(()));
    }

    /// Ours' result or success not the payload output's is a node-diff, also where ours
    /// equals the cut-down `/poll` result. RED with result/success proven on `/poll` again.
    #[test]
    fn v1tx_result_differing_from_the_payload_output_is_refused() {
        let full = json!({"status": "failure", "error": {"callStack": ["<interactive>:0:12"],
            "type": "TxFailure", "message": "boom", "info": "<interactive>:0:12"}});
        let cut = json!({"status": "failure", "error": {"callStack": [],
            "type": "TxFailure", "message": "boom", "info": "<toplevel>:0"}});
        let (mut r, p, hd, tx) = v1tx_fixture(full.clone(), cut.clone());
        r["result"] = cut["error"].clone();
        let e = v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").unwrap_err();
        assert!(e.contains("result") && e.contains("payload output"), "{e}");

        let (mut r, p, hd, mut tx) = v1tx_fixture(full.clone(), full);
        r["success"] = json!(true);
        assert!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").is_err());
        // The payload output says success where /poll says failure: ours (failure) is refused.
        tx.output["result"] = json!({"status": "success", "data": "ok"});
        r["success"] = json!(false);
        let e = v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").unwrap_err();
        assert!(e.contains("success"), "{e}");
    }

    /// PR #123 L1: a payload output that does not read (`Null`: unrepresentable, or missing)
    /// is unchecked (`node-unprovable`), never a node-diff and never a match; a real
    /// difference stays a mismatch. RED (Mismatch) with the route's output check removed.
    #[test]
    fn v1tx_unreadable_payload_output_is_unchecked() {
        use super::super::node_rows::{v1tx_verdict, RowVerdict};
        let res = json!({"status": "success", "data": "Write succeeded"});
        let (r, p, hd, mut tx) = v1tx_fixture(res.clone(), res);
        let rk = tx.hash.to_b64url();
        let v = |r: &Value, tx: &DecodedTx| v1tx_verdict(r, &p, &hd, tx, &rk, "k:a", "coin");
        assert!(matches!(v(&r, &tx), RowVerdict::Match(_)), "control");
        let mut wrong = r.clone();
        wrong["result"] = json!("Write failed");
        assert!(
            matches!(v(&wrong, &tx), RowVerdict::Mismatch(_)),
            "a real diff"
        );
        tx.output = Value::Null;
        tx.flags.output_unrepresentable = true;
        assert!(
            matches!(v(&r, &tx), RowVerdict::Unchecked(_)),
            "null output"
        );
        assert!(
            matches!(v(&wrong, &tx), RowVerdict::Unchecked(_)),
            "null output"
        );
    }

    /// PR #123 L2: the payload output must carry the row's request key: an output that is
    /// another tx's is not the row's outcome (refused by the proof, unchecked on the route).
    /// RED (Ok and Match) with the `out_req_key` check removed from [`payload_output`].
    #[test]
    fn v1tx_payload_output_of_another_key_is_refused() {
        use super::super::node_rows::{v1tx_verdict, RowVerdict};
        let res = json!({"status": "success", "data": "Write succeeded"});
        let (r, p, hd, mut tx) = v1tx_fixture(res.clone(), res);
        let rk = tx.hash.to_b64url();
        tx.out_req_key = Some("another-key".into());
        let e = v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").unwrap_err();
        assert!(e.contains("is not") && e.contains("payload output"), "{e}");
        assert!(matches!(
            v1tx_verdict(&r, &p, &hd, &tx, &rk, "k:a", "coin"),
            RowVerdict::Unchecked(_)
        ));
        tx.out_req_key = None;
        assert!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").is_err());
    }

    /// A modref param whose `refSpec` `/poll` re-renders sorted (seen live on a SWAP event)
    /// while the payload output keeps the committed order.
    fn modref(spec: [&str; 2]) -> Value {
        json!({"refSpec": [{"name": spec[0], "namespace": null},
            {"name": spec[1], "namespace": null}], "refName": {"name": "tok", "namespace": "ns"}})
    }

    /// The v1tx fixture with its one event's third param a modref: `poll` in `/poll`, `out` in
    /// the payload output, `ours` in ours' row.
    fn v1tx_modref(
        poll: [&str; 2],
        out: [&str; 2],
        ours: [&str; 2],
    ) -> (Value, Value, Value, DecodedTx) {
        let res = json!({"status": "success", "data": "Write succeeded"});
        let (mut r, mut p, hd, mut tx) = v1tx_fixture(res.clone(), res);
        p["events"][0]["params"][2] = modref(poll);
        tx.output["events"][0]["params"][2] = modref(out);
        r["events"][0]["params"][2] = modref(ours);
        (r, p, hd, tx)
    }

    /// Ours' events equal to the payload output's, `/poll` sorting a modref's `refSpec`: a
    /// match. RED with the events proven on `/poll` again.
    #[test]
    fn v1tx_events_are_the_payload_outputs_not_polls_rerendering() {
        use super::super::node_rows::{v1tx_verdict, RowVerdict};
        let committed = ["fungible-xchain-v1", "fungible-v2"];
        let sorted = ["fungible-v2", "fungible-xchain-v1"];
        let (r, p, hd, tx) = v1tx_modref(sorted, committed, committed);
        assert_eq!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin"), Ok(()));
        let rk = tx.hash.to_b64url();
        assert!(matches!(
            v1tx_verdict(&r, &p, &hd, &tx, &rk, "k:a", "coin"),
            RowVerdict::Match(_)
        ));
    }

    /// Ours' events not the payload output's are a node-diff, also where they equal `/poll`'s
    /// re-rendering; a payload output that does not read is unchecked. RED (Ok) with the
    /// events proven on `/poll` again.
    #[test]
    fn v1tx_events_differing_from_the_payload_output_are_refused() {
        use super::super::node_rows::{v1tx_verdict, RowVerdict};
        let committed = ["fungible-xchain-v1", "fungible-v2"];
        let sorted = ["fungible-v2", "fungible-xchain-v1"];
        let (r, p, hd, tx) = v1tx_modref(sorted, committed, sorted);
        let e = v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").unwrap_err();
        assert!(e.contains("events") && e.contains("payload output"), "{e}");
        let rk = tx.hash.to_b64url();
        assert!(matches!(
            v1tx_verdict(&r, &p, &hd, &tx, &rk, "k:a", "coin"),
            RowVerdict::Mismatch(_)
        ));
        let other = ["fungible-xchain-v1", "fungible-v3"];
        let (r, p, hd, mut tx) = v1tx_modref(other, committed, other);
        assert!(v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").is_err());
        tx.output = Value::Null;
        assert!(matches!(
            v1tx_verdict(&r, &p, &hd, &tx, &rk, "k:a", "coin"),
            RowVerdict::Unchecked(_)
        ));
    }

    /// A `/txs/events` row (the node rows check) against [`with_payload_events`]: ours equal
    /// to the payload output's event while `/poll` sorts the modref is proven; ours equal to
    /// `/poll` only is a mismatch. RED with the events taken from `/poll`.
    #[test]
    fn event_row_is_proven_on_the_payload_output() {
        use super::super::node_rows::{event_row, RowVerdict};
        let committed = ["fungible-xchain-v1", "fungible-v2"];
        let sorted = ["fungible-v2", "fungible-xchain-v1"];
        let (_, mut p, _, mut tx) = v1tx_fixture(
            json!({"status": "success", "data": "ok"}),
            json!({"status": "success", "data": "ok"}),
        );
        let rk = tx.hash.to_b64url();
        p["events"][0]["params"][2] = modref(sorted);
        p["metaData"]["blockTime"] = json!(1_700_000_000_000_000u64);
        tx.output["events"][0]["params"][2] = modref(committed);
        let row = |spec: [&str; 2]| {
            json!({"requestKey": rk, "chain": 3, "height": 100, "blockHash": "bh-1", "idx": 0,
                "blockTime": "2023-11-14T22:13:20Z", "name": "coin.TRANSFER",
                "params": ["k:a", "k:b", modref(spec)], "moduleHash": "mh"})
        };
        let q = with_payload_events(&p, &tx, &rk).unwrap();
        let path = "/txs/events?name=TRANSFER";
        assert!(matches!(
            event_row(path, &row(committed), &q),
            RowVerdict::Match(_)
        ));
        assert!(matches!(
            event_row(path, &row(sorted), &q),
            RowVerdict::Mismatch(_)
        ));
        tx.output = Value::Null;
        assert!(with_payload_events(&p, &tx, &rk).is_err());
    }

    /// A `/v1/txs` pair after a reorg: ours' row (the fixture's, in the canonical `bh-1`) with
    /// the canonical payload output's two events, and stock's copy in the orphan `bh-orph`
    /// with its own time, listing the orphan's and the canonical execution's events together
    /// (four, as seen live). With the node's `/poll` entry. Made-up hashes.
    fn v1_orphan_fixture() -> (Value, Value, Value, Value, DecodedTx, String) {
        let (mut ra, p, hd, mut tx) = v1tx_fixture(
            json!({"status": "success", "data": "ok"}),
            json!({"status": "success", "data": "ok"}),
        );
        let rk = tx.hash.to_b64url();
        let ev = |to: &str, amount: f64| {
            json!({"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
                "params": ["k:a", to, amount], "moduleHash": "mh"})
        };
        tx.output["events"] = json!([ev("k:b", 1.0), ev("k:m", 0.5)]);
        ra["events"] = oracle::v1txs_events(&tx.output);
        let mut rb = ra.clone();
        rb["blockHash"] = json!("bh-orph");
        rb["blockTime"] = json!("2023-11-14T22:13:19.521801Z");
        let mut four = ra["events"].as_array().unwrap().clone();
        four.extend(four.clone());
        rb["events"] = Value::Array(four);
        (ra, rb, hd, p, tx, rk)
    }

    fn pair(
        ra: &Value,
        rb: &Value,
        f: &(Value, Value, Value, Value, DecodedTx, String),
    ) -> Result<(), String> {
        v1tx_orphan_pair(ra, rb, &f.2, &f.3, &f.4, &f.5, "k:a", "coin")
    }

    /// The live shape: ours in the canonical block at its creationTime, every field the
    /// node's, stock in the orphan with extra events. Accepted; so is stock's copy with the
    /// orphan execution's own fields (gas, events, an extra field): only its identity counts.
    #[test]
    fn v1_orphan_canonical_matching_ours_is_accepted() {
        let f = v1_orphan_fixture();
        let (ra, rb) = (&f.0, &f.1);
        assert_eq!(pair(ra, rb, &f), Ok(()));
        let mut other = rb.clone();
        other["gas"] = json!(11);
        other["fee"] = json!(1);
        other["events"] = json!([]);
        assert_eq!(pair(ra, &other, &f), Ok(()));
    }

    /// Ours' block not the canonical one at its height, stock's block the canonical one, or
    /// ours' time not the canonical header's: each a difference.
    #[test]
    fn v1_orphan_ours_not_canonical_is_a_diff() {
        let f = v1_orphan_fixture();
        let (ra, rb) = (&f.0, &f.1);
        let mut other = ra.clone();
        other["blockHash"] = json!("bh-other");
        assert!(pair(&other, rb, &f).is_err());
        let mut canon_b = rb.clone();
        canon_b["blockHash"] = json!("bh-1");
        assert!(pair(ra, &canon_b, &f).is_err());
        let mut late = ra.clone();
        late["blockTime"] = rb["blockTime"].clone();
        assert!(pair(&late, rb, &f).is_err());
    }

    /// Ours' events not the canonical payload output's: ours carrying stock's four, ours
    /// lacking one, ours with another amount (stock holding it too). Each a difference.
    #[test]
    fn v1_orphan_ours_events_not_the_payloads_is_a_diff() {
        let f = v1_orphan_fixture();
        let (ra, rb) = (&f.0, &f.1);
        let mut four = ra.clone();
        four["events"] = rb["events"].clone();
        assert!(pair(&four, rb, &f).is_err());
        let mut one = ra.clone();
        one["events"].as_array_mut().unwrap().pop();
        assert!(pair(&one, rb, &f).is_err());
        let mut amount = ra.clone();
        amount["events"][1]["params"][2] = json!(0.6);
        let mut rb_amount = rb.clone();
        rb_amount["events"][1]["params"][2] = json!(0.6);
        assert!(pair(&amount, &rb_amount, &f).is_err());
    }

    /// The review's M1: ours' two events in the other order, stock's copy holding both.
    /// Event order is part of the tx output: a difference. RED with a multiset compare.
    #[test]
    fn v1_orphan_swapped_events_are_a_diff() {
        let f = v1_orphan_fixture();
        let mut swapped = f.0.clone();
        swapped["events"].as_array_mut().unwrap().reverse();
        assert!(pair(&swapped, &f.1, &f).is_err());
    }

    /// The review's H1 probe: ours and stock's copy agree on `success: false`, gas 999999, a
    /// made-up txid, another result and metadata, where the payload output says success with
    /// gas 10. A difference; so is each field alone (stock's copy agreeing). RED with ours'
    /// fields matched against stock's copy instead of the node.
    #[test]
    fn v1_orphan_ours_agreeing_with_stock_not_the_node_is_a_diff() {
        let f = v1_orphan_fixture();
        let bad = [
            ("success", json!(false)),
            ("result", json!("orphan-result")),
            ("gas", json!(999_999)),
            ("txid", json!(424_242)),
            ("metadata", json!({"x": 1})),
            ("logs", json!("orphan-logs")),
        ];
        let (mut a, mut b) = (f.0.clone(), f.1.clone());
        for (k, v) in &bad {
            a[*k] = v.clone();
            b[*k] = v.clone();
        }
        assert!(pair(&a, &b, &f).is_err());
        for (k, v) in bad {
            let (mut a, mut b) = (f.0.clone(), f.1.clone());
            a[k] = v.clone();
            b[k] = v;
            assert!(pair(&a, &b, &f).is_err(), "{k}");
        }
    }

    /// No payload output to prove the row on (unreadable, or another tx's), or ours not on
    /// the page's account: a difference.
    #[test]
    fn v1_orphan_without_the_payload_is_a_diff() {
        let f = v1_orphan_fixture();
        let (ra, rb, hd, p, tx, rk) = &f;
        let mut other = tx.clone();
        other.out_req_key = Some("other".into());
        assert!(v1tx_orphan_pair(ra, rb, hd, p, &other, rk, "k:a", "coin").is_err());
        let mut null = tx.clone();
        null.output = Value::Null;
        assert!(v1tx_orphan_pair(ra, rb, hd, p, &null, rk, "k:a", "coin").is_err());
        assert!(v1tx_orphan_pair(ra, rb, hd, p, tx, rk, "k:q", "coin").is_err());
    }

    /// Stock's copy under another request key, chain or height: a difference.
    #[test]
    fn v1_orphan_other_identity_is_a_diff() {
        let f = v1_orphan_fixture();
        for (k, v) in [
            ("requestKey", json!("other-rk")),
            ("height", json!(101)),
            ("chain", json!(4)),
        ] {
            let mut b = f.1.clone();
            b[k] = v;
            assert!(pair(&f.0, &b, &f).is_err(), "{k}");
        }
    }

    /// A signer key that is not a Pact Signer field (`scheme`, `pubKey`, `addr`, `clist`) in
    /// the node's signed command is not a diff: chainweb-data and ours keep only those fields.
    /// Seen live: `"clue": ""` (aHX7osy1..., chain 1 height 7490766) and `"address": "k:.."`
    /// (YvghxhYzPmHnmOt8XlsIrdkUUgUp0tzaPRBLF9_cUo0, chain 1 height 7448204).
    #[test]
    fn v1tx_signer_keys_outside_pacts_signer_are_not_a_diff() {
        let ok = json!({"status": "success", "data": "ok"});
        for signers in [
            r#"[{"pubKey":"aa","clue":""}]"#,
            r#"[{"pubKey":"aa","address":"k:aa"}]"#,
            r#"[{"clue":"","pubKey":"aa","address":"k:aa","clist":[]}]"#,
        ] {
            let (r, p, hd, tx) = v1tx_fixture_signed(ok.clone(), ok.clone(), signers);
            assert_eq!(
                v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin"),
                Ok(()),
                "{signers}"
            );
        }
    }

    /// A real difference in a Pact Signer field (`scheme`, `pubKey`, `addr`, `clist`) is still
    /// a diff, also when the signer carries a non-Pact key as well.
    #[test]
    fn v1tx_signer_pact_field_differences_still_differ() {
        let ok = json!({"status": "success", "data": "ok"});
        for signers in [
            r#"[{"pubKey":"bb","clue":""}]"#,
            r#"[{"pubKey":"aa","addr":"k:aa","address":"k:aa"}]"#,
            r#"[{"pubKey":"aa","scheme":"WebAuthn","clue":""}]"#,
            r#"[{"pubKey":"aa","clist":[{"name":"coin.GAS","args":[]}],"clue":""}]"#,
        ] {
            let (r, p, hd, tx) = v1tx_fixture_signed(ok.clone(), ok.clone(), signers);
            let e = v1tx_row_proof(&r, &p, &hd, &tx, "k:a", "coin").unwrap_err();
            assert!(e.contains("signers"), "{signers}: {e}");
        }
    }
}
