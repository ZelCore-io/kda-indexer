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
//! and the other way round. Coinbase rows (no request key to poll) and `/v1/txs` rows (the
//! whole tx output: `gas`, `logs`, `txid`, `metadata`, ... which `/poll` does not carry as
//! ours renders it) are refused. A refusal keeps ours' rows and stock's copies in the compare,
//! so the difference fails the record. Reads go through the compare's node read cap, the run's
//! node budget and the node client's limiter ([`Ctx::h7_poll`], [`Ctx::canon_header`]).

use super::offset_shift::block_time_is;
use super::*;

/// Ours' rows one compare proves at most against stock's orphan copies; past it, refused.
pub(crate) const ORPHAN_PAIR_ROWS: usize = 50;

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
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn orphan_pair_proof(
        &self,
        route: &RouteKind,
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
                return Err(
                    "a /v1/txs row carries the tx's whole output, which /poll does not \
                     prove as ours renders it"
                        .into(),
                )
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
            .await?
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
            .ok_or_else(|| format!("no canonical header read at chain {c} height {h}"))?;
        if s(&hd, "hash") != Some(bh) {
            return Err(format!(
                "ours' block {bh} is not canonical at chain {c} height {h}"
            ));
        }
        let created = hd.get("creationTime").and_then(Value::as_u64);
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
                    let want = json!({"name": ra.get("name"), "params": ra.get("params")});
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
            .ok_or_else(|| format!("no canonical header read at chain {c} height {h}"))?;
        if s(&hd, "hash") != Some(bh) {
            return Err(format!(
                "ours' block {bh} is not canonical at chain {c} height {h}"
            ));
        }
        let ph = s(&hd, "payloadHash").ok_or("the canonical header has no payloadHash")?;
        let payload = self.h7_payload(c, ph, &mut cache.st).await?;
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
    /// (chain, height) (module notes), and its command fields against stock's orphan copy
    /// `copy` when stock lists one.
    pub(crate) fn search_row_proof(
        r: &Value,
        p: &Value,
        hd: Option<&Value>,
        copy: Option<&Value>,
    ) -> Result<(), String> {
        let rk = s(r, "requestKey").unwrap_or("");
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
}
