//! A keyset-reference guard behind a `KeysetGuard` type fragment, settled on the node
//! (allowlist `graphql-keysetref-guard`).
//!
//! Ours renders an account guard that references a keyset (`{"keysetref": {"ns", "ksn"}}`)
//! as a `KeysetGuard` with the keyset's keys and predicate resolved on the row's chain
//! (docs/graphql.md, "an inline keyset or a resolved keyset reference is a `KeysetGuard`");
//! stock renders the reference as a `RawGuard`. With a selection such as
//! `guard { ... on KeysetGuard { keys predicate } }`, stock's guard is then `{}` (the fragment
//! does not match) and ours' carries `keys` / `predicate`.
//!
//! On `fungibleAccount(accountName, fungibleName?)` (no alias, no other argument), a row of
//! `chainAccounts` is settled only when:
//! - stock's guard on that row is exactly `{}` and ours' selects nothing but `keys` and
//!   `predicate` (a stock `KeysetGuard`, whatever its keys, is never touched);
//! - the node's `(<module>.details "<account>")` on the row's chain holds a keyset reference as
//!   the guard (an inline keyset there is one stock would render as a `KeysetGuard` too);
//! - the node's `describe-keyset` of that reference, on the same chain, has exactly ours'
//!   keys (as a set) and ours' predicate, for each of the two ours selects.
//!
//! Then ours' guard on the row takes stock's `{}`. Every other field of the row, and every
//! other row, still compares as usual, so anything else that differs stays a difference. A
//! failed node read, an absent account or a keyset that differs leaves both answers untouched.
//! At most [`KEYSETREF_MAX_ROWS`] rows are read per compare, two `/local` reads each, through
//! the shared `/local` limiter.

use serde_json::Map;

use super::*;
use crate::graphql::{keysetref_name, Answer, GqlOp, ROW_RULE_ROUTE};
use crate::graphql_window::{root_args, root_selection, text, var_default};

/// Visible hit of the rows this class settled.
pub(crate) const KEYSETREF_GUARD_PATH: &str = "/~graphql-keysetref-guard";
/// Rows one compare reads on the node (an account has at most one row per chain).
const KEYSETREF_MAX_ROWS: usize = 20;

/// The (account, module) of a `fungibleAccount` request this class reads, or `None`.
fn account_request(query: &str, vars: &Map<String, Value>) -> Option<(String, String)> {
    let (field, _) = root_selection(query, "fungibleAccount")?;
    if field != "fungibleAccount" {
        return None;
    }
    let (mut account, mut module) = (None, None);
    for (name, value) in root_args(query, "fungibleAccount")? {
        let v = match value.strip_prefix('$') {
            Some(var) => match vars.get(var) {
                Some(v) => v.clone(),
                None if var_default(query, var) => return None,
                None => Value::Null,
            },
            None => serde_json::from_str(&value).ok()?,
        };
        let slot = match name.as_str() {
            "accountName" => &mut account,
            "fungibleName" => &mut module,
            _ => return None,
        };
        if slot.replace(v).is_some() {
            return None;
        }
    }
    let account = account?.as_str()?.to_string();
    let module = match module {
        None | Some(Value::Null) => "coin".to_string(),
        Some(v) => v.as_str()?.to_string(),
    };
    Some((account, module))
}

/// The `chainAccounts` rows of a plain 200 answer with no errors.
fn rows(a: &Answer) -> Option<&Vec<Value>> {
    if a.status != 200 || a.body.get("errors").is_some() {
        return None;
    }
    a.body
        .pointer("/data/fungibleAccount/chainAccounts")?
        .as_array()
}

/// The rows of this shape: (index, chain) where stock's guard is `{}` and ours' selects only
/// `keys` and `predicate` (at least one), on the same chain.
pub(super) fn candidate_rows(ra: &[Value], rb: &[Value]) -> Vec<(usize, u8)> {
    if ra.len() != rb.len() {
        return Vec::new();
    }
    let chain = |r: &Value| text(r.get("chainId")?)?.parse::<u8>().ok();
    ra.iter()
        .zip(rb)
        .enumerate()
        .filter_map(|(i, (x, y))| {
            let gb = y.get("guard")?.as_object()?;
            let ga = x.get("guard")?.as_object()?;
            let only = !ga.is_empty() && ga.keys().all(|k| k == "keys" || k == "predicate");
            let c = chain(x)?;
            (gb.is_empty() && only && chain(y) == Some(c)).then_some((i, c))
        })
        .collect()
}

/// Ours' guard `g` against the node's `describe-keyset` answer `ks`: the keys as a set and
/// the predicate, each when ours selects it.
pub(super) fn guard_is_keyset(g: &Value, ks: &Value) -> bool {
    let keys = |v: Option<&Value>| -> Option<Vec<String>> {
        let mut k = v?
            .as_array()?
            .iter()
            .map(|x| x.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()?;
        k.sort();
        Some(k)
    };
    let keys_ok = match g.get("keys") {
        None => true,
        Some(k) => keys(Some(k)).is_some() && keys(Some(k)) == keys(ks.get("keys")),
    };
    let pred_ok = match g.get("predicate") {
        None => true,
        Some(p) => p.as_str().is_some() && Some(p) == ks.get("pred"),
    };
    keys_ok && pred_ok
}

impl Ctx {
    /// The class on an oracle pair's answers (module docs). Returns its visible hit when it
    /// settled at least one row, after rewriting ours' guard there; `None` otherwise.
    pub(crate) async fn gql_keysetref_guard(
        &self,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &Answer,
    ) -> Option<DiffEntry> {
        let (ra, rb) = (rows(a)?, rows(b)?);
        let cand = candidate_rows(ra, rb);
        if cand.is_empty() {
            return None;
        }
        let (account, module) = account_request(&op.query, vars)?;
        let local = self.gql_local();
        let mut done: Vec<(usize, u8, String)> = Vec::new();
        for (i, c) in cand.into_iter().take(KEYSETREF_MAX_ROWS) {
            let (r, secs) = local.details_timed(c, &module, &account).await;
            self.gql_count(ROW_RULE_ROUTE, "node", &[(secs * 1000.0) as u64]);
            let Ok(kdx_node::Local::Found { value, .. }) = r else {
                continue;
            };
            let Some(name) = keysetref_name(&value.guard) else {
                continue;
            };
            let t = std::time::Instant::now();
            let ks = local.describe_keyset(c, &name).await;
            self.gql_count(ROW_RULE_ROUTE, "node", &[t.elapsed().as_millis() as u64]);
            let Ok(kdx_node::Local::Found { value: ks, .. }) = ks else {
                continue;
            };
            if guard_is_keyset(&ra[i]["guard"], &ks) {
                done.push((i, c, name));
            }
        }
        if done.is_empty() {
            return None;
        }
        let rows = a
            .body
            .pointer_mut("/data/fungibleAccount/chainAccounts")?
            .as_array_mut()?;
        for (i, _, _) in &done {
            rows[*i]["guard"] = json!({});
        }
        Some(DiffEntry {
            path: KEYSETREF_GUARD_PATH.into(),
            kind: DiffKind::Changed,
            a: Some(json!({
                "chains": done.iter().map(|(_, c, _)| *c).collect::<Vec<_>>(),
                "keysets": done.iter().map(|(_, _, n)| n.clone()).collect::<Vec<_>>(),
            })),
            b: Some(json!({"guard": {}})),
        })
    }
}
