//! Balance differences settled exactly on the node (allowlist `graphql-balance-node-exact`).
//!
//! The oracle serves `FungibleChainAccount.balance` as a JSON float and computes
//! `FungibleAccount.totalBalance` as a float sum, so its balances lose precision. The f64
//! tolerance that once explained such a difference (`graphql-r57-float`, about 45 ulps) also
//! hid ours off by a few units of 1e-12 on any balance from about 100 KDA up. Such a
//! difference is now a candidate ([`crate::graphql_norm::balance_candidates`]) and is
//! accepted only when the node shows ours right:
//!
//! 1. Ours' tip (`lastBlockHeight`) is read after ours answered.
//! 2. The node's balance: `(<module>.details "<account>")` on `/local`, on the row's chain
//!    (`balance`), or on every chain of the current graph, summed exactly (`totalBalance`, a
//!    chain with no row adding 0). Each read must answer at a height at or above ours' tip
//!    (the freshness rule of the unknown-hash check: the node holds every block ours can hold),
//!    or the node is behind.
//! 3. Ours equals the node exactly: `totalBalance` (ours an exact `Decimal`) as exact
//!    decimals; `balance` (a schema `Float`, which ours fills with its stored decimal rounded
//!    once) as the node's decimal rounded once to f64, bit for bit.
//! 4. Ours is read again after the node read, and must be ours' first value exactly, so a
//!    balance that moved between ours' answer and the node read cannot pass.
//!
//! Any failed or refused read, a cap reached, a node behind ours, a missing account, chain or
//! module, a root that is not a fungible-account root, or any inequality puts the entry back
//! at its own path as an unexplained difference, with why. Every node read takes one from the
//! run's cap [`BALANCE_NODE_READS`] and one from the compare's node read cap (the window
//! referee's, which also takes from the referee's `--max-reads`), through the shared `/local`
//! client and its limiter.

use serde_json::{json, Map, Value};

use crate::diff::{canonical_f64, decimal_canon};
use crate::graphql_norm::{decimal_value, num_f64, BALANCE_NODE_PATH, BALANCE_UNCHECKED_PATH};
use crate::graphql_window::Reads;
use crate::report::DiffEntry;
use crate::run::Ctx;
use crate::target::Target;

/// Node `/local` reads the balance check makes at most in one run. A `balance` candidate takes
/// one, a `totalBalance` candidate one a chain (20 on mainnet). Past the cap a candidate stays
/// unexplained, its note naming the cap.
pub const BALANCE_NODE_READS: usize = 200;

/// The exact sum of non-negative decimal texts, canonical ([`decimal_canon`]); `None` when one
/// is not a decimal, is negative, or the sum does not fit (i128 at the smallest exponent).
pub fn exact_sum<'a>(xs: impl IntoIterator<Item = &'a str>) -> Option<(bool, String, i64)> {
    let terms: Vec<(String, i64)> = xs
        .into_iter()
        .map(|x| match decimal_canon(x.trim())? {
            (true, d, _) if !d.is_empty() => None,
            (_, d, e) => Some((d, e)),
        })
        .collect::<Option<_>>()?;
    let lo = terms
        .iter()
        .filter(|(d, _)| !d.is_empty())
        .map(|(_, e)| *e)
        .min()
        .unwrap_or(0);
    let mut sum: i128 = 0;
    for (d, e) in &terms {
        if d.is_empty() {
            continue;
        }
        let scale = 10i128.checked_pow(u32::try_from(e - lo).ok()?)?;
        let v = d.parse::<i128>().ok()?.checked_mul(scale)?;
        sum = sum.checked_add(v)?;
    }
    decimal_canon(&format!("{sum}e{lo}"))
}

impl Ctx {
    /// Each unchecked balance candidate ([`BALANCE_UNCHECKED_PATH`]) is settled on the node
    /// (see the module notes): accepted as [`BALANCE_NODE_PATH`] with the evidence, or put back
    /// at its own path as a difference, with why.
    pub(crate) async fn gql_balance_exact(
        &self,
        ta: &Target,
        d: &mut [DiffEntry],
        vars: &Map<String, Value>,
        st: &mut Reads,
    ) {
        for e in d.iter_mut().filter(|e| e.path == BALANCE_UNCHECKED_PATH) {
            let c = e.a.clone().unwrap_or(Value::Null);
            match self.balance_node(ta, &c, vars, st).await {
                Ok(ev) => {
                    e.path = BALANCE_NODE_PATH.into();
                    e.a = Some(ev);
                }
                Err(why) => {
                    e.path = c["at"].as_str().unwrap_or("/balance").to_string();
                    e.a = Some(c["ours"].clone());
                    e.b = Some(json!({"oracle": e.b, "why": why}));
                }
            }
        }
    }

    /// One node read of `(<module>.details "<account>")` on `chain`, under the run's and the
    /// compare's caps: the balance text and the height the node read at, or `None` when the
    /// node has no row.
    async fn balance_read(
        &self,
        chain: u8,
        module: &str,
        account: &str,
        st: &mut Reads,
    ) -> Result<Option<(String, u64)>, String> {
        if !self.gql.take_balance_read() {
            return Err(format!(
                "the run's cap of {BALANCE_NODE_READS} balance node reads is reached"
            ));
        }
        self.h7_take(st)?;
        match self.gql_local().details(chain, module, account).await {
            Ok(kdx_node::Local::Found { value, height, .. }) => Ok(Some((value.balance, height))),
            Ok(kdx_node::Local::Absent) => Ok(None),
            Err(e) => Err(format!("chain {chain}: the node read failed: {e}")),
        }
    }

    /// One read of ours (one of the compare's reads of ours): the value at `ptr` in `data`.
    async fn balance_ours(
        &self,
        ta: &Target,
        query: &str,
        vars: Value,
        ptr: &str,
        st: &mut Reads,
    ) -> Result<Value, String> {
        st.ours += 1;
        let data = self
            .gql_read_why(ta, query, vars)
            .await
            .map_err(|e| format!("ours' read failed: {}", e.text))?;
        data.pointer(ptr)
            .cloned()
            .ok_or_else(|| format!("ours' read gave no {ptr}: {data}"))
    }

    async fn balance_node(
        &self,
        ta: &Target,
        c: &Value,
        vars: &Map<String, Value>,
        st: &mut Reads,
    ) -> Result<Value, String> {
        let field = c["field"].as_str().unwrap_or_default();
        if c["fungible_root"] != json!(true) {
            return Err("the balance is not under a fungible-account root".into());
        }
        let var = |k: &str| vars.get(k).and_then(Value::as_str).map(str::to_string);
        let account = c["account"]
            .as_str()
            .map(str::to_string)
            .or_else(|| var("accountName"))
            .filter(|a| !a.is_empty())
            .ok_or("ours' row names no account")?;
        let module = c["module"]
            .as_str()
            .map(str::to_string)
            .or_else(|| var("fungibleName"))
            .unwrap_or_else(|| "coin".into());
        let ours = c["ours"].clone();
        let ours_dec = decimal_value(&ours).ok_or("ours' balance is not a decimal")?;
        // 1. Ours' tip, read after ours answered.
        let tip = self
            .balance_ours(
                ta,
                "query { lastBlockHeight }",
                json!({}),
                "/lastBlockHeight",
                st,
            )
            .await?;
        let tip = tip
            .as_u64()
            .or_else(|| tip.as_str()?.parse().ok())
            .ok_or_else(|| format!("ours' tip is not a height: {tip}"))?;
        let fresh = |chain: u8, h: u64| -> Result<(), String> {
            if h < tip {
                return Err(format!(
                    "the node is behind: chain {chain} read at height {h}, ours' tip at {tip}"
                ));
            }
            Ok(())
        };
        // 2. and 3. The node's balance, and ours exactly equal to it.
        let (node, chains, again_q, again_vars, ptr) = match field {
            "balance" => {
                let chain = c["chain"]
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| var("chainId"))
                    .and_then(|s| s.parse::<u8>().ok())
                    .ok_or("ours' row names no chain")?;
                let (text, h) = self
                    .balance_read(chain, &module, &account, st)
                    .await?
                    .ok_or_else(|| format!("chain {chain}: the node has no {module} row"))?;
                fresh(chain, h)?;
                let node = canonical_f64(text.trim())
                    .ok_or_else(|| format!("chain {chain}: the node's balance {text:?}"))?;
                if num_f64(&ours) != Some(node) {
                    return Err(format!(
                        "ours is not the node's balance {text} rounded once (chain {chain}, \
                         height {h})"
                    ));
                }
                (
                    json!(text),
                    json!([chain]),
                    "query ($a: String!, $c: String!, $m: String) { fungibleChainAccount(\
                     accountName: $a, chainId: $c, fungibleName: $m) { balance } }",
                    json!({"a": account, "c": chain.to_string(), "m": module}),
                    "/fungibleChainAccount/balance",
                )
            }
            "totalBalance" => {
                let chains = self.graph.chains_at(u64::MAX).to_vec();
                if chains.is_empty() {
                    return Err("the node's chain graph names no chain".into());
                }
                let mut texts = Vec::new();
                for &ch in &chains {
                    if let Some((text, h)) = self.balance_read(ch, &module, &account, st).await? {
                        fresh(ch, h)?;
                        texts.push(text);
                    }
                }
                let sum = exact_sum(texts.iter().map(String::as_str))
                    .ok_or_else(|| format!("the node's balances do not sum: {texts:?}"))?;
                let text = format!("{}e{}", if sum.1.is_empty() { "0" } else { &sum.1 }, sum.2);
                if ours_dec != sum {
                    return Err(format!(
                        "ours is not the node's exact sum {text} over {} chains",
                        chains.len()
                    ));
                }
                (
                    json!(text),
                    json!(chains),
                    "query ($a: String!, $m: String) { fungibleAccount(accountName: $a, \
                     fungibleName: $m) { totalBalance } }",
                    json!({"a": account, "m": module}),
                    "/fungibleAccount/totalBalance",
                )
            }
            f => return Err(format!("{f:?} is not a balance field")),
        };
        // 4. Ours again, after the node read: unchanged.
        let again = self.balance_ours(ta, again_q, again_vars, ptr, st).await?;
        if decimal_value(&again) != Some(ours_dec) {
            return Err(format!(
                "ours moved between the reads: {ours} before the node read, {again} after"
            ));
        }
        Ok(json!({
            "field": field,
            "account": account,
            "module": module,
            "chains": chains,
            "ours": ours,
            "ours_again": again,
            "node": node,
            "ours_tip": tip,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_sum_is_exact() {
        let s = |xs: &[&str]| exact_sum(xs.iter().copied());
        assert_eq!(
            s(&["1000.000000000001", "0.000000000001"]),
            Some((false, "1000000000000002".into(), -12))
        );
        assert_eq!(s(&["1.5", "2.5"]), Some((false, "4".into(), 0)));
        assert_eq!(s(&[]), Some((false, String::new(), 0)));
        assert_eq!(s(&["0", "0.0"]), Some((false, String::new(), 0)));
        // Not a decimal, negative, or past i128: no sum.
        assert_eq!(s(&["1", "x"]), None);
        assert_eq!(s(&["1", "-1"]), None);
        assert_eq!(s(&["1e60", "1e-60"]), None);
    }
}
