//! Balance differences settled exactly on the node (allowlist `graphql-balance-node-exact`).
//!
//! The oracle serves `FungibleChainAccount.balance` as a JSON float and computes
//! `FungibleAccount.totalBalance` as a float sum, so its balances lose precision. The f64
//! tolerance that once explained such a difference (`graphql-r57-float`, about 45 ulps) also
//! hid ours off by a few units of 1e-12 on any balance from about 100 KDA up. Such a
//! difference is now a candidate ([`crate::graphql_norm::balance_candidates`]) and is
//! accepted only when the node shows ours right:
//!
//! 0. The row is placed from the operation's document ([`place_balance`]), never from
//!    response key or variable names: the root field (by its name, whatever its alias) is
//!    `fungibleChainAccount`, `fungibleAccount` or `fungibleChainAccounts`; the account, the
//!    module and (`fungibleChainAccount`) the chain are that field's own arguments; a row of
//!    a list takes its chain from its `chainId`, selected under that name. The leaf must be
//!    the `balance` or `totalBalance` field under its own name. Anything else refuses.
//!    Every node read the candidate may make is then reserved at once, before ours' tip read:
//!    one a chain, plus one cut read for `totalBalance` (given back when not made).
//! 1. Ours' tip (`lastBlockHeight`) is read after ours answered.
//! 2. The node's balance: `(<module>.details (read-msg "a"))` on `/local`, the account sent
//!    as data (never in the code), on the row's chain (`balance`), or on every chain of the
//!    current graph, summed exactly (`totalBalance`). Each row read must answer at a height at
//!    or above ours' height on that chain (the freshness rule of the unknown-hash check: the
//!    node holds every block ours can hold), or the node is behind. Ours' height per chain is
//!    read with ours' tip ([`OursTips`]: ours' newest blocks; a chain not listed takes ours'
//!    tip), since a chain sits a height below the highest one on the braid as a matter of
//!    course. An answer of no row carries no height, so
//!    a chain with no row adds 0 only when the node's cut, read before the chain reads (or
//!    the run's cached cut, when its lowest chain is already at or above ours' tip), puts
//!    that chain at or above ours' height there: node heights only grow, so the later read is at
//!    least that fresh.
//! 3. Ours equals the node exactly: `totalBalance` (ours an exact `Decimal`) as exact
//!    decimals; `balance` (a schema `Float`, which ours fills with its stored decimal rounded
//!    once) as the node's decimal rounded once to f64, bit for bit.
//! 4. Ours is read again after the node read, and must be ours' first value exactly, so a
//!    balance that moved between ours' answer and the node read cannot pass.
//!
//! Any failed or refused read, a cap reached, a node behind ours, a missing account, chain or
//! module, a row the document does not place, or any inequality puts the entry back at its
//! own path as an unexplained difference, with why. Every node read takes one from the run's
//! cap [`BALANCE_NODE_READS`], one from the compare's node read cap (the window referee's)
//! and one from the referee's `--max-reads`, through the shared `/local` client and its
//! limiter.
//!
//! Known limits (each a safe refusal or a documented blind spot, never a wrong acceptance
//! the node could show):
//! - A reorg that lowers a node chain's height between the cut read and a no-row read
//!   breaks "heights only grow" for that read; the row reads' own heights are checked, the
//!   no-row reads' are not (the node sends none).
//! - On `balance` (an f64 on the wire), from about 4096 KDA up an f64 ulp is about 1e-12, so
//!   a stored digit of ours wrong past f64 is not visible in this field. Ours still serves
//!   exactly what a correct ours serves; the native pair compares the stored decimal exactly.
//! - A token not deployed on every chain of the graph never settles on `totalBalance`: the
//!   node answers "Cannot find module" there, a failed read, and the candidate refuses.
//! - A wrong ours whose value the balance later moves to, exactly, between ours' answer and
//!   the node read is not caught.

use std::collections::BTreeMap;

use async_graphql_parser::types::{
    DocumentOperations, ExecutableDocument, Field, OperationDefinition, Selection, SelectionSet,
};
use serde_json::{json, Map, Value};

use crate::diff::{canonical_f64, decimal_canon};
use crate::graphql::{string_arg, GqlOp, GqlState};
use crate::graphql_norm::{decimal_value, num_f64, BALANCE_NODE_PATH, BALANCE_UNCHECKED_PATH};
use crate::graphql_window::{Reads, ROUTE};
use crate::report::DiffEntry;
use crate::run::Ctx;
use crate::target::Target;

/// Node reads the balance check makes at most in one run. A `balance` candidate takes one, a
/// `totalBalance` candidate one a chain (20 on mainnet) plus at most one cut read, all
/// reserved before ours' tip read. Past the cap a candidate stays unexplained, its note
/// naming the cap.
pub const BALANCE_NODE_READS: usize = 200;

/// How long a candidate waits before it reads a node that was behind ours' tip once more (a
/// block on mainnet takes about 30 s per chain, so a node one block behind has usually caught
/// up within a few seconds of ours, which ingests the same block from a node).
#[cfg(not(test))]
pub(crate) const BALANCE_BEHIND_WAIT: std::time::Duration = std::time::Duration::from_secs(3);
#[cfg(test)]
pub(crate) const BALANCE_BEHIND_WAIT: std::time::Duration = std::time::Duration::from_millis(30);

/// Where ours' balance leaf sits, read from the operation's document ([`place_balance`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Placed {
    pub(crate) account: String,
    pub(crate) module: String,
    /// The row's chain (`balance`); `None` for `totalBalance`.
    pub(crate) chain: Option<u8>,
}

/// The operation `name` of `doc` (the only one when unnamed).
fn operation<'d>(
    doc: &'d ExecutableDocument,
    name: Option<&str>,
) -> Option<&'d OperationDefinition> {
    let o = match (&doc.operations, name) {
        (DocumentOperations::Single(o), _) => o,
        (DocumentOperations::Multiple(ops), Some(n)) => {
            ops.iter().find(|(k, _)| k.as_str() == n).map(|(_, o)| o)?
        }
        (DocumentOperations::Multiple(ops), None) if ops.len() == 1 => ops.values().next()?,
        (DocumentOperations::Multiple(_), None) => return None,
    };
    Some(&o.node)
}

/// The field of `ss` at response key `key` (fields only: a key only a fragment gives is not
/// found). GraphQL lets two fields share a response key only when they are the same field
/// with the same arguments, so the first one found is the one answered.
fn field_at<'s>(ss: &'s SelectionSet, key: &str) -> Option<&'s Field> {
    ss.items.iter().find_map(|s| match &s.node {
        Selection::Field(f) if f.node.response_key().node.as_str() == key => Some(&f.node),
        _ => None,
    })
}

/// `ss` holds the field `name` at its own response key (no alias puts another field there).
fn selects_plain(ss: &SelectionSet, name: &str) -> bool {
    field_at(ss, name).is_some_and(|f| f.name.node.as_str() == name)
}

/// The string argument `arg` of `f`: absent, or a variable not sent that has no default of
/// its own, is the schema's `default` (GraphQL applies the argument's default then); a
/// string literal or a sent string variable is that string. `None` for anything else: an
/// explicit null, a variable's own default, another type.
fn str_arg(
    o: &OperationDefinition,
    f: &Field,
    arg: &str,
    vars: &Map<String, Value>,
    default: Option<&str>,
) -> Option<String> {
    let Some(v) = f.get_argument(arg) else {
        return default.map(str::to_string);
    };
    if let Some(name) = v.node.to_string().strip_prefix('$') {
        if !vars.contains_key(name) {
            let def = o
                .variable_definitions
                .iter()
                .find(|d| d.node.name.node.as_str() == name)?;
            return match def.node.default_value {
                None => default.map(str::to_string),
                Some(_) => None,
            };
        }
    }
    string_arg(f, arg, vars)
}

/// Places ours' balance leaf at `at` (a diff path `/data/<key>/...`) from the operation's
/// document `op` and its variables `vars` (module notes, step 0). `row_chain` is the
/// `chainId` of the leaf's row in ours' answer, used for a row of a list only.
pub(crate) fn place_balance(
    op: Option<&GqlOp>,
    vars: &Map<String, Value>,
    at: &str,
    row_chain: Option<&str>,
) -> Result<Placed, String> {
    let op = op.ok_or("the operation's document is not known, so the row cannot be placed")?;
    let doc = async_graphql_parser::parse_query(&op.query)
        .map_err(|_| "the operation's document does not parse".to_string())?;
    let o = operation(&doc, op.operation_name.as_deref())
        .ok_or("the operation is not found in its document")?;
    let segs: Vec<&str> = at
        .strip_prefix("/data/")
        .ok_or_else(|| format!("{at} is not under data"))?
        .split('/')
        .collect();
    let root = field_at(&o.selection_set.node, segs[0])
        .ok_or_else(|| format!("{at}: its root is not a field of the operation"))?;
    let index = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    // (the selection holding the leaf, the leaf, a row of a list)
    let (ss, leaf, row) = match (root.name.node.as_str(), &segs[1..]) {
        ("fungibleChainAccount", ["balance"]) => (&root.selection_set.node, "balance", false),
        ("fungibleAccount", ["totalBalance"]) => (&root.selection_set.node, "totalBalance", false),
        ("fungibleAccount", [list, i, "balance"]) if index(i) => {
            let l = field_at(&root.selection_set.node, list)
                .filter(|l| l.name.node.as_str() == "chainAccounts")
                .ok_or_else(|| format!("{at}: not a row of chainAccounts"))?;
            (&l.selection_set.node, "balance", true)
        }
        ("fungibleChainAccounts", [i, "balance"]) if index(i) => {
            (&root.selection_set.node, "balance", true)
        }
        (name, _) => {
            return Err(format!(
                "{at}: not a balance of fungibleChainAccount, fungibleAccount or \
                 fungibleChainAccounts (the root is {name})"
            ))
        }
    };
    if !selects_plain(ss, leaf) {
        return Err(format!(
            "{at}: the leaf is not the {leaf} field under its own name"
        ));
    }
    let account = str_arg(o, root, "accountName", vars, None)
        .filter(|a| !a.is_empty())
        .ok_or("the operation's accountName argument is not a string it can read")?;
    let module = str_arg(o, root, "fungibleName", vars, Some("coin"))
        .ok_or("the operation's fungibleName argument is not a string it can read")?;
    let chain = match (leaf, row) {
        ("totalBalance", _) => None,
        (_, false) => Some(
            str_arg(o, root, "chainId", vars, None)
                .and_then(|c| c.parse::<u8>().ok())
                .ok_or("the operation's chainId argument is not a chain it can read")?,
        ),
        (_, true) => {
            if !selects_plain(ss, "chainId") {
                return Err(format!(
                    "{at}: the row does not select chainId under its own name"
                ));
            }
            Some(
                row_chain
                    .and_then(|c| c.parse::<u8>().ok())
                    .ok_or("ours' row names no chain")?,
            )
        }
    };
    Ok(Placed {
        account,
        module,
        chain,
    })
}

/// Node reads reserved for one candidate: taken from the run's balance cap and node budget
/// at once, counted on the compare as each is made, and the ones not made given back when it
/// is dropped.
struct Reserved<'a> {
    gql: &'a GqlState,
    left: usize,
}

impl Reserved<'_> {
    /// One reserved read, now made.
    fn spend(&mut self, ctx: &Ctx, st: &mut Reads) -> Result<(), String> {
        self.left = self
            .left
            .checked_sub(1)
            .ok_or("no reserved balance node read is left")?;
        st.node += 1;
        ctx.count_request(ROUTE, "node", 1);
        Ok(())
    }
}

impl Drop for Reserved<'_> {
    fn drop(&mut self) {
        if self.left > 0 {
            self.gql.refund_balance_reads(self.left);
        }
    }
}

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
    /// at its own path as a difference, with why. `op` is the operation's document (without
    /// it no row can be placed, and every candidate refuses).
    pub(crate) async fn gql_balance_exact(
        &self,
        ta: &Target,
        op: Option<&GqlOp>,
        d: &mut [DiffEntry],
        vars: &Map<String, Value>,
        st: &mut Reads,
    ) {
        for e in d.iter_mut().filter(|e| e.path == BALANCE_UNCHECKED_PATH) {
            let c = e.a.clone().unwrap_or(Value::Null);
            match self.balance_node(ta, op, &c, vars, st).await {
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

    /// Reserves `n` node reads for one candidate (module notes): the compare's cap must leave
    /// `n`, then the run's balance cap and node budget give `n` each, or nothing is taken.
    fn balance_reserve(&self, n: usize, st: &Reads) -> Result<Reserved<'_>, String> {
        let cap = self
            .gql
            .compare_reads
            .load(std::sync::atomic::Ordering::Relaxed);
        if st.node.saturating_add(n) > cap {
            return Err(format!(
                "the cap of {cap} node reads per compare is reached: {} left, {n} needed",
                cap.saturating_sub(st.node)
            ));
        }
        if !self.gql.take_balance_reads(n) {
            return Err(format!(
                "the run's cap of {BALANCE_NODE_READS} balance node reads is reached: \
                 fewer than the {n} needed are left"
            ));
        }
        if !self.gql.take_node_reads(n) {
            self.gql
                .balance_reads
                .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            return Err("the run's node read cap is reached".into());
        }
        Ok(Reserved {
            gql: &self.gql,
            left: n,
        })
    }

    /// One node read of `(<module>.details (read-msg "a"))` on `chain`, on a reserved read:
    /// the balance text and the height the node read at, or `None` when the node has no row.
    async fn balance_read(
        &self,
        chain: u8,
        module: &str,
        account: &str,
        r: &mut Reserved<'_>,
        st: &mut Reads,
    ) -> Result<Option<(String, u64)>, String> {
        r.spend(self, st)?;
        match self.gql_local().details(chain, module, account).await {
            Ok(kdx_node::Local::Found { value, height, .. }) => Ok(Some((value.balance, height))),
            Ok(kdx_node::Local::Absent) => Ok(None),
            Err(e) => Err(format!("chain {chain}: the node read failed: {e}")),
        }
    }

    /// The node's height on each of `chains`, read before any chain read (module notes, step
    /// 2): the run's cached cut when its lowest chain is at or above `tip` (every chain at
    /// that floor), else one cut read on a reserved read.
    async fn balance_heights(
        &self,
        chains: &[u8],
        tip: u64,
        r: &mut Reserved<'_>,
        st: &mut Reads,
    ) -> Result<BTreeMap<u8, u64>, String> {
        let cached = self.gql.unknown_hash_state().cut.as_ref().map(|c| c.floor);
        if let Some(floor) = cached.filter(|f| *f >= tip) {
            return Ok(chains.iter().map(|c| (*c, floor)).collect());
        }
        r.spend(self, st)?;
        let cut = self
            .node
            .cut()
            .await
            .map_err(|e| format!("the node's cut read failed: {e}"))?;
        chains
            .iter()
            .map(|c| {
                cut.hashes
                    .get(c)
                    .map(|e| (*c, e.height))
                    .ok_or_else(|| format!("the node's cut has no chain {c}"))
            })
            .collect()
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
        op: Option<&GqlOp>,
        c: &Value,
        vars: &Map<String, Value>,
        st: &mut Reads,
    ) -> Result<Value, String> {
        let field = c["field"].as_str().unwrap_or_default();
        let at = c["at"].as_str().unwrap_or_default();
        // 0. The row, placed from the document.
        let Placed {
            account,
            module,
            chain,
        } = place_balance(op, vars, at, c["chain"].as_str())?;
        let ours = c["ours"].clone();
        let ours_dec = decimal_value(&ours).ok_or("ours' balance is not a decimal")?;
        let (chains, total) = match (field, chain) {
            ("balance", Some(ch)) => (vec![ch], false),
            ("totalBalance", None) => {
                let chains = self.graph.chains_at(u64::MAX).to_vec();
                if chains.is_empty() {
                    return Err("the node's chain graph names no chain".into());
                }
                (chains, true)
            }
            (f, _) => return Err(format!("{f:?} is not a balance field")),
        };
        // Every node read this candidate may make, before any read.
        let mut r = self.balance_reserve(chains.len() + usize::from(total), st)?;
        // 1. Ours' tip, read after ours answered, with ours' height on each read chain.
        let data = self
            .balance_ours(
                ta,
                OURS_TIPS_QUERY,
                json!({"c": chains.iter().map(u8::to_string).collect::<Vec<_>>(),
                    "n": OURS_TIPS_PER_CHAIN * chains.len()}),
                "",
                st,
            )
            .await?;
        let tip = data
            .get("lastBlockHeight")
            .ok_or_else(|| format!("ours' read gave no /lastBlockHeight: {data}"))?;
        let tip = tip
            .as_u64()
            .or_else(|| tip.as_str()?.parse().ok())
            .ok_or_else(|| format!("ours' tip is not a height: {tip}"))?;
        let tips = OursTips::new(tip, &data);
        // 2. The node's balance. A node behind ours' tip is read again once, after a short
        // wait, on reads reserved anew from the same caps; still behind, it refuses.
        let n = chains.len() + usize::from(total);
        let mut got = self
            .balance_node_value(&chains, total, &module, &account, &tips, &mut r, st)
            .await;
        let mut retried = None;
        if let Err(Behind::Yes(why)) = &got {
            let why = why.clone();
            drop(r);
            tokio::time::sleep(BALANCE_BEHIND_WAIT).await;
            let mut r2 = self
                .balance_reserve(n, st)
                .map_err(|w| format!("{why}; no reads left to read it again: {w}"))?;
            got = self
                .balance_node_value(&chains, total, &module, &account, &tips, &mut r2, st)
                .await;
            if let Err(Behind::Yes(again)) = &got {
                return Err(format!(
                    "{again} (read again after {BALANCE_BEHIND_WAIT:?}: {why})"
                ));
            }
            retried = Some(why);
        }
        let node_val = got.map_err(|e| match e {
            Behind::Yes(w) | Behind::No(w) => w,
        })?;
        // 3. Ours exactly equal to the node's value (the last read, at or past ours' tip).
        let (node, again_q, again_vars, ptr) = match node_val {
            NodeValue::Chain(text, h) => {
                let chain = chains[0];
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
                    "query ($a: String!, $c: String!, $m: String) { fungibleChainAccount(\
                     accountName: $a, chainId: $c, fungibleName: $m) { balance } }",
                    json!({"a": account, "c": chain.to_string(), "m": module}),
                    "/fungibleChainAccount/balance",
                )
            }
            NodeValue::Total(sum, texts) => {
                let text = format!("{}e{}", if sum.1.is_empty() { "0" } else { &sum.1 }, sum.2);
                if ours_dec != sum {
                    return Err(format!(
                        "ours is not the node's exact sum {text} over {} chains ({texts:?})",
                        chains.len()
                    ));
                }
                (
                    json!(text),
                    "query ($a: String!, $m: String) { fungibleAccount(accountName: $a, \
                     fungibleName: $m) { totalBalance } }",
                    json!({"a": account, "m": module}),
                    "/fungibleAccount/totalBalance",
                )
            }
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
            "node_behind_first": retried,
        }))
    }

    /// The node's balance (module notes, step 2): one chain's text and the height it was read
    /// at, or the exact sum over every chain. `Behind::Yes` when a read is below ours' height
    /// on that chain ([`OursTips::on`]: a row read below it, or a chain with no row whose
    /// height before the reads was), every other failure `Behind::No`.
    #[allow(clippy::too_many_arguments)]
    async fn balance_node_value(
        &self,
        chains: &[u8],
        total: bool,
        module: &str,
        account: &str,
        tips: &OursTips,
        r: &mut Reserved<'_>,
        st: &mut Reads,
    ) -> Result<NodeValue, Behind> {
        let tip = tips.tip;
        let fresh = |chain: u8, h: u64| -> Result<(), Behind> {
            let t = tips.on(chain);
            if h < t {
                return Err(Behind::Yes(format!(
                    "the node is behind: chain {chain} read at height {h}, ours at {t} there"
                )));
            }
            Ok(())
        };
        if !total {
            let chain = chains[0];
            let (text, h) = self
                .balance_read(chain, module, account, r, st)
                .await
                .map_err(Behind::No)?
                .ok_or_else(|| {
                    Behind::No(format!("chain {chain}: the node has no {module} row"))
                })?;
            fresh(chain, h)?;
            return Ok(NodeValue::Chain(text, h));
        }
        // The node's height per chain before the chain reads: a chain with no row adds 0
        // only at or above ours' tip.
        let heights = self
            .balance_heights(chains, tip, r, st)
            .await
            .map_err(Behind::No)?;
        let mut texts = Vec::new();
        for &ch in chains {
            match self
                .balance_read(ch, module, account, r, st)
                .await
                .map_err(Behind::No)?
            {
                Some((text, h)) => {
                    fresh(ch, h)?;
                    texts.push(text);
                }
                None => {
                    let h = heights.get(&ch).copied().unwrap_or(0);
                    let t = tips.on(ch);
                    if h < t {
                        return Err(Behind::Yes(format!(
                            "the node is behind: chain {ch} has no {module} row, and its \
                             height before the read was {h}, below ours' {t} there"
                        )));
                    }
                }
            }
        }
        let sum = exact_sum(texts.iter().map(String::as_str))
            .ok_or_else(|| Behind::No(format!("the node's balances do not sum: {texts:?}")))?;
        Ok(NodeValue::Total(sum, texts))
    }
}

/// Ours' tip read (step 1): `lastBlockHeight` and ours' newest blocks on the read chains,
/// height descending ([`OursTips`]).
const OURS_TIPS_QUERY: &str = "query($c: [String!], $n: Int) { lastBlockHeight \
    blocksFromDepth(minimumDepth: 0, chainIds: $c, first: $n) { edges { node { chainId height } } } }";

/// Ours' newest blocks read per read chain: chains of the braid sit within a height or two of
/// each other, so this many of the newest blocks hold each chain's tip.
const OURS_TIPS_PER_CHAIN: usize = 3;

/// Ours' heights after ours answered: `tip` (`lastBlockHeight`, the highest chain) and, per
/// chain, ours' highest block among the newest blocks read (height descending, so a chain
/// listed at all is listed with its highest block). A chain sits a height below the highest
/// one on the braid as a matter of course, so the node's read on a chain is compared with
/// ours' height on that chain, not with the highest. A chain the read does not list (ours'
/// chain lagging further, or a read that gave no blocks) takes `tip`: never a lower bar.
pub(crate) struct OursTips {
    pub(crate) tip: u64,
    chains: BTreeMap<u8, u64>,
}

impl OursTips {
    pub(crate) fn new(tip: u64, data: &Value) -> Self {
        let mut chains: BTreeMap<u8, u64> = BTreeMap::new();
        let edges = data
            .pointer("/blocksFromDepth/edges")
            .and_then(Value::as_array)
            .into_iter()
            .flatten();
        for e in edges {
            let n = &e["node"];
            let c = n["chainId"]
                .as_u64()
                .or_else(|| n["chainId"].as_str()?.parse().ok())
                .and_then(|c| u8::try_from(c).ok());
            let h = n["height"].as_u64();
            if let (Some(c), Some(h)) = (c, h) {
                let x = chains.entry(c).or_insert(h);
                *x = (*x).max(h);
            }
        }
        OursTips { tip, chains }
    }

    /// Ours' height on `chain`: at most `tip`, and `tip` where the read did not list it.
    pub(crate) fn on(&self, chain: u8) -> u64 {
        self.chains
            .get(&chain)
            .map_or(self.tip, |h| (*h).min(self.tip))
    }
}

/// The node's balance read for one candidate.
enum NodeValue {
    /// One chain: the balance text and the height the node read it at.
    Chain(String, u64),
    /// Every chain: the exact sum and the row texts.
    Total((bool, String, i64), Vec<String>),
}

/// Why the node's balance read failed: the node behind ours' tip (read once more), or
/// anything else (refused at once).
enum Behind {
    Yes(String),
    No(String),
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

    /// The row is placed from the document only (module notes, step 0).
    #[test]
    fn place_balance_reads_the_document() {
        let op = |q: &str| GqlOp {
            query: q.to_string(),
            ..crate::graphql::parse_op(
                "QFungibleChainAccount",
                "query Q($a: String!) { fungibleChainAccount(accountName: $a, chainId: \"0\") \
                 { balance } }",
                true,
            )
            .unwrap()
        };
        let vars: Map<String, Value> =
            serde_json::from_value(json!({"acct": "k:b", "c": "4", "nul": null})).unwrap();
        let place =
            |q: &str, at: &str, row: Option<&str>| place_balance(Some(&op(q)), &vars, at, row);
        let ok = |account: &str, module: &str, chain: Option<u8>| {
            Ok(Placed {
                account: account.into(),
                module: module.into(),
                chain,
            })
        };
        // Variables under any name; fungibleName absent is `coin`.
        let q = "query ($acct: String!, $c: String!) { fungibleChainAccount(accountName: $acct, \
                 chainId: $c) { balance } }";
        assert_eq!(
            place(q, "/data/fungibleChainAccount/balance", None),
            ok("k:b", "coin", Some(4))
        );
        // An aliased root by its field name; a literal module.
        let q = "{ fungibleX: fungibleAccount(accountName: \"k:c\", fungibleName: \"n_x.tok\") \
                 { totalBalance } }";
        assert_eq!(
            place(q, "/data/fungibleX/totalBalance", None),
            ok("k:c", "n_x.tok", None)
        );
        // A row of chainAccounts or fungibleChainAccounts: its chainId, selected as itself.
        let q = "query ($acct: String!) { fungibleAccount(accountName: $acct) { chainAccounts \
                 { chainId balance } } }";
        assert_eq!(
            place(
                q,
                "/data/fungibleAccount/chainAccounts/2/balance",
                Some("9")
            ),
            ok("k:b", "coin", Some(9))
        );
        let q = "query ($acct: String!) { fungibleChainAccounts(accountName: $acct) { chainId \
                 balance } }";
        assert_eq!(
            place(q, "/data/fungibleChainAccounts/0/balance", Some("9")),
            ok("k:b", "coin", Some(9))
        );
        // A variable declared, not sent, no default of its own: the argument's default.
        let q = "query ($acct: String!, $m: String) { fungibleAccount(accountName: $acct, \
                 fungibleName: $m) { totalBalance } }";
        assert_eq!(
            place(q, "/data/fungibleAccount/totalBalance", None),
            ok("k:b", "coin", None)
        );
        // Refused: no document; an explicit null; a variable's own default; a chainId alias;
        // a leaf alias; a list not chainAccounts; another root; a key only a fragment gives;
        // an account the document does not give.
        let r = |q: &str, at: &str, row: Option<&str>| place(q, at, row).unwrap_err();
        assert!(place_balance(None, &vars, "/data/fungibleAccount/totalBalance", None).is_err());
        let refused = [
            ("query ($acct: String!, $nul: String) { fungibleAccount(accountName: $acct, \
              fungibleName: $nul) { totalBalance } }", "/data/fungibleAccount/totalBalance", None),
            ("query ($acct: String!, $m: String = \"coin\") { fungibleAccount(accountName: \
              $acct, fungibleName: $m) { totalBalance } }", "/data/fungibleAccount/totalBalance", None),
            ("query ($acct: String!) { fungibleChainAccounts(accountName: $acct) { chainId: \
              accountName balance } }", "/data/fungibleChainAccounts/0/balance", Some("3")),
            ("query ($acct: String!) { fungibleAccount(accountName: $acct) { balance: \
              totalBalance } }", "/data/fungibleAccount/balance", None),
            ("query ($acct: String!) { fungibleChainAccount(accountName: $acct, chainId: \"1\") \
              { totalBalance: balance } }", "/data/fungibleChainAccount/totalBalance", None),
            ("query ($acct: String!) { fungibleAccount(accountName: $acct) { transfers { \
              chainId balance } } }", "/data/fungibleAccount/transfers/0/balance", Some("3")),
            ("query ($k: String!) { fungibleAccountsByPublicKey(publicKey: $k) { totalBalance } }",
             "/data/fungibleAccountsByPublicKey/0/totalBalance", None),
            ("query ($acct: String!) { ... on Query { fungibleAccount(accountName: $acct) \
              { totalBalance } } }", "/data/fungibleAccount/totalBalance", None),
            ("query ($accountName: String!) { fungibleAccount(accountName: $accountName) \
              { totalBalance } }", "/data/fungibleAccount/totalBalance", None),
        ];
        for (q, at, row) in refused {
            let why = r(q, at, row);
            assert!(!why.is_empty(), "{q}");
        }
    }
}
