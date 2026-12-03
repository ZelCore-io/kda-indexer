//! Normalisers of the GraphQL pairs. Each one is narrow: it explains one diff class
//! that the ruling assigns to the harness, and shows as a visible allowlist hit (a
//! `/~graphql-r57-*` path) so the summary counts it. None of them hides a value difference
//! the node confirms:
//!
//! - `Float`/`Decimal` fields and numbers above 2^53 compare at f64 precision (the oracle
//!   computes them as JavaScript floats; ours are exact). Balances (`balance`,
//!   `totalBalance`) are the exception: a difference there is never accepted at f64
//!   precision alone. [`balance_candidates`] turns it into an unchecked candidate, which
//!   `Ctx::gql_balance_exact` settles exactly on the node.
//! - JSON texts that hold objects compare as objects (key order). Numbers keep their text,
//!   so a decimal format difference inside is not hidden.
//! - List rows within one height compare as a set (`sort_ties` in `graphql.rs`), and
//!   a set cut by the page end on both sides is left out ([`cut_trailing_ties`]).
//! - Per-field rules (`[graphql] field_rules`): rule (a) and (b) fields, set after the
//!   node referee (`Transfer.amount` among them).
//! - NodeBalance: a one-block coinbase skew against `/local` ([`one_block_skew`]).
//! - Kinds: `oracle_empty`, `count_lower_bound` (leaf rules) and the row rules
//!   `oracle_orphan_dupes` and `by_key_extra_row` (node-checked, applied before the diff; the
//!   pure parts are here, the node reads in `graphql.rs`). Each has its own visible hit.
//! - Kinds under rule (a), node = ours: `oracle_strips_quotes` (`cmd.nonce` with inner
//!   quotes) and `count_self_consistent` (a root count the oracle's own complete list
//!   contradicts). Decimal text in `result.continuation` and `result.goodResult` uses the
//!   existing `json_numbers_by_value`. `payload.rollback` has no rule.

use serde_json::Value;

use crate::config::{FieldRule, FieldRuleKind};
use crate::diff::decimal_canon;

/// Visible hit of the f64 rule (allowlist id `graphql-r57-float`).
pub const F2_PATH: &str = "/~graphql-r57-float";
/// Visible hit of the JSON-object rule (allowlist id `graphql-r57-json-object`).
pub const F7_PATH: &str = "/~graphql-r57-json-object";
/// Visible hit of a per-field rule (allowlist id `graphql-r57-field`).
pub const FIELD_PATH: &str = "/~graphql-r57-field";
/// Visible hit of a height tie cut by the page end (allowlist id `graphql-r57-height-ties`).
pub const TIE_CUT_PATH: &str = "/~graphql-r57-height-tie-cut";
/// Visible hit of `oracle_empty` (allowlist id `graphql-r58-oracle-empty`).
pub const ORACLE_EMPTY_PATH: &str = "/~graphql-r58-oracle-empty";
/// Visible hit of `count_lower_bound` (allowlist id `graphql-r58-count-lower-bound`).
pub const COUNT_LOWER_BOUND_PATH: &str = "/~graphql-r58-count-lower-bound";
/// Visible hit of `oracle_orphan_dupes` (allowlist id `graphql-r58-oracle-orphan-dupes`).
pub const ORPHAN_DUPES_PATH: &str = "/~graphql-r58-oracle-orphan-dupes";
/// Visible hit of the oracle's copies of a non-fungible chain row that ours
/// lists once and the node confirms (allowlist id `graphql-r97-oracle-chain-dupes`).
pub const ORACLE_CHAIN_DUPES_PATH: &str = "/~graphql-r97-oracle-chain-dupes";
/// Visible hit of `by_key_extra_row` (allowlist id `graphql-r58-by-key-extra-row`).
pub const BY_KEY_EXTRA_PATH: &str = "/~graphql-r58-by-key-extra-row";
/// Visible hit of `oracle_strips_quotes` (allowlist id `graphql-r60-oracle-strips-quotes`).
pub const STRIPS_QUOTES_PATH: &str = "/~graphql-r60-oracle-strips-quotes";
/// Visible hit of `count_self_consistent` (allowlist id `graphql-r60-count-self-consistent`).
pub const COUNT_SELF_CONSISTENT_PATH: &str = "/~graphql-r60-count-self-consistent";
/// Visible hit of `oracle_counts_heights` (allowlist id `graphql-r75-oracle-counts-heights`,
/// scoped to Transactions-9e58b95d).
pub const ORACLE_COUNTS_HEIGHTS_PATH: &str = "/~graphql-r75-oracle-counts-heights";
/// Visible hit of an oracle `amount` that differs from ours only by trailing
/// zeros (equal as exact decimals), once the node's TRANSFER event shows ours' text
/// (allowlist `graphql-oracle-decimal-zeros`).
pub const DECIMAL_ZEROS_PATH: &str = "/~graphql-oracle-decimal-zeros";
/// The same candidate before the node check. No entry matches it, so a candidate left
/// unchecked (a caller without the node) stays unexplained.
pub const DECIMAL_ZEROS_UNCHECKED_PATH: &str = "/~graphql-oracle-decimal-zeros-unchecked";

/// Whether `ours` and `oracle` are decimal literals (`-`, digits, `.`, digits)
/// that differ in text and are equal as exact decimals by trailing zeros of the fraction
/// alone. Compared as text, never through floats: a float-equal but decimal-unequal pair is
/// not.
pub fn decimal_zeros_only(ours: &str, oracle: &str) -> bool {
    fn lit(s: &str) -> Option<(bool, &str, &str)> {
        let (neg, s) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s),
        };
        let (i, f) = s.split_once('.').unwrap_or((s, ""));
        let digits = |x: &str| x.bytes().all(|b| b.is_ascii_digit());
        (!i.is_empty() && digits(i) && digits(f)).then(|| (neg, i, f.trim_end_matches('0')))
    }
    ours != oracle && matches!((lit(ours), lit(oracle)), (Some(a), Some(b)) if a == b)
}

/// Each `…/amount` text difference that [`decimal_zeros_only`] allows becomes an
/// unchecked candidate carrying ours' row (read from `na`, the normalized answer the diff
/// ran on), for [`crate::run::Ctx::gql_decimal_zeros`] to settle on the node.
pub fn decimal_zeros_candidates(d: &mut [crate::report::DiffEntry], na: &Value) {
    for e in d.iter_mut() {
        let Some(parent) = e.path.strip_suffix("/amount") else {
            continue;
        };
        let (Some(Value::String(x)), Some(Value::String(y))) = (&e.a, &e.b) else {
            continue;
        };
        if e.kind != crate::report::DiffKind::Changed || !decimal_zeros_only(x, y) {
            continue;
        }
        let row = na.pointer(parent).cloned().unwrap_or(Value::Null);
        e.a = Some(serde_json::json!({"amount": x, "row": row, "at": e.path}));
        e.path = DECIMAL_ZEROS_UNCHECKED_PATH.into();
    }
}
/// Each balance difference (a `balance` or `totalBalance` leaf, [`BALANCE_FIELDS`]) whose two
/// values are numbers equal within the f64 tolerance (the rule that once explained it as
/// `graphql-r57-float`) becomes an unchecked candidate ([`BALANCE_UNCHECKED_PATH`]) for
/// `Ctx::gql_balance_exact` to settle on the node. It carries ours' value, the diff path and
/// what ours' answer `na` (the normalized answer the diff ran on) says of the row: the account
/// and module from the row or its nearest enclosing object, the chain from the row itself, and
/// whether the answer's root is a fungible-account root. A difference past the tolerance stays
/// the plain difference it was.
pub fn balance_candidates(d: &mut [crate::report::DiffEntry], na: &Value) {
    for e in d.iter_mut() {
        let Some((parent, key)) = e.path.rsplit_once('/') else {
            continue;
        };
        if e.kind != crate::report::DiffKind::Changed || !BALANCE_FIELDS.contains(&key) {
            continue;
        }
        let (Some(a), Some(b)) = (&e.a, &e.b) else {
            continue;
        };
        if !matches!((num_f64(a), num_f64(b)), (Some(x), Some(y)) if f64_eq(x, y)) {
            continue;
        }
        let up = |k: &str| -> Option<String> {
            let mut p = parent;
            loop {
                if let Some(v) = na.pointer(p).and_then(|o| o.get(k)).and_then(Value::as_str) {
                    return Some(v.to_string());
                }
                p = p.rsplit_once('/')?.0;
            }
        };
        let chain = na
            .pointer(parent)
            .and_then(|r| r.get("chainId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        // `/data/<root>/...`: the root's response key must name a fungible-account root (an
        // alias does not, and is refused).
        let root = parent.split('/').nth(2).unwrap_or("");
        let fungible_root = parent.starts_with("/data/") && root.starts_with("fungible");
        e.a = Some(serde_json::json!({
            "field": key,
            "ours": a,
            "at": e.path,
            "account": up("accountName"),
            "module": up("fungibleName"),
            "chain": chain,
            "fungible_root": fungible_root,
        }));
        e.path = BALANCE_UNCHECKED_PATH.into();
    }
}

/// Visible hit of `creation_time_half_even` (allowlist id `graphql-h9-creation-time-fraction`).
pub const H9_PATH: &str = "/~graphql-h9-creation-time-fraction";

/// Fields typed `Float` or float-valued `Decimal` in the vendored schema
/// (`crates/kdx-graphql/schema/kadena-graph.graphql`): `FungibleChainAccount.balance`,
/// `FungibleAccount.totalBalance`, `NetworkInfo.coinsInCirculation`, `networkHashRate`,
/// `totalDifficulty` and `TransactionMeta.gasPrice`. `Transfer.amount` is left out: its
/// trailing zeros are a rule (b) field, and `Block.nonce`/`flags` are whole numbers.
pub const FLOAT_FIELDS: &[&str] = &[
    "balance",
    "totalBalance",
    "coinsInCirculation",
    "networkHashRate",
    "totalDifficulty",
    "gasPrice",
];

/// Balance fields: `FungibleChainAccount.balance` (`Float`, ours the stored decimal rounded
/// once) and `FungibleAccount.totalBalance` (`Decimal`, ours the exact sum). A difference on
/// them within the f64 tolerance is never explained by [`explain`]: [`balance_candidates`]
/// makes it a candidate for the node check (`Ctx::gql_balance_exact`). A KDA balance has 12
/// decimal places, so a unit of 1e-12 is a real wrong answer, and from about 100 KDA up it
/// fits inside [`F64_REL`].
pub const BALANCE_FIELDS: &[&str] = &["balance", "totalBalance"];
/// Visible hit of a balance difference the node settled (allowlist id
/// `graphql-balance-node-exact`): ours equals the node's balance exactly and did not move
/// between the reads; the oracle's value is the one off.
pub const BALANCE_NODE_PATH: &str = "/~graphql-balance-node-exact";
/// A balance difference within the f64 tolerance before the node check. No allowlist entry
/// matches it, so a candidate left unchecked stays unexplained.
pub const BALANCE_UNCHECKED_PATH: &str = "/~graphql-balance-unchecked";

/// Whole numbers at or above this compare at f64 precision whatever their field.
const BIG: f64 = 9_007_199_254_740_992.0;
/// Relative tolerance of "f64 precision": a few dozen ulps, enough for the oracle's float sum
/// over 20 chains, far below any balance or difficulty change.
const F64_REL: f64 = 1e-14;

/// A numeric leaf as f64: a JSON number, a canonical number (`#<digits>e<exp>`, see
/// `normalize_gql`) or a decimal text. Only for a canonical value whose f64 is finite and
/// nonzero exactly when the value is ([`crate::diff::canonical_f64`]): an exponent past
/// [`crate::diff::MAX_DECIMAL_EXP`], or an f64 over- or underflow, is `None`, so it never
/// meets another value at f64 precision.
pub fn num_f64(v: &Value) -> Option<f64> {
    let f = match v {
        Value::Number(n) => crate::diff::canonical_f64(&n.to_string()),
        Value::String(s) => match s.strip_prefix('#') {
            Some(c) => c.parse::<f64>().ok(),
            None => crate::diff::canonical_f64(s),
        },
        _ => None,
    }?;
    let (_, digits, _) = decimal_value(v)?;
    (f.is_finite() && (f == 0.0) == digits.is_empty()).then_some(f)
}

pub fn f64_eq(x: f64, y: f64) -> bool {
    x == y || (x - y).abs() <= F64_REL * x.abs().max(y.abs())
}

/// The exact decimal value of a numeric leaf (sign, digits, exponent), in any of the forms
/// [`num_f64`] reads.
pub(crate) fn decimal_value(v: &Value) -> Option<(bool, String, i64)> {
    match v {
        Value::Number(n) => decimal_canon(&n.to_string()),
        Value::String(s) => match s.strip_prefix('#') {
            Some(c) => {
                let (m, e) = c.split_once('e')?;
                let (neg, d) = m.strip_prefix('-').map_or((false, m), |d| (true, d));
                let e: i64 = e.parse().ok()?;
                let cap = crate::diff::MAX_DECIMAL_EXP;
                if !d.bytes().all(|b| b.is_ascii_digit()) || !(-cap..=cap).contains(&e) {
                    return None;
                }
                Some((neg, d.to_string(), e))
            }
            None => decimal_canon(s),
        },
        _ => None,
    }
}

/// The path's field names: list indexes and connection wrappers (`edges/<n>/node`) left out,
/// JSON pointer escapes undone.
fn field_names(path: &str) -> Vec<String> {
    let raw: Vec<String> = path
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| s.replace("~1", "/").replace("~0", "~"))
        .collect();
    let index = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    let mut out = Vec::new();
    for (i, s) in raw.iter().enumerate() {
        let after_edge = i >= 2 && raw[i - 2] == "edges" && index(&raw[i - 1]);
        if index(s) || s == "edges" || (s == "node" && after_edge) {
            continue;
        }
        out.push(s.clone());
    }
    out
}

/// Whether the dotted `field` names the end of `path`.
pub fn field_matches(path: &str, field: &str) -> bool {
    let names = field_names(path);
    let want: Vec<&str> = field.split('.').collect();
    names.len() >= want.len()
        && names[names.len() - want.len()..]
            .iter()
            .zip(&want)
            .all(|(a, b)| a == b)
}

/// JSON texts holding at least one object, equal as values (objects compare as maps; numbers
/// by their text, since the workspace's serde_json keeps number text).
fn same_json_objects(a: &str, b: &str) -> bool {
    fn has_object(v: &Value) -> bool {
        match v {
            Value::Object(_) => true,
            Value::Array(xs) => xs.iter().any(has_object),
            _ => false,
        }
    }
    let starts = |s: &str| matches!(s.trim_start().as_bytes().first(), Some(b'{' | b'['));
    if !starts(a) || !starts(b) {
        return false;
    }
    match (
        serde_json::from_str::<Value>(a),
        serde_json::from_str::<Value>(b),
    ) {
        (Ok(x), Ok(y)) => has_object(&x) && x == y,
        _ => false,
    }
}

/// Structural equality with numbers compared by decimal value. A number with no canonical
/// decimal value (past the exponent cap) never equals anything, not even another such number.
fn same_by_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(_), Value::Number(_)) => match (decimal_value(a), decimal_value(b)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_by_value(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| same_by_value(p, q)))
        }
        _ => a == b,
    }
}

/// Whether a side's value is exactly `want`: a string's text, or a number's decimal value
/// (a JSON number, or a canonical number `#<digits>e<exp>` from `normalize_gql`).
fn value_is(v: &Value, want: &str) -> bool {
    match v {
        Value::String(s) if !s.starts_with('#') => s == want,
        Value::String(_) | Value::Number(_) => {
            decimal_value(v).is_some_and(|x| decimal_canon(want) == Some(x))
        }
        Value::Bool(b) => want == if *b { "true" } else { "false" },
        _ => false,
    }
}

/// Whether `r` explains the difference `a` (ours) against `b` (the oracle); the visible hit
/// path when it does. `lower_bound`: our response carries `totalCountLowerBound: true`.
pub fn rule_explains(
    r: &FieldRule,
    a: &Value,
    b: &Value,
    lower_bound: bool,
) -> Option<&'static str> {
    let matched = r.ours.as_deref().is_none_or(|w| value_is(a, w))
        && r.oracle.as_deref().is_none_or(|w| value_is(b, w));
    if !matched {
        return None;
    }
    let ok = match r.rule {
        // Ours is the oracle's string JSON-encoded once more, never the other way.
        FieldRuleKind::JsonUnquote => {
            matches!((a, b), (Value::String(s), Value::String(t))
                if serde_json::from_str::<String>(s).is_ok_and(|u| &u == t))
        }
        FieldRuleKind::NullOrEmpty => {
            let empty = |v: &Value| v.is_null() || v.as_str() == Some("");
            empty(a) && empty(b)
        }
        FieldRuleKind::DecimalValue => {
            matches!((decimal_value(a), decimal_value(b)), (Some(x), Some(y)) if x == y)
        }
        FieldRuleKind::JsonNumbersByValue => match (a, b) {
            (Value::String(s), Value::String(t)) => match (
                serde_json::from_str::<Value>(s),
                serde_json::from_str::<Value>(t),
            ) {
                (Ok(x), Ok(y)) => same_by_value(&x, &y),
                _ => false,
            },
            _ => false,
        },
        FieldRuleKind::OracleNull => b.is_null() && !a.is_null(),
        FieldRuleKind::OursNull => a.is_null() && !b.is_null(),
        FieldRuleKind::OracleEmpty => b.as_str() == Some("") && !a.is_null(),
        FieldRuleKind::CountLowerBound => {
            lower_bound && matches!((a.as_u64(), b.as_u64()), (Some(x), Some(y)) if x < y)
        }
        // Ours decodes to a string with a `"` in it, and the oracle's is that
        // string with every `"` removed (it strips them). Nothing else.
        FieldRuleKind::OracleStripsQuotes => {
            matches!((a, b), (Value::String(s), Value::String(t))
                if serde_json::from_str::<String>(s)
                    .is_ok_and(|u| u.contains('"') && u.replace('"', "") == *t))
        }
        // Amendment: an f64-rounded oracle decimal against ours, the exact one.
        FieldRuleKind::OracleF64Rounded => match (a, b) {
            (Value::String(s), Value::String(t)) if s != t => {
                match (
                    decimal_canon(s),
                    decimal_canon(t),
                    crate::diff::canonical_f64(s),
                    crate::diff::canonical_f64(t),
                ) {
                    (Some(x), Some(y), Some(p), Some(q)) => {
                        x != y && p == q && x.1.len() >= y.1.len()
                    }
                    _ => false,
                }
            }
            _ => false,
        },
        // The creationTime-fraction rule: ours is the oracle's time rounded half to even to whole
        // seconds.
        FieldRuleKind::CreationTimeHalfEven => {
            let t = |v: &Value| v.as_str().and_then(crate::graphql_window::parse_utc);
            match (t(a), t(b)) {
                (Some((sa, 0, false)), Some((sb, nb, rb))) if nb != 0 || rb => {
                    const HALF: u32 = 500_000_000;
                    let up = nb > HALF || (nb == HALF && (rb || sb.rem_euclid(2) == 1));
                    sa == sb + i64::from(up)
                }
                _ => false,
            }
        }
        FieldRuleKind::OracleOrphanDupes
        | FieldRuleKind::ByKeyExtraRow
        | FieldRuleKind::CountSelfConsistent
        | FieldRuleKind::OracleCountsHeights
        | FieldRuleKind::OracleCoinbaseCountOne
        | FieldRuleKind::OracleRowOrder => false,
    };
    ok.then_some(match r.rule {
        FieldRuleKind::OracleEmpty => ORACLE_EMPTY_PATH,
        FieldRuleKind::OracleStripsQuotes => STRIPS_QUOTES_PATH,
        FieldRuleKind::CountLowerBound => COUNT_LOWER_BOUND_PATH,
        FieldRuleKind::CreationTimeHalfEven => H9_PATH,
        _ => FIELD_PATH,
    })
}

/// Whether our raw response's count flag may explain a count: `totalCountLowerBound` is
/// true and our `data` holds exactly one `totalCount` outside any `edges` subtree. With two
/// such counts the flag cannot say which one it is about, so the diff stays for triage.
pub fn count_flag_applies(raw: &Value) -> bool {
    fn count(v: &Value, n: &mut usize) {
        match v {
            Value::Object(m) => {
                for (k, x) in m {
                    if k == "edges" {
                        continue;
                    }
                    if k == "totalCount" {
                        *n += 1;
                    }
                    count(x, n);
                }
            }
            Value::Array(xs) => xs.iter().for_each(|x| count(x, n)),
            _ => {}
        }
    }
    let mut n = 0;
    if let Some(d) = raw.get("data") {
        count(d, &mut n);
    }
    raw.pointer("/extensions/totalCountLowerBound") == Some(&Value::Bool(true)) && n == 1
}

/// A connection's page is not cut: `pageInfo.hasNextPage` false and `hasPreviousPage` not
/// true.
fn page_whole(c: &Value) -> bool {
    c.pointer("/pageInfo/hasNextPage") == Some(&Value::Bool(false))
        && c.pointer("/pageInfo/hasPreviousPage") != Some(&Value::Bool(true))
}

/// Count self-consistency, on the normalised answers `a` (ours) and `b` (the
/// oracle's): for each `count_self_consistent` rule `<root>.totalCount`, the oracle's count
/// takes ours only when neither page is cut (`pageInfo.hasNextPage` false and
/// `hasPreviousPage` not true on both), the two edge sets match, ours' count equals its own
/// edge count and the oracle's count is below its own edge count (the refereed direction,
/// seen live: node = ours 4/4 against the oracle's 1). An oracle count above its edges stays a
/// diff, since ours may be the one that undercounts. Returns whether any count was explained.
///
/// The edge sets match as whole rows, or else by row identity
/// ([`crate::graphql_window::row_id`]: kind, request key, block, height, index as selected) when
/// every row on both sides has one and no identity comes twice on a side. Identity is enough
/// for the count: the rows' fields still compare one by one in the diff (seen live,
/// `isCoinbase: true` pages of one block: the same 11 and 38 rows on both sides, the oracle's
/// count 1, its `badResult` JSON in another key order, which `graphql-r57-json-object` explains
/// per field). A row set that differs by one identity stays a diff.
pub fn count_self_consistent(rules: &[FieldRule], a: &Value, b: &mut Value) -> bool {
    let edges = |c: &Value| {
        c.get("edges").and_then(Value::as_array).map(|e| {
            let mut s: Vec<String> = e.iter().map(Value::to_string).collect();
            s.sort();
            s
        })
    };
    // Row identities, sorted; `None` when a row has none or one comes twice.
    let ids = |c: &Value| -> Option<Vec<String>> {
        let mut s = c
            .get("edges")?
            .as_array()?
            .iter()
            .map(|e| crate::graphql_window::row_id(e).key())
            .collect::<Option<Vec<String>>>()?;
        s.sort();
        let n = s.len();
        s.dedup();
        (s.len() == n).then_some(s)
    };
    let count = |c: &Value| c.get("totalCount").and_then(Value::as_u64);
    let mut hit = false;
    for r in rules
        .iter()
        .filter(|r| r.rule == FieldRuleKind::CountSelfConsistent)
    {
        let Some((root, "totalCount")) = r.field.split_once('.') else {
            continue;
        };
        let ptr = format!("/data/{root}");
        let (Some(ca), Some(cb)) = (a.pointer(&ptr), b.pointer(&ptr)) else {
            continue;
        };
        let (Some(ea), Some(eb), Some(na), Some(nb)) = (edges(ca), edges(cb), count(ca), count(cb))
        else {
            continue;
        };
        if page_whole(ca)
            && page_whole(cb)
            && (ea == eb || ids(ca).is_some_and(|x| Some(x) == ids(cb)))
            && na == ea.len() as u64
            && nb < eb.len() as u64
        {
            if let Some(n) = b.pointer_mut(&format!("{ptr}/totalCount")) {
                *n = Value::from(na);
                hit = true;
            }
        }
    }
    hit
}

/// Visible hit of `oracle_coinbase_count_one` (allowlist id `graphql-oracle-coinbase-count-one`):
/// the oracle's count 1 on a one-block `isCoinbase: true` list, ours' count the node's block
/// transactions plus its coinbase (node-checked in [`crate::run::Ctx::gql_coinbase_count_one`]).
pub const COINBASE_COUNT_ONE_PATH: &str = "/~graphql-oracle-coinbase-count-one";

/// Visible hit of `oracle_row_order` (allowlist id `graphql-oracle-row-order`).
pub const ROW_ORDER_PATH: &str = "/~graphql-oracle-row-order";

/// A whole number in a normalised answer: a JSON number, a decimal string, or
/// `normalize_gql`'s `#<digits>e<exp>` text.
fn whole(v: &Value) -> Option<u128> {
    match v {
        Value::Number(n) => n.as_u64().map(u128::from),
        Value::String(s) => {
            if let Some(t) = s.strip_prefix('#') {
                let (d, e) = t.split_once('e')?;
                let e: u32 = e.parse().ok().filter(|e| *e <= 20)?;
                d.parse::<u128>().ok()?.checked_mul(10u128.checked_pow(e)?)
            } else {
                s.parse().ok()
            }
        }
        _ => None,
    }
}

/// An NFT holding's order key: blake2b-128 of the token id, the chain, the `version` if selected.
type NftKey = ([u8; 16], u128, Option<Value>);

/// Whether ours' rows are in our documented order: `transfers` by block height, newest first.
/// Rows of one height are not ordered by this check (the documented chain-descending order
/// inside a height is not tested: the list read here is normalised, and normalisation already
/// sorts the rows of one height as a tie). NFT holdings in key order, ledger then blake2b-128
/// of the token id then chain, so within one ledger strictly ascending by (token hash, chain).
/// The ledger is our store's id: with `version` selected each version's rows must be one
/// ascending run. Without it the ledger boundary is invisible, so ours may be at most two
/// ascending runs (one per ledger: ledger, then token hash, then chain). A rotated list of
/// one ledger also passes as two runs: accepted, because ours' order is not client-visible
/// and stock's own order is its ingestion id. Three runs or more are never ours' order.
/// A row without the fields the order needs: `false`.
fn ours_documented_order(nft: bool, rows: &[Value]) -> bool {
    if !nft {
        let hs: Option<Vec<u128>> = rows
            .iter()
            .map(|e| {
                let n = e.get("node")?;
                ["/block/height", "/height"]
                    .iter()
                    .find_map(|p| n.pointer(p))
                    .and_then(whole)
            })
            .collect();
        return hs.is_some_and(|hs| hs.windows(2).all(|w| w[0] >= w[1]));
    }
    let keys: Option<Vec<NftKey>> = rows
        .iter()
        .map(|r| {
            let t = r.get("tokenId")?.as_str()?;
            let c = whole(r.get("chainId")?)?;
            Some((
                kdx_types::hash::blake2b_128(t.as_bytes()),
                c,
                r.get("version").cloned(),
            ))
        })
        .collect();
    let Some(keys) = keys else {
        return false;
    };
    let mut runs: Vec<Option<Value>> = Vec::new();
    for (i, k) in keys.iter().enumerate() {
        let new_run = i == 0
            || (k.2.is_some() && k.2 != keys[i - 1].2)
            || (k.0, k.1) <= (keys[i - 1].0, keys[i - 1].1);
        if new_run {
            if k.2.is_some() && runs.contains(&k.2) {
                return false;
            }
            runs.push(k.2.clone());
        }
    }
    // Without `version` nothing tells the two ledgers apart: one run per ledger, at most two.
    let versioned = keys.first().is_some_and(|k| k.2.is_some());
    versioned || runs.len() <= 2
}

/// `oracle_row_order` on the normalised answers `a` (ours) and `b` (the oracle's): for each
/// rule, where both lists hold the same rows as a multiset (every selected field), in another
/// order, and ours is in its documented order ([`ours_documented_order`]), the oracle's
/// list takes ours' order. Seen live: `transfers(accountName, last: 4)`, two rows at one
/// `creationTime` (the oracle's sort key) at heights 1842008 and 1841997, which the oracle
/// lists the other way round; `nonFungibleTokenBalances`, the same 9 holdings in another order.
/// A `last: N` page whose rows differ (`last: 1`: ours 1841997, the oracle's 1842008) is
/// not a multiset match and stays a diff. Returns whether any list was reordered.
pub fn oracle_row_order(rules: &[FieldRule], a: &Value, b: &mut Value) -> bool {
    let mut hit = false;
    for r in rules
        .iter()
        .filter(|r| r.rule == FieldRuleKind::OracleRowOrder)
    {
        let nft = r.field.ends_with(".nonFungibleTokenBalances");
        let mut ptr = format!("/data/{}", r.field.replace('.', "/"));
        if !nft {
            ptr.push_str("/edges");
        }
        let (Some(Value::Array(ra)), Some(Value::Array(rb))) = (a.pointer(&ptr), b.pointer(&ptr))
        else {
            continue;
        };
        if ra == rb || ra.len() != rb.len() {
            continue;
        }
        let bag = |xs: &[Value]| {
            let mut s: Vec<String> = xs.iter().map(Value::to_string).collect();
            s.sort();
            s
        };
        if bag(ra) != bag(rb) || !ours_documented_order(nft, ra) {
            continue;
        }
        let ordered = ra.clone();
        if let Some(Value::Array(rb)) = b.pointer_mut(&ptr) {
            *rb = ordered;
            hit = true;
        }
    }
    hit
}

/// Visible hit of `align_nft_balances` (allowlist id `graphql-oracle-nft-balance-order`).
pub const NFT_BALANCE_ORDER_PATH: &str = "/~graphql-oracle-nft-balance-order";

/// The row key of an NFT holding: `(chainId if selected, tokenId)`, each as text (a string
/// as is, any other value as its JSON text). Alignment runs on normalised bodies, where a
/// number is already `"#8e0"`, so a string `"8"` and a number `8` are different keys: the rows
/// stay unmatched and are reported whole (conservative). `None` when the row has no
/// `tokenId`.
fn nft_row_key(r: &Value, with_chain: bool) -> Option<(Option<String>, String)> {
    let text = |v: &Value| match v {
        Value::String(s) => s.clone(),
        o => o.to_string(),
    };
    let token = text(r.get("tokenId")?);
    let chain = if with_chain {
        Some(text(r.get("chainId")?))
    } else {
        None
    };
    Some((chain, token))
}

/// The pointers of every `nonFungibleTokenBalances` array under `v` (`/data/...`).
fn nft_balance_lists(v: &Value, ptr: &str, out: &mut Vec<String>) {
    match v {
        Value::Object(m) => {
            for (k, x) in m {
                let p = format!("{ptr}/{}", crate::graphql_scope::esc(k));
                if k == "nonFungibleTokenBalances" && x.is_array() {
                    out.push(p.clone());
                }
                nft_balance_lists(x, &p, out);
            }
        }
        Value::Array(xs) => {
            for (i, x) in xs.iter().enumerate() {
                nft_balance_lists(x, &format!("{ptr}/{i}"), out);
            }
        }
        _ => {}
    }
}

/// Every `nonFungibleTokenBalances` list (`nonFungibleAccount`, `nonFungibleChainAccount`,
/// and nested under `chainAccounts[i]`) compares as unordered, matched by the row key
/// `(chainId, tokenId)` (`tokenId` alone when `chainId` is not selected). The oracle orders
/// the rows by its own ingestion id (`ORDER BY b.id DESC` in its balance repository), which
/// no chain data tells, so ours (stable key order) cannot match it.
///
/// The oracle's rows are laid out in ours' order, each beside its match; ours stays as is.
/// A row of ours with no match leaves a `null` in the oracle's list at its index (a type
/// diff; when the oracle has no row of its own left over, trailing ones are dropped, so
/// ours' list is just longer: an `Extra` diff); a row only the oracle lists goes after ours'
/// last index (a `Missing` diff). Matched rows then compare
/// field by field, so a balance or `info` that differs is still reported at its row.
///
/// A list is left as it is (positional, as before) when `tokenId` is not selected on every
/// row, when either side repeats a key (a duplicate is a diff, never merged), when either
/// side is empty, or when ours is not in its documented order ([`ours_documented_order`]:
/// ours' own order stays verified, so a list of ours out of key order shows its per-index
/// diffs, unexplained, and no hit). Without `chainId` selected the order is read with one
/// chain for every row (the keys are then unique by token, so the token hash order is all
/// there is to read). Returns whether the oracle's matched rows were in another order than
/// ours (the visible hit): a list in the same order, with or without rows on one side only,
/// is no hit.
pub fn align_nft_balances(a: &Value, b: &mut Value) -> bool {
    let mut lists = Vec::new();
    if let Some(d) = a.get("data") {
        nft_balance_lists(d, "/data", &mut lists);
    }
    let mut hit = false;
    for p in lists {
        let (Some(Value::Array(ra)), Some(Value::Array(rb))) = (a.pointer(&p), b.pointer(&p))
        else {
            continue;
        };
        if ra.is_empty() || rb.is_empty() {
            continue;
        }
        let with_chain = ra.iter().chain(rb).all(|r| r.get("chainId").is_some());
        let keys = |rows: &[Value]| -> Option<Vec<(Option<String>, String)>> {
            let ks: Option<Vec<_>> = rows.iter().map(|r| nft_row_key(r, with_chain)).collect();
            let ks = ks?;
            let uniq: std::collections::HashSet<_> = ks.iter().collect();
            (uniq.len() == ks.len()).then_some(ks)
        };
        let (Some(ka), Some(kb)) = (keys(ra), keys(rb)) else {
            continue;
        };
        let in_order = if ra.iter().all(|r| r.get("chainId").is_some()) {
            ours_documented_order(true, ra)
        } else {
            let padded: Vec<Value> = ra
                .iter()
                .map(|r| {
                    let mut r = r.clone();
                    r["chainId"] = Value::from(0);
                    r
                })
                .collect();
            ours_documented_order(true, &padded)
        };
        if !in_order {
            continue;
        }
        let mut slot: std::collections::HashMap<&(Option<String>, String), &Value> =
            kb.iter().zip(rb).collect();
        let mut aligned: Vec<Value> = ka
            .iter()
            .map(|k| slot.remove(k).cloned().unwrap_or(Value::Null))
            .collect();
        // The oracle's matched rows in its own order, against ours' order.
        let in_a: std::collections::HashSet<_> = ka.iter().collect();
        let in_b: std::collections::HashSet<_> = kb.iter().collect();
        let reordered = kb
            .iter()
            .filter(|k| in_a.contains(k))
            .ne(ka.iter().filter(|k| in_b.contains(k)));
        let only_b: Vec<Value> = kb
            .iter()
            .zip(rb)
            .filter(|(k, _)| slot.contains_key(*k))
            .map(|(_, r)| r.clone())
            .collect();
        if only_b.is_empty() {
            while aligned.last() == Some(&Value::Null) {
                aligned.pop();
            }
        }
        aligned.extend(only_b);
        if let Some(x) = b.pointer_mut(&p) {
            *x = Value::Array(aligned);
        }
        hit |= reordered;
    }
    hit
}

/// Marker: ours lacks chain rows the oracle lists (KNOWN-GAP entry
/// `known-gap-q-missing-chain-rows`, scoped to the two fungible account operations; on any
/// other operation, the non-fungible ones included, it is a plain diff; never explained).
pub const MISSING_CHAIN_ROWS_PATH: &str = "/~known-gap-missing-chain-rows";

/// On the normalised answers: in each plain list (not a connection's `edges`)
/// at the same place on both sides whose rows are all objects with a `chainId`, keyed by
/// (`chainId`, `tokenId` when selected) with each key once per side, where ours' keys are a
/// strict subset of the oracle's: the oracle's rows that ours lacks leave its list and the
/// rest keep the oracle's own order, so the diff then compares the rows both hold, order
/// included. Returns (pointer, the keys ours lacks) per list. A row only ours holds, a key
/// twice, another shape, or an empty list of ours: nothing, so an answer
/// of ours with no chain rows at all stays a diff. Except on the non-fungible
/// path (`nonFungibleAccount.chainAccounts`), where an empty list of ours is the marker.
pub fn missing_chain_rows(a: &Value, b: &mut Value) -> Vec<(String, Vec<Value>)> {
    fn lists(v: &Value, ptr: &mut String, parent: &str, out: &mut Vec<String>) {
        match v {
            Value::Object(m) => {
                for (k, x) in m {
                    let n = ptr.len();
                    ptr.push('/');
                    ptr.push_str(&k.replace('~', "~0").replace('/', "~1"));
                    lists(x, ptr, k, out);
                    ptr.truncate(n);
                }
            }
            Value::Array(xs) => {
                if parent != "edges"
                    && !xs.is_empty()
                    && xs.iter().all(|x| x.get("chainId").is_some())
                {
                    out.push(ptr.clone());
                }
                for (i, x) in xs.iter().enumerate() {
                    let n = ptr.len();
                    ptr.push_str(&format!("/{i}"));
                    lists(x, ptr, "", out);
                    ptr.truncate(n);
                }
            }
            _ => {}
        }
    }
    let key = |r: &Value| serde_json::json!([r.get("chainId"), r.get("tokenId")]);
    let mut ptrs = Vec::new();
    lists(b, &mut String::new(), "", &mut ptrs);
    let mut out = Vec::new();
    for p in ptrs {
        let (Some(Value::Array(ra)), Some(Value::Array(rb))) = (a.pointer(&p), b.pointer(&p))
        else {
            continue;
        };
        if ra.iter().any(|r| r.get("chainId").is_none()) {
            continue;
        }
        let ka: Vec<Value> = ra.iter().map(key).collect();
        let kb: Vec<Value> = rb.iter().map(key).collect();
        let once = |k: &[Value]| k.iter().enumerate().all(|(i, x)| !k[..i].contains(x));
        // On the non-fungible path an empty list of ours is the
        // marker too: a holder on one chain that ours misses has no chain row left.
        let nft = p.ends_with("/nonFungibleAccount/chainAccounts");
        if (ka.is_empty() && !nft)
            || !once(&ka)
            || !once(&kb)
            || ka.len() >= kb.len()
            || !ka.iter().all(|k| kb.contains(k))
        {
            continue;
        }
        let kept: Vec<Value> = rb
            .iter()
            .filter(|r| ka.contains(&key(r)))
            .cloned()
            .collect();
        let gone: Vec<Value> = kb.iter().filter(|k| !ka.contains(k)).cloned().collect();
        if let Some(x) = b.pointer_mut(&p) {
            *x = Value::Array(kept);
            out.push((p, gone));
        }
    }
    out
}

/// On the answers: the non-fungible chain rows (`nonFungibleAccount.
/// chainAccounts`) where ours lists each chain once and every row of the oracle's is equal,
/// field for field, to a row of ours, ours' rows all among them, and the oracle repeats at
/// least one. Returns the repeated rows of ours (each with its chain); an empty list when the
/// shape is any other.
pub fn oracle_chain_dupes(a: &Value, b: &Value) -> Vec<Value> {
    let p = "/data/nonFungibleAccount/chainAccounts";
    let (Some(Value::Array(ra)), Some(Value::Array(rb))) = (a.pointer(p), b.pointer(p)) else {
        return Vec::new();
    };
    let chain = |r: &Value| {
        r.get("chainId")
            .and_then(|c| c.as_str().map(str::to_string))
    };
    let ka: Vec<Option<String>> = ra.iter().map(chain).collect();
    let once = ka
        .iter()
        .enumerate()
        .all(|(i, k)| k.is_some() && !ka[..i].contains(k));
    if !once
        || rb.len() <= ra.len()
        || !rb.iter().all(|r| ra.contains(r))
        || !ra.iter().all(|r| rb.contains(r))
    {
        return Vec::new();
    }
    ra.iter()
        .filter(|r| rb.iter().filter(|x| x == r).count() > 1)
        .cloned()
        .collect()
}

/// For each `oracle_counts_heights` rule `<root>.totalCount`, the oracle's root
/// count takes ours when it is below ours (the oracle counts heights). Only the root
/// connection's own count: nested counts are never touched. The
/// Bound: when ours' page is not cut (`hasNextPage` false, `hasPreviousPage` not
/// true; so whenever neither page is), ours' count must also equal ours' own edge count, or
/// nothing is taken (an overcount of ours stays a diff; no `edges` selected, likewise).
/// Returns (ours, the oracle's) per count taken.
pub fn oracle_counts_heights(rules: &[FieldRule], a: &Value, b: &mut Value) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for root in counts_heights_roots(rules) {
        let ptr = format!("/data/{root}/totalCount");
        let (Some(na), Some(nb)) = (
            a.pointer(&ptr).and_then(Value::as_u64),
            b.pointer(&ptr).and_then(Value::as_u64),
        ) else {
            continue;
        };
        let ca = a.pointer(&format!("/data/{root}"));
        if ca.is_some_and(page_whole) {
            let edges = ca
                .and_then(|c| c.get("edges"))
                .and_then(Value::as_array)
                .map(|e| e.len() as u64);
            if edges != Some(na) {
                continue;
            }
        }
        if nb < na {
            if let Some(n) = b.pointer_mut(&ptr) {
                *n = Value::from(na);
                out.push((na, nb));
            }
        }
    }
    out
}

/// The roots `<root>` of every configured `oracle_counts_heights` rule `<root>.totalCount`
/// (`[graphql] field_rules`): the rule applies to these root counts only.
pub fn counts_heights_roots(rules: &[FieldRule]) -> Vec<&str> {
    rules
        .iter()
        .filter(|r| r.rule == FieldRuleKind::OracleCountsHeights)
        .filter_map(|r| match r.field.split_once('.') {
            Some((root, "totalCount")) => Some(root),
            _ => None,
        })
        .collect()
}

/// The predicate of the ACCEPTED `graphql-r75-oracle-counts-heights` rule as the
/// count walk applies it to a root count `root`, once every walked row is
/// settled. The rule must be configured for `<root>.totalCount`, and:
/// - the oracle's count `nb` = the number of heights in the query's height window
///   `window` (`minHeight..=maxHeight`, both given);
/// - ours' count `na` = ours' walked rows, each with a height inside the window
///   (`walked`, ours' row heights);
/// - ours' count = the node's per-height tx counts summed over the window (`node`, one per
///   height from `minHeight` on).
///
/// `Err`: why not.
pub fn oracle_counts_window_heights(
    rules: &[FieldRule],
    root: &str,
    (na, nb): (u64, u64),
    walked: &[Option<u64>],
    window: Option<(u64, u64)>,
    node: &[u64],
) -> Result<(), String> {
    if !counts_heights_roots(rules).contains(&root) {
        return Err(format!(
            "no oracle_counts_heights rule on {root}.totalCount"
        ));
    }
    let Some((lo, hi)) = window.filter(|(lo, hi)| lo <= hi) else {
        return Err("the query has no minHeight..maxHeight window".into());
    };
    let heights = hi - lo + 1;
    if nb != heights {
        return Err(format!(
            "the oracle's count {nb} is not the {heights} heights of the window {lo}..={hi}"
        ));
    }
    if walked.len() as u64 != na {
        return Err(format!(
            "ours' count {na} is not ours' {} walked rows",
            walked.len()
        ));
    }
    if let Some(h) = walked
        .iter()
        .find(|h| !h.is_some_and(|h| (lo..=hi).contains(&h)))
    {
        return Err(format!(
            "a walked row of ours at {h:?} is outside the window {lo}..={hi}"
        ));
    }
    if node.len() as u64 != heights {
        return Err(format!(
            "the node's counts cover {} of {heights} heights",
            node.len()
        ));
    }
    let sum: u64 = node.iter().sum();
    if sum != na {
        return Err(format!(
            "ours' count {na} is not the node's {sum} txs over the window ({node:?})"
        ));
    }
    Ok(())
}

/// The explainer of one oracle pair diff: per-field rules first, then the f64 and JSON-object
/// rules. Returns the visible hit path of the rule that explains `a` (ours) against `b` (the
/// oracle) at `path`. `lower_bound`: our raw response flagged `totalCountLowerBound` (read before
/// `normalize_gql` strips `extensions`).
pub fn explain<'r>(
    rules: &'r [FieldRule],
    lower_bound: bool,
) -> impl Fn(&str, &Value, &Value) -> Option<&'static str> + 'r {
    move |path: &str, a: &Value, b: &Value| {
        // Counts under `edges` are exact by construction: the flag never explains them.
        let in_edges = path.split('/').any(|s| s == "edges");
        let lower_bound = lower_bound && !in_edges;
        let hit = rules
            .iter()
            .filter(|r| !r.rule.is_row() && field_matches(path, &r.field))
            .find_map(|r| rule_explains(r, a, b, lower_bound));
        if hit.is_some() {
            return hit;
        }
        if let (Some(x), Some(y)) = (num_f64(a), num_f64(b)) {
            let key = path.rsplit('/').next().unwrap_or("");
            // `nonce` (Block.nonce, a numeric cmd nonce) stays exact at any size.
            let float =
                FLOAT_FIELDS.contains(&key) || (key != "nonce" && x.abs().max(y.abs()) >= BIG);
            // A balance is never explained at f64 precision: the node settles it
            // ([`balance_candidates`]).
            if float && !BALANCE_FIELDS.contains(&key) && f64_eq(x, y) {
                return Some(F2_PATH);
            }
        }
        if let (Value::String(s), Value::String(t)) = (a, b) {
            if same_json_objects(s, t) {
                return Some(F7_PATH);
            }
        }
        None
    }
}

/// The height of a list row (`edges[i]`) in any of the shapes the operations select.
pub fn edge_height_key(e: &Value) -> Option<String> {
    let n = e.get("node")?;
    [
        "/height",
        "/result/height",
        "/block/height",
        "/result/block/height",
    ]
    .iter()
    .find_map(|p| n.pointer(p))
    .filter(|v| !v.is_null())
    .map(Value::to_string)
}

/// Height ties at the page end: when both sides still have a next page and their last rows are
/// at the same height but differ as sets, the page size cut that height's tie set at
/// different rows. Those trailing rows are dropped from both sides (the rows before them
/// still compare). A page whose rows all share that height is never cut: it compares in full
/// as a set, so a row missing from it stays a diff. Returns whether anything was dropped.
/// `a` and `b` are root connections.
pub fn cut_trailing_ties(a: &mut Value, b: &mut Value) -> bool {
    let more = |c: &Value| c.pointer("/pageInfo/hasNextPage") == Some(&Value::Bool(true));
    if !more(a) || !more(b) {
        return false;
    }
    let tail = |c: &Value| -> Option<(String, usize, Vec<String>)> {
        let edges = c.get("edges")?.as_array()?;
        let h = edge_height_key(edges.last()?)?;
        let n = edges
            .iter()
            .rev()
            .take_while(|e| edge_height_key(e).as_deref() == Some(h.as_str()))
            .count();
        if n == edges.len() {
            return None;
        }
        let mut set: Vec<String> = edges[edges.len() - n..]
            .iter()
            .map(Value::to_string)
            .collect();
        set.sort();
        Some((h, n, set))
    };
    let (Some((ha, na, sa)), Some((hb, nb, sb))) = (tail(a), tail(b)) else {
        return false;
    };
    if ha != hb || sa == sb {
        return false;
    }
    for (c, n) in [(a, na), (b, nb)] {
        if let Some(e) = c.get_mut("edges").and_then(Value::as_array_mut) {
            e.truncate(e.len() - n);
        }
    }
    true
}

/// A non-negative decimal text in fixed point of 12 places (coin's precision); `None` past it.
fn fixed12(s: &str) -> Option<i128> {
    let s = s.trim();
    let (i, f) = s.split_once('.').unwrap_or((s, ""));
    let digits = |x: &str| x.bytes().all(|b| b.is_ascii_digit());
    if i.is_empty() || !digits(i) || !digits(f) {
        return None;
    }
    let f = f.trim_end_matches('0');
    if f.len() > 12 {
        return None;
    }
    let frac: i128 = if f.is_empty() {
        0
    } else {
        format!("{f:0<12}").parse().ok()?
    };
    i.parse::<i128>()
        .ok()?
        .checked_mul(1_000_000_000_000)?
        .checked_add(frac)
}

/// NodeBalance, with the tolerance kept: ours is the node's balance one
/// block earlier. The node's decimal at `node_h` minus that block's coinbase (`reward`, in
/// fixed point of 12 places), computed exactly, must be our `Float` exactly once rounded to
/// f64. The caller also checks that the coinbase at `node_h` paid the account
/// ([`coinbase_pays`]).
pub fn one_block_skew(ours: f64, node: &str, reward: i128) -> bool {
    if reward <= 0 {
        return false;
    }
    let Some(before) = fixed12(node).and_then(|n| n.checked_sub(reward)) else {
        return false;
    };
    if before < 0 {
        return false;
    }
    let unit = 1_000_000_000_000i128;
    format!("{}.{:012}", before / unit, before % unit)
        .parse::<f64>()
        .is_ok_and(|x| x == ours)
}

/// The node's balance `node` less `net` (both in fixed point of 12 places),
/// computed exactly, must be our `Float` exactly once rounded to f64.
pub fn skew_net_holds(ours: f64, node: &str, net: i128) -> bool {
    let Some(before) = fixed12(node).and_then(|n| n.checked_sub(net)) else {
        return false;
    };
    if before < 0 {
        return false;
    }
    let unit = 1_000_000_000_000i128;
    format!("{}.{:012}", before / unit, before % unit)
        .parse::<f64>()
        .is_ok_and(|x| x == ours)
}

/// Whether `t` (fixed point of 12 places) is within half an ulp of the exact
/// binary value of `f`. The gap is measured from `f` itself (an exact rational `m * 2^e`),
/// never from `f`'s printed shortest text, which can be up to half an ulp off `f`: measuring
/// from the text and then allowing half an ulp double-counts the rounding. The ulp is the
/// step up to the next f64. Exact integer arithmetic; any overflow answers `false`.
pub fn f64_within_half_ulp(f: f64, t: i128) -> bool {
    const UNIT: i128 = 1_000_000_000_000;
    if !f.is_finite() {
        return false;
    }
    let (a, t) = if f < 0.0 { (-f, -t) } else { (f, t) };
    if a == 0.0 {
        return t == 0;
    }
    let bits = a.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = (bits & ((1u64 << 52) - 1)) as i128;
    let (m, e) = if exp == 0 {
        (frac, -1074)
    } else {
        (frac | (1i128 << 52), exp - 1075)
    };
    if e >= 0 {
        // |m 2^e U - t| <= 2^e U / 2, with 2^e U even for e >= 1 and U even for e = 0.
        let Some(p) = 1i128.checked_shl(e as u32).filter(|p| *p > 0) else {
            return false;
        };
        let (Some(fu), Some(h)) = (
            m.checked_mul(p).and_then(|x| x.checked_mul(UNIT)),
            p.checked_mul(UNIT / 2),
        ) else {
            return false;
        };
        return fu.checked_sub(t).is_some_and(|d| d.abs() <= h);
    }
    // e < 0, k = -e: scale |m U 2^-k - t| <= U 2^-k / 2 by 2^(k+1): |2 m U - t 2^(k+1)| <= U.
    let Some(sc) = 1i128.checked_shl((1 - e) as u32).filter(|p| *p > 0) else {
        return false;
    };
    let Some(ts) = t.checked_mul(sc) else {
        return false;
    };
    (2 * m * UNIT)
        .checked_sub(ts)
        .is_some_and(|d| d.abs() <= UNIT)
}

/// A fixed-point amount of 12 places as decimal text (for evidence).
pub fn fixed12_text(x: i128) -> String {
    let unit = 1_000_000_000_000i128;
    let (sign, a) = if x < 0 { ("-", -x) } else { ("", x) };
    let frac = format!("{:012}", a % unit);
    let frac = frac.trim_end_matches('0');
    if frac.is_empty() {
        format!("{sign}{}", a / unit)
    } else {
        format!("{sign}{}.{frac}", a / unit)
    }
}

/// An exact Pact amount in fixed point of 12 places: a JSON number by its text,
/// `{"decimal": text}` or `{"int": n}`; `None` for anything else (an exponent, a negative).
fn pact_fixed12(v: &Value) -> Option<i128> {
    let t = |x: &Value| match x {
        Value::String(s) => fixed12(s),
        Value::Number(n) => fixed12(&n.to_string()),
        _ => None,
    };
    match v {
        Value::Number(_) => t(v),
        Value::Object(m) => m.get("decimal").or_else(|| m.get("int")).and_then(t),
        _ => None,
    }
}

/// The exact net (fixed point of 12 places) of the `coin.TRANSFER` events that
/// touch `account` in a node payload with outputs: the coinbase's events and every
/// transaction output's (gas fees included), received less sent. Other modules' TRANSFER
/// events do not move the coin balance and are left out. A coinbase or output that does not
/// decode, or a TRANSFER touching the account whose amount is not exact, is an error: the
/// net is then unknown.
pub fn transfer_net(payload: &Value, account: &str) -> Result<i128, String> {
    let decode = |t: Option<&Value>, what: &str| -> Result<Value, String> {
        t.and_then(Value::as_str)
            .and_then(|x| kdx_types::hash::b64url_decode(x).ok())
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .ok_or_else(|| format!("{what} that does not decode"))
    };
    let mut outs = vec![decode(payload.get("coinbase"), "a coinbase")?];
    for t in payload
        .get("transactions")
        .and_then(Value::as_array)
        .ok_or("the payload holds no transaction list")?
    {
        outs.push(decode(t.get(1), "a transaction output")?);
    }
    let mut net: i128 = 0;
    for e in outs.iter().flat_map(|o| {
        o.get("events")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
    }) {
        let coin = e.get("name").and_then(Value::as_str) == Some("TRANSFER")
            && e.pointer("/module/name").and_then(Value::as_str) == Some("coin")
            && e.pointer("/module/namespace").is_none_or(Value::is_null);
        let param = |i: usize| e.pointer(&format!("/params/{i}"));
        let (from, to) = (
            param(0).and_then(Value::as_str),
            param(1).and_then(Value::as_str),
        );
        if !coin || (from != Some(account) && to != Some(account)) {
            continue;
        }
        let amount = param(2).and_then(pact_fixed12).ok_or_else(|| {
            format!("a TRANSFER touching the account whose amount is not exact: {e}")
        })?;
        if to == Some(account) {
            net += amount;
        }
        if from == Some(account) {
            net -= amount;
        }
    }
    Ok(net)
}

/// Whether a node payload with outputs (`payload/<hash>/outputs`) carries a successful
/// coinbase whose `coin.TRANSFER` pays `account`: its balance changed in that block.
pub fn coinbase_pays(payload: &Value, account: &str) -> bool {
    let Some(cb) = payload
        .get("coinbase")
        .and_then(Value::as_str)
        .and_then(|t| kdx_types::hash::b64url_decode(t).ok())
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
    else {
        return false;
    };
    cb.pointer("/result/status").and_then(Value::as_str) == Some("success")
        && cb
            .get("events")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .any(|e| {
                e.get("name").and_then(Value::as_str) == Some("TRANSFER")
                    && e.pointer("/module/name").and_then(Value::as_str) == Some("coin")
                    && e.pointer("/params/1").and_then(Value::as_str) == Some(account)
            })
}

// ---------------------------------------------------------------------------------------------
// Row rules: the pure parts.

/// The block hash and request key of a relay `Transaction` id
/// (`base64("Transaction:[\"<block>\",\"<request key>\"]")`).
pub fn tx_id_block(id: &str) -> Option<(String, String)> {
    let url: String = id
        .trim_end_matches('=')
        .chars()
        .map(|c| match c {
            '+' => '-',
            '/' => '_',
            c => c,
        })
        .collect();
    let raw = kdx_types::hash::b64url_decode(&url).ok()?;
    let text = std::str::from_utf8(&raw)
        .ok()?
        .strip_prefix("Transaction:")?;
    let parts: Vec<String> = serde_json::from_str(text).ok()?;
    match parts.as_slice() {
        [block, rk] => Some((block.clone(), rk.clone())),
        _ => None,
    }
}

/// A transaction row of a root connection: (request key `node.hash`, block from `node.id`).
fn tx_row(e: &Value) -> Option<(String, String)> {
    let n = e.get("node")?;
    let rk = n.get("hash")?.as_str()?;
    let (block, id_rk) = tx_id_block(n.get("id")?.as_str()?)?;
    (id_rk == rk).then(|| (rk.to_string(), block))
}

/// Request keys the connection lists more than once, with each copy's block.
pub fn dupe_copies(conn: &Value) -> Vec<(String, Vec<String>)> {
    let mut by: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for e in conn
        .get("edges")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some((rk, block)) = tx_row(e) {
            by.entry(rk).or_default().push(block);
        }
    }
    by.into_iter().filter(|(_, v)| v.len() > 1).collect()
}

/// One (chain, height) where the oracle's block list repeats a block ours lists once
/// (`oracle_orphan_dupes` on a block connection, `blocksFromHeight`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockDupe {
    pub chain: u8,
    pub height: u64,
    /// The oracle's edges (indexes) to drop once the node's check holds.
    pub drop: Vec<usize>,
    /// Ours' block hash, which the node's canonical block there must be; `None` when the rows
    /// select no hash (then the copies are equal on every selected field, and the node's
    /// check is that it has its one canonical block there).
    pub ours_hash: Option<String>,
}

/// The root connections whose rows are blocks: the only roots where `oracle_orphan_dupes`
/// takes its block path ([`block_dupes`]). On any other root a row with a top-level `chainId`
/// and `height` may be an event or a transfer, and two equal rows there are not two copies of
/// one block.
pub const BLOCK_ROOTS: &[&str] = &[
    "blocksFromHeight",
    "blocksFromDepth",
    "completedBlockHeights",
];

/// The roots `oracle_orphan_dupes` takes (config validation): the block roots and the
/// transaction connections, whose rows the request-key path reads by their `Transaction` id.
pub const ORPHAN_DUPES_ROOTS: &[&str] = &[
    "blocksFromHeight",
    "blocksFromDepth",
    "completedBlockHeights",
    "transactions",
    "transactionsByPublicKey",
];

/// The block rows' (chain, height) groups of a connection's edges; `None` when a row has no
/// `chainId` and `height`.
fn block_groups(conn: &Value) -> Option<std::collections::BTreeMap<(u8, u64), Vec<usize>>> {
    let mut g: std::collections::BTreeMap<(u8, u64), Vec<usize>> = Default::default();
    for (i, e) in conn.get("edges")?.as_array()?.iter().enumerate() {
        let n = e.get("node")?;
        if n.get("requestKey").is_some() {
            return None;
        }
        let c = u8::try_from(whole(n.get("chainId")?)?).ok()?;
        let h = u64::try_from(whole(n.get("height")?)?).ok()?;
        g.entry((c, h)).or_default().push(i);
    }
    Some(g)
}

/// The oracle's repeated blocks in a block connection (ours `ca`, the oracle's `cb`): at a
/// (chain, height) where ours lists one block and the oracle two or more, at most one can be
/// canonical. With `hash` selected on every row there, exactly one oracle row must carry
/// ours' hash; the others are dropped once the node's canonical block there is ours'. Without
/// `hash` on any of them, the oracle's rows there must be equal on every selected field (so
/// which copy stays does not matter); the copies past the first are dropped once the node has
/// a canonical block there (below its cut). Anything else (ours lists none or two, a hash on
/// some rows only, copies that differ) is left as it was. Only on a block root
/// ([`BLOCK_ROOTS`]): on any other root nothing is dropped.
pub fn block_dupes(root: &str, ca: &Value, cb: &Value) -> Vec<BlockDupe> {
    if !BLOCK_ROOTS.contains(&root) {
        return Vec::new();
    }
    let (Some(ga), Some(gb)) = (block_groups(ca), block_groups(cb)) else {
        return Vec::new();
    };
    let edge = |c: &Value, i: usize| {
        c.pointer(&format!("/edges/{i}/node"))
            .cloned()
            .unwrap_or_default()
    };
    let hash = |n: &Value| n.get("hash").and_then(Value::as_str).map(str::to_string);
    let mut out = Vec::new();
    for ((c, h), ib) in gb {
        let Some([ia]) = ga.get(&(c, h)).map(Vec::as_slice) else {
            continue;
        };
        if ib.len() < 2 {
            continue;
        }
        let na = edge(ca, *ia);
        let nb: Vec<Value> = ib.iter().map(|i| edge(cb, *i)).collect();
        let hashes: Vec<Option<String>> = nb.iter().map(hash).collect();
        match hash(&na) {
            Some(ah) if hashes.iter().all(Option::is_some) => {
                if hashes
                    .iter()
                    .filter(|x| x.as_deref() == Some(ah.as_str()))
                    .count()
                    != 1
                {
                    continue;
                }
                let drop = ib
                    .iter()
                    .zip(&hashes)
                    .filter(|(_, x)| x.as_deref() != Some(ah.as_str()))
                    .map(|(i, _)| *i)
                    .collect();
                out.push(BlockDupe {
                    chain: c,
                    height: h,
                    drop,
                    ours_hash: Some(ah),
                });
            }
            None if hashes.iter().all(Option::is_none) => {
                if nb.iter().any(|x| *x != nb[0]) {
                    continue;
                }
                out.push(BlockDupe {
                    chain: c,
                    height: h,
                    drop: ib[1..].to_vec(),
                    ours_hash: None,
                });
            }
            _ => {}
        }
    }
    out
}

/// Drops the oracle's edges `idx` from its connection and lowers its `totalCount` by as many
/// (left alone at or above `cap`). Returns the rows dropped.
pub fn drop_edges(conn: &mut Value, idx: &[usize], cap: u64) -> usize {
    let Some(edges) = conn.get_mut("edges").and_then(Value::as_array_mut) else {
        return 0;
    };
    let n = edges.len();
    let mut i = 0;
    edges.retain(|_| {
        i += 1;
        !idx.contains(&(i - 1))
    });
    let gone = n - edges.len();
    if let Some(t) = conn.get_mut("totalCount") {
        if let Some(c) = t.as_u64().filter(|c| *c < cap) {
            *t = Value::from(c.saturating_sub(gone as u64));
        }
    }
    gone
}

/// The block of `rk`'s row in the connection (ours).
pub fn conn_block_of(conn: &Value, rk: &str) -> Option<String> {
    conn.get("edges")?
        .as_array()?
        .iter()
        .filter_map(tx_row)
        .find(|(r, _)| r == rk)
        .map(|(_, b)| b)
}

/// Drops the oracle's copies `(request key, block)` from its connection and lowers its
/// `totalCount` by as many (left alone at or above `cap`: the oracle's count cap). Returns
/// the rows dropped.
pub fn drop_copies(conn: &mut Value, drop: &[(String, String)], cap: u64) -> usize {
    let Some(edges) = conn.get_mut("edges").and_then(Value::as_array_mut) else {
        return 0;
    };
    let n = edges.len();
    edges.retain(|e| tx_row(e).is_none_or(|r| !drop.contains(&r)));
    let gone = n - edges.len();
    if let Some(t) = conn.get_mut("totalCount") {
        if let Some(c) = t.as_u64().filter(|c| *c < cap) {
            *t = Value::from(c.saturating_sub(gone as u64));
        }
    }
    gone
}

/// The key of a by-key account row: account name and, on chain lists, the chain.
fn account_key(r: &Value) -> Option<(String, Option<String>)> {
    let name = r.get("accountName")?.as_str()?.to_string();
    let chain = r.get("chainId").map(|c| match c {
        Value::String(s) => s.clone(),
        v => v.to_string(),
    });
    Some((name, chain))
}

/// Indexes of our by-key rows whose (account, chain) the oracle's list lacks.
pub fn extra_rows(ours: &[Value], oracle: &[Value]) -> Vec<usize> {
    let theirs: Vec<_> = oracle.iter().filter_map(account_key).collect();
    ours.iter()
        .enumerate()
        .filter(|(_, r)| account_key(r).is_some_and(|k| !theirs.contains(&k)))
        .map(|(i, _)| i)
        .collect()
}

/// Whether a keyset guard (`keys`) holds `key`.
pub fn guard_holds(guard: &Value, key: &str) -> bool {
    guard
        .get("keys")
        .and_then(Value::as_array)
        .is_some_and(|ks| ks.iter().any(|k| k.as_str() == Some(key)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rule(field: &str, rule: FieldRuleKind) -> FieldRule {
        FieldRule::new(field, rule)
    }

    /// A balance difference inside the old f64 tolerance is no longer explained: it becomes
    /// a node candidate carrying ours' value and the row's account, module and chain. Ours
    /// off by 1e-12 on a 250 KDA balance (once accepted as `graphql-r57-float`) is one; a
    /// difference past the tolerance stays the plain difference; other float fields keep
    /// the f64 rule.
    #[test]
    fn balance_differences_inside_the_tolerance_go_to_the_node() {
        use crate::report::{DiffEntry, DiffKind};
        let ex = explain(&[], false);
        // A number as `normalize_gql` leaves it (`#<digits>e<exp>`).
        let n = |t: &str| {
            let (_, d, e) = decimal_canon(t).unwrap();
            json!(format!("#{d}e{e}"))
        };
        // Ours 1e-12 above the node's 250.123456789012, the oracle the node's value.
        let (ours, theirs) = (n("250.123456789013"), n("250.123456789012"));
        let p = "/data/fungibleAccount/chainAccounts/0/balance";
        assert!(f64_eq(num_f64(&ours).unwrap(), num_f64(&theirs).unwrap()));
        assert_eq!(ex(p, &ours, &theirs), None, "never explained by tolerance");
        assert_eq!(
            ex("/data/fungibleChainAccount/balance", &ours, &theirs),
            None
        );
        // gasPrice keeps the f64 rule.
        assert_eq!(
            ex("/data/transaction/cmd/meta/gasPrice", &ours, &theirs),
            Some(F2_PATH)
        );
        let na = json!({"data": {"fungibleAccount": {"accountName": "k:abc",
            "fungibleName": "coin", "chainAccounts": [{"chainId": "3", "balance": ours}]}}});
        let entry = |path: &str, a: &Value, b: &Value| DiffEntry {
            path: path.into(),
            kind: DiffKind::Changed,
            a: Some(a.clone()),
            b: Some(b.clone()),
        };
        let far = n("251");
        let mut d = vec![
            entry(p, &ours, &theirs),
            entry(p, &ours, &far),
            entry(
                "/data/fungibleAccount/accountName",
                &json!("x"),
                &json!("y"),
            ),
        ];
        balance_candidates(&mut d, &na);
        assert_eq!(d[0].path, BALANCE_UNCHECKED_PATH);
        let c = d[0].a.clone().unwrap();
        assert_eq!(c["field"], "balance");
        assert_eq!(c["ours"], ours);
        assert_eq!(c["at"], p);
        assert_eq!(c["account"], "k:abc");
        assert_eq!(c["module"], "coin");
        assert_eq!(c["chain"], "3");
        assert_eq!(c["fungible_root"], true);
        assert_eq!(d[0].b, Some(theirs.clone()));
        // Past the tolerance, and not a balance: unchanged.
        assert_eq!(d[1].path, p);
        assert_eq!(d[2].path, "/data/fungibleAccount/accountName");
        // An aliased root is not a fungible-account root.
        let na = json!({"data": {"x": {"balance": ours}}});
        let mut d = vec![entry("/data/x/balance", &ours, &theirs)];
        balance_candidates(&mut d, &na);
        assert_eq!(d[0].path, BALANCE_UNCHECKED_PATH);
        assert_eq!(d[0].a.as_ref().unwrap()["fungible_root"], false);
    }

    #[test]
    fn f2_floats_and_big_numbers_at_f64_precision_only() {
        let ex = explain(&[], false);
        // Seen live: difficulty above 2^53 (the oracle's JS rounding).
        let d = ("/data/block/difficulty", json!("#1308071046363245969e0"));
        assert_eq!(ex(d.0, &d.1, &json!("#1308071046363246e3")), Some(F2_PATH));
        // Seen live: the totalBalance float sum. A balance is never explained at f64
        // precision: the node settles it (`balance_candidates`).
        assert_eq!(
            ex(
                "/data/fungibleAccount/totalBalance",
                &json!("#382257669e-7"),
                &json!("#38225766899999996e-15")
            ),
            None
        );
        // A real difference on a Float field stays a diff.
        assert_eq!(
            ex(
                "/data/fungibleAccount/totalBalance",
                &json!("#382257669e-7"),
                &json!("#382257670e-7")
            ),
            None
        );
        // Below 2^53 on a non-Float field: exact, as before (heights, gas).
        assert_eq!(
            ex("/data/block/height", &json!("#5e0"), &json!("#6e0")),
            None
        );
        // Transfer.amount trailing zeros is not the f64 rule (rule (b)).
        assert_eq!(
            ex(
                "/data/transfers/edges/7/node/amount",
                &json!("26.57382000000000000000000000"),
                &json!("26.57382")
            ),
            None
        );
        // Above 2^53 but differing beyond f64 precision: a diff.
        assert_eq!(ex(d.0, &d.1, &json!("#1308071046363300000e0")), None);
        // `nonce` stays exact above 2^53 (Block.nonce, a numeric cmd nonce).
        let big = (
            json!("#1308071046363245969e0"),
            json!("#1308071046363246e3"),
        );
        assert_eq!(ex("/data/block/nonce", &big.0, &big.1), None);
        assert_eq!(
            ex("/data/blocksFromHeight/edges/2/node/nonce", &big.0, &big.1),
            None
        );
    }

    #[test]
    fn r58_oracle_empty_and_exact_value_matchers_explain_only_the_ruled_class() {
        use FieldRuleKind::*;
        let with = |f: &str, k, ours: Option<&str>, oracle: Option<&str>| FieldRule {
            ours: ours.map(str::to_string),
            oracle: oracle.map(str::to_string),
            ..rule(f, k)
        };
        let rules = [
            rule("signers.scheme", OracleEmpty),
            with("result.transactionId", OursNull, None, Some("0")),
            with("result.goodResult", OracleNull, Some("\"\""), None),
        ];
        let ex = explain(&rules, false);
        let hit = |p: &str, a: Value, b: Value| ex(p, &a, &b);
        // A present scheme: the oracle's "" against ours; never our null or a value of the
        // oracle's.
        let s = "/data/transaction/cmd/signers/0/scheme";
        assert_eq!(hit(s, json!("ED25519"), json!("")), Some(ORACLE_EMPTY_PATH));
        assert_eq!(hit(s, Value::Null, json!("")), None);
        assert_eq!(hit(s, json!("ED25519"), json!("WebAuthn")), None);
        assert_eq!(hit(s, json!(""), json!("ED25519")), None);
        // transactionId: our null against the oracle's "0" only (string or number), never
        // against a real id of a successful tx.
        let t = "/data/transaction/result/transactionId";
        assert_eq!(hit(t, Value::Null, json!("0")), Some(FIELD_PATH));
        // A number 0, raw or as `normalize_gql` writes it (`#e0`).
        assert_eq!(hit(t, Value::Null, json!(0)), Some(FIELD_PATH));
        assert_eq!(hit(t, Value::Null, json!("#e0")), Some(FIELD_PATH));
        assert_eq!(hit(t, Value::Null, json!("12345")), None);
        // goodResult: the oracle's null against our "\"\"" only.
        let g = "/data/transaction/result/goodResult";
        assert_eq!(hit(g, json!("\"\""), Value::Null), Some(FIELD_PATH));
        assert_eq!(hit(g, json!("\"Write succeeded\""), Value::Null), None);
        assert_eq!(hit(g, json!(""), Value::Null), None);
    }

    #[test]
    fn r58_count_lower_bound_only_when_flagged_and_ours_is_lower() {
        let rules = [rule("totalCount", FieldRuleKind::CountLowerBound)];
        let t = "/data/transfers/totalCount";
        let flagged = explain(&rules, true);
        assert_eq!(
            flagged(t, &json!(1663), &json!(4590)),
            Some(COUNT_LOWER_BOUND_PATH)
        );
        // Ours higher than the oracle's: a diff even when flagged.
        assert_eq!(flagged(t, &json!(4591), &json!(4590)), None);
        // Not flagged: a lower count of ours is a diff.
        assert_eq!(explain(&rules, false)(t, &json!(1663), &json!(4590)), None);
        // Only on the listed field.
        assert_eq!(flagged("/data/block/height", &json!(1), &json!(2)), None);
    }

    #[test]
    fn n1_count_flag_applies_only_to_the_sole_count_outside_edges() {
        let flag = |mut v: Value| {
            v["extensions"] = json!({"totalCountLowerBound": true});
            v
        };
        let one = json!({"data": {"transfers": {"totalCount": 1, "edges": []}}});
        assert!(count_flag_applies(&flag(one.clone())));
        assert!(!count_flag_applies(&one));
        let two = json!({"data": {"fungibleAccount": {
            "transactions": {"totalCount": 5}, "transfers": {"totalCount": 1}}}});
        assert!(!count_flag_applies(&flag(two)));
        // A nested count under `edges` does not count against the root count.
        let nested = json!({"data": {"transfers": {"totalCount": 1,
            "edges": [{"node": {"result": {"transfers": {"totalCount": 2}}}}]}}});
        assert!(count_flag_applies(&flag(nested)));
        // The path under `edges` is never explained, even when the flag applies.
        let rules = [rule("totalCount", FieldRuleKind::CountLowerBound)];
        let e = "/data/transfers/edges/0/node/result/transfers/totalCount";
        assert_eq!(explain(&rules, true)(e, &json!(1), &json!(2)), None);
    }

    #[test]
    fn f7_json_objects_compare_as_objects_but_numbers_keep_their_text() {
        let ex = explain(&[], false);
        let p = "/data/transaction/cmd/payload/data";
        let a = json!(r#"{"keyset":{"pred":"keys-all","keys":["461f"]}}"#);
        let b = json!(r#"{"keyset":{"keys":["461f"],"pred":"keys-all"}}"#);
        assert_eq!(ex(p, &a, &b), Some(F7_PATH));
        // goodResult: an array of objects in another key order.
        let g = "/data/transaction/result/goodResult";
        let a = json!(r#"[{"amount":3.05449975,"token":"runonflux.flux"}]"#);
        let b = json!(r#"[{"token":"runonflux.flux","amount":3.05449975}]"#);
        assert_eq!(ex(g, &a, &b), Some(F7_PATH));
        // A value change inside the object stays a diff.
        let c = json!(r#"[{"token":"runonflux.flux","amount":3.05449976}]"#);
        assert_eq!(ex(g, &a, &c), None);
        // The same value in another number form inside a JSON array is not the JSON-object rule.
        let e = "/data/events/edges/0/node/parameters";
        let a = json!(r#"["k:a","k:b",1.1e-5]"#);
        let b = json!(r#"["k:a","k:b",0.000011]"#);
        assert_eq!(ex(e, &a, &b), None);
        // Nor inside an object.
        let a = json!(r#"{"amount":1.1e-5}"#);
        let b = json!(r#"{"amount":0.000011}"#);
        assert_eq!(ex(p, &a, &b), None);
        // A JSON-quoted string is not an object.
        let code = "/data/transaction/cmd/payload/code";
        assert_eq!(ex(code, &json!("(coin.x)"), &json!("\"(coin.x)\"")), None);
    }

    #[test]
    fn field_paths_skip_indexes_and_connection_wrappers() {
        assert!(field_matches("/data/transaction/cmd/nonce", "cmd.nonce"));
        assert!(field_matches(
            "/data/transfers/edges/3/node/amount",
            "transfers.amount"
        ));
        assert!(field_matches(
            "/data/transaction/result/transfers/edges/1/node/amount",
            "transfers.amount"
        ));
        assert!(field_matches(
            "/data/transaction/cmd/signers/0/scheme",
            "signers.scheme"
        ));
        assert!(!field_matches("/data/block/nonce", "cmd.nonce"));
        // `node` as a real field (the `node(id)` root) is kept.
        assert!(field_matches("/data/node/hash", "node.hash"));
    }

    #[test]
    fn per_field_rules_are_narrow() {
        use FieldRuleKind::*;
        let rules = [
            rule("cmd.nonce", JsonUnquote),
            rule("payload.code", JsonUnquote),
            rule("signers.scheme", NullOrEmpty),
            rule("events.parameters", JsonNumbersByValue),
            rule("transfers.amount", DecimalValue),
            rule("result.transactionId", DecimalValue),
            rule("payload.pactId", OracleNull),
            rule("result.crossChainTransfer", OursNull),
        ];
        let ex = explain(&rules, false);
        let hit = |p: &str, a: Value, b: Value| ex(p, &a, &b);
        // Ours double-encoded.
        let n = "/data/transaction/cmd/nonce";
        assert_eq!(
            hit(
                n,
                json!("\"2025-07-15T01:39:41.630Z\""),
                json!("2025-07-15T01:39:41.630Z")
            ),
            Some(FIELD_PATH)
        );
        assert_eq!(hit(n, json!("\"2025-07-15\""), json!("2025-07-16")), None);
        // Only ours = JSON-encoded(oracle): the oracle's JSON-quoted is a diff.
        let c = "/data/transaction/cmd/payload/code";
        assert_eq!(hit(c, json!("(coin.x)"), json!("\"(coin.x)\"")), None);
        assert_eq!(hit(n, json!("2025-07-15"), json!("\"2025-07-15\"")), None);
        // An empty signer scheme.
        let s = "/data/transaction/cmd/signers/0/scheme";
        assert_eq!(hit(s, Value::Null, json!("")), Some(FIELD_PATH));
        assert_eq!(hit(s, Value::Null, json!("ED25519")), None);
        // Numbers by value inside the parameters text, nothing else.
        let e = "/data/events/edges/0/node/parameters";
        assert_eq!(
            hit(e, json!(r#"["k:a",1.1e-5]"#), json!(r#"["k:a",0.000011]"#)),
            Some(FIELD_PATH)
        );
        assert_eq!(
            hit(e, json!(r#"["k:a",1.1e-5]"#), json!(r#"["k:b",0.000011]"#)),
            None
        );
        // Transfer.amount trailing zeros; a number against a string.
        let a = "/data/transfers/edges/7/node/amount";
        assert_eq!(
            hit(a, json!("26.57382000000000000000000000"), json!("26.57382")),
            Some(FIELD_PATH)
        );
        assert_eq!(hit(a, json!("26.57382"), json!("26.57383")), None);
        let t = "/data/transaction/result/transactionId";
        assert_eq!(hit(t, json!("#5e0"), json!("5")), Some(FIELD_PATH));
        assert_eq!(hit(t, Value::Null, json!("0")), None);
        // Oracle null only where listed, and never our null.
        let p = "/data/transaction/cmd/payload/pactId";
        assert_eq!(hit(p, json!("Ufcf"), Value::Null), Some(FIELD_PATH));
        assert_eq!(hit(p, Value::Null, json!("Ufcf")), None);
        let x = "/data/transfers/edges/5/node/crossChainTransfer";
        assert_eq!(
            hit(x, Value::Null, json!({"receiverAccount": "k:d6"})),
            None
        );
        let x = "/data/transaction/result/crossChainTransfer";
        assert_eq!(
            hit(x, Value::Null, json!({"receiverAccount": "k:d6"})),
            Some(FIELD_PATH)
        );
        assert_eq!(
            hit(x, json!({"receiverAccount": "k:d6"}), Value::Null),
            None
        );
        assert_eq!(hit("/data/transaction/hash", json!("x"), Value::Null), None);
        // A rule never applies off its field.
        assert_eq!(hit("/data/block/nonce", json!("\"1\""), json!("1")), None);
    }

    #[test]
    fn trailing_ties_cut_only_when_both_pages_continue_and_the_sets_differ() {
        let row = |h: u64, c: u64| json!({"node": {"height": h, "chainId": c}});
        let conn = |rows: Vec<Value>, more: bool| json!({"edges": rows, "pageInfo": {"hasNextPage": more}});
        let mut a = conn(vec![row(9, 0), row(8, 0), row(8, 1)], true);
        let mut b = conn(vec![row(9, 0), row(8, 2), row(8, 3)], true);
        assert!(cut_trailing_ties(&mut a, &mut b));
        assert_eq!(a["edges"].as_array().unwrap().len(), 1);
        assert_eq!(b["edges"].as_array().unwrap().len(), 1);
        // The same set in another order: nothing to cut (the tie sort handles it).
        let mut a = conn(vec![row(9, 0), row(8, 0), row(8, 1)], true);
        let mut b = conn(vec![row(9, 0), row(8, 1), row(8, 0)], true);
        assert!(!cut_trailing_ties(&mut a, &mut b));
        // A complete list (no next page) is compared in full.
        let mut a = conn(vec![row(9, 0), row(8, 0)], false);
        let mut b = conn(vec![row(9, 0), row(8, 2)], true);
        assert!(!cut_trailing_ties(&mut a, &mut b));
        // Different last heights: a real order or membership difference.
        let mut a = conn(vec![row(9, 0), row(8, 0)], true);
        let mut b = conn(vec![row(9, 0), row(7, 0)], true);
        assert!(!cut_trailing_ties(&mut a, &mut b));
        // A page whose rows all share one height is never cut: on either side.
        let mut a = conn(vec![row(8, 0), row(8, 1), row(8, 2)], true);
        let mut b = conn(vec![row(8, 0), row(8, 2), row(8, 3)], true);
        assert!(!cut_trailing_ties(&mut a, &mut b));
        assert_eq!(a["edges"].as_array().unwrap().len(), 3);
        let mut a = conn(vec![row(8, 0), row(8, 1)], true);
        let mut b = conn(vec![row(9, 0), row(8, 0), row(8, 2)], true);
        assert!(!cut_trailing_ties(&mut a, &mut b));
    }

    #[test]
    fn one_block_skew_is_one_coinbase_at_f64_precision() {
        let r = 904_046_000_000; // 0.904046 KDA, a chain 2 record seen live
        assert!(one_block_skew(173.644202255336, "174.548248255336", r));
        // A large balance whose Float is rounded in the last place.
        assert!(one_block_skew(77474.7172621827, "77475.621308182711", r));
        // Two rewards, the node lower, or no reward: not a one-block skew.
        assert!(!one_block_skew(208.902467335336, "210.710559335336", r));
        assert!(!one_block_skew(174.548248255336, "173.644202255336", r));
        assert!(!one_block_skew(173.644202255336, "174.548248255337", 0));
        assert!(!one_block_skew(173.644202255336, "174.548249255336", r));
        // Exact: one ulp of our Float off the node's decimal minus the reward is not a skew.
        assert!(!one_block_skew(
            f64::from_bits(173.644202255336f64.to_bits() + 1),
            "174.548248255336",
            r
        ));
        assert!(one_block_skew(0.904046, "1.808092", r));
        assert!(!one_block_skew(0.0, "0.5", r));
    }

    /// Within half an ulp of the f64's exact value, in units of 1e-12.
    #[test]
    fn f64_within_half_ulp_is_exact() {
        // 0.5 is exact: ulp 1.1e-16, so only 0 units off (the 12-place grid is coarser).
        assert!(f64_within_half_ulp(0.5, 500_000_000_000));
        assert!(!f64_within_half_ulp(0.5, 500_000_000_001));
        // 54284.63192951972: its exact value is 2.77e-12 below its text; half an ulp 3.64e-12.
        let f = 54284.63192951972;
        let text = 54_284_631_929_519_720i128;
        assert!(f64_within_half_ulp(f, text)); // 2.77 units off
        assert!(f64_within_half_ulp(f, text - 6)); // 3.23 units off
        assert!(!f64_within_half_ulp(f, text - 7)); // 4.23 units off
        assert!(!f64_within_half_ulp(f, text + 1)); // 3.77 units off
                                                    // The sign is mirrored; zero is exact; a non-finite f64 never matches.
        assert!(f64_within_half_ulp(-f, -text));
        assert!(f64_within_half_ulp(0.0, 0) && !f64_within_half_ulp(0.0, 1));
        assert!(!f64_within_half_ulp(f64::NAN, 0) && !f64_within_half_ulp(f64::INFINITY, 0));
        // Large and tiny magnitudes answer without overflow, closed.
        assert!(!f64_within_half_ulp(1e300, 1));
        assert!(!f64_within_half_ulp(1e-300, 1));
    }

    /// The net counts every coin TRANSFER touching the account in the coinbase
    /// and the outputs (gas included) exactly; other modules' TRANSFERs are left out; an
    /// amount that is not exact, or an output that does not decode, leaves the net unknown.
    /// The balance check is exact to one unit (1e-12) where f64 holds it.
    #[test]
    fn d3_s_transfer_net_is_exact_and_counts_gas_and_coinbase() {
        let enc = |v: Value| kdx_types::hash::b64url_encode(v.to_string().as_bytes());
        let num = |t: &str| serde_json::from_str::<Value>(t).unwrap();
        let x = |m: Value, from: &str, to: &str, a: Value| json!({"name": "TRANSFER", "module": m, "params": [from, to, a]});
        let coin = || json!({"name": "coin", "namespace": null});
        let out = |evs: Vec<Value>| enc(json!({"result": {"status": "success"}, "events": evs}));
        let p = json!({
            "coinbase": out(vec![x(coin(), "", "k:m", num("0.904046"))]),
            "transactions": [
                ["tx", out(vec![
                    x(coin(), "k:m", "k:b", json!({"decimal": "1.5"})),
                    x(json!({"name": "token", "namespace": "free"}), "k:m", "k:b", num("7.0")),
                    x(coin(), "k:m", "k:miner2", num("0.0000123")),
                ])],
                ["tx", out(vec![x(coin(), "k:c", "k:m", json!({"int": 2}))])],
            ]
        });
        // 0.904046 - 1.5 - 0.0000123 + 2 = 1.4040337
        assert_eq!(transfer_net(&p, "k:m").unwrap(), 1_404_033_700_000);
        assert_eq!(fixed12_text(transfer_net(&p, "k:m").unwrap()), "1.4040337");
        assert_eq!(transfer_net(&p, "k:nobody").unwrap(), 0);
        let bad = json!({"coinbase": out(vec![x(coin(), "", "k:m", num("1e-3"))]),
            "transactions": []});
        assert!(
            transfer_net(&bad, "k:m").is_err(),
            "an exponent is not exact"
        );
        let undecodable = json!({"coinbase": out(vec![]), "transactions": [["tx", "%%"]]});
        assert!(transfer_net(&undecodable, "k:m").is_err());
        assert!(skew_net_holds(10.0, "11.4040337", 1_404_033_700_000));
        assert!(!skew_net_holds(10.0, "11.404033700001", 1_404_033_700_000));
        assert!(
            skew_net_holds(12.5, "11.0", -1_500_000_000_000),
            "a negative net"
        );
        assert_eq!(fixed12_text(-1_500_000_000_000), "-1.5");
    }

    #[test]
    fn coinbase_pays_only_its_miner_on_success() {
        let cb = |status: &str, to: &str| {
            let v = json!({"result": {"status": status}, "events": [{"name": "TRANSFER",
                "module": {"name": "coin", "namespace": null}, "params": ["", to, 0.904046]}]});
            json!({"coinbase": kdx_types::hash::b64url_encode(v.to_string().as_bytes())})
        };
        assert!(coinbase_pays(&cb("success", "k:miner"), "k:miner"));
        assert!(!coinbase_pays(&cb("success", "k:other"), "k:miner"));
        assert!(!coinbase_pays(&cb("failure", "k:miner"), "k:miner"));
        assert!(!coinbase_pays(&json!({}), "k:miner"));
    }

    fn tx_id(block: &str, rk: &str) -> String {
        // Standard base64 with padding, as the relay ids are written.
        let b = format!("Transaction:[\"{block}\",\"{rk}\"]");
        let url = kdx_types::hash::b64url_encode(b.as_bytes());
        let mut out: String = url
            .chars()
            .map(|c| match c {
                '-' => '+',
                '_' => '/',
                c => c,
            })
            .collect();
        while !out.len().is_multiple_of(4) {
            out.push('=');
        }
        out
    }

    #[test]
    fn r58_orphan_dupes_drop_only_the_named_copies_and_lower_the_count() {
        assert_eq!(
            tx_id_block(&tx_id("XJfQNVV9", "aYo73A6i")),
            Some(("XJfQNVV9".into(), "aYo73A6i".into()))
        );
        assert_eq!(tx_id_block("bm90IGFuIGlk"), None);
        let e = |b: &str, rk: &str| json!({"node": {"id": tx_id(b, rk), "hash": rk}});
        let mut oracle = json!({"totalCount": 4571, "edges": [
            e("XJfQNVV9", "aYo73A6i"), e("Ye2tcl_c", "aYo73A6i"), e("B1", "other")]});
        let ours =
            json!({"totalCount": 4570, "edges": [e("XJfQNVV9", "aYo73A6i"), e("B1", "other")]});
        assert_eq!(
            dupe_copies(&oracle),
            vec![(
                "aYo73A6i".to_string(),
                vec!["XJfQNVV9".to_string(), "Ye2tcl_c".to_string()]
            )]
        );
        assert!(dupe_copies(&ours).is_empty());
        assert_eq!(
            conn_block_of(&ours, "aYo73A6i").as_deref(),
            Some("XJfQNVV9")
        );
        let drop = [("aYo73A6i".to_string(), "Ye2tcl_c".to_string())];
        assert_eq!(drop_copies(&mut oracle, &drop, 10_000), 1);
        assert_eq!(oracle, ours);
        // At the oracle's count cap the count is left alone.
        let mut capped = json!({"totalCount": 10000, "edges": [e("Ye2tcl_c", "aYo73A6i")]});
        assert_eq!(drop_copies(&mut capped, &drop, 10_000), 1);
        assert_eq!(capped["totalCount"], 10000);
    }

    #[test]
    fn r58_by_key_extra_rows_and_guards() {
        let acct = |n: &str| json!({"accountName": n, "fungibleName": "coin"});
        let ours = [acct("e7f7130f"), acct("k:251efb06"), acct("251efb06")];
        let theirs = [acct("e7f7130f"), acct("251efb06")];
        assert_eq!(extra_rows(&ours, &theirs), vec![1]);
        // Chain lists key on (account, chain).
        let ch = |n: &str, c: &str| json!({"accountName": n, "chainId": c});
        assert_eq!(
            extra_rows(&[ch("a", "1"), ch("a", "7")], &[ch("a", "1")]),
            vec![1]
        );
        let g = json!({"keys": ["e764b2fd", "e7f7130f"], "pred": "keys-any"});
        assert!(guard_holds(&g, "e7f7130f"));
        assert!(!guard_holds(&g, "251efb06"));
        assert!(!guard_holds(&json!({"fun": "x"}), "e7f7130f"));
    }

    /// `cmd.nonce` inner quotes: ours decodes to a string with `"` in it and the
    /// oracle's is it with every `"` removed (seen live on QTransactionByKey, node = ours 3/3).
    #[test]
    fn r60_oracle_strips_quotes_explains_only_the_stripped_nonce() {
        let r = [rule("cmd.nonce", FieldRuleKind::OracleStripsQuotes)];
        let e = explain(&r, false);
        let p = "/data/transaction/cmd/nonce";
        let s = |x: &str| Value::String(x.into());
        // The ruled class, both shapes seen live.
        let ours = s(r#""\"2024-07-30T00:14:10.646Z\"""#);
        assert_eq!(
            e(p, &ours, &s("2024-07-30T00:14:10.646Z")),
            Some(STRIPS_QUOTES_PATH)
        );
        let ours2 = s(r#""XEDS-\"2022-12-20T13:23:43.670Z\"""#);
        assert_eq!(
            e(p, &ours2, &s("XEDS-2022-12-20T13:23:43.670Z")),
            Some(STRIPS_QUOTES_PATH)
        );
        // Neighbours stay diffs: another value once stripped, quotes kept or partly
        // stripped, ours with no inner quote (that is json_unquote's), ours not JSON
        // encoded, a non-string side, and another field.
        assert_eq!(e(p, &ours, &s("2024-07-30T00:14:10.647Z")), None);
        assert_eq!(e(p, &ours, &s(r#""2024-07-30T00:14:10.646Z""#)), None);
        assert_eq!(e(p, &ours2, &s(r#"XEDS-"2022-12-20T13:23:43.670Z"#)), None);
        assert_eq!(e(p, &s(r#""abc""#), &s("abc")), None);
        assert_eq!(e(p, &s(r#"a"b"#), &s("ab")), None);
        assert_eq!(e(p, &ours, &Value::Null), None);
        assert_eq!(
            e(
                "/data/transaction/hash",
                &ours,
                &s("2024-07-30T00:14:10.646Z")
            ),
            None
        );
        // Never the other way round.
        assert_eq!(e(p, &s("2024-07-30T00:14:10.646Z"), &ours), None);
    }

    /// Decimal text in `result.continuation` and `result.goodResult` (seen live
    /// on GetRelatedTransaction and QTransactionByKey): numbers by value, objects as objects;
    /// `goodResult` keeps its exact `oracle_null` rule too.
    #[test]
    fn r60_continuation_and_good_result_numbers_by_value() {
        let mut good = FieldRule::new("result.goodResult", FieldRuleKind::OracleNull);
        good.ours = Some("\"\"".into());
        let r = [
            rule("result.continuation", FieldRuleKind::JsonNumbersByValue),
            good,
            rule("result.goodResult", FieldRuleKind::JsonNumbersByValue),
        ];
        let e = explain(&r, false);
        let s = |x: &str| Value::String(x.into());
        let cont = "/data/transaction/result/continuation";
        let ours = s(
            r#"{"executed":null,"pactId":"7wSC","stepHasRollback":false,"step":0,"yield":{"data":{"amount":5.0e-2,"receiver":"k:08df"}},"continuation":{"args":["k:08df","2",5.0e-2],"def":"coin.transfer-crosschain"},"stepCount":2}"#,
        );
        let oracle = s(
            r#"{"step":0,"yield":{"data":{"receiver":"k:08df","amount":0.05}},"pactId":"7wSC","executed":null,"stepCount":2,"continuation":{"def":"coin.transfer-crosschain","args":["k:08df","2",0.05]},"stepHasRollback":false}"#,
        );
        assert_eq!(e(cont, &ours, &oracle), Some(FIELD_PATH));
        assert_eq!(
            e(cont, &s(r#"{"a":1.0e-3}"#), &s(r#"{"a":0.001}"#)),
            Some(FIELD_PATH)
        );
        let gr = "/data/transaction/result/goodResult";
        assert_eq!(
            e(gr, &s(r#"{"amount":5.0e-2}"#), &s(r#"{"amount":0.05}"#)),
            Some(FIELD_PATH)
        );
        // Both goodResult rules apply: the exact oracle_null one still explains its class.
        assert_eq!(e(gr, &s("\"\""), &Value::Null), Some(FIELD_PATH));
        // Neighbours stay diffs: another amount, a key missing, a number against its text,
        // a step of another value, and another field.
        assert_eq!(e(cont, &s(r#"{"a":5.0e-2}"#), &s(r#"{"a":0.5}"#)), None);
        assert_eq!(e(cont, &s(r#"{"a":1,"b":2}"#), &s(r#"{"a":1}"#)), None);
        assert_eq!(e(cont, &s(r#"{"a":1}"#), &s(r#"{"a":"1"}"#)), None);
        assert_eq!(e(cont, &s(r#"{"step":0}"#), &s(r#"{"step":1}"#)), None);
        assert_eq!(e(gr, &s(r#"{"a":1}"#), &Value::Null), None);
        assert_eq!(
            e(
                "/data/transaction/cmd/payload/data",
                &s(r#"{"a":1.0}"#),
                &s(r#"{"a":1}"#)
            ),
            None
        );
    }

    /// Transactions-9e58b95d: the oracle's count contradicts its own complete list.
    #[test]
    fn r60_count_self_consistent_only_when_the_oracle_contradicts_its_own_list() {
        let r = [rule(
            "transactions.totalCount",
            FieldRuleKind::CountSelfConsistent,
        )];
        let conn = |n: u64, ids: &[&str], next: bool| {
            let edges: Vec<Value> = ids.iter().map(|i| json!({"node": {"hash": i}})).collect();
            json!({"data": {"transactions": {"totalCount": n, "edges": edges,
                "pageInfo": {"hasNextPage": next, "hasPreviousPage": false}}}})
        };
        let run = |a: Value, mut b: Value| {
            let hit = count_self_consistent(&r, &a, &mut b);
            (hit, b["data"]["transactions"]["totalCount"].clone())
        };
        let ids = ["g", "p", "e", "P"];
        // The class seen live: ours 4 of 4 against the oracle's 1 over the same 4 rows (the node
        // agrees with ours), where the oracle's count is below its own edge count.
        assert_eq!(
            run(conn(4, &ids, false), conn(1, &ids, false)),
            (true, json!(4))
        );
        // The oracle's count above its own edges stays a diff (ours may undercount): ours 1 of 1
        // against the oracle's 3 over the same row, and ours 0 of 0 against the oracle's 0 rows
        // with a count of 3.
        assert_eq!(
            run(conn(1, &["l"], false), conn(3, &["l"], false)),
            (false, json!(3))
        );
        assert_eq!(
            run(conn(0, &[], false), conn(3, &[], false)),
            (false, json!(3))
        );
        // Neighbours stay: a cut page on either side, other rows, ours' own count off, the
        // oracle's count matching its rows (then ours is the odd one), and another root.
        assert_eq!(
            run(conn(4, &ids, true), conn(1, &ids, false)),
            (false, json!(1))
        );
        assert_eq!(
            run(conn(4, &ids, false), conn(1, &ids, true)),
            (false, json!(1))
        );
        assert_eq!(
            run(conn(4, &ids, false), conn(1, &["g", "p", "e", "x"], false)),
            (false, json!(1))
        );
        assert_eq!(
            run(conn(5, &ids, false), conn(1, &ids, false)),
            (false, json!(1))
        );
        assert_eq!(
            run(conn(4, &ids[..3], false), conn(4, &ids[..3], false)),
            (false, json!(4))
        );
        let mut prev = conn(1, &ids, false);
        prev["data"]["transactions"]["pageInfo"]["hasPreviousPage"] = json!(true);
        assert_eq!(run(conn(4, &ids, false), prev), (false, json!(1)));
        let mut no_info = conn(1, &ids, false);
        no_info["data"]["transactions"]
            .as_object_mut()
            .unwrap()
            .remove("pageInfo");
        assert_eq!(run(conn(4, &ids, false), no_info), (false, json!(1)));
        let other = [rule(
            "transfers.totalCount",
            FieldRuleKind::CountSelfConsistent,
        )];
        let mut b = conn(1, &ids, false);
        assert!(!count_self_consistent(
            &other,
            &conn(4, &ids, false),
            &mut b
        ));
    }

    /// `isCoinbase: true` pages of one block (seen live: chain 2 height 3474957, ours 11 of 11,
    /// the oracle's count 1 over the same 11 rows; chain 0 height 3466350, 38 of 38): the rows
    /// differ in a field a per-field rule explains (`badResult` key order), so they match by
    /// identity. A different row, an identity twice, or a row without one stays a diff.
    #[test]
    fn count_self_consistent_matches_rows_by_identity() {
        let r = [rule(
            "transactions.totalCount",
            FieldRuleKind::CountSelfConsistent,
        )];
        let row = |h: &str, bad: &str| {
            json!({"node": {"hash": h, "cmd": {"meta": {"chainId": 2}},
                "result": {"badResult": bad, "block": {"height": 3474957}}}})
        };
        let conn = |n: u64, rows: Vec<Value>| {
            json!({"data": {"transactions": {"totalCount": n, "edges": rows,
                "pageInfo": {"hasNextPage": false, "hasPreviousPage": false}}}})
        };
        let ours = || {
            conn(
                3,
                vec![
                    row("ImtWNHl4", "null"),
                    row("bp0-5rbQ", r#"{"callStack":[],"type":"EvalError"}"#),
                    row("TsfyhGLX", r#"{"callStack":[],"type":"EvalError"}"#),
                ],
            )
        };
        let run = |a: Value, mut b: Value| {
            let hit = count_self_consistent(&r, &a, &mut b);
            (hit, b["data"]["transactions"]["totalCount"].clone())
        };
        // The same three rows, another order and another badResult key order: explained.
        let theirs = conn(
            1,
            vec![
                row("TsfyhGLX", r#"{"type":"EvalError","callStack":[]}"#),
                row("ImtWNHl4", "null"),
                row("bp0-5rbQ", r#"{"type":"EvalError","callStack":[]}"#),
            ],
        );
        assert_eq!(run(ours(), theirs), (true, json!(3)));
        // Near miss: one row is another tx (same count of rows): a diff.
        let other = conn(
            1,
            vec![
                row("TsfyhGLX", "x"),
                row("ImtWNHl4", "null"),
                row("OTHERxxx", "x"),
            ],
        );
        assert_eq!(run(ours(), other), (false, json!(1)));
        // Near miss: an identity twice on the oracle's side (one row lost, one copied).
        let twice = conn(
            1,
            vec![
                row("TsfyhGLX", "x"),
                row("TsfyhGLX", "y"),
                row("ImtWNHl4", "null"),
            ],
        );
        assert_eq!(run(ours(), twice), (false, json!(1)));
        // Near miss: rows without an identity (no hash) that differ: a diff.
        let bare = |b: &str| json!({"node": {"cmd": {"meta": {}}, "result": {"badResult": b}}});
        assert_eq!(
            run(conn(1, vec![bare("p")]), conn(0, vec![bare("q")])),
            (false, json!(0))
        );
        // Near miss: ours' count off its own rows.
        let mut off = ours();
        off["data"]["transactions"]["totalCount"] = json!(4);
        let theirs = conn(
            1,
            vec![
                row("TsfyhGLX", "x"),
                row("ImtWNHl4", "null"),
                row("bp0-5rbQ", "x"),
            ],
        );
        assert_eq!(run(off, theirs), (false, json!(1)));
    }

    /// `oracle_row_order` (seen live: account 6e3d0a77..., `last: 4`, two rows at one
    /// creationTime at heights 1842008 and 1841997, the oracle lists them the other way round).
    /// Explained only for the same multiset with ours newest first; `last: 1` over other rows,
    /// a row changed or extra, and ours out of its order stay diffs.
    #[test]
    fn oracle_row_order_transfers_same_rows_ours_newest_first() {
        let r = [rule("transfers", FieldRuleKind::OracleRowOrder)];
        let t = |h: u64, rk: &str, amt: &str| {
            json!({"node": {"amount": amt, "requestKey": rk,
                "creationTime": "2021-07-30T15:58:19.000Z", "block": {"height": format!("#{h}e0")}}})
        };
        let conn = |rows: Vec<Value>| json!({"data": {"transfers": {"edges": rows}}});
        let run = |a: Value, mut b: Value| (oracle_row_order(&r, &a, &mut b), b);
        let ours = || {
            conn(vec![
                t(1842054, "YM", "5"),
                t(1842008, "QZ", "150000"),
                t(1841997, "Rt", "1"),
            ])
        };
        let (hit, b) = run(
            ours(),
            conn(vec![
                t(1842054, "YM", "5"),
                t(1841997, "Rt", "1"),
                t(1842008, "QZ", "150000"),
            ]),
        );
        assert!(hit);
        assert_eq!(b, ours());
        // Near miss, `last: 1`: other rows in the two windows.
        let one = |h, rk: &str, amt: &str| conn(vec![t(h, rk, amt)]);
        assert!(!run(one(1841997, "Rt", "1"), one(1842008, "QZ", "150000")).0);
        // Near miss: a row changed (amount) besides the order.
        assert!(
            !run(
                ours(),
                conn(vec![
                    t(1842054, "YM", "5"),
                    t(1841997, "Rt", "2"),
                    t(1842008, "QZ", "150000")
                ])
            )
            .0
        );
        // Near miss: a row extra on the oracle's side (and one missing).
        assert!(
            !run(
                ours(),
                conn(vec![
                    t(1842054, "YM", "5"),
                    t(1841997, "Rt", "1"),
                    t(1841990, "XX", "1")
                ])
            )
            .0
        );
        // Near miss: ours out of its own order (oldest first) against the oracle's.
        let asc = conn(vec![
            t(1841997, "Rt", "1"),
            t(1842008, "QZ", "150000"),
            t(1842054, "YM", "5"),
        ]);
        assert!(!run(asc, ours()).0);
        // Near miss: no height selected, so ours' order cannot be checked.
        let bare = |rk: &str| json!({"node": {"requestKey": rk}});
        assert!(
            !run(
                conn(vec![bare("a"), bare("b")]),
                conn(vec![bare("b"), bare("a")])
            )
            .0
        );
    }

    /// Review probe (finding 1): `block_dupes` reads blocks only on a block root. Ours
    /// lists one TRANSFER event at (chain 1, height 50), the oracle two equal copies: on an
    /// event root nothing is dropped (ours missing one of two identical events stays a
    /// diff); the same shape on `blocksFromHeight` is a block copy for the node to settle.
    #[test]
    fn block_dupes_only_on_block_roots() {
        let e = json!({"node": {"chainId": 1, "height": 50, "name": "TRANSFER", "parameters": "[\"a\",\"b\",1]"}});
        let ours = json!({"edges": [e.clone()]});
        let oracle = json!({"edges": [e.clone(), e]});
        for root in [
            "events",
            "transfers",
            "transactions",
            "transactionsByPublicKey",
            "x",
        ] {
            assert!(block_dupes(root, &ours, &oracle).is_empty(), "{root}");
        }
        let b = json!({"node": {"chainId": 1, "height": 50}});
        let (ours, oracle) = (
            json!({"edges": [b.clone()]}),
            json!({"edges": [b.clone(), b]}),
        );
        for root in BLOCK_ROOTS {
            assert_eq!(
                block_dupes(root, &ours, &oracle),
                vec![BlockDupe {
                    chain: 1,
                    height: 50,
                    drop: vec![1],
                    ours_hash: None
                }],
                "{root}"
            );
        }
    }

    /// `oracle_row_order` on NFT holdings: ours in key order (token hash then chain within a
    /// ledger), the oracle's the same rows in another order.
    #[test]
    fn oracle_row_order_nft_holdings_in_key_order_only() {
        let r = [rule(
            "nonFungibleAccount.nonFungibleTokenBalances",
            FieldRuleKind::OracleRowOrder,
        )];
        let row = |t: &str, v: &str| json!({"tokenId": t, "chainId": "8", "balance": "#1e0", "version": v});
        let hash = |t: &str| kdx_types::hash::blake2b_128(t.as_bytes());
        let mut toks: Vec<String> = (0..6).map(|i| format!("t:tok{i}")).collect();
        toks.sort_by_key(|t| hash(t));
        let list = |rows: Vec<Value>| json!({"data": {"nonFungibleAccount": {"nonFungibleTokenBalances": rows}}});
        let ours: Vec<Value> = toks.iter().map(|t| row(t, "v2")).collect();
        let mut theirs = ours.clone();
        theirs.reverse();
        let run = |a: Value, mut b: Value| (oracle_row_order(&r, &a, &mut b), b);
        let (hit, b) = run(list(ours.clone()), list(theirs.clone()));
        assert!(hit);
        assert_eq!(b, list(ours.clone()));
        // Two ledgers, each one run in key order: explained.
        let mut two = vec![row(&toks[1], "v1"), row(&toks[4], "v1")];
        two.extend([0, 2, 3, 5].iter().map(|i| row(&toks[*i], "v2")));
        let mut two_b = two.clone();
        two_b.rotate_left(3);
        assert!(run(list(two.clone()), list(two_b)).0);
        // Near miss: ours not in key order (a version split in two runs).
        let mut split = two.clone();
        split.swap(0, 5);
        let mut split_b = split.clone();
        split_b.reverse();
        assert!(!run(list(split), list(split_b)).0);
        // Near miss: ours out of key order without `version` (three runs).
        let bare: Vec<Value> = [5, 4, 3, 2, 1, 0]
            .iter()
            .map(|i| json!({"tokenId": toks[*i], "chainId": "8"}))
            .collect();
        let mut bare_b = bare.clone();
        bare_b.reverse();
        assert!(!run(list(bare), list(bare_b)).0);
        // One ledger, no `version`, ours rotated `[t1, t2, t0]` against the oracle's
        // `[t0, t1, t2]`: two ascending runs read as one run per ledger (the ledger boundary is
        // invisible without `version`), so this is accepted; ours' order is not client-visible.
        let nv = |i: usize| json!({"tokenId": toks[i], "chainId": "8"});
        let rotated = list(vec![nv(1), nv(2), nv(0)]);
        let sorted = list(vec![nv(0), nv(1), nv(2)]);
        let (hit, b) = run(rotated.clone(), sorted.clone());
        assert!(hit);
        assert_eq!(b, rotated);
        // Three runs without `version` are never ours' order.
        let three = list(vec![nv(2), nv(1), nv(0)]);
        let (hit, b) = run(three, sorted.clone());
        assert!(!hit);
        assert_eq!(b, sorted);
        // Without `version`, one ascending run is still ours' order: explained.
        assert!(run(sorted, list(vec![nv(2), nv(0), nv(1)])).0);
        // Near miss: a row missing on the oracle's side.
        assert!(!run(list(ours.clone()), list(theirs[1..].to_vec())).0);
        // Near miss: a balance changed.
        let mut changed = theirs.clone();
        changed[0]["balance"] = json!("#2e0");
        assert!(!run(list(ours), list(changed)).0);
    }

    /// Amendment 1: `signers.clist.args` numbers by value (node = ours 2/2:
    /// `1e-06`, `1.0`; the oracle `0.000001`, `1`).
    #[test]
    fn r60_clist_args_numbers_by_value() {
        let r = [rule(
            "signers.clist.args",
            FieldRuleKind::JsonNumbersByValue,
        )];
        let e = explain(&r, false);
        let p = "/data/transaction/cmd/signers/0/clist/0/args";
        let s = |x: &str| Value::String(x.into());
        assert_eq!(
            e(
                p,
                &s(r#"["k:e4f0","k:b51e",1e-06]"#),
                &s(r#"["k:e4f0","k:b51e",0.000001]"#)
            ),
            Some(FIELD_PATH)
        );
        assert_eq!(
            e(
                p,
                &s(r#"["cyberfly-account-gas",{"int":1},1.0]"#),
                &s(r#"["cyberfly-account-gas",{"int":1},1]"#)
            ),
            Some(FIELD_PATH)
        );
        // Neighbours stay: another amount, a number against its text, another account, an
        // extra argument, and another field.
        assert_eq!(e(p, &s(r#"["k:a",1e-06]"#), &s(r#"["k:a",0.00001]"#)), None);
        assert_eq!(e(p, &s(r#"["k:a",1.0]"#), &s(r#"["k:a","1"]"#)), None);
        assert_eq!(e(p, &s(r#"["k:a",1.0]"#), &s(r#"["k:b",1]"#)), None);
        assert_eq!(e(p, &s(r#"["k:a",1.0]"#), &s(r#"["k:a",1,2]"#)), None);
        let other = "/data/transaction/cmd/signers/0/clist/0/name";
        assert_eq!(e(other, &s("[1.0]"), &s("[1]")), None);
    }

    /// M2: an exponent past MAX_DECIMAL_EXP, or an f64 under- or overflow, never meets
    /// another value at f64 precision: not by the f64-rounded rule, not by the float fields'
    /// tolerance, and reading it never allocates by its exponent.
    #[test]
    fn m2_out_of_range_numbers_never_match_at_f64() {
        let r = [rule("transfers.amount", FieldRuleKind::OracleF64Rounded)];
        let e = explain(&r, false);
        let p = "/data/transfers/edges/0/node/amount";
        let s = |x: &str| Value::String(x.into());
        // Ours past the cap or below f64 against the oracle's 0 or a neighbour: refused.
        assert_eq!(e(p, &s("1e-999999999999"), &s("0")), None);
        assert_eq!(e(p, &s("1.5e-999999999999"), &s("1e-999999999998")), None);
        assert_eq!(e(p, &s("1.5e-400"), &s("2e-400")), None);
        assert_eq!(e(p, &s("1.5e400"), &s("2e400")), None);
        assert_eq!(e(p, &s("1.5e999999999999"), &s("2e999999999999")), None);
        // Float fields: the tolerance never applies to such a number.
        let f = explain(&[], false);
        let fee = "/data/transaction/cmd/meta/gasPrice";
        let n = |t: &str| serde_json::from_str::<Value>(t).unwrap();
        for (a, b) in [
            ("1e-999999999999", "0"),
            ("1e999999999999", "1e999999999998"),
            ("1e400", "2e400"),
            ("1e-400", "0"),
        ] {
            assert_eq!(num_f64(&n(a)), None, "{a}");
            assert_eq!(f(fee, &n(a), &n(b)), None, "{a} vs {b}");
            assert_eq!(f(fee, &s(a), &s(b)), None, "{a} vs {b}");
        }
        // A canonical form with an exponent past the cap is not a decimal value.
        assert_eq!(decimal_value(&s("#1e999999999999")), None);
        assert_eq!(decimal_value(&s("#x1e5")), None);
        assert_eq!(decimal_value(&s("#15e-1")), Some((false, "15".into(), -1)));
        // In range, finite: unchanged.
        assert_eq!(num_f64(&n("1.5")), Some(1.5));
        assert_eq!(num_f64(&s("#15e-1")), Some(1.5));
    }

    /// Amendment 2: `transfers.amount`, the oracle's f64-rounded string against
    /// ours, the exact Pact decimal.
    #[test]
    fn r60_transfer_amount_f64_rounded_only() {
        let r = [rule("transfers.amount", FieldRuleKind::OracleF64Rounded)];
        let e = explain(&r, false);
        let p = "/data/transfers/edges/0/node/amount";
        let s = |x: &str| Value::String(x.into());
        // The ruled class: same f64, ours the longer exact decimal.
        assert_eq!(
            e(p, &s("123456789.123456789012"), &s("123456789.12345679")),
            Some(FIELD_PATH)
        );
        assert_eq!(
            e(p, &s("540796.439262685228"), &s("540796.4392626852")),
            Some(FIELD_PATH)
        );
        // Equal values in another text form (trailing zeros) are a format diff, not rounding.
        assert_eq!(e(p, &s("1.0"), &s("1")), None);
        assert_eq!(e(p, &s("1"), &s("1.0")), None);
        assert_eq!(e(p, &s("2.50"), &s("2.5")), None);
        assert_eq!(e(p, &s("2.5"), &s("2.50")), None);
        // A real 1-unit-in-the-last-place difference on a small amount stays a diff.
        assert_eq!(e(p, &s("1.000000000001"), &s("1.000000000002")), None);
        assert_eq!(e(p, &s("0.000001"), &s("0.000002")), None);
        // A difference above f64 precision, the oracle with more digits than ours, a
        // non-numeric string, a number against a string, and another field stay diffs.
        assert_eq!(
            e(p, &s("123456789.123456789012"), &s("123456789.1234566")),
            None
        );
        assert_eq!(
            e(p, &s("123456789.12345679"), &s("123456789.123456789012")),
            None
        );
        assert_eq!(e(p, &s("1.5x"), &s("1.5")), None);
        assert_eq!(e(p, &s("NaN"), &s("NaN ")), None);
        assert_eq!(
            e(p, &s("123456789.123456789012"), &json!(123456789.12345679)),
            None
        );
        let other = "/data/transfers/edges/0/node/creationTime";
        assert_eq!(
            e(
                other,
                &s("123456789.123456789012"),
                &s("123456789.12345679")
            ),
            None
        );
    }

    /// The creationTime-fraction rule: ours is the oracle's `creationTime` rounded half to even to
    /// whole seconds, and only then.
    #[test]
    fn h9_creation_time_is_the_oracles_rounded_half_to_even() {
        let r = FieldRule::new(
            "transfers.creationTime",
            FieldRuleKind::CreationTimeHalfEven,
        );
        let t = |s: &str| Value::String(format!("2024-01-01T13:30:{s}Z"));
        let ok = |ours: &str, oracle: &str| rule_explains(&r, &t(ours), &t(oracle), false);
        // .290 against ours .000 (or no fraction): explained.
        assert_eq!(ok("15.000", "15.290"), Some(H9_PATH));
        assert_eq!(ok("15", "15.290"), Some(H9_PATH));
        // .500 on an even second rounds down; on an odd second, up.
        assert_eq!(ok("14.000", "14.500"), Some(H9_PATH));
        assert_eq!(ok("15.000", "14.500"), None);
        assert_eq!(ok("16.000", "15.500"), Some(H9_PATH));
        assert_eq!(ok("15.000", "15.500"), None);
        // Past the half: up, across the minute; digits past the ninth count.
        assert_eq!(ok("16.000", "15.7"), Some(H9_PATH));
        assert_eq!(ok("15.000", "14.5000000001"), Some(H9_PATH));
        assert_eq!(ok("14.000", "14.5000000001"), None);
        assert_eq!(
            rule_explains(
                &r,
                &json!("2025-01-01T00:00:00.000Z"),
                &json!("2024-12-31T23:59:59.700Z"),
                false
            ),
            Some(H9_PATH)
        );
        // A whole-second difference, with or without the oracle's fraction: a diff.
        assert_eq!(ok("16.000", "15.290"), None);
        assert_eq!(ok("16.000", "15.000"), None);
        // A fraction on our side: a diff.
        assert_eq!(ok("15.100", "15.290"), None);
        // Not times: a diff.
        assert_eq!(rule_explains(&r, &json!("x"), &json!("y"), false), None);
    }

    /// The bound: on an uncut page of ours, the oracle's count
    /// below ours takes ours only when ours' count equals ours' own edge count. Ours' 8 for 4
    /// rows stays a diff; 4 for 4 is taken; a cut page of ours keeps the ruled cost.
    #[test]
    fn oracle_counts_heights_needs_ours_self_consistent_on_an_uncut_page() {
        let rules = [FieldRule::new(
            "transactions.totalCount",
            FieldRuleKind::OracleCountsHeights,
        )];
        let edges = |n: usize| {
            (0..n)
                .map(|i| json!({"node": {"i": i}}))
                .collect::<Vec<_>>()
        };
        let conn = |count: u64, rows: Option<usize>, next: bool| {
            let mut c = json!({"totalCount": count,
                "pageInfo": {"hasNextPage": next, "hasPreviousPage": false}});
            if let Some(n) = rows {
                c["edges"] = Value::Array(edges(n));
            }
            json!({"data": {"transactions": c}})
        };
        let take = |a: Value, mut b: Value| oracle_counts_heights(&rules, &a, &mut b);
        // Ours double-counts: 8 for its 4 rows, both pages whole.
        assert!(take(conn(8, Some(4), false), conn(1, Some(4), false)).is_empty());
        // The oracle's page cut, ours whole: ours' own count is still checked.
        assert!(take(conn(8, Some(4), false), conn(1, Some(2), true)).is_empty());
        // Ours whole but no edges selected: nothing to check against, nothing taken.
        assert!(take(conn(4, None, false), conn(1, None, false)).is_empty());
        // The neighbour: ours 4 for 4, the oracle's 1 (it counts heights) is taken.
        assert_eq!(
            take(conn(4, Some(4), false), conn(1, Some(4), false)),
            vec![(4, 1)]
        );
        // Ours' page cut: its count cannot be checked by its edges (the ruled cost).
        assert_eq!(
            take(conn(8, Some(4), true), conn(1, Some(4), true)),
            vec![(8, 1)]
        );
    }

    /// The Q marker needs ours' list non-empty, and the oracle's kept rows
    /// keep the oracle's own order (a difference in chain-row order still shows).
    #[test]
    fn missing_chain_rows_needs_ours_non_empty_and_keeps_the_oracles_order() {
        let row = |c: &str| json!({"chainId": c, "balance": "1"});
        let acct = |rows: Vec<Value>| json!({"data": {"fungibleAccount": {"chainAccounts": rows}}});
        // Ours holds no chain row at all: no marker, the oracle's list is left whole.
        let a = acct(vec![]);
        let mut b = acct(vec![row("0"), row("1")]);
        assert!(missing_chain_rows(&a, &mut b).is_empty());
        assert_eq!(b, acct(vec![row("0"), row("1")]));
        // Ours [2, 0], the oracle [0, 1, 2]: the marker names 1, and the oracle keeps [0, 2].
        let a = acct(vec![row("2"), row("0")]);
        let mut b = acct(vec![row("0"), row("1"), row("2")]);
        let m = missing_chain_rows(&a, &mut b);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0].0, "/data/fungibleAccount/chainAccounts");
        assert_eq!(b, acct(vec![row("0"), row("2")]));
        assert_ne!(a, b, "the order difference still shows");
        // The neighbour: ours [0, 2] in the oracle's order compares equal after the marker.
        let a = acct(vec![row("0"), row("2")]);
        let mut b = acct(vec![row("0"), row("1"), row("2")]);
        assert_eq!(missing_chain_rows(&a, &mut b).len(), 1);
        assert_eq!(a, b);
    }

    /// On the non-fungible path an empty list of ours is the marker
    /// too (a holder on one chain that ours misses); on the fungible path it stays a diff.
    #[test]
    fn e2_q_the_non_fungible_chain_accounts_path() {
        let row = |c: &str| json!({"id": format!("x{c}"), "chainId": c, "accountName": "k:a"});
        let nft =
            |rows: Vec<Value>| json!({"data": {"nonFungibleAccount": {"chainAccounts": rows}}});
        let a = nft(vec![]);
        let mut b = nft(vec![row("8")]);
        let m = missing_chain_rows(&a, &mut b);
        assert_eq!(m.len(), 1, "{m:?}");
        assert_eq!(m[0].0, "/data/nonFungibleAccount/chainAccounts");
        assert_eq!(m[0].1, vec![json!(["8", null])]);
        assert_eq!(a, b);
        // Ours [0], the oracle [0, 8]: the marker as on the fungible path.
        let a = nft(vec![row("0")]);
        let mut b = nft(vec![row("0"), row("8")]);
        assert_eq!(missing_chain_rows(&a, &mut b).len(), 1);
        assert_eq!(a, b);
        // A row only ours holds stays a diff.
        let a = nft(vec![row("1")]);
        let mut b = nft(vec![row("0"), row("8")]);
        assert!(missing_chain_rows(&a, &mut b).is_empty());
        // The fungible path keeps: ours empty is no marker.
        let fa = |rows: Vec<Value>| json!({"data": {"fungibleAccount": {"chainAccounts": rows}}});
        let mut b = fa(vec![row("8")]);
        assert!(missing_chain_rows(&fa(vec![]), &mut b).is_empty());
    }
}

#[cfg(test)]
mod same_by_value_cap_tests {
    use super::same_by_value;
    use serde_json::json;

    /// Past the exponent cap two numbers have no decimal value; they must not match.
    #[test]
    fn numbers_past_the_exponent_cap_never_match() {
        let a: serde_json::Value = serde_json::from_str("[1e1001]").unwrap();
        let b: serde_json::Value = serde_json::from_str("[2e1001]").unwrap();
        assert!(!same_by_value(&a, &b));
        assert!(!same_by_value(&a, &a.clone()));
        assert!(same_by_value(
            &json!([1.0, {"x": 100}]),
            &serde_json::from_str("[1, {\"x\": 1e2}]").unwrap()
        ));
    }
}
