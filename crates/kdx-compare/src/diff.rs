//! Structural JSON diff (spec section 7.3) and paginated fetch.

use std::collections::BTreeSet;

use serde_json::Value;

use crate::normalize::{iso_eq_coarse, number_f64, parse_iso, RouteKind, FLOAT_KEYS};
pub use crate::report::{DiffEntry, DiffKind};
use crate::target::{HttpCapture, Target};

/// At most this many entries per diff.
pub const MAX_ENTRIES: usize = 50;
const FLOAT_REL_EPS: f64 = 1e-12;
/// `/stats.transactionCount` is a Postgres estimate in chainweb-data.
const STATS_COUNT_TOLERANCE: f64 = 0.01;
/// `/stats.coinsInCirculation`: both sides compute the supply at their own height and time.
const STATS_SUPPLY_TOLERANCE: f64 = 1e-6;
/// Path used to report a `/stats` supply difference that is inside the tolerance.
pub const STATS_SUPPLY_PATH: &str = "/coinsInCirculation~tolerance";
/// `/coins`: a text decimal that both sides compute at their own tip (same tolerance).
const COINS_SUPPLY_TOLERANCE: f64 = 1e-6;
/// Path used to report a `/coins` difference inside the tolerance (allowlisted as
/// `coins-supply-tolerance`, so the hit is visible); a bigger one stays a root diff.
pub const COINS_SUPPLY_PATH: &str = "/~coins-supply-tolerance";
/// Path used to report a `/stats` count difference that is inside the tolerance (allowlisted
/// as `stats-estimate`, so the hit is visible in the summary).
pub const STATS_ESTIMATE_PATH: &str = "/transactionCount~estimate";

/// Diff of two (normalised) values. Objects compare as maps, arrays positionally.
pub fn diff(a: &Value, b: &Value) -> Vec<DiffEntry> {
    let mut out = Vec::new();
    walk(a, b, &mut String::new(), None, &mut out, &mut None);
    out
}

/// A normaliser consulted at each differing leaf (path, A value, B value): the id of the rule
/// that explains the difference, or `None` when it stays a diff.
pub type Explain<'a> = &'a dyn Fn(&str, &Value, &Value) -> Option<&'static str>;

struct Hook<'a> {
    explain: Explain<'a>,
    hits: BTreeSet<&'static str>,
}

/// [`diff`] with a normaliser: a leaf difference that `explain` accepts is left out (it does
/// not use up [`MAX_ENTRIES`]); returns the remaining entries and the ids of the rules that
/// fired.
pub fn diff_explained(
    a: &Value,
    b: &Value,
    explain: Explain<'_>,
) -> (Vec<DiffEntry>, BTreeSet<&'static str>) {
    let mut out = Vec::new();
    let mut hook = Some(Hook {
        explain,
        hits: BTreeSet::new(),
    });
    walk(a, b, &mut String::new(), None, &mut out, &mut hook);
    (out, hook.map(|h| h.hits).unwrap_or_default())
}

/// `diff` plus route rules that need both sides (the `/stats` tolerances).
pub fn diff_route(route: &RouteKind, a: &Value, b: &Value) -> Vec<DiffEntry> {
    if *route == RouteKind::Coins {
        if let (Some(x), Some(y)) = (num_or_text_f64(a), num_or_text_f64(b)) {
            if x != y && (x - y).abs() <= COINS_SUPPLY_TOLERANCE * x.abs().max(y.abs()) {
                return vec![DiffEntry {
                    path: COINS_SUPPLY_PATH.into(),
                    kind: DiffKind::Changed,
                    a: Some(a.clone()),
                    b: Some(b.clone()),
                }];
            }
        }
    }
    if *route == RouteKind::Stats {
        let (mut a2, mut b2) = (a.clone(), b.clone());
        let mut extra = Vec::new();
        for (key, tol, path) in [
            (
                "transactionCount",
                STATS_COUNT_TOLERANCE,
                STATS_ESTIMATE_PATH,
            ),
            (
                "coinsInCirculation",
                STATS_SUPPLY_TOLERANCE,
                STATS_SUPPLY_PATH,
            ),
        ] {
            let x = a.get(key).and_then(num_or_text_f64);
            let y = b.get(key).and_then(num_or_text_f64);
            if let (Some(x), Some(y)) = (x, y) {
                if x != y && (x - y).abs() <= tol * x.abs().max(y.abs()) {
                    for v in [&mut a2, &mut b2] {
                        if let Some(m) = v.as_object_mut() {
                            m.remove(key);
                        }
                    }
                    extra.push(DiffEntry {
                        path: path.into(),
                        kind: DiffKind::Changed,
                        a: a.get(key).cloned(),
                        b: b.get(key).cloned(),
                    });
                }
            }
        }
        let mut d = diff(&a2, &b2);
        if !extra.is_empty() {
            d.splice(0..0, extra);
            d.truncate(MAX_ENTRIES);
        }
        return d;
    }
    diff(a, b)
}

/// A number, or a decimal written as text (`/coins`), as f64.
pub(crate) fn num_or_text_f64(v: &Value) -> Option<f64> {
    match v {
        Value::String(s) => s.parse().ok(),
        _ => number_f64(v),
    }
}

/// Items `/txs/recent` returns on each side.
pub const RECENT_ITEMS: usize = 10;

/// `/txs/recent` (both sides normalised): each side has exactly 10 items and is height
/// descending; items present on both sides (by `requestKey`) are diffed. Items on one side
/// only are skew (the two sides read slightly different tips), reported as the second value
/// rather than as diffs.
pub fn recent_diff(a: &Value, b: &Value) -> (Vec<DiffEntry>, bool) {
    let (Some(xa), Some(xb)) = (a.as_array(), b.as_array()) else {
        return (diff(a, b), false);
    };
    let mut out = Vec::new();
    for (side, xs) in [("a", xa), ("b", xb)] {
        if xs.len() != RECENT_ITEMS {
            push(
                &mut out,
                &format!("/@count-{side}"),
                DiffKind::Changed,
                Some(&Value::from(xs.len())),
                Some(&Value::from(RECENT_ITEMS)),
            );
        }
        let heights: Vec<Option<u64>> = xs
            .iter()
            .map(|x| x.get("height").and_then(Value::as_u64))
            .collect();
        let ordered =
            heights.iter().all(Option::is_some) && heights.windows(2).all(|w| w[0] >= w[1]);
        if !ordered {
            push(
                &mut out,
                &format!("/@order-{side}"),
                DiffKind::Changed,
                xs.first(),
                None,
            );
        }
    }
    let key = |v: &Value| {
        v.get("requestKey")
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    let by_b: std::collections::HashMap<String, &Value> =
        xb.iter().filter_map(|v| Some((key(v)?, v))).collect();
    let mut overlap = 0;
    let mut skew = false;
    for va in xa {
        match key(va).and_then(|k| by_b.get(&k).map(|vb| (k, *vb))) {
            Some((k, vb)) => {
                overlap += 1;
                for mut e in diff(va, vb) {
                    e.path = format!("/{k}{}", if e.path == "/" { "" } else { &e.path });
                    if out.len() < MAX_ENTRIES {
                        out.push(e);
                    }
                }
            }
            None => skew = true,
        }
    }
    if overlap < xb.len() {
        skew = true;
    }
    (out, skew)
}

fn escape(k: &str) -> String {
    k.replace('~', "~0").replace('/', "~1")
}

fn kind_of(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

fn push(
    out: &mut Vec<DiffEntry>,
    path: &str,
    kind: DiffKind,
    a: Option<&Value>,
    b: Option<&Value>,
) {
    if out.len() < MAX_ENTRIES {
        out.push(DiffEntry {
            path: if path.is_empty() {
                "/".into()
            } else {
                path.to_string()
            },
            kind,
            a: a.cloned(),
            b: b.cloned(),
        });
    }
}

/// A changed leaf: left out when the hook explains it.
fn leaf(
    out: &mut Vec<DiffEntry>,
    path: &str,
    kind: DiffKind,
    a: &Value,
    b: &Value,
    hook: &mut Option<Hook<'_>>,
) {
    if let Some(h) = hook {
        if let Some(id) = (h.explain)(path, a, b) {
            h.hits.insert(id);
            return;
        }
    }
    push(out, path, kind, Some(a), Some(b));
}

fn walk(
    a: &Value,
    b: &Value,
    path: &mut String,
    key: Option<&str>,
    out: &mut Vec<DiffEntry>,
    hook: &mut Option<Hook<'_>>,
) {
    if out.len() >= MAX_ENTRIES {
        return;
    }
    match (a, b) {
        (Value::Object(ma), Value::Object(mb)) => {
            for (k, va) in ma {
                let len = path.len();
                path.push('/');
                path.push_str(&escape(k));
                match mb.get(k) {
                    Some(vb) => walk(va, vb, path, Some(k), out, hook),
                    None => push(out, path, DiffKind::Extra, Some(va), None),
                }
                path.truncate(len);
            }
            for (k, vb) in mb {
                if !ma.contains_key(k) {
                    let p = format!("{path}/{}", escape(k));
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
                    (Some(va), Some(vb)) => walk(va, vb, path, None, out, hook),
                    (Some(va), None) => push(out, path, DiffKind::Extra, Some(va), None),
                    (None, Some(vb)) => push(out, path, DiffKind::Missing, None, Some(vb)),
                    (None, None) => {}
                }
                path.truncate(len);
            }
        }
        (Value::Number(na), Value::Number(nb)) => {
            // Same decimal value in another text form (a signed cmd can carry
            // `9.990000000000` where chainweb-data and compat print `9.99`).
            if na.to_string() == nb.to_string()
                || decimal_canon(&na.to_string())
                    .is_some_and(|c| Some(c) == decimal_canon(&nb.to_string()))
            {
                return;
            }
            if key.is_some_and(|k| FLOAT_KEYS.contains(&k)) {
                if let (Some(x), Some(y)) = (number_f64(a), number_f64(b)) {
                    if x == y || (x - y).abs() <= FLOAT_REL_EPS * x.abs().max(y.abs()) {
                        return;
                    }
                }
            }
            leaf(out, path, DiffKind::Changed, a, b, hook);
        }
        (Value::String(sa), Value::String(sb)) => {
            if sa == sb {
                return;
            }
            if let (Some(ta), Some(tb)) = (parse_iso(sa), parse_iso(sb)) {
                if iso_eq_coarse(&ta, &tb) {
                    return;
                }
            }
            leaf(out, path, DiffKind::Changed, a, b, hook);
        }
        _ if a == b => {}
        _ if kind_of(a) == kind_of(b) => leaf(out, path, DiffKind::Changed, a, b, hook),
        _ => leaf(out, path, DiffKind::Type, a, b, hook),
    }
}

/// Result of following `Chainweb-Next` pages.
pub struct Paged {
    /// Captures in page order (the first one carries the status compared).
    pub pages: Vec<HttpCapture>,
    /// Concatenated items (the first body as is if it is not an array).
    pub items: Value,
    /// Stopped at the follow depth while a `Chainweb-Next` token was still pending.
    pub truncated: bool,
    /// Rows dropped because a page started with the previous page's last row.
    pub boundary_dups: u32,
}

/// JSON path of the visible allowlist hit for rows repeated across a page boundary.
pub const PAGE_DUP_PATH: &str = "/~page-dup";

/// chainweb-data can start a `Chainweb-Next` page with the last row of the previous page.
/// Such a row is dropped (counted in `boundary_dups`) unless it is a transfer to oneself,
/// which chainweb-data legitimately lists twice.
fn repeats_boundary(all: &[Value], first: Option<&Value>) -> bool {
    let (Some(last), Some(first)) = (all.last(), first) else {
        return false;
    };
    let self_transfer =
        first.get("fromAccount").is_some() && first.get("fromAccount") == first.get("toAccount");
    last == first && !self_transfer
}

/// Strict JSON equality for the node checks that must show ours correct, with none of the
/// differ's leniency: numbers equal by exact decimal value ([`decimal_canon`]: `1.0` is `1`
/// and `1e2` is `100`, never through f64), strings byte for byte (no ISO-time matching at
/// the coarser fraction, no numeric reading of a decimal string: `"1.0"` is not `"1.00"`),
/// booleans and null by value, arrays position by position, objects on the same key set with
/// each value compared the same way (no float-key tolerance).
pub fn json_exact_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => {
            let (ta, tb) = (na.to_string(), nb.to_string());
            ta == tb || decimal_canon(&ta).is_some_and(|c| Some(c) == decimal_canon(&tb))
        }
        (Value::Array(xa), Value::Array(xb)) => {
            xa.len() == xb.len() && xa.iter().zip(xb).all(|(x, y)| json_exact_eq(x, y))
        }
        (Value::Object(ma), Value::Object(mb)) => {
            ma.len() == mb.len()
                && ma
                    .iter()
                    .all(|(k, x)| mb.get(k).is_some_and(|y| json_exact_eq(x, y)))
        }
        (Value::String(_), Value::String(_))
        | (Value::Bool(_), Value::Bool(_))
        | (Value::Null, Value::Null) => a == b,
        _ => false,
    }
}

/// The largest canonical exponent, either sign, a decimal may have to be canonical
/// ([`decimal_canon`]). Kadena amounts have at most a few dozen digits; a larger exponent from
/// either side (`1e999999999999`) is not canonical, so it never compares equal to a different
/// value and never sizes an allocation (writing it out in full would take |exponent| bytes).
pub const MAX_DECIMAL_EXP: i64 = 1000;

/// A JSON number's exact decimal value as `(negative, significant digits, exponent)`, so
/// `9.99`, `9.990` and `999e-2` compare equal. `None` for anything that is not a number, and
/// for a nonzero number whose canonical exponent is past [`MAX_DECIMAL_EXP`] either way
/// (checked arithmetic first: a wrapped exponent would make `10e9223372036854775807` equal
/// `1e-9223372036854775808`), so such a value never compares equal to a different one. Zero is
/// zero at any exponent.
pub fn decimal_canon(t: &str) -> Option<(bool, String, i64)> {
    let (neg, t) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t),
    };
    let (mant, exp) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], t[i + 1..].parse::<i64>().ok()?),
        None => (t, 0),
    };
    let (int, frac) = mant.split_once('.').unwrap_or((mant, ""));
    if int.is_empty() || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let all = format!("{int}{frac}");
    let digits = all.trim_start_matches('0');
    let trimmed = digits.trim_end_matches('0');
    if trimmed.is_empty() {
        return Some((false, String::new(), 0));
    }
    let exp = exp
        .checked_sub(i64::try_from(frac.len()).ok()?)?
        .checked_add(i64::try_from(digits.len() - trimmed.len()).ok()?)?;
    if !(-MAX_DECIMAL_EXP..=MAX_DECIMAL_EXP).contains(&exp) {
        return None;
    }
    Some((neg, trimmed.to_string(), exp))
}

/// An amount's exact decimal value, from a JSON number (its text, kept exactly
/// under `arbitrary_precision`), a decimal string, or Pact's `{"decimal": …}` / `{"int": …}`
/// object. Never through floats; trailing zeros are ignored by [`decimal_canon`]. `None` for
/// anything else (fail closed).
pub fn exact_decimal(v: &Value) -> Option<(bool, String, i64)> {
    match v {
        Value::Number(n) => decimal_canon(&n.to_string()),
        Value::String(s) => decimal_canon(s),
        Value::Object(m) if m.len() == 1 => m
            .get("decimal")
            .or_else(|| m.get("int"))
            .filter(|x| !x.is_object())
            .and_then(exact_decimal),
        _ => None,
    }
}

/// Two amounts are equal when they are equal as exact decimals (ours "14988",
/// the oracle's "14988.000000000000", the node's `{"decimal":"14988.000000000000"}`).
pub fn same_exact_decimal(a: &Value, b: &Value) -> bool {
    matches!((exact_decimal(a), exact_decimal(b)), (Some(x), Some(y)) if x == y)
}

/// The amount fields the harness compares by exact decimal value.
pub fn is_amount_key(k: &str) -> bool {
    matches!(k, "amount" | "balance" | "totalBalance")
}

/// An amount as plain decimal text without trailing zeros (`"14988"` for
/// `"14988.000000000000"`, `1.5` for `1.50`); `None` when it is not an exact decimal.
pub fn exact_decimal_text(v: &Value) -> Option<String> {
    let (neg, digits, exp) = exact_decimal(v)?;
    if digits.is_empty() {
        return Some("0".into());
    }
    let sign = if neg { "-" } else { "" };
    // `exact_decimal` keeps the exponent within MAX_DECIMAL_EXP; checked again here, so the
    // zeros written out never exceed it whatever the caller.
    if !(-MAX_DECIMAL_EXP..=MAX_DECIMAL_EXP).contains(&exp) {
        return None;
    }
    if exp >= 0 {
        let zeros = usize::try_from(exp).ok()?;
        return Some(format!("{sign}{digits}{}", "0".repeat(zeros)));
    }
    let point = i64::try_from(digits.len()).ok()?.checked_add(exp)?;
    Some(if point > 0 {
        let (i, f) = digits.split_at(usize::try_from(point).ok()?);
        format!("{sign}{i}.{f}")
    } else {
        let zeros = usize::try_from(point.checked_neg()?).ok()?;
        format!("{sign}0.{}{digits}", "0".repeat(zeros))
    })
}

/// A decimal text's f64 value for the comparisons that allow one f64 rounding, only when the
/// text is canonical ([`decimal_canon`]: an exponent past [`MAX_DECIMAL_EXP`] is not) and the
/// f64 is finite and nonzero exactly when the decimal is. `None` otherwise, so an overflow to
/// infinity or an underflow to zero never makes two different values compare equal
/// (`1e-400` is not `0`, `1e400` is not `2e400`).
pub fn canonical_f64(t: &str) -> Option<f64> {
    let (_, digits, _) = decimal_canon(t)?;
    let f = t.parse::<f64>().ok()?;
    (f.is_finite() && (f == 0.0) == digits.is_empty()).then_some(f)
}

/// JSON path of the visible allowlist hit for [`cut_to_common_depth`].
pub const PAGE_CUT_PATH: &str = "/~page-cut";

/// chainweb-data serves pages shorter than `limit` that still carry a next token (its page
/// size is `limit` times a throttling factor). After following the same number of pages one
/// side then holds fewer rows only because it was cut, not because rows are missing. A
/// `truncated` side reached its last height only partly (a height can continue on the next
/// page, and the rows of one height come in no fixed order on chainweb-data), so both item
/// arrays are cut to the rows strictly above the highest such last height. Returns true when
/// it cut anything.
pub fn cut_to_common_depth(a: &mut Value, a_trunc: bool, b: &mut Value, b_trunc: bool) -> bool {
    cut_to_common_range(a, Cover::of(a_trunc, false), b, Cover::of(b_trunc, false))
}

/// How far down one paged side's rows reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cover {
    /// Not cut: the side holds every row below its first.
    All,
    /// Cut at a page: its last height may continue on the next page.
    Partial,
    /// Cut at a whole height (a capped `/txs/search?search=` answer of kda-indexer, which
    /// ends with `X-Search-Truncated` and `Chainweb-Next` after every row of its last height):
    /// its last height is complete. `Some(done)` is the height of the height-done token it
    /// ended with: every row at heights `>= done` was listed, so the side covers down to
    /// `done` inclusive, even below its last row. `None`: it covers its last row's height.
    Whole(Option<u64>),
}

impl Cover {
    pub fn of(truncated: bool, whole: bool) -> Cover {
        match (truncated, whole) {
            (false, _) => Cover::All,
            (true, false) => Cover::Partial,
            (true, true) => Cover::Whole(None),
        }
    }
}

/// [`cut_to_common_depth`] with each side's [`Cover`]: both item arrays keep only the heights
/// both sides hold completely. A [`Cover::Whole`] side's last height stays in the compare
/// unless the other side was cut partly at that same height; rows inside the common range are
/// compared as usual, so a hole or an extra row there still shows. Returns true when it cut
/// anything.
pub fn cut_to_common_range(a: &mut Value, ca: Cover, b: &mut Value, cb: Cover) -> bool {
    let (Value::Array(xa), Value::Array(xb)) = (&mut *a, &mut *b) else {
        return false;
    };
    let height = |v: &Value| v.get("height").and_then(Value::as_u64);
    // The lowest height a side holds completely: (height, inclusive).
    let floor = |x: &[Value], c: Cover| match c {
        Cover::All => None,
        Cover::Partial => x.last().and_then(height).map(|h| (h, false)),
        Cover::Whole(Some(done)) => Some((done, true)),
        Cover::Whole(None) => x.last().and_then(height).map(|h| (h, true)),
    };
    let (fa, fb) = (floor(xa, ca), floor(xb, cb));
    if fa.is_none() && fb.is_none() {
        return false;
    }
    let covers = |f: Option<(u64, bool)>, h: u64| match f {
        None => true,
        Some((l, inclusive)) => h > l || (inclusive && h == l),
    };
    // The cut drops rows by height, so it is only sound on rows that are height-descending
    // and that all lie in their own side's range. A row out of order, without a height, or
    // below its side's floor would be dropped silently: compare in full instead, so it shows.
    let sound = |x: &[Value], f: Option<(u64, bool)>| {
        let mut prev = u64::MAX;
        x.iter().all(|v| {
            height(v).is_some_and(|h| {
                let ok = h <= prev && f.is_none_or(|(l, _)| h >= l);
                prev = h;
                ok
            })
        })
    };
    if !sound(xa, fa) || !sound(xb, fb) {
        return false;
    }
    let keep = |v: &Value| height(v).is_some_and(|h| covers(fa, h) && covers(fb, h));
    let before = xa.len() + xb.len();
    xa.retain(keep);
    xb.retain(keep);
    xa.len() + xb.len() != before
}

/// `path` with `offset` and `next` removed and `next=<token>` appended.
pub fn with_next(path_and_query: &str, token: &str) -> String {
    let (p, q) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let mut parts: Vec<String> = q
        .split('&')
        .filter(|s| !s.is_empty() && !s.starts_with("offset=") && !s.starts_with("next="))
        .map(str::to_string)
        .collect();
    let enc: String = url::form_urlencoded::byte_serialize(token.as_bytes()).collect();
    parts.push(format!("next={enc}"));
    format!("{p}?{}", parts.join("&"))
}

/// GETs `path` and follows `Chainweb-Next` up to `depth` further pages, concatenating the
/// item arrays. Tokens are never compared.
pub async fn follow_pages(target: &Target, path: &str, depth: u32) -> anyhow::Result<Paged> {
    let first = target.get(path).await?;
    let mut items = match first.json() {
        Some(v) => v,
        None => Value::Null,
    };
    let mut next = if first.status == 200 && items.is_array() {
        first.next_token().map(str::to_string)
    } else {
        None
    };
    let mut pages = vec![first];
    let mut followed = 0;
    let mut truncated = false;
    let mut boundary_dups = 0;
    while let Some(tok) = next.take() {
        if followed >= depth {
            truncated = true;
            break;
        }
        followed += 1;
        let cap = target.get(&with_next(path, &tok)).await?;
        if cap.status != 200 {
            pages.push(cap);
            break;
        }
        if let (Some(Value::Array(more)), Value::Array(all)) = (cap.json(), &mut items) {
            let skip = usize::from(repeats_boundary(all, more.first()));
            boundary_dups += skip as u32;
            all.extend(more.into_iter().skip(skip));
        }
        next = cap.next_token().map(str::to_string);
        pages.push(cap);
    }
    Ok(Paged {
        pages,
        items,
        truncated,
        boundary_dups,
    })
}

#[cfg(test)]
mod harness_rule_tests {
    use super::*;
    use crate::normalize::normalize;
    use serde_json::json;

    /// Items `k{n}` for `n` in `ids`, height `200 - n` (so a lower id is newer... higher).
    fn recent(ids: std::ops::Range<i64>) -> Value {
        Value::Array(
            ids.rev()
                .map(|n| json!({"height": 200 + n, "requestKey": format!("k{n}"), "sender": "a"}))
                .collect(),
        )
    }

    #[test]
    fn recent_overlap_and_skew() {
        let a = recent(0..10);
        // B is one tip ahead: it has one new item, A's oldest item fell off.
        let b = recent(1..11);
        let (d, skew) = recent_diff(&a, &b);
        assert!(d.is_empty(), "{d:?}");
        assert!(skew);
        // identical -> no skew
        let (d, skew) = recent_diff(&a, &a.clone());
        assert!(d.is_empty() && !skew);
        // a changed field on an overlapping item is a diff
        let mut c = b.clone();
        c[2]["sender"] = json!("zzz");
        let (d, _) = recent_diff(&a, &c);
        assert_eq!(d.len(), 1);
        assert!(d[0].path.ends_with("/sender"), "{}", d[0].path);
        // wrong count and order are diffs
        let short = Value::Array(a.as_array().unwrap()[..9].to_vec());
        assert_eq!(recent_diff(&a, &short).0[0].path, "/@count-b");
        let mut unordered = a.clone();
        unordered.as_array_mut().unwrap().swap(0, 9);
        assert_eq!(recent_diff(&a, &unordered).0[0].path, "/@order-b");
    }

    #[test]
    fn stats_tolerances() {
        let a = json!({"transactionCount": 1000, "coinsInCirculation": 379605351.59648});
        let b =
            json!({"transactionCount": 1005, "coinsInCirculation": 379605351.59648 * (1.0 + 5e-7)});
        let d = diff_route(&RouteKind::Stats, &a, &b);
        let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec![STATS_ESTIMATE_PATH, STATS_SUPPLY_PATH]);
        // outside the tolerance the real field is reported
        let c =
            json!({"transactionCount": 1000, "coinsInCirculation": 379605351.59648 * (1.0 + 5e-6)});
        let d = diff_route(&RouteKind::Stats, &a, &c);
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].path, "/coinsInCirculation");
    }

    #[test]
    fn v1txs_set_semantics() {
        let mut a =
            json!([{"requestKey": "b", "_id": "x", "gasPrice": 1.0e-8}, {"requestKey": "a"}]);
        let mut b = json!([{"requestKey": "a"}, {"requestKey": "b", "gasPrice": 1.0e-8}]);
        normalize(&RouteKind::V1Txs, &mut a);
        normalize(&RouteKind::V1Txs, &mut b);
        assert!(diff_route(&RouteKind::V1Txs, &a, &b).is_empty());
    }

    #[test]
    fn cut_drops_partial_last_height_and_ties_compare_as_multiset() {
        let row =
            |h: u64, c: u64| json!({"height": h, "chain": c, "requestKey": "<coinbase>", "idx": 0});
        // Same length, both truncated inside height 5 with different chains of it.
        let mut a = json!([row(7, 1), row(6, 0), row(6, 3), row(5, 0)]);
        let mut b = json!([row(7, 1), row(6, 3), row(6, 0), row(5, 9)]);
        assert!(cut_to_common_depth(&mut a, true, &mut b, true));
        normalize(&RouteKind::Events, &mut a);
        normalize(&RouteKind::Events, &mut b);
        assert_eq!(a.as_array().unwrap().len(), 3);
        assert!(diff_route(&RouteKind::Events, &a, &b).is_empty());
        // Neither side truncated: nothing is cut, a missing row still shows.
        let mut a = json!([row(7, 1), row(6, 0)]);
        let mut b = json!([row(7, 1)]);
        assert!(!cut_to_common_depth(&mut a, false, &mut b, false));
        assert!(!diff_route(&RouteKind::Events, &a, &b).is_empty());
    }

    /// A side cut at a whole height keeps that height in the compare, unless the other side
    /// was cut partly at the same height; a shorter whole cut is the common range.
    #[test]
    fn whole_height_cut_keeps_its_last_height() {
        let row = |h: u64, rk: &str| json!({"height": h, "requestKey": rk});
        let hs = |v: &Value| -> Vec<u64> {
            v.as_array()
                .unwrap()
                .iter()
                .map(|r| r["height"].as_u64().unwrap())
                .collect()
        };
        // Ours ends whole at 8; stock goes deeper and is cut partly at 6.
        let mut a = json!([row(10, "x"), row(9, "y"), row(8, "u"), row(8, "v")]);
        let mut b = json!([
            row(10, "x"),
            row(9, "y"),
            row(8, "u"),
            row(8, "v"),
            row(7, "w"),
            row(6, "q")
        ]);
        assert!(cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Partial
        ));
        assert_eq!((hs(&a), hs(&b)), (vec![10, 9, 8, 8], vec![10, 9, 8, 8]));
        // Stock cut partly at the same height 8: that height leaves the compare.
        let mut a = json!([row(10, "x"), row(8, "u")]);
        let mut b = json!([row(10, "x"), row(8, "v")]);
        assert!(cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Partial
        ));
        assert_eq!((hs(&a), hs(&b)), (vec![10], vec![10]));
        // Two whole cuts of different length: the common range is the shorter one, inclusive.
        let mut a = json!([row(10, "x"), row(9, "y")]);
        let mut b = json!([row(10, "x"), row(9, "y"), row(7, "w")]);
        assert!(cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Whole(None)
        ));
        assert_eq!((hs(&a), hs(&b)), (vec![10, 9], vec![10, 9]));
        // Nothing cut on either side: nothing changes.
        assert!(!cut_to_common_range(&mut a, Cover::All, &mut b, Cover::All));
    }

    /// The cut never drops a row silently: a side out of height order, a row without a
    /// height, or a row below its side's own floor makes it compare in full.
    #[test]
    fn common_range_cut_skips_unsound_rows() {
        let row = |h: u64| json!({"height": h, "requestKey": format!("k{h}")});
        let rows = |hs: &[u64]| Value::Array(hs.iter().map(|&h| row(h)).collect());
        // Ours lists a stray 5 among its rows (floor 8): nothing is cut, so the 5 shows.
        for (ours, stock) in [
            (&[10, 10, 9, 5, 8, 8][..], &[10, 10, 9, 8, 8, 7, 6][..]),
            (&[10, 9, 5, 9][..], &[10, 9, 9, 7][..]),
        ] {
            let (mut a, mut b) = (rows(ours), rows(stock));
            assert!(!cut_to_common_range(
                &mut a,
                Cover::Whole(None),
                &mut b,
                Cover::Partial
            ));
            assert_eq!((a, b), (rows(ours), rows(stock)));
            assert!(!diff_route(&RouteKind::Search, &rows(ours), &rows(stock)).is_empty());
        }
        // Stock out of order: also no cut.
        let (mut a, mut b) = (rows(&[10, 8]), rows(&[10, 6, 8, 7]));
        assert!(!cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Partial
        ));
        // A row without a height: no cut.
        let mut a = json!([row(10), {"requestKey": "nh"}, row(8)]);
        let mut b = rows(&[10, 8, 7]);
        assert!(!cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Partial
        ));
        assert_eq!(a.as_array().unwrap().len(), 3);
        // Ours ended with a height-done token at 8, but lists a row at 5: no cut.
        let (mut a, mut b) = (rows(&[10, 9, 5]), rows(&[10, 9, 8, 7]));
        assert!(!cut_to_common_range(
            &mut a,
            Cover::Whole(Some(8)),
            &mut b,
            Cover::Partial
        ));
    }

    /// A whole cut's height-done token sets its floor: ours covers down to `done` even below
    /// its last row, so a stock row between them stays in the compare and shows ours' hole.
    #[test]
    fn whole_cut_floor_is_the_token_height() {
        let row = |h: u64| json!({"height": h, "requestKey": format!("k{h}")});
        let rows = |hs: &[u64]| Value::Array(hs.iter().map(|&h| row(h)).collect());
        let hs = |v: &Value| -> Vec<u64> {
            v.as_array()
                .unwrap()
                .iter()
                .map(|r| r["height"].as_u64().unwrap())
                .collect()
        };
        let (mut a, mut b) = (rows(&[10, 9, 8]), rows(&[10, 9, 8, 7, 6, 5]));
        assert!(cut_to_common_range(
            &mut a,
            Cover::Whole(Some(6)),
            &mut b,
            Cover::Partial
        ));
        assert_eq!((hs(&a), hs(&b)), (vec![10, 9, 8], vec![10, 9, 8, 7, 6]));
        assert!(!diff_route(&RouteKind::Search, &a, &b).is_empty());
        // Without the token the floor is the last row, and the hole at 7/6 is out of range.
        let (mut a, mut b) = (rows(&[10, 9, 8]), rows(&[10, 9, 8, 7, 6, 5]));
        assert!(cut_to_common_range(
            &mut a,
            Cover::Whole(None),
            &mut b,
            Cover::Partial
        ));
        assert_eq!(hs(&b), vec![10, 9, 8]);
    }

    #[test]
    fn r98_amounts_equal_as_exact_decimals() {
        let n = json!({"decimal": "14988.000000000000"});
        assert!(same_exact_decimal(
            &json!("14988"),
            &json!("14988.000000000000")
        ));
        assert!(same_exact_decimal(&json!("14988"), &n));
        assert!(same_exact_decimal(&json!(14988), &n));
        assert!(!same_exact_decimal(&json!("14988.000000000001"), &n));
        assert!(!same_exact_decimal(&json!("14988"), &json!("14989")));
        // Never through floats: these are the same f64 but not the same decimal.
        assert!(!same_exact_decimal(
            &json!("0.1000000000000000055511151231257827"),
            &json!("0.1")
        ));
        assert!(!same_exact_decimal(&json!("abc"), &json!("abc")));
        assert_eq!(
            exact_decimal_text(&json!("14988.000000000000")).as_deref(),
            Some("14988")
        );
        assert_eq!(exact_decimal_text(&n).as_deref(), Some("14988"));
        let x: Value = serde_json::from_str("60263.91224935622").unwrap();
        assert_eq!(exact_decimal_text(&x).as_deref(), Some("60263.91224935622"));
        assert_eq!(
            exact_decimal_text(&json!("0.00500")).as_deref(),
            Some("0.005")
        );
        assert_eq!(exact_decimal_text(&json!("1e3")).as_deref(), Some("1000"));
        assert_eq!(exact_decimal_text(&json!("-0.0")).as_deref(), Some("0"));
    }

    #[test]
    fn numbers_compare_by_decimal_value() {
        assert_eq!(decimal_canon("9.99"), decimal_canon("9.990000000000"));
        assert_eq!(decimal_canon("999e-2"), decimal_canon("9.99"));
        assert_eq!(decimal_canon("0"), decimal_canon("-0.0"));
        assert_ne!(decimal_canon("9.99"), decimal_canon("9.991"));
        assert_ne!(decimal_canon("100"), decimal_canon("10"));
        let a: Value = serde_json::from_str("[9.99]").unwrap();
        let b: Value = serde_json::from_str("[9.990000000000]").unwrap();
        assert!(diff_route(&RouteKind::Tx, &a, &b).is_empty());
    }
}

#[cfg(test)]
mod explain_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn explained_leaves_are_left_out_and_reported() {
        let ex = |p: &str, _a: &Value, _b: &Value| p.ends_with("/f").then_some("rule-f");
        let a = json!({"f": 1, "g": "x", "o": {"f": "a"}, "t": 1});
        let b = json!({"f": 2, "g": "y", "o": {"f": "b"}, "t": "1"});
        let (d, hits) = diff_explained(&a, &b, &ex);
        let paths: Vec<&str> = d.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["/g", "/t"]);
        assert_eq!(hits.into_iter().collect::<Vec<_>>(), ["rule-f"]);
        // Without a hook, the same as `diff`.
        assert_eq!(diff(&a, &b).len(), 4);
    }
}

#[cfg(test)]
mod exact_eq_tests {
    use super::*;
    use serde_json::json;

    /// JSON from its text, numbers kept exactly (`arbitrary_precision`).
    fn j(t: &str) -> Value {
        serde_json::from_str(t).unwrap()
    }

    #[test]
    fn numbers_compare_by_exact_decimal_value() {
        for (a, b) in [
            ("1.0", "1"),
            ("1e2", "100"),
            ("1E2", "100.000"),
            ("-0.0", "0"),
        ] {
            assert!(json_exact_eq(&j(a), &j(b)), "{a} vs {b}");
        }
        for (a, b) in [
            ("1234567.123456789012", "1234567.123456789011"),
            ("9007199254740993", "9007199254740992"),
            ("1", "-1"),
        ] {
            assert!(!json_exact_eq(&j(a), &j(b)), "{a} vs {b}");
        }
    }

    #[test]
    fn strings_compare_byte_for_byte() {
        // The differ matches these ISO times at the coarser fraction; strict equality does not.
        let (a, b) = (
            json!("2024-01-01T00:00:00Z"),
            json!("2024-01-01T00:00:00.999999Z"),
        );
        assert!(diff(&a, &b).is_empty());
        assert!(!json_exact_eq(&a, &b));
        // A decimal string is text, not a number.
        assert!(!json_exact_eq(&json!("1.0"), &json!("1.00")));
        assert!(!json_exact_eq(&json!("1"), &j("1")));
        assert!(json_exact_eq(&json!("x"), &json!("x")));
    }

    #[test]
    fn arrays_by_order_and_objects_by_key_set() {
        assert!(json_exact_eq(
            &j(r#"[1, "a", null, true]"#),
            &j(r#"[1.0, "a", null, true]"#)
        ));
        assert!(!json_exact_eq(&json!([1, 2]), &json!([2, 1])));
        assert!(!json_exact_eq(&json!([1]), &json!([1, 1])));
        assert!(json_exact_eq(
            &j(r#"{"a": 1, "b": [2]}"#),
            &j(r#"{"b": [2.0], "a": 1e0}"#)
        ));
        assert!(!json_exact_eq(
            &json!({"a": 1}),
            &json!({"a": 1, "b": null})
        ));
        assert!(!json_exact_eq(&json!({"a": 1}), &json!({"b": 1})));
        // No float-key tolerance under an object key the differ treats as a float.
        assert!(!json_exact_eq(
            &j(r#"{"gasPrice": 0.000000010000000001}"#),
            &j(r#"{"gasPrice": 0.00000001}"#)
        ));
        assert!(!json_exact_eq(&Value::Null, &json!(false)));
    }

    /// The canonical exponent is checked arithmetic: past the `i64` bounds the value is not
    /// canonical (`None`), so it never compares equal to a different value. Unchecked, the
    /// wrapped pair below compared equal in release builds and panicked in debug ones.
    #[test]
    fn decimal_canon_exponent_overflow_is_not_canonical() {
        let (max, min) = (i64::MAX, i64::MIN);
        // Trailing zeros push the exponent above i64::MAX; a fraction pushes it below MIN.
        assert_eq!(decimal_canon(&format!("10e{max}")), None);
        assert_eq!(decimal_canon(&format!("-10e{max}")), None);
        assert_eq!(decimal_canon(&format!("1.5e{min}")), None);
        // The wrapped pair: different values, never equal.
        let (a, b) = (format!("10e{max}"), format!("1e{min}"));
        assert!(!json_exact_eq(&j(&a), &j(&b)), "{a} vs {b}");
        assert!(!same_exact_decimal(&json!(a), &json!(b)));
        let (va, vb) = (j(&format!("[{a}]")), j(&format!("[{b}]")));
        assert!(!diff(&va, &vb).is_empty(), "{a} vs {b}");
        // At the i64 bounds the exponent is past MAX_DECIMAL_EXP: not canonical either.
        assert_eq!(decimal_canon(&b), None);
        assert_eq!(decimal_canon(&format!("1e{max}")), None);
        assert_eq!(decimal_canon(&format!("10e{}", max - 1)), None);
        assert_eq!(decimal_canon(&format!("1.5e{}", min + 1)), None);
        // Zero is zero at any exponent.
        assert_eq!(decimal_canon(&format!("0.0e{min}")), decimal_canon("0"));
        assert_eq!(decimal_canon(&format!("00e{max}")), decimal_canon("0"));
    }

    /// M2: no number from stock or ours sizes an allocation by its exponent, panics or aborts.
    /// Written out in full, `1e999999999999` is a terabyte and `1e1000000000000000` aborted the
    /// run (`handle_alloc_error`). An exponent past MAX_DECIMAL_EXP is not canonical, so every
    /// reader gives `None`, and such a value never compares equal to a different one. The
    /// canonical check comes first in each case, so the unfixed code fails it before it can
    /// allocate.
    #[test]
    fn huge_exponents_are_not_canonical_and_never_allocate() {
        let (max, min) = (i64::MAX, i64::MIN);
        let cap = MAX_DECIMAL_EXP;
        let huge = [
            "1e999999999999".to_string(),
            "1e-999999999999".to_string(),
            "-1e999999999999".to_string(),
            "-1e-999999999999".to_string(),
            "1.5e999999999999".to_string(),
            "1e1000000000000000".to_string(),
            format!("1e{max}"),
            format!("1e{min}"),
            format!("-1e{max}"),
            format!("9e{}", max - 1),
            format!("1e{}", cap + 1),
            format!("1e-{}", cap + 1),
            format!("10e{cap}"),
            format!("0.1e-{cap}"),
            // Past the i64 bounds: the exponent does not parse.
            "1e9223372036854775808".to_string(),
            "1e-9223372036854775809".to_string(),
        ];
        for t in &huge {
            assert_eq!(decimal_canon(t), None, "{t}");
            let n = j(t);
            assert!(n.is_number(), "{t}");
            for v in [n.clone(), json!(t), json!({ "decimal": t })] {
                assert_eq!(exact_decimal(&v), None, "{t}");
                assert_eq!(exact_decimal_text(&v), None, "{t}");
            }
            assert_eq!(canonical_f64(t), None, "{t}");
            // Never equal to a different value; the same text is still itself.
            for other in ["0", "1", "-1", "1e1000", "1e-1000"] {
                assert!(!json_exact_eq(&n, &j(other)), "{t} vs {other}");
                assert!(!same_exact_decimal(&n, &j(other)), "{t} vs {other}");
            }
            assert!(json_exact_eq(&n, &n), "{t}");
        }
        // The same value written with another exponent is not shown equal (refused, never
        // wrongly accepted).
        assert!(!json_exact_eq(&j("1e999999999999"), &j("10e999999999998")));
        assert!(!json_exact_eq(&j("1e-999999999999"), &j("1e-999999999998")));
        assert!(!same_exact_decimal(
            &j("1e-999999999999"),
            &j("1e-999999999998")
        ));
        // At the cap it still canonicalises and writes out in full (bounded by the cap).
        let at = |d: &str, e: i64| Some((false, d.to_string(), e));
        assert_eq!(decimal_canon(&format!("1e{cap}")), at("1", cap));
        assert_eq!(decimal_canon(&format!("1e-{cap}")), at("1", -cap));
        let text = exact_decimal_text(&j(&format!("1e{cap}"))).unwrap();
        assert_eq!(text.len(), 1 + 1000);
        let text = exact_decimal_text(&j(&format!("1e-{cap}"))).unwrap();
        assert_eq!(text.len(), 2 + 1000);
        assert!(text.starts_with("0.000") && text.ends_with("01"), "{text}");
        // Zero stays zero at any exponent, i64 bounds included.
        for z in [
            format!("0e{max}"),
            format!("0e{min}"),
            "0e999999999999".into(),
        ] {
            assert_eq!(exact_decimal_text(&j(&z)).as_deref(), Some("0"), "{z}");
        }
        // f64 under- and overflow never make different values equal.
        assert_eq!(canonical_f64("1e-400"), None);
        assert_eq!(canonical_f64("1e400"), None);
        assert_eq!(canonical_f64("0"), Some(0.0));
        assert_eq!(canonical_f64("1.5"), Some(1.5));
    }
}
