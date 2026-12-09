//! `/txs/events` offset pages against chainweb-data: the window shift (allowlist
//! `cwd-offset-shift`).
//!
//! chainweb-data orders `/txs/events` by height only, with no unique tiebreak, so each offset
//! query may order one height's rows differently: a walk over its pages repeats some rows at
//! the page boundaries and skips as many others. It also lists events of orphaned blocks. Both
//! move every later page, so ours and chainweb-data list different rows at the same offset.
//!
//! The rule accepts such a page only with proof. It refetches, on both sides, the pages before
//! the request's offset and the page after it (at most [`SHIFT_STOCK_PAGES`] extra
//! chainweb-data GETs, through the target's rate limit). The edge is the higher of:
//! - chainweb-data's lowest height on its last non-empty fetched page (its next page, or its
//!   page when the next one is empty), whether or not that page is full;
//! - ours' lowest height on its next page when that page is full. Ours' short next page adds
//!   no edge: ours stopping early only lowers ours' row counts and leaves more chainweb-data
//!   rows that ours does not list, so it can only make the rule refuse.
//!
//! It then requires:
//! - ours internally consistent over all its fetched rows: sorted by its documented order
//!   (height desc, request key desc bytewise, idx asc) with no repeated (chain, request key,
//!   idx), and a short page followed by nothing;
//! - every row of both compared pages above the edge;
//! - above the edge, every chainweb-data row that ours does not list an orphan: the node's
//!   canonical header at the row's (chain, height) names another block;
//! - above the edge, at every height, chainweb-data's canonical slots (its rows with repeats,
//!   orphans left out) no more than ours' rows there;
//! - every row ours lists above the edge that chainweb-data lacks, and every row of ours' page
//!   that chainweb-data's page lacks, verified on the node: `/poll` puts the request key in the
//!   row's block at its height, the tx's event at the row's `idx` has the row's name, params
//!   and `moduleHash`, and the node's canonical header there is that block, with a
//!   `creationTime` equal to the row's `blockTime` to the microsecond (coinbase rows are never
//!   verified, so they never pass);
//! - every row that leaves the compare and both sides list (a row of ours' page that
//!   chainweb-data lists on another page, or a row of chainweb-data's page that ours lists on
//!   another page) equal on every field to the other side's copy, after the compare's own
//!   normalisation, the path the chainweb-data compare takes (`normalize`, then the
//!   route's differ, which compares numbers as exact decimals, never as f64).
//!
//! Why the slots prove the shift. With one offset query per page, chainweb-data's fetched pages
//! hold the positions from 0 to its last fetched row in its own order. Every height above the
//! lowest height on its last fetched page lies wholly inside them, so it fills exactly its row
//! count of slots across the pages (a repeat at a page boundary stands for a row skipped
//! there). A short last page does not show that chainweb-data listed everything: a short or
//! cut answer, or chainweb-data lacking the rows below some height, also ends its list early,
//! and the lowest height it returned may then be listed only in part. So that height is never
//! above the edge. Slots no more than ours' rows, with every row chainweb-data shows one ours
//! lists, prove ours lists every canonical row chainweb-data holds above the edge, and every
//! extra row of ours is on the node: ours' offset is right, and the shift is chainweb-data's
//! own (its repeats, skips and orphans earlier in the order).
//!
//! Known gap (fails closed): ours' repeat check keys rows by (chain, request key, idx), and
//! coinbase rows of different blocks share the request key `<coinbase>`, so a page set holding
//! two coinbase rows at one idx on one chain is refused as a repeat.
//!
//! Assumptions the rule does not check:
//! - chainweb-data's rows within one answer are in height order, non-increasing (its SQL
//!   `ORDER BY height DESC`). The slot argument counts positions per height and relies on
//!   it.
//! - chainweb-data's page, its prefix pages and its next page come from one snapshot. The
//!   page is the primary fetch, taken before the others are refetched. A row chainweb-data
//!   inserts at or above the window in between leaves one position unseen just above the page
//!   and adds one repeat at the page/next boundary. Traced variants: ours not listing the new
//!   row makes it an unknown canonical row (refused); ours changing at the same moment repeats
//!   a row of ours (refused); otherwise the repeat adds one slot at a page height and the slot
//!   count refuses. Hiding a missing row of ours would also need ours to hold a node-verified
//!   row that chainweb-data lacks at exactly that height. Possible hardening: refuse an answer
//!   whose heights rise, and refetch chainweb-data's page together with the others.

use std::collections::HashSet;

use super::*;
use crate::config::TargetKind;

/// Visible hit of an offset page the window shift explains (allowlist `cwd-offset-shift`).
pub(crate) const CWD_OFFSET_SHIFT_PATH: &str = "/~cwd-offset-shift";
/// At most this many extra chainweb-data GETs per compare: the pages before the offset and the
/// page after it.
pub(crate) const SHIFT_STOCK_PAGES: usize = 4;

/// The request's offset paging, `(offset, limit)`: both given as plain numbers, `limit` above
/// 0, and no `next` cursor (a cursor page is not an offset page).
pub(crate) fn offset_paging(path_and_query: &str) -> Option<(usize, usize)> {
    let q = path_and_query.split_once('?')?.1;
    let (mut offset, mut limit) = (None, None);
    for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
        match k.as_ref() {
            "next" => return None,
            "offset" => offset = Some(v.parse::<usize>().ok()?),
            "limit" => limit = Some(v.parse::<usize>().ok()?),
            _ => {}
        }
    }
    let (o, l) = (offset?, limit?);
    (l > 0).then_some((o, l))
}

/// The same request at another `offset` and `limit`; every other parameter is kept verbatim.
pub(crate) fn with_page(path_and_query: &str, offset: usize, limit: usize) -> String {
    let (path, q) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let mut parts: Vec<String> = q
        .split('&')
        .filter(|p| !p.is_empty() && !p.starts_with("offset=") && !p.starts_with("limit="))
        .map(str::to_string)
        .collect();
    parts.push(format!("limit={limit}"));
    parts.push(format!("offset={offset}"));
    format!("{path}?{}", parts.join("&"))
}

/// The pages before `offset` in pages of `limit`, as (offset, limit): `None` when they and the
/// page after the offset would take more than [`SHIFT_STOCK_PAGES`] GETs.
pub(crate) fn prefix_chunks(offset: usize, limit: usize) -> Option<Vec<(usize, usize)>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < offset {
        let n = limit.min(offset - at);
        out.push((at, n));
        at += n;
        if out.len() + 1 > SHIFT_STOCK_PAGES {
            return None;
        }
    }
    Some(out)
}

/// The rows the rule reads: each side's rows before the offset, its page and its next page.
#[derive(Debug, Clone, Default)]
pub(crate) struct ShiftPages {
    pub limit: usize,
    pub ours_prefix: Vec<Value>,
    pub ours_page: Vec<Value>,
    pub ours_next: Vec<Value>,
    pub stock_prefix: Vec<Value>,
    pub stock_page: Vec<Value>,
    pub stock_next: Vec<Value>,
}

impl ShiftPages {
    fn ours_all(&self) -> Vec<Value> {
        let it = self.ours_prefix.iter().chain(&self.ours_page);
        it.chain(&self.ours_next).cloned().collect()
    }

    fn stock_all(&self) -> Vec<Value> {
        let it = self.stock_prefix.iter().chain(&self.stock_page);
        it.chain(&self.stock_next).cloned().collect()
    }

    /// The edge (module docs): the higher of chainweb-data's lowest height on its last
    /// non-empty fetched page, full or not, and ours' lowest height on its next page when that
    /// page is full. `None`: no edge (only when chainweb-data's page and next page are both
    /// empty, which [`judge`] refuses).
    fn edge(&self) -> Option<u64> {
        let low = |v: &[Value]| v.iter().filter_map(row_height).min();
        let ours = if self.ours_next.len() >= self.limit {
            low(&self.ours_next)
        } else {
            None
        };
        let stock_last = if self.stock_next.is_empty() {
            &self.stock_page
        } else {
            &self.stock_next
        };
        ours.max(low(stock_last))
    }
}

/// Whether height `h` is above the edge `e` (every height is, with no edge).
fn above_edge(h: u64, e: Option<u64>) -> bool {
    e.is_none_or(|e| h > e)
}

/// Two copies of one row equal on every field after the compare's own normalisation, the
/// same path the chainweb-data compare takes (`normalize`, then the route's differ: numbers
/// as exact decimals, so `0` and `0.0` match but no digit is rounded away; times at the
/// coarser fraction; float keys within its tolerance), and with `params` (the event's Pact
/// values, which both sides take verbatim from Pact's output) also equal strictly
/// ([`crate::diff::json_exact_eq`]: no time string matched at the coarser fraction, no float
/// key tolerance inside a param object). Never through f64. The row's own fields keep the
/// differ's rules (chainweb-data writes `blockTime` at its own fraction): there the check is
/// as strict as the chainweb-data compare that the rows leave, so it hides nothing that
/// compare would show.
fn same_row(a: &Value, b: &Value) -> bool {
    let (mut a, mut b) = (a.clone(), b.clone());
    for v in [&mut a, &mut b] {
        normalize(&RouteKind::Events, v);
    }
    diff_route(&RouteKind::Events, &a, &b).is_empty()
        && crate::diff::json_exact_eq(
            a.get("params").unwrap_or(&Value::Null),
            b.get("params").unwrap_or(&Value::Null),
        )
}

/// Whether a row's `blockTime` text is the header's `creationTime` (microseconds since the
/// epoch) to the microsecond. Ours writes it as `utc_micros` does (whole seconds, then the
/// microsecond fraction with trailing zeros trimmed, `Z`); the node side is rendered with
/// `iso_micros` (six fraction digits), as `oracle::header_fields` does. Unlike the differ's
/// coarser-fraction rule, a fraction missing or cut short on the row is a mismatch.
pub(crate) fn block_time_is(text: Option<&str>, micros: Option<u64>) -> bool {
    let (Some(t), Some(us)) = (text, micros) else {
        return false;
    };
    match (
        crate::normalize::parse_iso(t),
        crate::normalize::parse_iso(&crate::normalize::iso_micros(us)),
    ) {
        (Some(x), Some(y)) => {
            x.secs == y.secs && x.frac.trim_end_matches('0') == y.frac.trim_end_matches('0')
        }
        _ => false,
    }
}

/// What the node must settle before [`judge`]: chainweb-data rows above the edge that ours does
/// not list (each an orphan candidate, by its (chain, height)) and ours' rows chainweb-data
/// lacks.
#[derive(Debug, Default)]
pub(crate) struct Obligations {
    pub stock_unknown: Vec<Value>,
    pub ours_only: Vec<Value>,
}

/// The settled shift, for the record.
#[derive(Debug, Default)]
pub(crate) struct ShiftVerdict {
    /// Rows of ours' page that chainweb-data's page lacks (each verified on the node).
    pub ours_only: Vec<Value>,
    /// Canonical rows of chainweb-data's page that ours' page lacks (ours lists each elsewhere).
    pub stock_only: Vec<Value>,
    /// chainweb-data rows of orphaned blocks, on its page or before it.
    pub orphans: Vec<Value>,
    /// Repeated canonical rows across chainweb-data's pages.
    pub stock_repeats: usize,
}

fn key_set(rows: &[Value]) -> HashSet<RowKey> {
    rows.iter().map(row_key).collect()
}

/// Ours' rows in its documented order (height desc, request key desc bytewise, idx asc) with no
/// repeated (chain, request key, idx); every row carries all five.
pub(crate) fn ours_consistent(rows: &[Value]) -> Result<(), String> {
    let mut seen: HashSet<(u8, String, u64)> = HashSet::new();
    let mut prev: Option<(u64, String, u64)> = None;
    for r in rows {
        let (Some(h), Some(rk), Some(idx), Some(c), Some(_)) = (
            row_height(r),
            r.get("requestKey").and_then(Value::as_str),
            r.get("idx").and_then(Value::as_u64),
            row_chain(r),
            r.get("blockHash").and_then(Value::as_str),
        ) else {
            return Err(format!("ours' row lacks a field: {r}"));
        };
        if !seen.insert((c, rk.to_string(), idx)) {
            return Err(format!("ours repeats {rk} idx {idx} on chain {c}"));
        }
        if let Some((ph, prk, pidx)) = &prev {
            let ordered = h < *ph
                || (h == *ph && (rk.as_bytes() < prk.as_bytes() || (rk == prk && idx >= *pidx)));
            if !ordered {
                return Err(format!(
                    "ours out of order at {rk} idx {idx} height {h} (after {prk} idx {pidx} height {ph})"
                ));
            }
        }
        prev = Some((h, rk.to_string(), idx));
    }
    Ok(())
}

/// The rows the node must settle (see [`Obligations`]).
pub(crate) fn obligations(p: &ShiftPages) -> Obligations {
    let e = p.edge();
    let above = |r: &Value| row_height(r).is_some_and(|h| above_edge(h, e));
    let ours_keys = key_set(&p.ours_all());
    let stock_keys = key_set(&p.stock_all());
    let page_keys = key_set(&p.stock_page);
    let mut stock_unknown: Vec<Value> = Vec::new();
    let mut seen = HashSet::new();
    for r in p.stock_all() {
        let k = row_key(&r);
        if above(&r) && !ours_keys.contains(&k) && seen.insert(k) {
            stock_unknown.push(r);
        }
    }
    let mut ours_only: Vec<Value> = Vec::new();
    let mut seen = HashSet::new();
    for r in p.ours_all() {
        let k = row_key(&r);
        let lacks = (above(&r) && !stock_keys.contains(&k))
            || (p.ours_page.contains(&r) && !page_keys.contains(&k));
        if lacks && seen.insert(k) {
            ours_only.push(r);
        }
    }
    Obligations {
        stock_unknown,
        ours_only,
    }
}

/// Whether an event row can belong to the `/txs/events` page `path_and_query` asks for, and
/// carries only fields the node proof covers (its identity and `orphan_rows::EVENT_PROVEN`).
/// The node proof shows a row is a true event, not that the query selects it, so the row
/// must be selected under stock's semantics (chainweb-data `eventSearchCond`, kdx-api
/// `compat/events.rs`), read only where that reading is exact: the height bounds
/// inclusive, `modulename` the row's module (its qualified name
/// less the last segment) exactly; `name` (a `LIKE '%name%'` on the qualified name) a plain
/// term (no `%`, `_` or `\`) the row's name holds; `param` (a `LIKE` on the params' JSON
/// text) a term of letters, digits, `:`, `.` and `-` only that one of the row's string
/// params holds (such a term is unchanged by JSON escaping, so it is then in the text);
/// `search` (either of those) a plain term the name holds, or a `param` term a string param
/// holds; `chain`, `requestkey` and `blockhash` select every row, whatever their value (the
/// route reads none of them: stock and ours both answer the newest events of all chains for
/// `?chain=1`); `limit`, `offset` and `next` select no row. Any other parameter, a parameter given
/// twice, or a `+` in the query (form decoding reads it as a space, which stock's server
/// need not) refuses.
pub(crate) fn event_row_fits_query(path_and_query: &str, r: &Value) -> bool {
    let known = |k: &str| {
        super::orphan_rows::INTRINSIC.contains(&k) || super::orphan_rows::EVENT_PROVEN.contains(&k)
    };
    if r.as_object().is_none_or(|m| m.keys().any(|k| !known(k))) {
        return false;
    }
    event_selection(path_and_query, r) == Selection::Selected
}

/// [`Selection`] of an event row by the `/txs/events` query `path_and_query`, with the
/// readings of [`event_row_fits_query`]. `Excluded` (the row provably fails a filter):
/// `modulename` not the row's; a height bound violated; a plain `name` term the row's name does not hold. `NotProvable`: a `name` with
/// LIKE syntax, a `param` or `search` term not found as described (it may still match the
/// params' JSON text), any other parameter, one given twice, a value that does not parse,
/// or a `+` in the query (for the text filters).
pub(crate) fn event_selection(path_and_query: &str, r: &Value) -> Selection {
    use Selection::{Excluded, NotProvable, Selected};
    let q = path_and_query.split_once('?').map_or("", |(_, q)| q);
    let plus = q.contains('+');
    let rk = r.get("requestKey").and_then(Value::as_str).unwrap_or("");
    let name = r.get("name").and_then(Value::as_str).unwrap_or("");
    let h = row_height(r);
    let plain = |t: &str| !t.contains(['%', '_', '\\']);
    let param_term = |t: &str| {
        !t.is_empty()
            && t.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '.' | '-'))
    };
    let in_params = |t: &str| {
        r.get("params")
            .and_then(Value::as_array)
            .is_some_and(|ps| ps.iter().any(|p| p.as_str().is_some_and(|p| p.contains(t))))
    };
    // A text filter: `ok` selects; otherwise excluded, unless the query has a `+`.
    let text = |k: &str, ok: bool| {
        if ok {
            Selected
        } else if plus {
            NotProvable(format!("{k} with a + in the query"))
        } else {
            Excluded(format!("ours' row {rk} fails {k}"))
        }
    };
    let mut seen = HashSet::new();
    let mut out = if plus {
        NotProvable("a + in the query".into())
    } else {
        Selected
    };
    for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
        if !seen.insert(k.to_string()) {
            return NotProvable(format!("{k} given twice"));
        }
        let one = match k.as_ref() {
            // The route reads none of these three, so each selects every row.
            "requestkey" | "chain" | "blockhash" => Selected,
            "minheight" | "maxheight" => super::height_bound(&k, &v, h, rk),
            "name" if plain(&v) => text("name", name.contains(v.as_ref())),
            "name" => NotProvable("a LIKE pattern in name".into()),
            "modulename" => text(
                "modulename",
                name.rsplit_once('.').is_some_and(|(m, _)| m == v),
            ),
            "param" if param_term(&v) && in_params(&v) => Selected,
            "param" => NotProvable("param".into()),
            "search"
                if (plain(&v) && name.contains(v.as_ref()))
                    || (param_term(&v) && in_params(&v)) =>
            {
                Selected
            }
            "search" => NotProvable("search".into()),
            "limit" | "offset" | "next" => Selected,
            _ => NotProvable(format!("parameter {k}")),
        };
        out = out.and(one);
    }
    out
}

/// Why ours' event row is not the node's event at `idx` of its `/poll` result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventNodeDiff {
    /// The node's tx has no event at `idx`.
    NoEvent,
    /// Name or params differ.
    NameParams,
    /// The node's event carries no `moduleHash`: not provable.
    NodeNoModuleHash,
    /// Ours' row carries no `moduleHash`: ours breaks its contract.
    OursNoModuleHash,
    ModuleHash,
}

/// The one event rule of the node checks (the offset-shift referee and the node rows
/// check): ours' row `r` is the event at `idx` of `poll`, the node's `/poll` entry with its
/// events replaced by the block payload output's ([`super::orphan_rows::with_payload_events`]). Name and
/// params compared strictly ([`crate::diff::json_exact_eq`]: numbers as exact decimals,
/// never f64; strings byte for byte, so no ISO time matched at the coarser fraction); a
/// value the node writes in a form ours does not (Pact's `{"decimal": ..}`) differs, so it
/// fails closed. The module hash: the node event carries it (`oracle::v1txs_events`
/// drops it); both sides must carry it and agree.
pub(crate) fn event_matches_node(r: &Value, poll: &Value, idx: u64) -> Result<(), EventNodeDiff> {
    let i = usize::try_from(idx).map_err(|_| EventNodeDiff::NoEvent)?;
    let want = json!({"name": r.get("name"), "params": r.get("params")});
    let evs = oracle::v1txs_events(poll);
    let ev = evs.get(i).ok_or(EventNodeDiff::NoEvent)?;
    if !crate::diff::json_exact_eq(&want, ev) {
        return Err(EventNodeDiff::NameParams);
    }
    let node_mh = poll
        .get("events")
        .and_then(|e| e.get(i))
        .and_then(|e| e.get("moduleHash"))
        .and_then(Value::as_str)
        .ok_or(EventNodeDiff::NodeNoModuleHash)?;
    match r.get("moduleHash").and_then(Value::as_str) {
        None => Err(EventNodeDiff::OursNoModuleHash),
        Some(m) if m != node_mh => Err(EventNodeDiff::ModuleHash),
        Some(_) => Ok(()),
    }
}

/// Settles the shift with the node's answers: `canon` holds the canonical hash per (chain,
/// height) read for [`Obligations::stock_unknown`] (missing or `None`: not settled), and
/// `verified` the keys of [`Obligations::ours_only`] rows the node confirmed. Any proof
/// obligation of the module docs that fails is the error.
pub(crate) fn judge(
    p: &ShiftPages,
    canon: &HashMap<(u8, u64), Option<String>>,
    verified: &HashSet<RowKey>,
) -> Result<ShiftVerdict, String> {
    if p.ours_page.is_empty() || p.stock_page.is_empty() {
        return Err("an empty page".into());
    }
    for (side, page, next) in [
        ("ours", &p.ours_page, &p.ours_next),
        ("chainweb-data", &p.stock_page, &p.stock_next),
    ] {
        if page.len() < p.limit && !next.is_empty() {
            return Err(format!("{side}: a short page followed by more rows"));
        }
    }
    ours_consistent(&p.ours_all())?;
    // The edge and the slot count read every chainweb-data row's height.
    if let Some(r) = p.stock_all().iter().find(|r| row_height(r).is_none()) {
        return Err(format!("chainweb-data row without a height: {r}"));
    }
    let e = p.edge();
    if p.ours_page
        .iter()
        .chain(&p.stock_page)
        .any(|r| row_height(r).is_none_or(|h| !above_edge(h, e)))
    {
        return Err(format!("a page row at or below the edge {e:?}"));
    }
    let ob = obligations(p);
    // Every chainweb-data row above the edge that ours does not list is an orphan.
    let mut orphan_keys: HashSet<RowKey> = HashSet::new();
    for r in &ob.stock_unknown {
        let (Some(c), Some(h), Some(bh)) = (
            row_chain(r),
            row_height(r),
            r.get("blockHash").and_then(Value::as_str),
        ) else {
            return Err(format!("chainweb-data row without its block: {r}"));
        };
        match canon.get(&(c, h)) {
            Some(Some(x)) if x != bh => {
                orphan_keys.insert(row_key(r));
            }
            Some(Some(_)) => {
                return Err(format!(
                    "chainweb-data row in the canonical block that ours does not list: {r}"
                ))
            }
            _ => return Err(format!("no canonical header read at chain {c} height {h}")),
        }
    }
    for r in &ob.ours_only {
        if !verified.contains(&row_key(r)) {
            return Err(format!("ours' row the node does not confirm: {r}"));
        }
    }
    // Above the edge: chainweb-data's canonical slots per height within ours' rows there.
    let mut slots: HashMap<u64, usize> = HashMap::new();
    let mut seen: HashSet<RowKey> = HashSet::new();
    let mut repeats = 0usize;
    for r in p.stock_all() {
        let k = row_key(&r);
        if orphan_keys.contains(&k) {
            continue;
        }
        if !seen.insert(k) {
            repeats += 1;
        }
        if let Some(h) = row_height(&r).filter(|h| above_edge(*h, e)) {
            *slots.entry(h).or_default() += 1;
        }
    }
    let mut ours_at: HashMap<u64, usize> = HashMap::new();
    for r in p.ours_all() {
        if let Some(h) = row_height(&r).filter(|h| above_edge(*h, e)) {
            *ours_at.entry(h).or_default() += 1;
        }
    }
    let mut hs: Vec<_> = slots.iter().collect();
    hs.sort();
    for (h, n) in hs {
        let a = ours_at.get(h).copied().unwrap_or(0);
        if *n > a {
            return Err(format!(
                "height {h}: chainweb-data fills {n} slots, ours lists {a} rows"
            ));
        }
    }
    let ours_page_keys = key_set(&p.ours_page);
    let stock_page_keys = key_set(&p.stock_page);
    let orphans: Vec<Value> = p
        .stock_prefix
        .iter()
        .chain(&p.stock_page)
        .filter(|r| orphan_keys.contains(&row_key(r)))
        .cloned()
        .collect();
    let stock_only: Vec<Value> = p
        .stock_page
        .iter()
        .filter(|r| {
            let k = row_key(r);
            !orphan_keys.contains(&k) && !ours_page_keys.contains(&k)
        })
        .cloned()
        .collect();
    let ours_only: Vec<Value> = p
        .ours_page
        .iter()
        .filter(|r| !stock_page_keys.contains(&row_key(r)))
        .cloned()
        .collect();
    // Rows that leave the compare and both sides list: ours' copy equals chainweb-data's on
    // every field (the node reads of ours-only rows cover only some of the fields).
    let (ours_rows, stock_rows) = (p.ours_all(), p.stock_all());
    for k in ob.ours_only.iter().chain(&stock_only).map(row_key) {
        for o in ours_rows.iter().filter(|r| row_key(r) == k) {
            if let Some(s) = stock_rows
                .iter()
                .find(|s| row_key(s) == k && !same_row(o, s))
            {
                return Err(format!(
                    "ours' row differs from chainweb-data's copy: {o} against {s}"
                ));
            }
        }
    }
    Ok(ShiftVerdict {
        ours_only,
        stock_only,
        orphans,
        stock_repeats: repeats,
    })
}

/// The record's entry for a settled shift: counts and the first request keys per kind.
pub(crate) fn shift_entry(v: &ShiftVerdict, stock_gets: usize) -> DiffEntry {
    let first = |rows: &[Value]| -> Vec<Value> {
        rows.iter()
            .take(10)
            .map(|r| {
                json!([
                    r.get("chain"),
                    r.get("height"),
                    r.get("requestKey"),
                    r.get("idx")
                ])
            })
            .collect()
    };
    DiffEntry {
        path: CWD_OFFSET_SHIFT_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!({"ours_only": v.ours_only.len(), "first": first(&v.ours_only)})),
        b: Some(
            json!({"stock_only": v.stock_only.len(), "first": first(&v.stock_only),
            "orphans": v.orphans.len(), "orphans_first": first(&v.orphans),
            "stock_repeats": v.stock_repeats, "stock_gets": stock_gets}),
        ),
    }
}

impl Ctx {
    /// One page of `target` at (offset, limit): its rows, or why not. `full` requires `limit`
    /// rows.
    async fn shift_page(
        &self,
        req: &Request,
        target: &Target,
        offset: usize,
        limit: usize,
        full: bool,
    ) -> Result<Vec<Value>, String> {
        self.count_request("offset-shift", &target.name, 1);
        let path = with_page(&req.path_and_query, offset, limit);
        let cap = target
            .get(&path)
            .await
            .map_err(|e| format!("{}: {e:#}", target.name))?;
        if cap.status != 200 {
            return Err(format!("{} answered {} on {path}", target.name, cap.status));
        }
        let rows = cap
            .json()
            .and_then(|v| v.as_array().cloned())
            .ok_or_else(|| format!("{} answered no list on {path}", target.name))?;
        if full && rows.len() != limit {
            return Err(format!(
                "{} answered {} of {limit} rows on {path}",
                target.name,
                rows.len()
            ));
        }
        Ok(rows)
    }

    /// The node's canonical header at `(c, h)` (`header/branch` up to the cache's own cut, read
    /// fresh, as [`Ctx::canon_cached`] reads it, but the whole header: the row checks need its
    /// `creationTime`), from `cache` or one read while `checks` is below ORPHAN_CHECKS and the
    /// caps allow it; `None` when a cap is spent or a read fails.
    pub(crate) async fn canon_header(
        &self,
        cache: &mut CanonCache,
        checks: &mut usize,
        c: u8,
        h: u64,
    ) -> Option<Option<Value>> {
        if let Some(v) = cache.headers.get(&(c, h)) {
            return Some(v.clone());
        }
        if *checks >= ORPHAN_CHECKS {
            return None;
        }
        *checks += 1;
        let v = self.h7_canonical(c, h, &mut cache.st).await.ok()?;
        cache.headers.insert((c, h), v.clone());
        Some(v)
    }

    /// Ours' event rows the node confirms one by one (each a row of the query's page, with no
    /// field the proof does not cover: [`event_row_fits_query`]): `/poll` puts the request key in the
    /// row's block at the row's height, the tx's event at the row's `idx` in the canonical
    /// block's payload output (never `/poll`'s re-rendering) has the row's
    /// (qualified) name, params and `moduleHash` (name and params by strict JSON equality:
    /// numbers as exact decimals, never f64; strings byte for byte), and the node's canonical
    /// header at (chain, height) is
    /// that block, with a `creationTime` equal to the row's `blockTime`
    /// ([`block_time_is`]). Coinbase rows (no request key to poll) are never confirmed.
    /// Header reads count against `checks`, the compare's one canonical-header budget.
    pub(crate) async fn node_events_at_idx(
        &self,
        req: &Request,
        rows: &[Value],
        cache: &mut CanonCache,
        checks: &mut usize,
    ) -> HashSet<RowKey> {
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let mut by_chain: HashMap<u8, Vec<&Value>> = HashMap::new();
        for r in rows {
            match (s(r, "requestKey"), row_chain(r)) {
                (Some(rk), Some(c)) if rk != "<coinbase>" => by_chain.entry(c).or_default().push(r),
                _ => {}
            }
        }
        let mut out = HashSet::new();
        for (c, rs) in by_chain {
            let mut rks: Vec<String> = rs.iter().filter_map(|r| s(r, "requestKey")).collect();
            rks.sort();
            rks.dedup();
            let mut res = serde_json::Map::new();
            for chunk in rks.chunks(NODE_POLL_CHUNK) {
                self.count_request(req.route.as_str(), "node", 1);
                match self.node.poll(c, chunk).await {
                    Ok(m) => res.extend(m),
                    Err(_) => return out,
                }
            }
            for r in rs {
                if !event_row_fits_query(&req.path_and_query, r) {
                    continue;
                }
                let (Some(rk), Some(bh), Some(h), Some(idx)) = (
                    s(r, "requestKey"),
                    s(r, "blockHash"),
                    row_height(r),
                    r.get("idx").and_then(Value::as_u64),
                ) else {
                    continue;
                };
                let Some(v) = res.get(&rk) else { continue };
                if v.pointer("/metaData/blockHash").and_then(Value::as_str) != Some(bh.as_str())
                    || v.pointer("/metaData/blockHeight").and_then(Value::as_u64) != Some(h)
                {
                    continue;
                }
                let Some(Some(hd)) = self.canon_header(cache, checks, c, h).await else {
                    continue;
                };
                if hd.get("hash").and_then(Value::as_str) != Some(bh.as_str())
                    || !block_time_is(
                        r.get("blockTime").and_then(Value::as_str),
                        hd.get("creationTime").and_then(Value::as_u64),
                    )
                {
                    continue;
                }
                // The event: the canonical block payload output's, never /poll's
                // re-rendering (a module reference's `refSpec` sorted). Unread: unconfirmed.
                let Ok(tx) = self.node_payload_tx(c, &hd, &rk, &mut cache.st).await else {
                    continue;
                };
                let Ok(mut q) = super::orphan_rows::with_payload_events(v, &tx, &rk) else {
                    continue;
                };
                // Ours' row as the compare normalized it: a modref's `refSpec` as a set on
                // both sides (`normalize`), as in the pair compare itself.
                let mut rn = r.clone();
                crate::normalize::refspec_as_set(&mut rn);
                crate::normalize::refspec_as_set(&mut q["events"]);
                if event_matches_node(&rn, &q, idx).is_ok() {
                    out.insert(row_key(r));
                }
            }
        }
        out
    }

    /// The window shift of one `/txs/events` offset page against chainweb-data (module docs):
    /// the verdict and the chainweb-data GETs it took, or why it does not hold.
    pub(crate) async fn cwd_offset_shift(
        &self,
        req: &Request,
        ta: &Target,
        tb: &Target,
        ours_page: Vec<Value>,
        stock_page: Vec<Value>,
    ) -> Result<(ShiftVerdict, usize), String> {
        if req.route != RouteKind::Events || tb.kind != TargetKind::ChainwebData {
            return Err("not a /txs/events page against chainweb-data".into());
        }
        let (offset, limit) =
            offset_paging(&req.path_and_query).ok_or("not an offset page with a limit")?;
        let chunks = prefix_chunks(offset, limit)
            .ok_or_else(|| format!("offset {offset} is past {SHIFT_STOCK_PAGES} pages"))?;
        let mut p = ShiftPages {
            limit,
            ours_page,
            stock_page,
            ..ShiftPages::default()
        };
        // Ours' refetches wait on ours' circuit breaker, as the primary fetch does.
        for (o, n) in &chunks {
            self.wait_backoff().await;
            p.ours_prefix
                .extend(self.shift_page(req, ta, *o, *n, true).await?);
            p.stock_prefix
                .extend(self.shift_page(req, tb, *o, *n, true).await?);
        }
        self.wait_backoff().await;
        p.ours_next = self
            .shift_page(req, ta, offset + limit, limit, false)
            .await?;
        p.stock_next = self
            .shift_page(req, tb, offset + limit, limit, false)
            .await?;
        ours_consistent(&p.ours_all())?;
        let ob = obligations(&p);
        if ob.ours_only.len() > NODE_GAP_CHECKS {
            return Err(format!("{} rows to read on the node", ob.ours_only.len()));
        }
        // One canonical-header budget and one node cut for the orphan reads and the row
        // checks.
        let mut checks = 0usize;
        let mut cache = CanonCache::default();
        let mut canon: HashMap<(u8, u64), Option<String>> = HashMap::new();
        for r in &ob.stock_unknown {
            if let (Some(c), Some(h)) = (row_chain(r), row_height(r)) {
                if canon.contains_key(&(c, h)) {
                    continue;
                }
                let Some(v) = self.canon_cached(&mut cache, &mut checks, c, h).await else {
                    return Err("the canonical-header budget ran out".into());
                };
                canon.insert((c, h), v);
            }
        }
        let verified = self
            .node_events_at_idx(req, &ob.ours_only, &mut cache, &mut checks)
            .await;
        let v = judge(&p, &canon, &verified)?;
        Ok((v, chunks.len() + 1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An event row: request key, idx, chain 0, height, block.
    pub(crate) fn ev(rk: &str, idx: u64, h: u64, block: &str) -> Value {
        json!({"requestKey": rk, "idx": idx, "chain": 0, "height": h, "blockHash": block,
            "name": "m.DISPATCH-ID", "params": [rk]})
    }

    #[test]
    fn offset_paging_reads_offset_and_limit_only_without_a_cursor() {
        assert_eq!(
            offset_paging("/txs/events?name=DISPATCH-ID&limit=250&offset=250"),
            Some((250, 250))
        );
        assert_eq!(offset_paging("/txs/events?name=X&limit=10"), None);
        assert_eq!(offset_paging("/txs/events?name=X&offset=10"), None);
        assert_eq!(offset_paging("/txs/events?limit=0&offset=10"), None);
        assert_eq!(offset_paging("/txs/events?limit=10&offset=x"), None);
        assert_eq!(
            offset_paging("/txs/events?limit=10&offset=10&next=abc"),
            None
        );
        assert_eq!(
            with_page("/txs/events?name=DISPATCH-ID&limit=250&offset=250", 0, 100),
            "/txs/events?name=DISPATCH-ID&limit=100&offset=0"
        );
        assert_eq!(prefix_chunks(0, 250), Some(vec![]));
        assert_eq!(prefix_chunks(250, 250), Some(vec![(0, 250)]));
        assert_eq!(prefix_chunks(30, 20), Some(vec![(0, 20), (20, 10)]));
        assert_eq!(prefix_chunks(750, 250).map(|c| c.len()), Some(3));
        assert_eq!(prefix_chunks(751, 250), None);
    }

    #[test]
    fn ours_consistency_needs_the_order_and_no_repeats() {
        let ok = [
            ev("b", 0, 10, "B10"),
            ev("b", 1, 10, "B10"),
            ev("a", 0, 10, "B10"),
            ev("z", 0, 9, "B9"),
        ];
        assert!(ours_consistent(&ok).is_ok());
        // A repeated (chain, request key, idx), even in another block.
        let dup = [ev("b", 0, 10, "B10"), ev("b", 0, 9, "X9")];
        assert!(ours_consistent(&dup).unwrap_err().contains("repeats"));
        // Height ascending, request key ascending in a height, idx descending in a tx.
        for bad in [
            [ev("a", 0, 9, "B9"), ev("a", 1, 10, "B10")],
            [ev("a", 0, 10, "B10"), ev("b", 0, 10, "B10")],
            [ev("a", 1, 10, "B10"), ev("a", 0, 10, "B10")],
        ] {
            assert!(ours_consistent(&bad).unwrap_err().contains("out of order"));
        }
    }

    type Canon = HashMap<(u8, u64), Option<String>>;

    /// The DISPATCH-ID shape: limit 4, offset 4. chainweb-data lists an orphan copy of c at
    /// height 9 before the page, so its page (e g f i) starts one row later than ours (f e i h):
    /// g is on ours' first page and h on chainweb-data's next one. Both lists end on the next
    /// page.
    fn shape() -> (ShiftPages, Canon, HashSet<RowKey>) {
        let (a, b, c) = (
            ev("a", 0, 10, "B10"),
            ev("b", 0, 10, "B10"),
            ev("c", 0, 9, "B9"),
        );
        let (e, f, g) = (
            ev("e", 0, 8, "B8"),
            ev("f", 0, 8, "B8"),
            ev("g", 0, 8, "B8"),
        );
        let (h, i, j) = (
            ev("h", 0, 7, "B7"),
            ev("i", 0, 7, "B7"),
            ev("j", 0, 6, "B6"),
        );
        let orphan_c = ev("c", 0, 9, "X9");
        let p = ShiftPages {
            limit: 4,
            ours_prefix: vec![b.clone(), a.clone(), c.clone(), g.clone()],
            ours_page: vec![f.clone(), e.clone(), i.clone(), h.clone()],
            ours_next: vec![j.clone()],
            stock_prefix: vec![a, b, orphan_c, c],
            stock_page: vec![e, g, f, i],
            stock_next: vec![h.clone(), j],
        };
        let canon = HashMap::from([((0, 9), Some("B9".to_string()))]);
        let verified = HashSet::from([row_key(&h)]);
        (p, canon, verified)
    }

    #[test]
    fn the_dispatch_id_shape_is_a_shift() {
        let (p, canon, verified) = shape();
        let ob = obligations(&p);
        assert_eq!(ob.stock_unknown.len(), 1, "{ob:?}");
        let rks: Vec<_> = ob
            .ours_only
            .iter()
            .map(|r| r["requestKey"].clone())
            .collect();
        assert_eq!(rks, vec![json!("h")]);
        let v = judge(&p, &canon, &verified).unwrap();
        assert_eq!(v.orphans.len(), 1);
        assert_eq!(v.ours_only[0]["requestKey"], "h");
        assert_eq!(v.stock_only[0]["requestKey"], "g");
        assert_eq!(v.stock_repeats, 0);
        assert_eq!(shift_entry(&v, 2).path, CWD_OFFSET_SHIFT_PATH);
    }

    /// limit 2, offset 4: chainweb-data's offset-2 query ends height 8 on e g, its offset-4
    /// query starts it on e again, and f is never shown. Ours lists f (the node confirms it).
    fn repeat_shape() -> ShiftPages {
        let (a, b) = (ev("a", 0, 10, "B10"), ev("b", 0, 9, "B9"));
        let (e, f, g) = (
            ev("e", 0, 8, "B8"),
            ev("f", 0, 8, "B8"),
            ev("g", 0, 8, "B8"),
        );
        let (h, i, k) = (
            ev("h", 0, 7, "B7"),
            ev("i", 0, 6, "B6"),
            ev("k", 0, 5, "B5"),
        );
        ShiftPages {
            limit: 2,
            ours_prefix: vec![a.clone(), b.clone(), g.clone(), f],
            ours_page: vec![e.clone(), h.clone()],
            ours_next: vec![i.clone(), k.clone()],
            stock_prefix: vec![a, b, e.clone(), g],
            stock_page: vec![e, h],
            stock_next: vec![i, k],
        }
    }

    #[test]
    fn a_boundary_repeat_counts_as_a_slot() {
        let p = repeat_shape();
        let verified = HashSet::from([row_key(&ev("f", 0, 8, "B8"))]);
        let v = judge(&p, &HashMap::new(), &verified).unwrap();
        assert_eq!(v.stock_repeats, 1);
        assert!(v.ours_only.is_empty() && v.stock_only.is_empty(), "{v:?}");
        // Ours lacking f as well (height 8 then has 3 slots and 2 rows of ours), its later rows
        // one place earlier: not a shift.
        let mut q = p.clone();
        q.ours_prefix = vec![
            ev("a", 0, 10, "B10"),
            ev("b", 0, 9, "B9"),
            ev("g", 0, 8, "B8"),
            ev("e", 0, 8, "B8"),
        ];
        q.ours_page = vec![ev("h", 0, 7, "B7"), ev("i", 0, 6, "B6")];
        q.ours_next = vec![ev("k", 0, 5, "B5"), ev("m", 0, 4, "B4")];
        let verified = HashSet::from([row_key(&ev("i", 0, 6, "B6"))]);
        let err = judge(&q, &HashMap::new(), &verified).unwrap_err();
        assert!(err.contains("slots"), "{err}");
    }

    #[test]
    fn a_page_reaching_the_edge_stays() {
        let mut p = repeat_shape();
        let verified = HashSet::from([row_key(&ev("f", 0, 8, "B8"))]);
        // chainweb-data's next page is full at height 7, the page's own lowest height.
        p.stock_next = vec![ev("h2", 0, 7, "B7"), ev("h1", 0, 7, "B7")];
        let err = judge(&p, &HashMap::new(), &verified).unwrap_err();
        assert!(err.contains("edge"), "{err}");
    }

    #[test]
    fn an_ours_only_row_the_node_does_not_confirm_stays() {
        let (p, canon, _) = shape();
        let err = judge(&p, &canon, &HashSet::new()).unwrap_err();
        assert!(err.contains("does not confirm"), "{err}");
    }

    #[test]
    fn ours_with_a_repeat_stays() {
        let (mut p, canon, verified) = shape();
        // Ours lists e twice: on its page and again on its next page.
        p.ours_next.insert(0, ev("e", 0, 8, "B8"));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("repeats"), "{err}");
        // A short page followed by more rows.
        let (mut p, canon, verified) = shape();
        p.ours_page.pop();
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("short page"), "{err}");
    }

    #[test]
    fn a_canonical_stock_row_ours_lacks_stays() {
        let (p, mut canon, verified) = shape();
        // The node says chainweb-data's other copy of c is the canonical one.
        canon.insert((0, 9), Some("X9".into()));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("does not list"), "{err}");
        // No canonical header read (budget spent): not settled.
        let err = judge(&p, &HashMap::new(), &verified).unwrap_err();
        assert!(err.contains("no canonical header"), "{err}");
    }

    #[test]
    fn ours_missing_a_row_stock_lists_stays() {
        let (mut p, mut canon, mut verified) = shape();
        // Ours never lists i: its page ends on h and j, nothing after. chainweb-data's next
        // page runs on to k at height 5, so the edge (5) leaves ours' page above it.
        p.ours_page = vec![
            ev("f", 0, 8, "B8"),
            ev("e", 0, 8, "B8"),
            ev("h", 0, 7, "B7"),
            ev("j", 0, 6, "B6"),
        ];
        p.ours_next = vec![];
        p.stock_next.push(ev("k", 0, 5, "B5"));
        canon.insert((0, 7), Some("B7".into()));
        verified.insert(row_key(&ev("j", 0, 6, "B6")));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("does not list"), "{err}");
    }

    /// Every read the node could give, so only the edge can refuse: canonical headers at
    /// every height and every row of ours confirmed.
    fn all_settled(p: &ShiftPages) -> (Canon, HashSet<RowKey>) {
        let mut canon: Canon = HashMap::new();
        for r in p.ours_all().iter().chain(&p.stock_all()) {
            let (h, b) = (row_height(r).unwrap(), r["blockHash"].as_str().unwrap());
            if b.starts_with('B') {
                canon.insert((0, h), Some(b.to_string()));
            }
        }
        (canon, key_set(&p.ours_all()))
    }

    /// The review's probe. limit 4, offset 4; the node holds height 10 {a,b}, 9 {c}, 8
    /// {e,f,g,h,i}, 7 {j,k,l,m}, 6 {x}, and ours wrongly lacks h. chainweb-data's next page
    /// comes back empty (or short) while ours' is full. With the edge from ours' full next page
    /// (6), height 8 would count 4 chainweb-data slots against ours' 4 rows and the page would
    /// pass with h missing; chainweb-data's last page bounds the edge, so it is refused.
    #[test]
    fn a_short_stock_next_page_while_ours_is_full_stays() {
        let r8 = |k: &str| ev(k, 0, 8, "B8");
        let r7 = |k: &str| ev(k, 0, 7, "B7");
        let mut p = ShiftPages {
            limit: 4,
            ours_prefix: vec![
                ev("b", 0, 10, "B10"),
                ev("a", 0, 10, "B10"),
                ev("c", 0, 9, "B9"),
                r8("i"),
            ],
            ours_page: vec![r8("g"), r8("f"), r8("e"), r7("m")],
            ours_next: vec![r7("l"), r7("k"), r7("j"), ev("x", 0, 6, "B6")],
            stock_prefix: vec![
                ev("a", 0, 10, "B10"),
                ev("b", 0, 10, "B10"),
                ev("c", 0, 9, "X9"),
                ev("c", 0, 9, "B9"),
            ],
            stock_page: vec![r8("e"), r8("f"), r8("g"), r8("i")],
            stock_next: vec![],
        };
        let (canon, verified) = all_settled(&p);
        assert_eq!(p.edge(), Some(8));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("edge"), "{err}");
        // A short next page instead of an empty one: the edge is its lowest height (7).
        p.stock_next = vec![r7("m")];
        let (canon, verified) = all_settled(&p);
        assert_eq!(p.edge(), Some(7));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("edge"), "{err}");
    }

    /// Both next pages short. The node holds height 10 {a,b}, 9 {c}, 8 {e,f,g}, 7 {h,i,j};
    /// ours lacks h, and chainweb-data's list stops early at height 7 without it. Counting
    /// height 7 would match (i, j on both sides) and hide h; it is chainweb-data's lowest
    /// height, so it is not above the edge and ours' page reaching it is refused.
    #[test]
    fn both_next_pages_short_and_ours_lacking_a_row_at_the_lowest_height_stays() {
        let r8 = |k: &str| ev(k, 0, 8, "B8");
        let r7 = |k: &str| ev(k, 0, 7, "B7");
        let p = ShiftPages {
            limit: 4,
            ours_prefix: vec![
                ev("b", 0, 10, "B10"),
                ev("a", 0, 10, "B10"),
                ev("c", 0, 9, "B9"),
                r8("g"),
            ],
            ours_page: vec![r8("f"), r8("e"), r7("j"), r7("i")],
            ours_next: vec![],
            stock_prefix: vec![
                ev("a", 0, 10, "B10"),
                ev("b", 0, 10, "B10"),
                ev("c", 0, 9, "X9"),
                ev("c", 0, 9, "B9"),
            ],
            stock_page: vec![r8("e"), r8("f"), r8("g"), r7("i")],
            stock_next: vec![r7("j")],
        };
        let (canon, verified) = all_settled(&p);
        assert_eq!(p.edge(), Some(7));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("edge"), "{err}");
    }

    #[test]
    fn the_edge_is_an_option_and_height_0_is_an_edge() {
        let mut p = ShiftPages {
            limit: 2,
            ..ShiftPages::default()
        };
        assert_eq!(p.edge(), None);
        assert!(above_edge(0, None));
        p.stock_page = vec![ev("a", 0, 1, "B1"), ev("g", 0, 0, "G0")];
        assert_eq!(p.edge(), Some(0));
        assert!(above_edge(1, Some(0)) && !above_edge(0, Some(0)));
        // A full next page of ours below chainweb-data's lowest height does not lower it.
        p.ours_next = vec![ev("a", 0, 1, "B1"), ev("g", 0, 0, "G0")];
        p.stock_next = vec![ev("b", 0, 3, "B3")];
        assert_eq!(p.edge(), Some(3));
    }

    #[test]
    fn a_row_leaving_the_compare_differs_from_stocks_copy_stays() {
        // h (ours' page) is on chainweb-data's next page: ours' copy has another module hash.
        let (mut p, canon, mut verified) = shape();
        p.ours_page[3]["moduleHash"] = json!("other");
        verified.insert(row_key(&p.ours_page[3]));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("copy"), "{err}");
        // g (chainweb-data's page) is on ours' first page: ours' copy has other params.
        let (mut p, canon, verified) = shape();
        p.ours_prefix[3]["params"] = json!(["not g"]);
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("copy"), "{err}");
        // A copy equal after the normalisation (an integer written as a float) passes.
        let (mut p, canon, verified) = shape();
        p.stock_page[1]["idx"] = json!(0.0);
        assert!(judge(&p, &canon, &verified).is_ok());
    }

    /// Numbers compare as exact decimals, as in the chainweb-data compare: values equal as
    /// f64 are still a difference.
    #[test]
    fn a_copy_differing_past_f64_precision_stays() {
        // `json!` of a float literal would go through f64; parse the text exactly.
        let num = |t: &str| -> Value { serde_json::from_str(t).unwrap() };
        for (ours, stock) in [
            ("1234567.123456789012", "1234567.123456789011"),
            ("9007199254740993", "9007199254740992"),
        ] {
            assert_eq!(
                num(ours).as_f64(),
                num(stock).as_f64(),
                "{ours}: equal as f64"
            );
            // g leaves the compare: on chainweb-data's page, on ours' first page.
            let (mut p, canon, verified) = shape();
            p.ours_prefix[3]["params"] = json!(["g", num(ours)]);
            p.stock_page[1]["params"] = json!(["g", num(stock)]);
            let err = judge(&p, &canon, &verified).unwrap_err();
            assert!(err.contains("copy"), "{ours} vs {stock}: {err}");
            assert!(!same_row(&p.ours_prefix[3], &p.stock_page[1]));
            // Control: the same exact value in another text form passes.
            let (mut p, canon, verified) = shape();
            p.ours_prefix[3]["params"] = json!(["g", num(ours)]);
            p.stock_page[1]["params"] = json!(["g", num(&format!("{ours}e0"))]);
            assert!(judge(&p, &canon, &verified).is_ok(), "{ours}");
        }
    }

    #[test]
    fn block_time_is_the_header_creation_time_to_the_microsecond() {
        let us = 1_704_067_200_500_000u64; // 2024-01-01T00:00:00.5Z
        assert!(block_time_is(Some("2024-01-01T00:00:00.5Z"), Some(us)));
        assert!(block_time_is(Some("2024-01-01T00:00:00.500000Z"), Some(us)));
        assert!(block_time_is(
            Some("2024-01-01T00:00:00Z"),
            Some(1_704_067_200_000_000)
        ));
        // The fraction dropped or cut short, another second, another unit: not equal.
        assert!(!block_time_is(Some("2024-01-01T00:00:00Z"), Some(us)));
        assert!(!block_time_is(Some("2024-01-01T00:00:01.5Z"), Some(us)));
        assert!(!block_time_is(
            Some("2024-01-01T00:00:00.5Z"),
            Some(us / 1_000)
        ));
        assert!(!block_time_is(
            Some("2024-01-01T00:00:00.500001Z"),
            Some(us)
        ));
        assert!(!block_time_is(None, Some(us)));
        assert!(!block_time_is(Some("2024-01-01T00:00:00.5Z"), None));
        assert!(!block_time_is(Some("yesterday"), Some(us)));
    }

    /// `/txs/events` ignores `chain`, `requestkey` and `blockhash` (chainweb-data's
    /// `eventSearchCond` and kdx-api `compat/events.rs` read neither), so they select every
    /// row, one on another chain, another request key or another block included.
    #[test]
    fn events_ignores_chain_requestkey_and_blockhash() {
        let mut row = ev("rk1", 0, 7_286_804, "bh1");
        row["chain"] = json!(2);
        for q in [
            "/txs/events?chain=1&limit=50",
            "/txs/events?chain=1",
            "/txs/events?chain=x",
            "/txs/events?chain=01",
            "/txs/events?requestkey=bogus",
            "/txs/events?blockhash=bogus",
            "/txs/events?chain=1&requestkey=bogus&blockhash=bogus&modulename=m",
        ] {
            assert_eq!(event_selection(q, &row), Selection::Selected, "{q}");
        }
        assert!(event_row_fits_query("/txs/events?chain=1", &row));
        // `height` is not a parameter the route reads, so it is unprovable, as before.
        assert!(matches!(
            event_selection("/txs/events?chain=1&height=7286804&limit=50", &row),
            Selection::NotProvable(_)
        ));
        // A parameter given twice stays unprovable.
        assert!(matches!(
            event_selection("/txs/events?chain=1&chain=2", &row),
            Selection::NotProvable(_)
        ));
    }

    /// The filters the route does read still exclude a row.
    #[test]
    fn events_height_bounds_and_modulename_still_exclude() {
        let row = ev("rk1", 0, 100, "bh1");
        for q in [
            "/txs/events?minheight=101",
            "/txs/events?maxheight=99",
            "/txs/events?modulename=other",
            "/txs/events?chain=0&modulename=other",
            "/txs/events?name=NOPE",
        ] {
            assert!(
                matches!(event_selection(q, &row), Selection::Excluded(_)),
                "{q}"
            );
        }
        for q in [
            "/txs/events?minheight=100&maxheight=100",
            "/txs/events?modulename=m",
        ] {
            assert_eq!(event_selection(q, &row), Selection::Selected, "{q}");
        }
    }
}
