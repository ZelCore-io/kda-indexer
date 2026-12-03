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
//! chainweb-data GETs, through the target's rate limit). The edge is the higher of the two
//! sides' lowest heights on their next page (a side whose next page is short listed
//! everything: no edge of its own). It then requires:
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
//!   row's block at its height, the tx's event at the row's `idx` has the row's name and
//!   params, and the node's canonical header there is that block (coinbase rows are never
//!   verified, so they never pass).
//!
//! With one offset query per page, each height above the lowest height of the last full page
//! fills exactly its row count of slots across the pages (a repeat at a page boundary stands
//! for a row skipped there). Slots no more than ours' rows, with every row chainweb-data shows
//! one ours lists, prove ours lists every canonical row chainweb-data holds above the edge, and
//! every extra row of ours is on the node: ours' offset is right, and the shift is
//! chainweb-data's own (its repeats, skips and orphans earlier in the order).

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

    /// The edge: the higher of the two sides' lowest heights on a full next page (0 for a side
    /// whose next page is short: it listed everything).
    fn edge(&self) -> u64 {
        let lo = |v: &[Value]| {
            if v.len() >= self.limit {
                v.iter().filter_map(row_height).min().unwrap_or(0)
            } else {
                0
            }
        };
        lo(&self.ours_next).max(lo(&self.stock_next))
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
    let above = |r: &Value| row_height(r).is_some_and(|h| h > e);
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
    let e = p.edge();
    if p.ours_page
        .iter()
        .chain(&p.stock_page)
        .any(|r| row_height(r).is_none_or(|h| h <= e))
    {
        return Err(format!("a page row at or below the edge {e}"));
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
        if let Some(h) = row_height(&r).filter(|h| *h > e) {
            *slots.entry(h).or_default() += 1;
        }
    }
    let mut ours_at: HashMap<u64, usize> = HashMap::new();
    for r in p.ours_all() {
        if let Some(h) = row_height(&r).filter(|h| *h > e) {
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

    /// Ours' event rows the node confirms one by one: `/poll` puts the request key in the
    /// row's block at the row's height, the tx's event at the row's `idx` has the row's
    /// (qualified) name and params, and the node's canonical header at (chain, height) is that
    /// block. Coinbase rows (no request key to poll) are never confirmed.
    pub(crate) async fn node_events_at_idx(
        &self,
        req: &Request,
        rows: &[Value],
    ) -> HashSet<RowKey> {
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let mut by_chain: HashMap<u8, Vec<&Value>> = HashMap::new();
        for r in rows {
            match (s(r, "requestKey"), row_chain(r)) {
                (Some(rk), Some(c)) if rk != "<coinbase>" => by_chain.entry(c).or_default().push(r),
                _ => {}
            }
        }
        let mut cache = HashMap::new();
        let mut checks = 0usize;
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
                let mut want = json!({"name": r.get("name"), "params": r.get("params")});
                numbers_as_f64(&mut want);
                let mut evs = oracle::v1txs_events(v);
                numbers_as_f64(&mut evs);
                if evs.get(idx as usize) != Some(&want) {
                    continue;
                }
                let canon = self.canon_cached(&mut cache, &mut checks, c, h).await;
                if canon.flatten().as_deref() == Some(bh.as_str()) {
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
        for (o, n) in &chunks {
            p.ours_prefix
                .extend(self.shift_page(req, ta, *o, *n, true).await?);
            p.stock_prefix
                .extend(self.shift_page(req, tb, *o, *n, true).await?);
        }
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
        let mut canon: HashMap<(u8, u64), Option<String>> = HashMap::new();
        let mut checks = 0usize;
        for r in &ob.stock_unknown {
            if let (Some(c), Some(h)) = (row_chain(r), row_height(r)) {
                if canon.contains_key(&(c, h)) {
                    continue;
                }
                let Some(v) = self.canon_cached(&mut canon, &mut checks, c, h).await else {
                    return Err("the canonical-header budget ran out".into());
                };
                canon.insert((c, h), v);
            }
        }
        let verified = self.node_events_at_idx(req, &ob.ours_only).await;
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
        // Ours never lists i: its page ends on h and j, nothing after.
        p.ours_page = vec![
            ev("f", 0, 8, "B8"),
            ev("e", 0, 8, "B8"),
            ev("h", 0, 7, "B7"),
            ev("j", 0, 6, "B6"),
        ];
        p.ours_next = vec![];
        canon.insert((0, 7), Some("B7".into()));
        verified.insert(row_key(&ev("j", 0, 6, "B6")));
        let err = judge(&p, &canon, &verified).unwrap_err();
        assert!(err.contains("does not list"), "{err}");
    }
}
