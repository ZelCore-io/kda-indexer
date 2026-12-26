//! Ours' refusal of a `/txs/search` answer over its response cap (kdx-api `server.rs`,
//! `max_body_mb`): `503 response larger than 8 MB: narrow the query`. chainweb-data has no such
//! cap; ours refuses on purpose. It is the visible allowlisted hit [`SEARCH_CAP_PATH`] (id
//! `search-response-cap-refusal`) instead of an `a-error` only when all hold:
//!
//! - the route, status and body are exactly that refusal ([`is_cap_refusal`]);
//! - a replica peer refuses the same request the same way: one that serves it, or fails in
//!   another way, contradicts ours;
//! - the answer really is over the cap: ours serves the same rows in pages of [`PAGE_ROWS`],
//!   each row once and none the query provably does not select, and together they are larger
//!   than the cap ([`Ctx::search_cap_proof`]). Both hosts run one build, so a small answer
//!   wrongly refused would be refused by both: the peer alone proves nothing.
//!
//! On the node pair a sample of the pages' rows (at most 19 with the default
//! `node_rows_item_reads`) also goes through the node's row checks (`node_rows`): one the node
//! contradicts is a `node-diff`, and the hit needs every sampled row proven. A failed node read
//! is `node-unreachable`; a spent read budget or a row the node cannot prove is
//! `node-unprovable`. Rows outside the sample are not checked against the node.
//!
//! The proofs of one run read at most [`RUN_PAGES`] pages (`kda-compare run` refills it each
//! hour, with the node rows budget); past that a refusal stays an `a-error`.
//!
//! Any other 5xx, and a stock pair, stay `a-error`. No answer was compared: the hourly check
//! counts the hit as `refused-over-cap`, outside its coverage floors.

use super::*;

/// The visible hit's diff path.
pub(crate) const SEARCH_CAP_PATH: &str = "/~search-response-cap-refusal";
/// Ours' response cap (kdx-api's default `max_body_mb`), and its refusal's text.
const CAP_BYTES: usize = 8 << 20;
const CAP_REFUSAL: &str = "response larger than 8 MB: narrow the query";
/// kdx-api's default and maximum `limit` of `/txs/search`.
const DEFAULT_ROWS: usize = 10;
const MAX_ROWS: usize = 250;
/// Rows per page of the size proof. A request for no more rows than this is never accepted.
const PAGE_ROWS: usize = 25;
/// Pages of one size proof at most: the ten that hold [`MAX_ROWS`], and as many again that
/// the server cut short.
const MAX_PAGES: usize = 2 * MAX_ROWS / PAGE_ROWS;
/// Pages the size proofs of one run read at most, over all requests and pairs.
pub(crate) const RUN_PAGES: usize = 200;

/// True when ours answered `/txs/search` with exactly its response cap's refusal.
pub(super) fn is_cap_refusal(req: &Request, pa: &Paged) -> bool {
    req.route == RouteKind::Search
        && pa
            .pages
            .first()
            .is_some_and(|p| p.status == 503 && p.body.as_ref() == CAP_REFUSAL.as_bytes())
}

/// The rows `path_and_query` asks for at most, as ours reads its `limit`.
fn asked_rows(path_and_query: &str) -> Option<usize> {
    let q = path_and_query.split_once('?').map_or("", |(_, q)| q);
    let mut limits = url::form_urlencoded::parse(q.as_bytes()).filter(|(k, _)| k == "limit");
    match (limits.next(), limits.next()) {
        (None, _) => Some(DEFAULT_ROWS),
        (Some((_, v)), None) => v.parse::<usize>().ok().map(|n| n.min(MAX_ROWS)),
        _ => None,
    }
}

/// `path_and_query` with its `limit` set to `n`.
fn with_limit(path_and_query: &str, n: usize) -> String {
    let (p, q) = path_and_query
        .split_once('?')
        .unwrap_or((path_and_query, ""));
    let mut parts: Vec<String> = q
        .split('&')
        .filter(|s| !s.is_empty() && !s.starts_with("limit="))
        .map(str::to_string)
        .collect();
    parts.push(format!("limit={n}"));
    format!("{p}?{}", parts.join("&"))
}

/// Why the size proof did not hold.
enum Unproven {
    /// Ours' search gate refused a page ([`is_search_gate_refusal`]).
    Busy(Paged),
    Why(String),
}

impl Ctx {
    /// Ours answered `pa`, its response cap's refusal ([`is_cap_refusal`]), on a replica pair
    /// (`peer`: the peer's answer) or the node pair (`None`). See the module notes.
    pub(super) async fn search_cap_refused(
        &self,
        req: &Request,
        ta: &Target,
        b_name: &str,
        pa: &Paged,
        peer: Option<&anyhow::Result<Paged>>,
    ) -> Outcome {
        let fail = |why: &str| {
            let msg = format!("refused as over the response cap, but {why}");
            self.a_error(req, ta, b_name, Some(pa), &msg)
        };
        let unanswered = match peer {
            None => None,
            Some(Ok(b)) if is_cap_refusal(req, b) => None,
            // The peer's own gate: it neither served nor refused this answer.
            Some(Ok(b)) if is_search_gate_refusal(req, b) => {
                Some("the peer's search gate refused it".to_string())
            }
            Some(Ok(b)) => {
                return fail(&format!(
                    "{b_name} answered HTTP {} without that refusal",
                    b.pages[0].status
                ))
            }
            Some(Err(e)) if e.is::<crate::target::BodyOverCap>() => {
                return fail(&format!("{b_name} served it: {e:#}"))
            }
            Some(Err(e)) => Some(format!("{e:#}")),
        };
        let (pages, bytes) = match self.search_cap_proof(req, ta).await {
            Ok(x) => x,
            Err(Unproven::Busy(p)) => return self.a_search_busy(req, ta, b_name, &p),
            Err(Unproven::Why(w)) => return fail(&w),
        };
        if let Some(why) = unanswered {
            return self.b_error(req, ta, b_name, Some(pa), &why, String::new());
        }
        let listed = pages.items.as_array().map_or(0, Vec::len);
        if peer.is_none() {
            // The node alone judges here (the peer may be down): only a complete proof accepts.
            let (o, st) = self.rows_vs_node_stats(req, ta, &pages).await;
            if o.class != "match" {
                return o;
            }
            if st.checked < st.sampled {
                return self.rows_outcome_as(
                    req,
                    ta,
                    &pages,
                    Vec::new(),
                    &st,
                    node_rows::NODE_UNPROVABLE,
                );
            }
        }
        let note = format!(
            "refused as over the response cap: its first {listed} rows, read in pages of \
             {PAGE_ROWS}, are {bytes} bytes (cap {CAP_BYTES}); not compared"
        );
        self.a_refusal_hit(req, ta, b_name, pa, SEARCH_CAP_PATH, CAP_REFUSAL, &note)
            .unwrap_or_else(|| fail("the allowlist has no entry for it"))
    }

    /// Takes one page from the run's [`RUN_PAGES`]; false once they are spent.
    fn take_search_cap_page(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        self.search_cap_pages
            .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1))
            .is_ok()
    }

    /// Reads the rows of a refused search from ours in pages of [`PAGE_ROWS`], up to the rows
    /// it asked for, until they are larger than the cap as one answer: those pages and the
    /// bytes so far.
    async fn search_cap_proof(
        &self,
        req: &Request,
        ta: &Target,
    ) -> Result<(Paged, usize), Unproven> {
        let why = |w: String| Unproven::Why(w);
        let mut left =
            asked_rows(&req.path_and_query).ok_or_else(|| why("its limit does not read".into()))?;
        if left <= PAGE_ROWS {
            return Err(why(format!("it asks for {left} rows only")));
        }
        let mut seen = std::collections::HashSet::new();
        let (mut rows, mut pages) = (Vec::new(), Vec::new());
        let mut next: Option<String> = None;
        // The answer as one array: its brackets, the rows and the commas between them.
        let mut bytes = 2;
        for _ in 0..MAX_PAGES {
            if !self.take_search_cap_page() {
                return Err(why(format!(
                    "the size proofs' cap of {RUN_PAGES} pages per run is reached"
                )));
            }
            let mut path = with_limit(&req.path_and_query, left.min(PAGE_ROWS));
            if let Some(t) = &next {
                path = crate::diff::with_next(&path, t);
            }
            let page = ta
                .get(&path)
                .await
                .map_err(|e| why(format!("a page of its rows failed: {e:#}")))?;
            self.count_request(req.route.as_str(), &ta.name, 1);
            let one = Paged {
                items: page.json().unwrap_or(Value::Null),
                pages: vec![page],
                truncated: false,
                boundary_dups: 0,
            };
            if is_search_gate_refusal(req, &one) {
                return Err(Unproven::Busy(one));
            }
            let page = one.pages.into_iter().next().expect("one page");
            let (200, Value::Array(got)) = (page.status, one.items) else {
                return Err(why(format!(
                    "a page of its rows answered HTTP {}",
                    page.status
                )));
            };
            if got.len() > left.min(PAGE_ROWS) {
                return Err(why("a page holds more rows than asked".into()));
            }
            for r in &got {
                let rk = r.get("requestKey").and_then(Value::as_str);
                let (Some(rk), Some(c)) = (rk, row_chain(r)) else {
                    return Err(why("a row has no request key or chain".into()));
                };
                if !seen.insert((c, rk.to_string())) {
                    return Err(why(format!("its pages repeat {rk} on chain {c}")));
                }
                node_rows::search_selects(&req.path_and_query, r).map_err(why)?;
            }
            if !got.is_empty() {
                bytes += page.body.len().saturating_sub(2) + usize::from(!rows.is_empty());
            }
            left -= got.len();
            rows.extend(got);
            next = page.next_token().map(str::to_string);
            pages.push(page);
            if bytes > CAP_BYTES {
                let all = Paged {
                    pages,
                    items: Value::Array(rows),
                    truncated: false,
                    boundary_dups: 0,
                };
                return Ok((all, bytes));
            }
            if left == 0 || next.is_none() {
                break;
            }
        }
        Err(why(format!(
            "its {} rows read in small pages are {bytes} bytes (cap {CAP_BYTES})",
            rows.len()
        )))
    }
}
