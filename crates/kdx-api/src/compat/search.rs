//! `/txs/search` (chainweb-data `searchTxs`): `search` finds txs whose own exec code contains
//! the pattern (`LIKE '%search%'`, `%` and `_` wildcards); `pactid` lists the
//! `cont` txs of a defpact.
//!
//! `search`: `[TxSummary]`, height desc then requestKey desc, limit 10 (max 250), offset up
//! to 10,000 or `next`, `Chainweb-Next`. Candidates come from the code index (3-gram
//! prefilter, verified by the LIKE matcher, expanded through the `code` postings) when the
//! pattern has a literal run of 3 or more characters. When the index cannot vouch for every
//! match (fallback mode below its threshold, lag, a stale mark) its hits are served marked
//! truncated; with no hit, or no 3-character run, the bounded newest-first scan runs
//! (`search.max_scan_heights`, `search.timeout_ms`). Either path answers what it found with
//! `X-Search-Truncated: true` when the deadline or a cap cut it, plus `Chainweb-Next` when
//! there is more to read. A cut ends at a whole height, never inside the listed range: when
//! the candidate cap leaves bodies out, the index hits are served only above
//! `complete_above` (the highest height a left-out body can reach) and the page ends with a
//! height-done token there; when that leaves no height (the window reaches the upper
//! expansion window, where any body can have a tx), the bounded scan answers.
//! Genesis-block txs are listed, as chainweb-data does (6E-F); the other compat list routes
//! hide them. chainweb-data also matches `cont` txs through their initial tx's code; this route does
//! not (allowlist class `search-cont-history`).
//!
//! `pactid`: the `cont` txs whose `payload.cont.pactId` is the given one (the starter is
//! excluded), successful first, then height desc (ties: request key ascending), limit 50
//! (max 50, the newest 1,000 txs of the pact considered); height and paging
//! parameters are ignored and no `Chainweb-Next` is sent, as chainweb-data does. When that
//! cap cut the walk the answer carries `X-Search-Truncated: true`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Extension;
use kdx_types::record::{BlockRecord, TxRecord};
use kdx_types::{Hash32, TxKey};
use serde_json::Value;

use super::schemas::{ExecutionStrategy, LimitErrors, PagingParams, TxSummary};
use super::{
    aeson, check_strategy, collect_page, int_param, page_response, paging, recent,
    resume_exhausted, resume_max, shapes, store_floor, text, Candidates, Like, Page, Paging,
    Params, RowSource, ScanLimits, SEARCH_TRUNCATED,
};
use crate::search::{check_pattern, index_covers, lagging, rejected, ClientIp, SearchCtx};
use crate::server::ApiState;
use crate::store::{CodeHit, PostingQuery, View};
use crate::ApiResult;

/// `pactid` rows answered at most (chainweb-data's limit).
pub const PACT_LIMIT: i128 = 50;
/// Txs of one defpact read at most: the newest ones.
pub const PACT_CAP: usize = 1_000;

/// Search transactions by code, or list a defpact
///
/// chainweb-data `searchTxs`. Exactly one of `search` and `pactid`: neither answers
/// `404 You must specify a search string`, both `400 You should only specify a pactid or a
/// search string, not both!`.
///
/// `search`: a JSON array of `TxSummary` for the transactions whose own exec code contains
/// the pattern (a `LIKE` pattern: `%`, `_`, `\` escapes; at most 256 characters and 8 `%`),
/// height descending then request key descending. A pattern with a literal run of 3
/// characters uses the code index; when the index may miss matches (fallback mode below its
/// length threshold, or it trails the tip) its verified hits are served with
/// `X-Search-Truncated: true`. With no index hit, or no 3-character run, a bounded
/// newest-first scan runs (`search.max_scan_heights`, `search.timeout_ms`). A cut
/// answer carries `X-Search-Truncated: true` and, when there is more, `Chainweb-Next`.
/// A cut never leaves a hole: the answer lists every match from its first row's height
/// down to the height where it stops (a whole height), and `Chainweb-Next` resumes below
/// that height. When more code bodies match than the candidate cap (`search.max_candidates`)
/// admits, the index serves only the heights the bodies it kept cover completely, and the
/// bounded scan answers when no height is covered (as near the tip).
/// Genesis transactions are listed here (the other list routes hide them). Difference from
/// chainweb-data: its `cont` transactions also match through the initial code of their
/// defpact; here they do not. The route takes one slot of the search gate (`503` when
/// `search.concurrency` searches run, `429` when the client already runs `search.per_client`).
///
/// `pactid`: the `cont` transactions of the defpact (the starting transaction excluded),
/// successful ones first, then height descending (ties: request key ascending), at most 50.
/// Only the newest 1,000 transactions of the pact are read, so an old successful
/// continuation of a pact with more transactions may be missing; such an answer carries
/// `X-Search-Truncated: true`. Height and paging parameters are ignored and no
/// `Chainweb-Next` is sent, as in chainweb-data. A value that is not a pact id matches
/// nothing (an empty array).
#[utoipa::path(
    get,
    path = "/txs/search",
    operation_id = "compat_search",
    tag = "search",
    params(
        ("search" = Option<String>, Query, description = "LIKE pattern matched against the exec code."),
        ("pactid" = Option<String>, Query, description = "Defpact id (base64url hash); the `limit` is capped at 50."),
        PagingParams,
        ("Chainweb-Execution-Strategy" = Option<ExecutionStrategy>, Header, description = "Accepted and ignored. Any other value is `400 Unknown Chainweb-Execution-Strategy: ...`."),
    ),
    responses(
        (status = 200, description = "Transaction summaries", body = Vec<TxSummary>, content_type = "application/json",
            headers(
                ("Chainweb-Next" = String, description = "Token of the next page (`search` only); absent on the last page."),
                ("X-Search-Truncated" = String, description = "`true` when the scan deadline or a cap cut the answer short, or the code index served hits that may not be every match (fallback mode, lag). A cut answer ends at a whole height: every match above it is listed, and `Chainweb-Next` resumes below it."),
            )),
        (status = 400, description = "Both `search` and `pactid`, a parameter that does not parse, a pattern that is too long or has too many `%`, `offset` above 10,000, `next` with `offset`, or an invalid `next`", body = String, content_type = "text/plain"),
        (status = 404, description = "`You must specify a search string`: neither `search` nor `pactid`", body = String, content_type = "text/plain"),
        LimitErrors,
    )
)]
pub async fn handler(
    State(st): State<Arc<ApiState>>,
    Extension(ctx): Extension<Arc<SearchCtx>>,
    ClientIp(ip): ClientIp,
    crate::search::SearchDeadline(until): crate::search::SearchDeadline,
    headers: HeaderMap,
    Query(q): Query<Vec<(String, String)>>,
) -> Response {
    let p = Params::new(q);
    // servant parses every declared parameter before the handler runs.
    for k in ["limit", "offset", "minheight", "maxheight"] {
        if let Err(r) = int_param(&p, k) {
            return r;
        }
    }
    match (p.get("search"), p.get("pactid")) {
        (None, None) => text(StatusCode::NOT_FOUND, "You must specify a search string"),
        (Some(_), Some(_)) => text(
            StatusCode::BAD_REQUEST,
            "You should only specify a pactid or a search string, not both!",
        ),
        (None, Some(pid)) => by_pact(st, &p, pid.to_owned()).await,
        (Some(s), None) => {
            let pg = match paging(&p, false) {
                Ok(pg) => pg,
                Err(r) => return r,
            };
            if let Err(r) = check_strategy(&headers) {
                return r;
            }
            if let Err(t) = check_pattern("search", s) {
                return text(StatusCode::BAD_REQUEST, t);
            }
            let permit = match ctx.gate.acquire(ip, until).await {
                Ok(p) => p,
                Err(r) => return r,
            };
            let raw = s.to_owned();
            let res = st
                .read_heavy_until(permit.deadline(), move |view| {
                    let _permit = permit;
                    search_page(view, &ctx, &raw, &pg)
                })
                .await;
            match res {
                Ok(page) => page_response(page),
                Err(e) => e.into_response(),
            }
        }
    }
}

/// One `TxSummary` row per user tx; with `like`, only txs whose own exec code matches it
/// (the scan path); with `hashes`, only txs whose exec code hashes to one of them (the index
/// path: posting entities are 8-byte prefixes).
struct Summaries {
    like: Option<Like>,
    hashes: Option<HashSet<[u8; 16]>>,
}

impl RowSource for Summaries {
    fn rows(&mut self, _view: &View, r: &TxRecord) -> ApiResult<Vec<(u16, i64)>> {
        if r.key.is_coinbase() || r.request_key.is_none() {
            return Ok(Vec::new());
        }
        let Some(code) = kdx_search::exec_code(r) else {
            return Ok(Vec::new());
        };
        if self.like.as_ref().is_some_and(|l| !l.matches(&code)) {
            return Ok(Vec::new());
        }
        if self
            .hashes
            .as_ref()
            .is_some_and(|h| !h.contains(&kdx_types::blake2b_128(code.as_bytes())))
        {
            return Ok(Vec::new());
        }
        Ok(vec![(0, 0)])
    }

    fn idx_of_sub(&self, _k: TxKey, _sub: u16) -> i64 {
        0
    }

    fn lists_genesis(&self) -> bool {
        true
    }

    fn render(
        &mut self,
        view: &View,
        r: &TxRecord,
        b: &BlockRecord,
        _sub: u16,
    ) -> ApiResult<Value> {
        match shapes::tx_detail(view, r, b)? {
            Some(d) => Ok(recent::summary(&d)),
            None => Err(crate::ApiError::Internal(anyhow::anyhow!(
                "search row {:?} without a parsed cmd",
                r.key
            ))),
        }
    }
}

/// What the code index offers for a pattern.
pub enum IndexPath {
    /// Verified candidate bodies.
    Hits {
        hits: Vec<CodeHit>,
        rebuilt_through: Option<u32>,
        /// Set when the candidate cap or a deadline left bodies out: the hits are every
        /// match only at heights above this one (`kdx_search::Candidates::complete_above`,
        /// clamped to u32).
        complete_above: Option<u32>,
        /// The index trails the tip or is marked stale (see `search::lagging`).
        lagging: bool,
        /// The index holds every body the pattern can match (`search::index_covers`), read
        /// from the same snapshot as the hits.
        covers: bool,
    },
    /// The candidate query ran out of time.
    Timeout,
    /// No index, or it cannot answer this pattern completely: scan.
    None,
}

/// Ask the code index for `raw` with heights `min..=max`. The hits are verified; whether
/// they are every match is the caller's call (`lagging`, and `search::index_covers` for a
/// fallback-mode index that leaves short bodies out). `complete_only`: the caller serves
/// only complete heights, so the index gives up without verifying once none can be
/// (`kdx_search::Searcher::complete_candidates`), leaving the budget to the scan.
pub fn index_path(
    view: &View,
    ctx: &SearchCtx,
    raw: &str,
    (min, max): (Option<u32>, Option<u32>),
    until: Instant,
    complete_only: bool,
) -> IndexPath {
    let Some(s) = ctx.index.get() else {
        return IndexPath::None;
    };
    let tip = view.max_data_height().ok().flatten();
    let built_through = ctx
        .index
        .built_through()
        .or(Some(s.manifest.built_through_height));
    // A swapped range under the index is treated like lag: compat scans, native says
    // `partial: true`, until a rebuild clears the mark.
    let stale = ctx
        .index
        .stale_from()
        .or(s.manifest.stale_from_height)
        .is_some();
    let lagging = lagging(tip, built_through) || stale;
    let covers = index_covers(&s.manifest, raw);
    let w = kdx_search::Window {
        lo: u64::from(min.unwrap_or(0)),
        hi: max.map_or(u64::MAX, u64::from),
        upper_from: u64::from(view.code_upper_from(s.manifest.rebuilt_through_height)),
    };
    let like = Like::new(raw);
    let found = if complete_only {
        s.complete_candidates(&like, w, until)
    } else {
        s.candidates(&like, w, until)
    };
    match found {
        Ok(c) => {
            if c.truncated {
                rejected("cap");
            }
            let clamp = |h: u64| u32::try_from(h).unwrap_or(u32::MAX);
            IndexPath::Hits {
                hits: c
                    .hashes
                    .iter()
                    .map(|(hash, f, l)| CodeHit {
                        hash: *hash,
                        first_h: clamp(*f),
                        last_h: clamp(*l),
                    })
                    .collect(),
                rebuilt_through: s.manifest.rebuilt_through_height,
                complete_above: c.complete_above.map(clamp),
                lagging,
                covers,
            }
        }
        Err(kdx_search::SearchError::Timeout) => {
            rejected("timeout");
            IndexPath::Timeout
        }
        Err(kdx_search::SearchError::NoIndexPath) => IndexPath::None,
        Err(kdx_search::SearchError::Other(e)) => {
            tracing::warn!(
                error = format!("{e:#}"),
                "search: index query failed, scanning"
            );
            IndexPath::None
        }
    }
}

/// Now plus half of the time left to the request deadline.
pub fn half_left(view: &View) -> Instant {
    let now = Instant::now();
    now + view.deadline.saturating_duration_since(now) / 2
}

/// Where a search's scan ends: `timeout_ms` from now, but never later than `half_left`.
/// A search whose turn comes late (the gate queued it) has less than `timeout_ms` left to the
/// request deadline; ending the scan at that deadline would let the listener answer 504 before
/// the partial page is built, so the scan stops early enough to answer a truncated page.
pub fn search_until(view: &View, timeout_ms: u64) -> Instant {
    (Instant::now() + Duration::from_millis(timeout_ms)).min(half_left(view))
}

/// One `search` page (index path, else the bounded scan): also GraphQL's
/// `transactionsByPactCode`.
pub fn search_page(view: &View, ctx: &SearchCtx, raw: &str, pg: &Paging) -> ApiResult<Page> {
    let empty = |truncated| Page {
        rows: Vec::new(),
        next: None,
        truncated,
    };
    if pg.empty || resume_exhausted(pg) {
        return Ok(empty(false));
    }
    if let Some(c) = pg.next {
        c.check(view)?;
    }
    let max_h = resume_max(pg);
    let set = ctx.settings;
    let until = search_until(view, set.timeout_ms);
    let limits = ScanLimits {
        max_heights: set.max_scan_heights.max(1),
        until,
    };
    // The index is asked whether or not it can answer completely. When it cannot (fallback
    // mode and a pattern below its threshold, or an index that trails the tip or is marked
    // stale), its verified hits are still served if there are any, marked truncated (WP-L
    // concern 1): on a large store the bounded scan rarely reaches them within its budget and
    // answered an empty list. With no hits the scan runs as before (it finds the short bodies
    // a fallback index leaves out).
    // `covers` and the hits come from one index snapshot (`index_path`), so a swap between
    // two reads can never serve fallback hits without the truncated mark.
    // Only complete heights are served: a capped pattern whose window reaches the upper
    // expansion window (no maxheight, or one near the tip) goes to the scan without
    // verifying any body, so the scan keeps the whole budget (PR #145 review, H1).
    let path = index_path(view, ctx, raw, (pg.min_height, max_h), until, true);
    let (partial, no_hits) = match &path {
        IndexPath::Hits {
            hits,
            lagging,
            covers,
            ..
        } => {
            if *lagging {
                rejected("lag");
            }
            (*lagging || !*covers, hits.is_empty())
        }
        _ => (false, false),
    };
    // With no usable hits the scan answers, even out of time: it reads at least one height,
    // so a truncated page always carries a token (never an empty last page mid-history).
    let path = if partial && no_hits {
        IndexPath::None
    } else {
        path
    };
    scan_or_hits(view, raw, pg, path, partial, max_h, limits)
}

/// The page of `path`. A partial index whose hits list no row in the window (their bodies
/// can sit wholly below `minheight`: `Window::admits` keeps every doc under an open upper
/// bound) falls back to the scan, which finds the bodies a partial index misses.
fn scan_or_hits(
    view: &View,
    raw: &str,
    pg: &Paging,
    path: IndexPath,
    partial: bool,
    max_h: Option<u32>,
    limits: ScanLimits,
) -> ApiResult<Page> {
    let empty = |truncated| Page {
        rows: Vec::new(),
        next: None,
        truncated,
    };
    let until = limits.until;
    match path {
        IndexPath::Hits {
            hits,
            rebuilt_through,
            complete_above,
            ..
        } => {
            // The cap (or a deadline) left bodies out: they cannot have a tx above
            // `complete_above`, so the hits are served from there up and the page ends
            // with a height-done token at that boundary, never with a hole below a row it
            // lists. When no height is complete (the window reaches the upper expansion
            // window, where any body can have a tx) the bounded scan answers instead.
            let tip = view.max_data_height()?.unwrap_or(0);
            let top = max_h.map_or(tip, |m| m.min(tip));
            let min_h = pg.min_height.unwrap_or(0);
            if complete_above.is_some_and(|a| a >= top) {
                return scan_or_hits(view, raw, pg, IndexPath::None, false, max_h, limits);
            }
            let q = PostingQuery {
                min_height: complete_above.map_or(pg.min_height, |a| Some(min_h.max(a + 1))),
                max_height: max_h,
                chain: None,
                before: None,
            };
            // Starting the walks and reading rows each get half of what is left of the
            // request deadline (at least the search budget).
            let (keys, cut) = view.code_txs(&hits, rebuilt_through, q, half_left(view))?;
            if cut.is_some() {
                rejected("timeout");
            }
            // Walks not started bound the complete range the same way.
            let below = complete_above.max(cut);
            // The scan reads at least one height even out of time, so its page ends or
            // carries a token.
            if below.is_some_and(|b| b >= top) {
                return scan_or_hits(view, raw, pg, IndexPath::None, false, max_h, limits);
            }
            let mut src = Summaries {
                like: None,
                hashes: Some(hits.iter().map(|h| h.hash).collect()),
            };
            let rows = ScanLimits {
                until: until.max(half_left(view)),
                ..limits
            };
            // Only a boundary above `minheight` leaves rows unlisted.
            let cands = match below.filter(|&b| b >= min_h) {
                Some(b) => {
                    let keys: Box<dyn Iterator<Item = ApiResult<TxKey>> + '_> = Box::new(
                        keys.take_while(move |k| k.as_ref().map_or(true, |k| k.height() > b)),
                    );
                    Candidates::CutKeys {
                        keys: keys.peekable(),
                        done: b + 1,
                    }
                }
                None => Candidates::Keys(keys.peekable()),
            };
            let mut page = collect_page(view, cands, &mut src, pg, Some(rows))?;
            if page.truncated && cut.is_none() && below.is_none() {
                rejected("timeout");
            }
            page.truncated |= partial;
            if partial && page.rows.is_empty() && page.next.is_none() {
                return scan_or_hits(view, raw, pg, IndexPath::None, false, max_h, limits);
            }
            Ok(page)
        }
        // The index ran out of time: the scan answers (at least one height, so a truncated
        // page carries a token).
        IndexPath::Timeout => scan_or_hits(view, raw, pg, IndexPath::None, false, max_h, limits),
        IndexPath::None => {
            let floor = store_floor(view).max(pg.min_height.unwrap_or(0));
            let top = match (view.max_data_height()?, max_h) {
                (None, _) => return Ok(empty(false)),
                (Some(t), Some(m)) => t.min(m),
                (Some(t), None) => t,
            };
            if top < floor {
                return Ok(empty(false));
            }
            let mut src = Summaries {
                like: Some(Like::new(raw)),
                hashes: None,
            };
            // Out of the search budget already (the index spent it): read one height anyway,
            // within the request deadline, so a truncated page always carries a token and
            // paging moves on (an empty truncated page with no token ends paging mid-history).
            let limits = if Instant::now() >= until {
                ScanLimits {
                    max_heights: 1,
                    until: view.deadline,
                }
            } else {
                limits
            };
            let page = collect_page(
                view,
                Candidates::Scan {
                    next: Some(top),
                    floor,
                },
                &mut src,
                pg,
                Some(limits),
            )?;
            if page.truncated {
                rejected(if Instant::now() >= until {
                    "timeout"
                } else {
                    "cap"
                });
            }
            Ok(page)
        }
    }
}

/// `pactid`: chainweb-data's `queryTxsByPactId`.
async fn by_pact(st: Arc<ApiState>, p: &Params, pid: String) -> Response {
    let limit = match int_param(p, "limit") {
        Ok(l) => l.map_or(PACT_LIMIT, |l| l.min(PACT_LIMIT)),
        Err(r) => return r,
    };
    if limit < 0 {
        // A negative LIMIT reaches Postgres in chainweb-data.
        return text(StatusCode::INTERNAL_SERVER_ERROR, "Something went wrong");
    }
    // chainweb-data compares the text with its pactid column: a value that is not a hash
    // matches nothing.
    let pact = match Hash32::from_b64url(&pid) {
        Ok(h) if pid.len() <= 64 => h,
        _ => return aeson(&Value::Array(Vec::new())),
    };
    let limit = limit as usize;
    let res = st
        .read(move |view| pact_rows(view, &pact, limit, PACT_CAP))
        .await;
    match res {
        Ok((rows, capped)) => pact_response(rows, capped),
        Err(e) => e.into_response(),
    }
}

/// The `cont` rows of `pact` among its newest `cap` txs, successful first, then height desc,
/// at most `limit`; the flag is true when the cap cut the walk (older txs were not read).
fn pact_rows(
    view: &View,
    pact: &Hash32,
    limit: usize,
    cap: usize,
) -> ApiResult<(Vec<Value>, bool)> {
    let (keys, capped) = view.pact_txs(pact, cap)?;
    let mut rows: Vec<(bool, TxKey, Vec<u8>, Value)> = Vec::new();
    for (i, (k, cont)) in keys.into_iter().enumerate() {
        if i % 64 == 63 {
            view.check_deadline()?;
        }
        if !cont {
            continue;
        }
        let (Some(r), Some(b)) = (view.tx(k)?, view.block(k.chain(), k.height())?) else {
            continue;
        };
        if let Some(d) = shapes::tx_detail(view, &r, &b)? {
            let ok = d.get("success").and_then(Value::as_bool) == Some(true);
            rows.push((ok, k, shapes::rk_order(&r), recent::summary(&d)));
        }
    }
    // Successful first, then height desc. chainweb-data leaves ties to Postgres; live it
    // answered them request key ascending (2 of 2 tied pairs, 2026-11-11).
    rows.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then(b.1.height().cmp(&a.1.height()))
            .then(a.2.cmp(&b.2))
            .then(a.1.chain().cmp(&b.1.chain()))
    });
    rows.truncate(limit);
    Ok((rows.into_iter().map(|r| r.3).collect(), capped))
}

/// The `pactid` answer: `X-Search-Truncated: true` when the cap cut the walk (an
/// additive header that chainweb-data clients ignore), no such header otherwise.
fn pact_response(rows: Vec<Value>, capped: bool) -> Response {
    let mut resp = aeson(&Value::Array(rows));
    if capped {
        resp.headers_mut().insert(
            SEARCH_TRUNCATED,
            axum::http::HeaderValue::from_static("true"),
        );
    }
    resp
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use kdx_decode::{Family, IndexedBlock, TxIndex};
    use kdx_hot::{Geometry, HotDict, HotStore};
    use kdx_types::record::{BlockRecord, TxRecord};
    use kdx_types::{blake2b_128, Hash32, TxKey};

    use super::super::hidden;
    use super::*;
    use crate::search::SearchCtx;
    use crate::store::Store;

    fn block(chain: u8, height: u32, code: &str) -> IndexedBlock {
        let h = blake2b_128(code.as_bytes());
        let key = TxKey::new(height, chain, 1);
        let tx = TxRecord {
            key,
            request_key: Some(Hash32([chain.wrapping_add(1); 32])),
            cmd: Some(
                serde_json::to_vec(&serde_json::json!({"payload": {"exec": {"code": code}}}))
                    .unwrap(),
            ),
            raw_output: Some(
                br#"{"gas":1,"result":{"status":"success","data":"ok"},"reqKey":"x","logs":null,"events":[],"metaData":null,"continuation":null,"txId":1}"#.to_vec(),
            ),
            status_ok: true,
            ..TxRecord::default()
        };
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32([chain.wrapping_add(100); 32]),
                chain,
                height: u64::from(height),
                ..BlockRecord::default()
            },
            txs: vec![tx],
            idx: vec![TxIndex {
                key,
                postings: vec![(Family::Code, kdx_decode::index::code_entity(&h))],
                pact_id: None,
                code_hash: Some(h),
                d3: Default::default(),
                holders: Vec::new(),
            }],
            cmd_reencoded: 0,
            unindexed_accounts: 0,
        }
    }

    /// A `cont` tx of `pact` at (`chain`, `height`).
    fn cont_block(chain: u8, height: u32, pact: &Hash32) -> IndexedBlock {
        let key = TxKey::new(height, chain, 1);
        let cmd = serde_json::json!({"payload": {"cont": {"pactId": pact.to_b64url(),
            "step": 1, "rollback": false, "data": {}, "proof": null}}});
        let tx = TxRecord {
            key,
            request_key: Some(Hash32([height as u8; 32])),
            cmd: Some(serde_json::to_vec(&cmd).unwrap()),
            raw_output: Some(
                br#"{"gas":1,"result":{"status":"success","data":"ok"},"reqKey":"x","logs":null,"events":[],"metaData":null,"continuation":null,"txId":1}"#.to_vec(),
            ),
            status_ok: true,
            ..TxRecord::default()
        };
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32([height as u8; 32]),
                chain,
                height: u64::from(height),
                ..BlockRecord::default()
            },
            txs: vec![tx],
            idx: vec![TxIndex {
                key,
                postings: vec![(Family::Pact, kdx_decode::index::pact_entity(pact))],
                pact_id: Some(*pact),
                code_hash: None,
                d3: Default::default(),
                holders: Vec::new(),
            }],
            cmd_reencoded: 0,
            unindexed_accounts: 0,
        }
    }

    /// A `pactid` answer carries `X-Search-Truncated: true` exactly when
    /// the cap cut the walk (here a cap of 2 over 3 txs; the route uses PACT_CAP, 1,000).
    #[test]
    fn pactid_cap_sends_the_truncated_header() {
        let d = tempfile::tempdir().unwrap();
        let g = Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(HotStore::open(&d.path().join("hot"), g).unwrap());
        let pact = Hash32([7; 32]);
        {
            let mut w = hot.rw().unwrap();
            w.set_meta(kdx_hot::env::meta::NETWORK, b"mainnet01")
                .unwrap();
            w.set_meta(
                kdx_hot::env::meta::CHAIN_GRAPH,
                b"[[0,[0,1,2,3,4,5,6,7,8,9]]]",
            )
            .unwrap();
            let mut dict = HotDict::load(&w).unwrap();
            for h in [20, 21, 22] {
                kdx_hot::tail::apply(&mut w, &cont_block(3, h, &pact), &mut dict).unwrap();
            }
            w.commit().unwrap();
        }
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let heights = |rows: &[Value]| -> Vec<u64> {
            rows.iter().map(|r| r["height"].as_u64().unwrap()).collect()
        };
        // Capped: the newest 2 txs, and the header.
        let (rows, capped) = pact_rows(&view, &pact, 50, 2).unwrap();
        assert_eq!((heights(&rows), capped), (vec![22, 21], true));
        let resp = pact_response(rows, capped);
        assert_eq!(
            resp.headers().get(SEARCH_TRUNCATED).map(|v| v.as_bytes()),
            Some(&b"true"[..])
        );
        // Not capped (the cap holds every tx, or exactly all of them): no header.
        for cap in [3, PACT_CAP] {
            let (rows, capped) = pact_rows(&view, &pact, 50, cap).unwrap();
            assert_eq!((heights(&rows), capped), (vec![22, 21, 20], false));
            assert!(pact_response(rows, capped)
                .headers()
                .get(SEARCH_TRUNCATED)
                .is_none());
        }
    }

    /// 6E-F: `/txs/search` lists genesis txs as chainweb-data does (mainnet: h0 on chains
    /// 0-9, h852054 on chains 10-19), while the other compat list routes still hide them.
    /// The fixture's graph puts the genesis blocks at heights 5 and 8, so the bounded scan
    /// stays small.
    #[test]
    fn search_lists_genesis_txs() {
        let d = tempfile::tempdir().unwrap();
        let g = Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(HotStore::open(&d.path().join("hot"), g).unwrap());
        let code = "(coin.create-account \"kad-ops-20\" (read-keyset \"kad-ops-20\"))";
        {
            let mut w = hot.rw().unwrap();
            w.set_meta(kdx_hot::env::meta::NETWORK, b"mainnet01")
                .unwrap();
            w.set_meta(
                kdx_hot::env::meta::CHAIN_GRAPH,
                b"[[5,[0,1,2,3,4,5,6,7,8,9]],[8,[10,11,12,13,14,15,16,17,18,19]]]",
            )
            .unwrap();
            let mut dict = HotDict::load(&w).unwrap();
            for b in [block(3, 5, code), block(12, 8, code), block(12, 9, code)] {
                kdx_hot::tail::apply(&mut w, &b, &mut dict).unwrap();
            }
            w.commit().unwrap();
        }
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let ctx = SearchCtx::new(super::super::SearchSettings::default(), None);
        let pg = Paging {
            limit: 10,
            offset: 0,
            next: None,
            stock: None,
            min_height: None,
            max_height: None,
            empty: false,
        };
        let page = search_page(&view, &ctx, "kad-ops-20", &pg).unwrap();
        let heights: Vec<u64> = page
            .rows
            .iter()
            .map(|r| r["height"].as_u64().unwrap())
            .collect();
        assert_eq!(heights, vec![9, 8, 5], "{:?}", page.rows);
        // The other list routes keep hiding them.
        assert!(hidden(&view, TxKey::new(8, 12, 1)));
        assert!(hidden(&view, TxKey::new(5, 3, 1)));
    }

    /// A hot store with `blocks`, the code index built over them in Full mode, then
    /// `later` applied (not in the index) and the index marked stale: a partial index.
    fn partial_index(
        blocks: &[IndexedBlock],
        later: &[IndexedBlock],
    ) -> (tempfile::TempDir, Arc<Store>) {
        let d = tempfile::tempdir().unwrap();
        let g = Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(HotStore::open(&d.path().join("hot"), g).unwrap());
        let apply = |bs: &[IndexedBlock]| {
            let mut w = hot.rw().unwrap();
            w.set_meta(kdx_hot::env::meta::NETWORK, b"mainnet01")
                .unwrap();
            let mut dict = HotDict::load(&w).unwrap();
            for b in bs {
                kdx_hot::tail::apply(&mut w, b, &mut dict).unwrap();
            }
            w.commit().unwrap();
        };
        apply(blocks);
        let o = kdx_search::BuildOpts {
            data_dir: d.path().to_path_buf(),
            mode: kdx_search::ModeSel::Full,
            threads: 1,
            heap_mb: 64,
            trial_docs: 0,
            stop: Default::default(),
        };
        kdx_search::rebuild(&o, &hot).unwrap();
        apply(later);
        assert!(kdx_search::manifest::mark_stale(d.path(), 1).unwrap());
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        (d, store)
    }

    fn paging(min_height: Option<u32>, next: Option<crate::cursor::Cursor>) -> Paging {
        Paging {
            limit: 10,
            offset: 0,
            next,
            stock: None,
            min_height,
            max_height: None,
            empty: false,
        }
    }

    /// A partial index whose hits all lie below `minheight` does not answer an empty
    /// page: the scan finds the recent body the index does not hold.
    #[test]
    fn partial_index_hits_below_minheight_fall_back_to_the_scan() {
        let (d, store) = partial_index(
            &[block(0, 3, "(coin.details \"alpha-old\")")],
            &[block(1, 9, "(coin.details \"alpha-new\")")],
        );
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let ctx = SearchCtx::new(
            super::super::SearchSettings::default(),
            Some(kdx_search::search_dir(d.path())),
        );
        let heights = |pg: &Paging| -> Vec<u64> {
            search_page(&view, &ctx, "alpha", pg)
                .unwrap()
                .rows
                .iter()
                .map(|r| r["height"].as_u64().unwrap())
                .collect()
        };
        // Hits in the window: served, marked truncated (the scan is not run).
        assert_eq!(heights(&paging(None, None)), vec![3]);
        assert_eq!(heights(&paging(Some(5), None)), vec![9]);
    }

    /// A search whose turn comes with less than `search.timeout_ms` left to the request
    /// deadline (compat search, compat events and the native routes all take their scan end
    /// from `search_until`) stops its scan before that deadline, with time to build the
    /// truncated page. With time to spare it keeps `timeout_ms`.
    #[test]
    fn a_late_turns_scan_ends_before_the_request_deadline() {
        let (_d, store) = crate::testutil::store();
        let deadline = Instant::now() + Duration::from_secs(2);
        let view = store.view(deadline).unwrap();
        // Late: 10 s of search budget, about 2 s left.
        let until = search_until(&view, 10_000);
        assert!(until < deadline, "the scan must end before the deadline");
        assert!(
            deadline.saturating_duration_since(until) >= Duration::from_millis(500),
            "time is left to build the page"
        );
        // Not late: the search budget is the earlier end.
        let until = search_until(&view, 100);
        assert!(until <= Instant::now() + Duration::from_millis(100));
        // Past the deadline: the scan has no time at all (a truncated page, not an error).
        let past = store.view(Instant::now()).unwrap();
        assert!(search_until(&past, 10_000) <= Instant::now());
    }

    /// A scan out of time before its first height returns no cursor (one naming the
    /// page's own start would repeat forever), from a fresh query and from a row cursor.
    #[test]
    fn scan_cut_before_any_height_returns_no_cursor() {
        let (d, store) = partial_index(
            &[block(0, 3, "(coin.details \"alpha-old\")")],
            &[block(1, 9, "(coin.details \"alpha-new\")")],
        );
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let past = Instant::now();
        std::thread::sleep(Duration::from_millis(2));
        let row = crate::cursor::Cursor::new(&view, TxKey::new(9, 1, 1), 0).unwrap();
        for next in [None, Some(row)] {
            let pg = paging(None, next);
            let mut src = Summaries {
                like: Some(Like::new("alpha")),
                hashes: None,
            };
            let page = super::super::collect_page(
                &view,
                super::super::Candidates::Scan {
                    next: Some(9),
                    floor: 0,
                },
                &mut src,
                &pg,
                Some(ScanLimits {
                    max_heights: 100,
                    until: past,
                }),
            )
            .unwrap();
            assert!(page.truncated && page.rows.is_empty());
            assert!(page.next.is_none(), "cursor {next:?} repeated");
        }
        // Through search_page with no search time left: a partial index with no hit.
        let settings = super::super::SearchSettings {
            timeout_ms: 0,
            ..super::super::SearchSettings::default()
        };
        let ctx = SearchCtx::new(settings, Some(kdx_search::search_dir(d.path())));
        // The scan still reads one height, so the truncated page carries a token (an empty
        // truncated page with no token would end a client's paging mid-history).
        let page = search_page(&view, &ctx, "zzz-nothing", &paging(None, None)).unwrap();
        assert!(page.rows.is_empty());
        assert!(!page.truncated || page.next.is_some());
    }

    /// Three popular bodies used at heights 10 and 40 (chains 0..=2), and one unique body
    /// per height 11..=39 (chain 3): every body matches `dex.swap`. With a small candidate
    /// cap the popular bodies (newest `last_h`) used to crowd out the unique ones, leaving a
    /// hole between the rows of 40 and those of 10.
    fn crowded() -> Vec<IndexedBlock> {
        let mut bs = Vec::new();
        for c in 0..3u8 {
            let code = format!("(free.dex.swap \"pool-{c}\")");
            bs.push(block(c, 10, &code));
            bs.push(block(c, 40, &code));
        }
        for h in 11..40u32 {
            bs.push(block(3, h, &format!("(free.dex.swap \"once-{h}\")")));
        }
        bs.sort_by_key(|b| b.block.height);
        bs
    }

    /// The hot store of `blocks` with a complete code index built over them.
    fn full_index(blocks: &[IndexedBlock]) -> (tempfile::TempDir, Arc<Store>) {
        let d = tempfile::tempdir().unwrap();
        let g = Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(HotStore::open(&d.path().join("hot"), g).unwrap());
        {
            let mut w = hot.rw().unwrap();
            w.set_meta(kdx_hot::env::meta::NETWORK, b"mainnet01")
                .unwrap();
            let mut dict = HotDict::load(&w).unwrap();
            for b in blocks {
                kdx_hot::tail::apply(&mut w, b, &mut dict).unwrap();
            }
            w.commit().unwrap();
        }
        let o = kdx_search::BuildOpts {
            data_dir: d.path().to_path_buf(),
            mode: kdx_search::ModeSel::Full,
            threads: 1,
            heap_mb: 64,
            trial_docs: 0,
            stop: Default::default(),
        };
        kdx_search::rebuild(&o, &hot).unwrap();
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        (d, store)
    }

    /// [`crowded`] with heights 10..=40 in frozen ranges of 4 heights (segments) and one
    /// non-matching block at 41 in the hot store, the code index built over both: the upper expansion
    /// window starts at the hot floor (41), so a window up to 40 ranks bodies by their real
    /// `last_h` and the index answers complete heights (`complete_above`) for real.
    fn segmented_index() -> (tempfile::TempDir, Arc<Store>) {
        let d = tempfile::tempdir().unwrap();
        let g = Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(HotStore::open(&d.path().join("hot"), g).unwrap());
        let segdir = d.path().join("segments");
        let mut m = kdx_segment::Manifest::new("mainnet01");
        // Distinct block hashes per (chain, height), as on a real chain.
        let blocks: Vec<IndexedBlock> = crowded()
            .into_iter()
            .map(|mut b| {
                b.block.hash.0[1] = b.block.height as u8;
                // A segment finds a tx by its index in the block: put the coinbase at 0.
                let cb = TxKey::new(b.block.height as u32, b.block.chain, 0);
                b.txs.insert(
                    0,
                    TxRecord {
                        key: cb,
                        ..TxRecord::default()
                    },
                );
                b.idx.insert(
                    0,
                    TxIndex {
                        key: cb,
                        postings: Vec::new(),
                        pact_id: None,
                        code_hash: None,
                        d3: Default::default(),
                        holders: Vec::new(),
                    },
                );
                b
            })
            .collect();
        let mut next_txnum = 0;
        // Ranges of 4 heights: a doc's census `last_h` is its last range's last height.
        for start in (10..41).step_by(4) {
            let end = (start + 4).min(41);
            let mut w = kdx_segment::RangeWriter::create(
                &segdir,
                &d.path().join(format!("etl-{start}")),
                "mainnet01",
                kdx_segment::RangeKind::Step,
                start,
                end,
                next_txnum,
                kdx_segment::WriteOpts::new(1, 0),
            )
            .unwrap();
            for b in blocks
                .iter()
                .filter(|b| (start..end).contains(&(b.block.height as u32)))
            {
                w.push(b).unwrap();
            }
            let entry = w.finish().unwrap();
            next_txnum = entry.end_txnum();
            m.push(entry).unwrap();
        }
        m.commit(&segdir).unwrap();
        {
            let mut t = hot.rw().unwrap();
            t.set_meta(kdx_hot::env::meta::NETWORK, b"mainnet01")
                .unwrap();
            t.set_frozen_frontier(41).unwrap();
            t.set_next_txnum(next_txnum).unwrap();
            let mut dict = HotDict::load(&t).unwrap();
            kdx_hot::tail::apply(&mut t, &block(0, 41, "(coin.details \"x\")"), &mut dict).unwrap();
            dict.persist(&mut t).unwrap();
            t.commit().unwrap();
        }
        let o = kdx_search::BuildOpts {
            data_dir: d.path().to_path_buf(),
            mode: kdx_search::ModeSel::Full,
            threads: 1,
            heap_mb: 64,
            trial_docs: 0,
            stop: Default::default(),
        };
        kdx_search::rebuild(&o, &hot).unwrap();
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        (d, store)
    }

    /// Every row of `pg` and the pages after it, as (height, requestKey) pairs, and the
    /// number of pages. Asserts that no page is empty, truncated and without a token.
    fn all_pages(view: &View, ctx: &SearchCtx, raw: &str, mut pg: Paging) -> (Vec<Value>, usize) {
        let mut out = Vec::new();
        for n in 1..=100 {
            let page = search_page(view, ctx, raw, &pg).unwrap();
            assert!(
                !page.truncated || page.next.is_some() || !page.rows.is_empty(),
                "page {n}: empty, truncated and no token"
            );
            out.extend(
                page.rows
                    .iter()
                    .map(|r| serde_json::json!([r["height"], r["requestKey"]])),
            );
            let Some(next) = page.next else {
                return (out, n);
            };
            pg.next = Some(next);
            // `offset` is sent with the first page only: a height-done token carries the
            // rows it still owes.
            pg.offset = 0;
        }
        panic!("paging did not end");
    }

    /// End to end over real segments (PR #145 review, M2): `candidates` -> `complete_above`
    /// -> `CutKeys` -> height-done token -> next page, with no injected cut height. A scan
    /// of one height per page cannot produce the first page, so the index answered it; the
    /// capped pages, offset included, list exactly the uncapped rows (the old selection,
    /// the newest bodies served whole, skipped heights 11..=36 here).
    #[test]
    fn a_capped_index_pages_through_complete_heights_over_segments() {
        let (d, store) = segmented_index();
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        assert_eq!(view.hot_floor(), 41);
        let capped = ctx_with(&d, 6, 1);
        let wide = ctx_with(&d, 10_000, 20_000);
        let page = search_page(&view, &capped, "dex.swap", &window(None, Some(40), 50)).unwrap();
        // Reach 40: the three popular bodies and those of 38 and 39 (range 38..=40); the
        // sixth is one of range 34..=37 (reach 37): heights 38..=40 are complete.
        assert_eq!(heights(&page), vec![40, 40, 40, 39, 38]);
        assert!(page.truncated && page.next.is_some());
        for (limit, offset) in [(50, 0), (4, 0), (2, 4), (10, 7), (3, 8)] {
            let pg = Paging {
                offset,
                ..window(None, Some(40), limit)
            };
            let (a, pages) = all_pages(&view, &capped, "dex.swap", pg);
            let (b, _) = all_pages(&view, &wide, "dex.swap", pg);
            assert_eq!(a, b, "limit {limit} offset {offset}");
            assert!(pages > 1, "limit {limit} offset {offset}");
            assert_eq!(
                a.len(),
                35 - offset as usize,
                "limit {limit} offset {offset}"
            );
        }
    }

    /// No search time left (PR #145 review, M1): the index cannot answer and the scan reads
    /// one height per page, so every truncated page carries a token and paging still lists
    /// every row.
    #[test]
    fn no_search_time_left_still_pages_to_the_end() {
        let (d, store) = segmented_index();
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let settings = super::super::SearchSettings {
            timeout_ms: 0,
            max_candidates: 6,
            ..super::super::SearchSettings::default()
        };
        let starved = SearchCtx::new(settings, Some(kdx_search::search_dir(d.path())));
        let wide = ctx_with(&d, 10_000, 20_000);
        for max in [None, Some(40)] {
            let (a, _) = all_pages(&view, &starved, "dex.swap", window(None, max, 7));
            let (b, _) = all_pages(&view, &wide, "dex.swap", window(None, max, 7));
            assert_eq!(a, b, "maxheight {max:?}");
            assert_eq!(a.len(), 35);
        }
    }

    fn ctx_with(d: &tempfile::TempDir, max_candidates: usize, max_scan: u32) -> Arc<SearchCtx> {
        let settings = super::super::SearchSettings {
            max_candidates,
            max_scan_heights: max_scan,
            ..super::super::SearchSettings::default()
        };
        SearchCtx::new(settings, Some(kdx_search::search_dir(d.path())))
    }

    fn heights(page: &Page) -> Vec<u64> {
        page.rows
            .iter()
            .map(|r| r["height"].as_u64().unwrap())
            .collect()
    }

    fn window(min: Option<u32>, max: Option<u32>, limit: usize) -> Paging {
        Paging {
            limit,
            max_height: max,
            ..paging(min, None)
        }
    }

    /// The candidate cap never leaves a hole inside the answered range: every matching
    /// row between the first and the last row listed is listed, and a single-height query
    /// lists that height's rows (it used to answer none, the popular bodies filling the cap).
    #[test]
    fn a_capped_search_has_no_hole_inside_its_range() {
        let (d, store) = full_index(&crowded());
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let ctx = ctx_with(&d, 3, 20_000);
        let page = search_page(&view, &ctx, "dex.swap", &window(None, None, 10)).unwrap();
        assert_eq!(
            heights(&page),
            vec![40, 40, 40, 39, 38, 37, 36, 35, 34, 33],
            "a hole below 40"
        );
        // minheight = maxheight: the height's own row.
        for h in [30u32, 11, 39] {
            let page = search_page(&view, &ctx, "dex.swap", &window(Some(h), Some(h), 10)).unwrap();
            assert_eq!(heights(&page), vec![u64::from(h)], "height {h}");
        }
        let page = search_page(&view, &ctx, "dex.swap", &window(Some(10), Some(10), 10)).unwrap();
        assert_eq!(heights(&page), vec![10, 10, 10]);
    }

    /// The same data answered with and without the cap biting (two replicas whose indexes
    /// or settings differ) gives the same rows in the same order, page after page.
    #[test]
    fn capped_and_uncapped_indexes_answer_the_same_rows() {
        let (d, store) = full_index(&crowded());
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let all = |ctx: &SearchCtx, min: Option<u32>, max: Option<u32>| {
            let mut out = Vec::new();
            let mut pg = window(min, max, 7);
            for _ in 0..20 {
                let page = search_page(&view, ctx, "dex.swap", &pg).unwrap();
                out.extend(page.rows.iter().map(|r| r["requestKey"].clone()));
                out.extend(page.rows.iter().map(|r| r["height"].clone()));
                let Some(n) = page.next else { return out };
                pg.next = Some(n);
            }
            panic!("paging did not end");
        };
        let capped = ctx_with(&d, 3, 20_000);
        let wide = ctx_with(&d, 10_000, 20_000);
        for (min, max) in [(None, None), (Some(20), Some(35)), (Some(30), Some(30))] {
            assert_eq!(
                all(&capped, min, max),
                all(&wide, min, max),
                "{min:?}..{max:?}"
            );
        }
        let first = |ctx: &SearchCtx| {
            heights(&search_page(&view, ctx, "dex.swap", &window(None, None, 10)).unwrap())
        };
        assert_eq!(first(&capped), first(&wide));
    }

    /// A capped search still costs a bounded amount and says so: the scan stops after
    /// `max_scan_heights` heights at a height boundary, flags the page and hands a token
    /// that resumes exactly below it.
    #[test]
    fn a_capped_search_stays_bounded_and_flagged() {
        let (d, store) = full_index(&crowded());
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let ctx = ctx_with(&d, 3, 5);
        let page = search_page(&view, &ctx, "dex.swap", &window(None, None, 50)).unwrap();
        assert!(page.truncated);
        assert_eq!(heights(&page), vec![40, 40, 40, 39, 38, 37, 36]);
        let mut pg = window(None, None, 50);
        pg.next = page.next;
        let page = search_page(&view, &ctx, "dex.swap", &pg).unwrap();
        assert!(page.truncated);
        assert_eq!(heights(&page), vec![35, 34, 33, 32, 31]);
    }

    /// Index hits complete only above a height (`complete_above`, below the upper
    /// expansion window) are served down to that height, then the page ends with a
    /// height-done token there, flagged: the next page lists the heights below.
    #[test]
    fn hits_complete_above_a_height_end_the_page_at_that_height() {
        let blocks = crowded();
        let (d, store) = full_index(&blocks);
        let view = store
            .view(Instant::now() + Duration::from_secs(10))
            .unwrap();
        let ctx = ctx_with(&d, 10_000, 20_000);
        // The kept bodies: the popular ones and the unique ones of 36..=39.
        let mut hits: Vec<CodeHit> = (0..3u8)
            .map(|c| CodeHit {
                hash: blake2b_128(format!("(free.dex.swap \"pool-{c}\")").as_bytes()),
                first_h: 10,
                last_h: 40,
            })
            .collect();
        for h in 36..40u32 {
            hits.push(CodeHit {
                hash: blake2b_128(format!("(free.dex.swap \"once-{h}\")").as_bytes()),
                first_h: h,
                last_h: h,
            });
        }
        let path = |complete_above| IndexPath::Hits {
            hits: hits.clone(),
            rebuilt_through: Some(40),
            complete_above,
            lagging: false,
            covers: true,
        };
        let limits = ScanLimits {
            max_heights: 20_000,
            until: Instant::now() + Duration::from_secs(5),
        };
        let pg = window(None, None, 10);
        let page =
            scan_or_hits(&view, "dex.swap", &pg, path(Some(35)), false, None, limits).unwrap();
        // Not the popular bodies' rows at 10: the page stops at 36.
        assert_eq!(heights(&page), vec![40, 40, 40, 39, 38, 37, 36]);
        assert!(page.truncated);
        let next = page.next.expect("a token at the boundary");
        let pg2 = Paging {
            next: Some(next),
            ..pg
        };
        let page = search_page(&view, &ctx, "dex.swap", &pg2).unwrap();
        assert_eq!(heights(&page), (26..=35).rev().collect::<Vec<u64>>());
        // A boundary below `minheight` cuts nothing: the window is complete.
        let pg = window(Some(37), None, 10);
        let page =
            scan_or_hits(&view, "dex.swap", &pg, path(Some(35)), false, None, limits).unwrap();
        assert_eq!(heights(&page), vec![40, 40, 40, 39, 38, 37]);
        assert!(!page.truncated && page.next.is_none());
        // No complete height in the window: the bounded scan answers.
        let page =
            scan_or_hits(&view, "dex.swap", &pg, path(Some(40)), false, None, limits).unwrap();
        assert_eq!(heights(&page), vec![40, 40, 40, 39, 38, 37]);
    }
}
