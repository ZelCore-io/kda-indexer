//! `/txs/events` (chainweb-data `evHandler` + `eventSearchCond`): `modulename` exact,
//! `name` a `LIKE '%name%'` on the qualified name, `param` a `LIKE` on the params text
//! (aeson's encoding, chainweb-data's `paramtext` column), `search` a `LIKE` on either.
//!
//! Candidates: the `evt` lists of the event names matching `name` (k-way merge) when there
//! are at most `max_event_lists` of them, else the module wildcard list of `modulename`,
//! else a bounded newest-first scan of every block (`search.max_scan_heights`,
//! `search.timeout_ms`; a cut answers what it found, `X-Search-Truncated: true` and a token).
//! A `name` with LIKE syntax is matched against the dictionary's event names when
//! `modulename` is given (the same LIKE the rows are filtered with).
//!
//! `param` seek: when those candidates are posting lists (`modulename` or a plain `name`),
//! the `param` literal head passes `kdx_decode::ptok::seek_literal` (a principal prefix,
//! then token-charset bytes only) and the store's `ptok` index is complete
//! (`View::ptok_ready`), the candidates are those posting lists intersected with the union
//! of the `ptok` lists of every token that has that head as a prefix (at most
//! `max_event_lists` entities) and the overflow list. Every row the LIKE accepts is in that
//! union (`kdx_decode::ptok`, exactness), the intersection is a subset of the walk's
//! candidates (the seek never decodes a tx the walk would not), and the LIKE and the other
//! filters stay the row filter, so pages, tokens, offsets and errors are those of the walk.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Extension;
use kdx_decode::index::evt_module_entity;
use kdx_decode::Family;
use kdx_types::record::{BlockRecord, TxRecord};
use kdx_types::TxKey;
use serde_json::Value;

use super::schemas::{EventDetail, ExecutionStrategy, LimitErrors, PagingParams};
use super::shapes::{self, Ev};
use super::{
    check_strategy, collect_page, page_response, paging, resume_exhausted, resume_max, store_floor,
    text, Candidates, Like, Page, Paging, Params, RowSource, ScanLimits, SearchSettings,
};
use crate::search::ClientIp;
use crate::server::ApiState;
use crate::store::{PostingQuery, View};
use crate::{ApiError, ApiResult};

#[derive(Default)]
pub(super) struct Filter {
    search: Option<Like>,
    param: Option<Like>,
    param_raw: Option<String>,
    name: Option<Like>,
    name_raw: Option<String>,
    module: Option<String>,
}

impl Filter {
    pub(super) fn from_params(p: &Params) -> Filter {
        Filter {
            search: p.get("search").map(Like::new),
            param: p.get("param").map(Like::new),
            param_raw: p.get("param").map(str::to_owned),
            name: p.get("name").map(Like::new),
            name_raw: p.get("name").map(str::to_owned),
            module: p.get("modulename").map(str::to_owned),
        }
    }

    /// Heavy: the request may walk without a selective posting list, so it runs on
    /// the heavy pool under the per-client gate. Without `modulename` it may take the
    /// scan; with it, a `param`, `search` or pattern `name` filter walks every event of the
    /// module, rejecting rows until the deadline when nothing matches.
    fn heavy(&self) -> bool {
        self.module.is_none()
            || self.param.is_some()
            || self.search.is_some()
            || self.name_raw.as_deref().is_some_and(is_pattern)
    }

    fn matches(&self, e: &Ev) -> bool {
        if let Some(m) = &self.module {
            if &e.module != m {
                return false;
            }
        }
        if let Some(n) = &self.name {
            if !n.matches(&e.qual_name) {
                return false;
            }
        }
        if self.param.is_none() && self.search.is_none() {
            return true;
        }
        let pt = shapes::param_text(&e.params);
        if let Some(p) = &self.param {
            if !p.matches(&pt) {
                return false;
            }
        }
        if let Some(s) = &self.search {
            if !s.matches(&e.qual_name) && !s.matches(&pt) {
                return false;
            }
        }
        true
    }
}

struct Src {
    f: Filter,
    cache: HashMap<TxKey, Vec<Ev>>,
    /// Tx outputs decoded (the walk's work).
    loaded: u64,
    /// Render rows in the native API's shape (`/api/v1/search/events`).
    native: bool,
}

impl Src {
    fn load(&mut self, view: &View, r: &TxRecord) -> ApiResult<&Vec<Ev>> {
        if !self.cache.contains_key(&r.key) {
            if self.cache.len() > 4096 {
                self.cache.clear();
            }
            let evs = shapes::events(&shapes::output(view, r)?);
            self.loaded += 1;
            self.cache.insert(r.key, evs);
        }
        Ok(&self.cache[&r.key])
    }
}

impl RowSource for Src {
    fn rows(&mut self, view: &View, r: &TxRecord) -> ApiResult<Vec<(u16, i64)>> {
        self.load(view, r)?;
        let evs = &self.cache[&r.key];
        evs.iter()
            .filter(|e| self.f.matches(e))
            .map(|e| Ok((super::row_sub(e.pos, 0, 0)?, shapes::ev_idx(r.key, e.pos))))
            .collect()
    }

    fn idx_of_sub(&self, k: TxKey, sub: u16) -> i64 {
        shapes::ev_idx(k, sub as usize)
    }

    fn render(&mut self, view: &View, r: &TxRecord, b: &BlockRecord, sub: u16) -> ApiResult<Value> {
        let native = self.native;
        let evs = self.load(view, r)?;
        let e = evs
            .get(sub as usize)
            .ok_or_else(|| ApiError::Internal(anyhow::anyhow!("event row vanished")))?;
        if native {
            let mut m = crate::native::tx_context(r, b);
            if let Value::Object(mut row) = crate::native::txs::event_json(e) {
                m.append(&mut row);
            }
            return Ok(Value::Object(m));
        }
        Ok(shapes::event_detail(r, b, e))
    }
}

/// Newest-first merge of several TxKey streams (duplicates kept; grouped later).
struct Merge<'v> {
    its: Vec<std::iter::Peekable<Box<dyn Iterator<Item = ApiResult<TxKey>> + 'v>>>,
}

impl Iterator for Merge<'_> {
    type Item = ApiResult<TxKey>;
    fn next(&mut self) -> Option<Self::Item> {
        let mut best: Option<(usize, TxKey)> = None;
        for (i, it) in self.its.iter_mut().enumerate() {
            match it.peek() {
                None => {}
                Some(Err(_)) => return it.next(),
                Some(Ok(k)) if best.is_none_or(|(_, b)| *k > b) => best = Some((i, *k)),
                Some(Ok(_)) => {}
            }
        }
        let (i, _) = best?;
        self.its[i].next()
    }
}

/// One side of an [`Intersect`]: the newest-first merge of `(fam, e)` lists for `e` in
/// `ents`, and `run`, how many keys it has dropped since its last match or re-seek (the
/// other side advancing does not reset it; past [`LEAP`] it re-seeks).
struct Side<'v> {
    fam: Family,
    ents: Vec<u64>,
    it: std::iter::Peekable<Merge<'v>>,
    run: usize,
}

/// Keys one side may skip in a row before it re-seeks to the other side's key (one posting
/// seek per list), so a busy list paired with a rare one costs about the rare one's length.
const LEAP: usize = 32;

impl<'v> Side<'v> {
    fn new(view: &'v View, fam: Family, ents: Vec<u64>, q: PostingQuery) -> ApiResult<Self> {
        let mut its = Vec::with_capacity(ents.len());
        for &e in &ents {
            its.push(view.postings(fam, e, q)?.peekable());
        }
        Ok(Side {
            fam,
            ents,
            it: Merge { its }.peekable(),
            run: 0,
        })
    }

    /// Drops this side's keys above `to`.
    fn skip_above(&mut self, view: &'v View, q: PostingQuery, to: TxKey) -> ApiResult<()> {
        self.run += 1;
        if self.run < LEAP {
            self.it.next();
            return Ok(());
        }
        self.run = 0;
        let mut its = Vec::with_capacity(self.ents.len());
        for &e in &self.ents {
            its.push(view.postings_at_or_below(self.fam, e, q, to)?.peekable());
        }
        self.it = Merge { its }.peekable();
        Ok(())
    }
}

/// The keys two newest-first streams share, newest first, each once: the `param` seek's
/// candidates (the walk's lists `a` and the `ptok` union `b`). Every key it yields is one the
/// walk reads, so the seek never decodes more txs than the walk.
struct Intersect<'v> {
    view: &'v View,
    q: PostingQuery,
    a: Side<'v>,
    b: Side<'v>,
}

impl Intersect<'_> {
    fn step(&mut self) -> ApiResult<Option<TxKey>> {
        loop {
            let ka = match self.a.it.peek() {
                None => return Ok(None),
                Some(Ok(k)) => *k,
                Some(Err(_)) => return self.a.it.next().transpose(),
            };
            let kb = match self.b.it.peek() {
                None => return Ok(None),
                Some(Ok(k)) => *k,
                Some(Err(_)) => return self.b.it.next().transpose(),
            };
            if ka > kb {
                self.a.skip_above(self.view, self.q, kb)?;
            } else if kb > ka {
                self.b.skip_above(self.view, self.q, ka)?;
            } else {
                // Skip the duplicates of `ka` in both streams (`Merge` keeps them).
                for s in [&mut self.a, &mut self.b] {
                    s.run = 0;
                    while matches!(s.it.peek(), Some(Ok(k)) if *k == ka) {
                        s.it.next();
                    }
                }
                return Ok(Some(ka));
            }
        }
    }
}

impl Iterator for Intersect<'_> {
    type Item = ApiResult<TxKey>;
    fn next(&mut self) -> Option<Self::Item> {
        self.step().transpose()
    }
}

/// True when `name` uses LIKE syntax (`%`, `_` or an escape), so no event-name id lookup
/// applies.
fn is_pattern(name: &str) -> bool {
    name.contains(['%', '_', '\\'])
}

/// Event-name ids for `name` (plain substring of the qualified name, within `module`),
/// or None when they are too many (or `name` uses LIKE wildcards).
fn name_ids(view: &View, name: &str, module: Option<&str>, cap: usize) -> Option<Vec<u32>> {
    if is_pattern(name) {
        return None;
    }
    let (ids, more) = view.dict().event_names(name, module, cap);
    (!more).then_some(ids)
}

/// The `ptok` entities whose lists hold every tx with an event `param` matches, or `None`
/// when the seek does not apply (module doc): no seekable literal, an incomplete index, or
/// more than `cap` entities.
fn ptok_lists(view: &View, f: &Filter, cap: usize) -> ApiResult<Option<Vec<u64>>> {
    let Some(x) = f
        .param_raw
        .as_deref()
        .and_then(kdx_decode::ptok::seek_literal)
    else {
        return Ok(None);
    };
    let Some((lo, hi)) = kdx_decode::ptok::entity_range(x) else {
        return Ok(None);
    };
    if !view.ptok_ready()? {
        return Ok(None);
    }
    // Txs past a per-tx cap, or with an unrepresentable output, hold only the overflow
    // mark: always in the union (then intersected with the walk's lists).
    Ok(view.ptok_entities(lo, hi, cap.max(1))?.map(|mut v| {
        v.push(kdx_decode::ptok::OVERFLOW_ENTITY);
        v
    }))
}

/// The bounded newest-first event scan for `search` alone (`/api/v1/search/events`; the
/// compat engine, rows in the native shape when `native`).
pub fn search_scan(
    view: &View,
    search: Like,
    pg: &Paging,
    settings: SearchSettings,
    native: bool,
) -> ApiResult<Page> {
    let f = Filter {
        search: Some(search),
        ..Filter::default()
    };
    page(view, f, pg, settings, 0, native)
}

pub(super) fn page(
    view: &View,
    f: Filter,
    pg: &Paging,
    search: SearchSettings,
    cap: usize,
    native: bool,
) -> ApiResult<Page> {
    page_counted(view, f, pg, search, cap, native, true).map(|(p, _)| p)
}

/// [`page`] and the tx outputs it decoded. `seek: false` takes the plain module walk for a
/// pattern `name` (no event-name lookup): the reference the lookup is tested against.
pub(super) fn page_counted(
    view: &View,
    f: Filter,
    pg: &Paging,
    search: SearchSettings,
    cap: usize,
    native: bool,
    seek: bool,
) -> ApiResult<(Page, u64)> {
    let mut src = Src {
        f: Filter::default(),
        cache: HashMap::new(),
        loaded: 0,
        native,
    };
    let p = page_src(view, f, pg, search, cap, seek, &mut src)?;
    Ok((p, src.loaded))
}

fn page_src(
    view: &View,
    f: Filter,
    pg: &Paging,
    search: SearchSettings,
    cap: usize,
    seek: bool,
    src: &mut Src,
) -> ApiResult<Page> {
    let empty = Page {
        rows: Vec::new(),
        next: None,
        truncated: false,
    };
    if pg.empty || resume_exhausted(pg) {
        return Ok(empty);
    }
    if let Some(c) = pg.next {
        c.check(view)?;
    }
    let max_h = resume_max(pg);
    let q = PostingQuery {
        min_height: pg.min_height,
        max_height: max_h,
        chain: None,
        before: None,
    };
    let module_id = match &f.module {
        Some(m) => match view.dict().module_id(m) {
            Some(id) => Some(id),
            None => return Ok(empty),
        },
        None => None,
    };
    let ids = match (f.name_raw.as_deref(), &f.name, f.module.as_deref()) {
        (Some(n), _, m) if !is_pattern(n) => name_ids(view, n, m, cap),
        // A pattern within a module: the module's event names it matches.
        (Some(_), Some(like), Some(m)) if seek => {
            let (ids, more) = view
                .dict()
                .event_names_where(Some(m), cap, |n| like.matches(n));
            (!more).then_some(ids)
        }
        _ => None,
    };
    let lists: Option<Vec<u64>> = match (ids, module_id) {
        (Some(ids), _) if ids.is_empty() => return Ok(empty),
        (Some(ids), _) => Some(ids.into_iter().map(u64::from).collect()),
        (None, Some(mid)) => Some(vec![evt_module_entity(mid)]),
        (None, None) => None,
    };
    // The `param` seek narrows posting-list candidates only (the bounded scan's cut and
    // token stay as they are): the walk's lists intersected with the `ptok` union, so it
    // never reads a tx the walk would not.
    let ptok = match &lists {
        Some(_) if seek => ptok_lists(view, &f, cap)?,
        _ => None,
    };
    src.f = f;
    if let Some(lists) = lists {
        let evt = Side::new(view, Family::Evt, lists, q)?;
        let it: Box<dyn Iterator<Item = ApiResult<TxKey>> + '_> = match ptok {
            Some(p) => Box::new(Intersect {
                view,
                q,
                a: evt,
                b: Side::new(view, Family::Ptok, p, q)?,
            }),
            None => Box::new(evt.it),
        };
        return collect_page(view, Candidates::Keys(it.peekable()), src, pg, None);
    }
    // Bounded scan of every block, newest first.
    let floor = store_floor(view).max(pg.min_height.unwrap_or(0));
    let top = match (view.max_data_height()?, max_h) {
        (None, _) => return Ok(empty),
        (Some(t), Some(m)) => t.min(m),
        (Some(t), None) => t,
    };
    if top < floor {
        return Ok(empty);
    }
    let limits = ScanLimits {
        max_heights: search.max_scan_heights.max(1),
        until: super::search::search_until(view, search.timeout_ms),
    };
    let page = collect_page(
        view,
        Candidates::Scan {
            next: Some(top),
            floor,
        },
        src,
        pg,
        Some(limits),
    )?;
    if page.truncated {
        crate::search::rejected(if Instant::now() >= limits.until {
            "timeout"
        } else {
            "cap"
        });
    }
    Ok(page)
}

use crate::search::{check_pattern, literal_chars};
pub use crate::search::{MAX_PATTERN_CHARS, MAX_PATTERN_WILDCARDS};

/// Refuse patterns that would make a request expensive: too long, too many wildcards.
/// `Err` is the 400 text.
fn check_patterns(p: &Params, s: &SearchSettings) -> Result<(), String> {
    for k in ["name", "param", "search"] {
        let Some(v) = p.get(k) else { continue };
        check_pattern(k, v)?;
    }
    // `search` has no minimum length: chainweb-data answers `search=T`. A short
    // search matches often, so it fills a page fast; the scan stays bounded by
    // `max_scan_heights` and `timeout_ms` either way.
    // Without modulename a selective name/param can take the bounded scan of every block:
    // require `min_len` literal characters.
    if p.get("modulename").is_none() {
        for k in ["name", "param"] {
            let Some(v) = p.get(k) else { continue };
            if literal_chars(v) < s.min_len {
                return Err(format!(
                    "{k} must have at least {} characters other than wildcards unless modulename is given",
                    s.min_len
                ));
            }
        }
    }
    Ok(())
}

/// Events
///
/// chainweb-data `evHandler`: a JSON array of `EventDetail`, newest first (height
/// descending, request key descending, event index ascending). Filters combine with AND:
/// `modulename` is an exact module, `name` a SQL `LIKE '%name%'` on the qualified name,
/// `param` a `LIKE` on the parameters' JSON text, `search` a `LIKE` on either. Patterns
/// take `%` and `_`, `\` escapes them, at most 256 characters and 8 `%`. Without
/// `modulename`, `name` and `param` need at least `search.min_len` (4) characters other
/// than wildcards and may take a bounded newest-first scan (`search.max_scan_heights`,
/// `search.timeout_ms`): a cut scan answers what it found with `X-Search-Truncated: true`
/// and `Chainweb-Next`. `search` takes one slot of the search gate (`503` when
/// `search.concurrency` searches run, `429` when the client already runs
/// `search.per_client`). Genesis transactions are hidden.
#[utoipa::path(
    get,
    path = "/txs/events",
    operation_id = "compat_events",
    tag = "events",
    params(
        ("search" = Option<String>, Query, description = "LIKE pattern matched against the qualified name or the parameter text."),
        ("param" = Option<String>, Query, description = "LIKE pattern matched against the parameter text (JSON)."),
        ("name" = Option<String>, Query, description = "LIKE pattern matched against the qualified event name, for example `coin.TRANSFER`."),
        ("modulename" = Option<String>, Query, description = "Exact module name, for example `coin`."),
        PagingParams,
        ("Chainweb-Execution-Strategy" = Option<ExecutionStrategy>, Header, description = "Accepted and ignored. Any other value is `400 Unknown Chainweb-Execution-Strategy: ...`."),
    ),
    responses(
        (status = 200, description = "A page of events", body = Vec<EventDetail>, content_type = "application/json",
            headers(
                ("Chainweb-Next" = String, description = "Token of the next page (pass as `next`); absent on the last page."),
                ("X-Search-Truncated" = String, description = "`true` when the scan deadline or a cap cut the answer short."),
            )),
        (status = 400, description = "A parameter does not parse, a pattern is too long, has too many `%`, or is too short without `modulename`; `offset` above 10,000; `next` with `offset`; an invalid `next`", body = String, content_type = "text/plain"),
        LimitErrors,
    )
)]
pub async fn handler(
    State(st): State<Arc<ApiState>>,
    Extension(search): Extension<SearchSettings>,
    Extension(ctx): Extension<Arc<crate::search::SearchCtx>>,
    ClientIp(ip): ClientIp,
    crate::search::SearchDeadline(until): crate::search::SearchDeadline,
    headers: HeaderMap,
    Query(q): Query<Vec<(String, String)>>,
) -> Response {
    let p = Params::new(q);
    let pg = match paging(&p, true) {
        Ok(pg) => pg,
        Err(r) => return r,
    };
    if let Err(r) = check_strategy(&headers) {
        return r;
    }
    if let Err(t) = check_patterns(&p, &search) {
        return text(StatusCode::BAD_REQUEST, t);
    }
    let f = Filter::from_params(&p);
    let cap = st.settings.max_event_lists;
    let heavy = f.heavy();
    // `search` is a text search: it takes a search gate slot, held by the read.
    let permit = if f.search.is_some() {
        match ctx.gate.acquire(ip, until).await {
            Ok(p) => Some(p),
            Err(r) => return r,
        }
    } else {
        None
    };
    // A search read ends by the request deadline its gate wait used (it may start late).
    let end = permit.as_ref().map(|p| p.deadline());
    let run = move |v: &View| {
        let _permit = permit;
        page(v, f, &pg, search, cap, false)
    };
    // Without modulename the request may take the scan path: an expensive class.
    let res = match (heavy, end) {
        (true, Some(d)) => st.read_heavy_until(d, run).await,
        (true, None) => st.read_heavy(run).await,
        (false, Some(d)) => st.read_until(d, run).await,
        (false, None) => st.read(run).await,
    };
    match res {
        Ok(p) => page_response(p),
        Err(e) => e.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(q: &[(&str, &str)]) -> Filter {
        Filter::from_params(&params(q))
    }

    /// A request is heavy when it may walk without a selective posting list: no
    /// `modulename`, or a `param`, `search` or pattern `name` filtering the module's events.
    #[test]
    fn heavy_request_rule() {
        assert!(filter(&[("name", "TRANSFER")]).heavy());
        assert!(filter(&[("search", "coin")]).heavy());
        assert!(!filter(&[("modulename", "coin")]).heavy());
        assert!(!filter(&[("modulename", "coin"), ("name", "TRANSFER")]).heavy());
        assert!(filter(&[("modulename", "coin"), ("param", "k:ab")]).heavy());
        assert!(filter(&[("modulename", "coin"), ("search", "TR")]).heavy());
        assert!(filter(&[("modulename", "coin"), ("name", "TRANS%")]).heavy());
        assert!(filter(&[("modulename", "coin"), ("name", "TRANSFER_XCHAIN")]).heavy());
    }

    /// A one-character `search` is accepted, as chainweb-data does.
    #[test]
    fn short_search_accepted() {
        let st = SearchSettings::default();
        let p = Params::new(vec![("search".into(), "T".into())]);
        assert!(check_patterns(&p, &st).is_ok());
        let p = Params::new(vec![("param".into(), "%a%".into())]);
        assert!(check_patterns(&p, &st).is_err());
    }

    fn params(q: &[(&str, &str)]) -> Params {
        Params::new(
            q.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[test]
    fn pattern_length_and_wildcards_capped() {
        let s = SearchSettings::default();
        let long = "a".repeat(MAX_PATTERN_CHARS + 1);
        let many = "%a".repeat(MAX_PATTERN_WILDCARDS + 1);
        for k in ["name", "param", "search"] {
            assert!(
                check_patterns(&params(&[("modulename", "coin"), (k, &long)]), &s).is_err(),
                "{k} long"
            );
            assert!(
                check_patterns(&params(&[("modulename", "coin"), (k, &many)]), &s).is_err(),
                "{k} %"
            );
        }
        let ok = "a".repeat(MAX_PATTERN_CHARS);
        assert!(check_patterns(&params(&[("modulename", "coin"), ("param", &ok)]), &s).is_ok());
        assert!(
            check_patterns(&params(&[("modulename", "coin"), ("name", "TRANSFER")]), &s).is_ok()
        );
        // Without modulename, short name/param would take the bounded scan of every block.
        assert!(check_patterns(&params(&[("name", "ab")]), &s).is_err());
        assert!(check_patterns(&params(&[("param", "%ab%")]), &s).is_err());
        assert!(check_patterns(&params(&[("name", "TRANSFER"), ("param", "k:ab")]), &s).is_ok());
        assert!(check_patterns(&params(&[("modulename", "coin"), ("param", "ab")]), &s).is_ok());
        // An escaped `%` is a literal, not a wildcard.
        let lit = "\\%a".repeat(MAX_PATTERN_WILDCARDS + 1);
        assert!(check_patterns(&params(&[("modulename", "coin"), ("param", &lit)]), &s).is_ok());
    }
}
