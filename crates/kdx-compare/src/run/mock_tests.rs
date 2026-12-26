//! Compares against mocked node, kda-indexer (A) and chainweb-data (B) servers: the
//! node-settled classes.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};

use super::Ctx;
use crate::config::CompareConfig;
use crate::gen::{Origin, Request};
use crate::graphql_window::Reads;

mod bal;
mod ccp_gql;
mod e2b;
mod e3b;
mod fullrow;
mod g;
mod h;
mod h2;
mod invalid_query;
mod keysetref;
mod node_gql;
mod noderows;
mod orph;
mod otc;
mod probe;
mod referee;
mod replica_gql;
mod search_cap;
mod shift;
mod stock_complexity;

/// The node: every chain's cut at `tip`, the canonical hash per (chain, height) and the block
/// `/poll` puts each request key in. Every path asked is logged.
#[derive(Clone, Default)]
pub(super) struct NodeMock {
    pub tip: u64,
    pub canon: HashMap<(u8, u64), String>,
    pub poll: HashMap<String, (u8, String)>,
    /// `/local` answers by (chain, account): the `result.data` of a `details` read (or, by
    /// keyset name, of a `describe-keyset` read). Each call logs `local <chain> <code> <account>`.
    pub local: HashMap<(u8, String), Value>,
    /// `/local` answers by (chain, module) for a read whose code names the module, ahead of
    /// `local`; `null` answers "No value found in table <module>_ledger".
    pub local_by_module: HashMap<(u8, String), Value>,
    /// `/local` on this chain answers a failure with this message (not "no such row"): a
    /// failed node read.
    pub local_error: HashMap<u8, String>,
    /// `GET /header` answers by (chain, height): every header the node holds at that height
    /// (orphans included), and `payload/<hash>/outputs` answers by payload hash.
    pub headers: HashMap<(u8, u64), Vec<Value>>,
    pub payloads: HashMap<String, Value>,
    /// Whole `/poll` entries by request key (chain, entry), for reads that need the height
    /// and events; `poll_fail`: every `/poll` answers 500.
    pub polls: HashMap<String, (u8, Value)>,
    /// `/poll` entries by (chain, request key), before `polls`: a key that repeats on several
    /// chains (genesis txs).
    pub polls_on: HashMap<(u8, String), Value>,
    pub poll_fail: bool,
    /// `/poll` answers 500 on this chain only.
    pub poll_fail_on: Option<u8>,
    /// `header/branch` answers nothing above this height (a height above the node's cut).
    pub branch_top: Option<u64>,
    /// `header/branch` answers this header at (chain, height) before any other rule (a
    /// canonical header the plain `/header` range does not hold).
    pub branch: HashMap<(u8, u64), Value>,
    /// A tip that moves: the k-th cut read answers hashes `cut-<c>-<k>` at `tip + k - 1`, and
    /// `header/branch` from that cut answers nothing above that height.
    pub moving_cut: Option<Arc<Mutex<u64>>>,
    /// `header/branch` answers 500 (`branch_fail`), or answers only after `branch_stall_ms`
    /// (a read the client's timeout cuts).
    pub branch_fail: bool,
    pub branch_stall_ms: u64,
    /// `header/branch` answers 500 for a range holding this height (one failed header read).
    pub branch_fail_at: Option<u64>,
    /// The header-by-hash route answers 500 on this chain (a failed read).
    pub header_by_hash_fail: Option<u8>,
    /// The header-by-hash route answers 404 to everything, the cut's own headers included
    /// (a wrong route or a proxy).
    pub header_by_hash_all_404: bool,
    /// `/cut` reads so far.
    pub cut_reads: Arc<std::sync::atomic::AtomicUsize>,
    /// The cut's height on these chains instead of `tip` (a chain behind or ahead).
    pub cut_heights: HashMap<u8, u64>,
    /// A reorg after the run's first cut read: from the `reorg_at_cut`-th cut on (0: the
    /// second), `header/branch` answers this block at (chain, height); earlier cuts' branches
    /// still answer `canon`'s, and nothing above `pre_reorg_top` when set. Set, the k-th cut
    /// read answers hashes `cut-<c>-r<k>`.
    pub reorg: HashMap<(u8, u64), String>,
    pub reorg_at_cut: usize,
    pub pre_reorg_top: Option<u64>,
    /// `/local` answers at these tips in turn (the last one repeats) instead of `tip`: a
    /// node that catches up between two reads.
    pub local_tips: Arc<Mutex<Vec<u64>>>,
    pub calls: Arc<Mutex<Vec<String>>>,
}

/// One HTTP side: `/txs/search` (with `X-Search-Truncated: true` when `truncated`),
/// `/txs/recent` and `/coins`.
#[derive(Clone, Default)]
pub(super) struct SideMock {
    pub search: Value,
    pub truncated: bool,
    /// `/txs/search` answers carry a `Chainweb-Next` (a page left pending).
    pub next: bool,
    /// `X-Search-Truncated` value when `truncated` (default `true`).
    pub truncated_value: Option<&'static str>,
    /// `Chainweb-Next` value when `next` (default `t`).
    pub next_value: Option<String>,
    pub recent: Value,
    pub coins: String,
    /// `/txs/events` answer (any query).
    pub events: Value,
    /// `/txs/txs?requestkey=` answers: the rows of `txs` whose requestKey is the query's.
    pub txs: Value,
    /// `/txs/search` and `/txs/events` answer this status and plain-text body instead.
    pub refuse: Option<(u16, &'static str)>,
}

/// [`SideMock::refuse`] as an answer.
fn refused(s: &SideMock) -> Option<Response> {
    s.refuse.map(|(code, body)| {
        let mut r = body.into_response();
        *r.status_mut() = axum::http::StatusCode::from_u16(code).unwrap();
        r
    })
}

async fn serve(app: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}/")
}

async fn node_server(n: NodeMock) -> String {
    let log = |n: &NodeMock, uri: &Uri| n.calls.lock().unwrap().push(uri.to_string());
    let app = Router::new()
        .route(
            "/info",
            get(|| async {
                let g = |r: std::ops::Range<u8>| -> Vec<Value> { r.map(|c| json!([c, []])).collect() };
                // nodeChains, nodeNumberOfChains and nodeGenesisHeights: the facts the
                // `networkInfo` node check reads (chains 10-19 from height 100 here).
                let gh: Vec<Value> = (0..20u8)
                    .map(|c| json!([c.to_string(), if c < 10 { 0 } else { 100 }]))
                    .collect();
                let ids: Vec<String> = (0..20u8).map(|c| c.to_string()).collect();
                Json(json!({"nodeVersion": "mainnet01", "nodePackageVersion": "2.30",
                    "nodeGraphHistory": [[852054, g(0..20)], [0, g(0..10)]],
                    "nodeChains": ids, "nodeNumberOfChains": 20, "nodeGenesisHeights": gh}))
            }),
        )
        .route(
            "/chainweb/0.0/mainnet01/cut",
            get(|State(n): State<NodeMock>| async move {
                let nth = n.cut_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                let k = n.moving_cut.as_ref().map(|m| {
                    let mut k = m.lock().unwrap();
                    *k += 1;
                    *k
                });
                let (tip, sfx) = match k {
                    Some(k) => (n.tip + k - 1, format!("-{k}")),
                    None if !n.reorg.is_empty() => (n.tip, format!("-r{nth}")),
                    None => (n.tip, String::new()),
                };
                let hashes: serde_json::Map<String, Value> = (0..20u8)
                    .map(|c| {
                        let h = n.cut_heights.get(&c).copied().unwrap_or(tip);
                        (c.to_string(), json!({"height": h, "hash": format!("cut-{c}{sfx}")}))
                    })
                    .collect();
                Json(json!({"hashes": hashes, "height": n.tip * 20, "weight": "w"}))
            }),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/header/branch",
            post(
                move |State(n): State<NodeMock>,
                      Path(c): Path<u8>,
                      uri: Uri,
                      Query(q): Query<HashMap<String, u64>>,
                      body: axum::body::Bytes| async move {
                    log(&n, &uri);
                    if n.branch_stall_ms > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(n.branch_stall_ms)).await;
                    }
                    let (lo, hi) = (q["minheight"], q["maxheight"]);
                    if n.branch_fail || n.branch_fail_at.is_some_and(|h| (lo..=hi).contains(&h)) {
                        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    // A moving cut: the branch from the k-th cut tops at `tip + k - 1`.
                    let body: Value = serde_json::from_slice(&body).unwrap_or_default();
                    let from_cut = n.moving_cut.as_ref().and_then(|_| {
                        let u = body.pointer("/upper/0")?.as_str()?;
                        let k: u64 = u.rsplit('-').next()?.parse().ok()?;
                        Some(n.tip + k - 1)
                    });
                    // A reorg: a branch from a cut read after the first one.
                    let reorged = body
                        .pointer("/upper/0")
                        .and_then(Value::as_str)
                        .and_then(|u| u.rsplit_once("-r"))
                        .and_then(|(_, k)| k.parse::<usize>().ok())
                        .is_some_and(|k| k >= n.reorg_at_cut.max(2));
                    // The canonical header at each height: `canon`'s block (its stored
                    // header when `headers` holds it), else the only header stored there.
                    let items: Vec<Value> = (lo..=hi)
                        .filter(|h| n.branch_top.is_none_or(|top| *h <= top))
                        .filter(|h| from_cut.is_none_or(|top| *h <= top))
                        .filter(|h| reorged || n.pre_reorg_top.is_none_or(|top| *h <= top))
                        .filter_map(|h| {
                            if let Some(x) = n.reorg.get(&(c, h)).filter(|_| reorged) {
                                return Some(json!({"height": h, "hash": x, "chainId": c}));
                            }
                            if let Some(x) = n.branch.get(&(c, h)) {
                                return Some(x.clone());
                            }
                            let stored = n.headers.get(&(c, h)).cloned().unwrap_or_default();
                            match n.canon.get(&(c, h)) {
                                Some(x) => Some(
                                    stored
                                        .into_iter()
                                        .find(|s| s["hash"] == json!(x))
                                        .unwrap_or_else(|| json!({"height": h, "hash": x, "chainId": c})),
                                ),
                                None if stored.len() == 1 => stored.into_iter().next(),
                                None => None,
                            }
                        })
                        .collect();
                    Json(json!({"items": items, "next": null, "limit": items.len()})).into_response()
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/header",
            get(
                |State(n): State<NodeMock>,
                 Path(c): Path<u8>,
                 Query(q): Query<HashMap<String, u64>>| async move {
                    let items: Vec<Value> = (q["minheight"]..=q["maxheight"])
                        .flat_map(|h| n.headers.get(&(c, h)).cloned().unwrap_or_default())
                        .collect();
                    Json(json!({"items": items, "next": null, "limit": items.len()}))
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/header/{hash}",
            get(
                |State(n): State<NodeMock>, Path((c, hash)): Path<(u8, String)>| async move {
                    n.calls.lock().unwrap().push(format!("header-by-hash {hash}"));
                    if n.header_by_hash_fail == Some(c) {
                        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    if n.header_by_hash_all_404 {
                        return axum::http::StatusCode::NOT_FOUND.into_response();
                    }
                    // The cut's own header on each chain (not under a moving cut).
                    if n.moving_cut.is_none() && hash == format!("cut-{c}") {
                        return Json(json!({"hash": hash, "height": n.tip, "chainId": c}))
                            .into_response();
                    }
                    let found = n
                        .headers
                        .iter()
                        .filter(|((hc, _), _)| *hc == c)
                        .flat_map(|(_, hs)| hs.iter())
                        .find(|h| h["hash"] == json!(hash))
                        .cloned();
                    match found {
                        Some(h) => Json(h).into_response(),
                        None => axum::http::StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/payload/{hash}/outputs",
            get(
                |State(n): State<NodeMock>, Path((_c, hash)): Path<(u8, String)>| async move {
                    match n.payloads.get(&hash) {
                        Some(p) => Json(p.clone()).into_response(),
                        None => axum::http::StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/payload/outputs/batch",
            post(
                move |State(n): State<NodeMock>, uri: Uri, Json(hashes): Json<Vec<String>>| async move {
                    log(&n, &uri);
                    let found: Vec<Value> =
                        hashes.iter().filter_map(|h| n.payloads.get(h).cloned()).collect();
                    Json(found)
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/pact/api/v1/poll",
            post(
                move |State(n): State<NodeMock>,
                      Path(c): Path<u8>,
                      uri: Uri,
                      Json(body): Json<Value>| async move {
                    log(&n, &uri);
                    let keys = body["requestKeys"].as_array().map_or(0, Vec::len);
                    n.calls.lock().unwrap().push(format!("poll {c} {keys}"));
                    if n.poll_fail || n.poll_fail_on == Some(c) {
                        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    let mut out = serde_json::Map::new();
                    for rk in body["requestKeys"].as_array().into_iter().flatten() {
                        let rk = rk.as_str().unwrap_or_default();
                        if let Some((pc, v)) = n.polls.get(rk) {
                            if *pc == c {
                                out.insert(rk.into(), v.clone());
                            }
                        }
                        if let Some((pc, bh)) = n.poll.get(rk) {
                            if *pc == c {
                                out.insert(
                                    rk.into(),
                                    json!({"reqKey": rk, "metaData": {"blockHash": bh}, "events": [],
                                        "result": {"status": "success"}}),
                                );
                            }
                        }
                        if let Some(v) = n.polls_on.get(&(c, rk.to_string())) {
                            out.insert(rk.into(), v.clone());
                        }
                    }
                    Json(Value::Object(out)).into_response()
                },
            ),
        )
        .route(
            "/chainweb/0.0/mainnet01/chain/{c}/pact/api/v1/local",
            post(
                move |State(n): State<NodeMock>, Path(c): Path<u8>, Json(body): Json<Value>| async move {
                    let cmd: Value =
                        serde_json::from_str(body["cmd"].as_str().unwrap_or("{}")).unwrap_or_default();
                    let code = cmd.pointer("/payload/exec/code").and_then(Value::as_str).unwrap_or("");
                    // `a`: a `details` account; `k`: a `describe-keyset` name.
                    let acct = cmd
                        .pointer("/payload/exec/data/a")
                        .or_else(|| cmd.pointer("/payload/exec/data/k"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    n.calls.lock().unwrap().push(format!("local {c} {code} {acct}"));
                    let tip = {
                        let mut t = n.local_tips.lock().unwrap();
                        if t.len() > 1 { t.remove(0) } else { t.first().copied().unwrap_or(n.tip) }
                    };
                    let meta = json!({"blockHeight": tip + 1});
                    if let Some(m) = n.local_error.get(&c) {
                        return Json(json!({"result": {"status": "failure", "error": {"message": m}},
                            "metaData": meta}));
                    }
                    let by_module = n
                        .local_by_module
                        .iter()
                        .find(|((mc, m), _)| *mc == c && code.contains(&format!("({m}.")));
                    if let Some(((_, m), d)) = by_module {
                        return Json(if d.is_null() {
                            json!({"result": {"status": "failure", "error": {"message":
                                format!("No value found in table {m}_ledger")}}, "metaData": meta})
                        } else {
                            json!({"result": {"status": "success", "data": d}, "metaData": meta})
                        });
                    }
                    Json(match n.local.get(&(c, acct.to_string())) {
                        Some(d) => json!({"result": {"status": "success", "data": d}, "metaData": meta}),
                        None => json!({"result": {"status": "failure",
                            "error": {"message": "with-read: row not found"}}, "metaData": meta}),
                    })
                },
            ),
        )
        .fallback(move |State(n): State<NodeMock>, uri: Uri| async move {
            log(&n, &uri);
            axum::http::StatusCode::NOT_FOUND
        })
        .with_state(n);
    serve(app).await
}

async fn side_server(s: SideMock) -> String {
    let app = Router::new()
        .route(
            "/txs/search",
            get(|State(s): State<SideMock>| async move {
                if let Some(r) = refused(&s) {
                    return r;
                }
                let mut r: Response = Json(s.search.clone()).into_response();
                if s.truncated {
                    r.headers_mut().insert(
                        "x-search-truncated",
                        s.truncated_value.unwrap_or("true").parse().unwrap(),
                    );
                }
                if s.next {
                    r.headers_mut().insert(
                        "chainweb-next",
                        s.next_value.as_deref().unwrap_or("t").parse().unwrap(),
                    );
                }
                r
            }),
        )
        .route(
            "/txs/recent",
            get(|State(s): State<SideMock>| async move { Json(s.recent.clone()) }),
        )
        .route(
            "/coins",
            get(|State(s): State<SideMock>| async move { s.coins.clone() }),
        )
        .route(
            "/txs/events",
            get(|State(s): State<SideMock>| async move {
                refused(&s).unwrap_or_else(|| Json(s.events.clone()).into_response())
            }),
        )
        .route(
            "/txs/txs",
            get(
                |State(s): State<SideMock>, Query(q): Query<HashMap<String, String>>| async move {
                    let rk = q.get("requestkey").cloned().unwrap_or_default();
                    let rows: Vec<Value> = s
                        .txs
                        .as_array()
                        .map(|x| {
                            x.iter()
                                .filter(|r| r["requestKey"].as_str() == Some(rk.as_str()))
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default();
                    Json(rows)
                },
            ),
        )
        .with_state(s);
    serve(app).await
}

/// A context comparing `a` (compat) with `b` (chainweb-data), and the node mock's call log.
pub(super) async fn setup(
    node: NodeMock,
    a: SideMock,
    b: SideMock,
    out: &std::path::Path,
) -> (Ctx, Arc<Mutex<Vec<String>>>) {
    setup_with(node, a, b, out, "chainweb_data").await
}

/// [`setup`] with B of kind `b_kind` (`kda_indexer_compat` for a replica pair).
pub(super) async fn setup_with(
    node: NodeMock,
    a: SideMock,
    b: SideMock,
    out: &std::path::Path,
    b_kind: &str,
) -> (Ctx, Arc<Mutex<Vec<String>>>) {
    let calls = node.calls.clone();
    let (nu, au, bu) = (
        node_server(node).await,
        side_server(a).await,
        side_server(b).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{bu}"
kind = "{b_kind}"
"#
    ))
    .unwrap();
    (Ctx::new(cfg).await.unwrap(), calls)
}

/// One compare of `path`: the class, the ids of the allowlist entries hit and the
/// unexplained diff paths.
pub(super) async fn compare(ctx: &Ctx, path: &str) -> (String, Vec<String>, Vec<String>) {
    let req = Request::new(path.to_string(), Origin::Seed, None);
    let mut o = ctx.process(&req).await;
    assert_eq!(o.len(), 1);
    let o = o.remove(0);
    let ids: Vec<String> = ctx
        .summary
        .lock()
        .unwrap()
        .allowlist_hits
        .keys()
        .cloned()
        .collect();
    let paths = o
        .record
        .as_ref()
        .filter(|r| r.class == "diff")
        .map(|r| r.diff.iter().map(|e| e.path.clone()).collect())
        .unwrap_or_default();
    (o.class, ids, paths)
}

/// A `/txs/search` row.
pub(super) fn row(rk: &str, chain: u8, height: u64, block: &str) -> Value {
    json!({"requestKey": rk, "chain": chain, "height": height, "blockHash": block,
        "code": "(coin.transfer)", "continuation": null, "creationTime": "t", "initialCode": null,
        "previousSteps": null, "result": "TxSucceeded", "sender": "s"})
}

/// `/txs/search` rows chainweb-data lists in a block off the node's canonical branch.
#[tokio::test]
async fn search_orphan_rows_are_oracle_orphan() {
    let out = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_400_500,
        ..NodeMock::default()
    };
    node.canon.insert((2, 7_399_318), "OHz-ZmnP".into());
    node.canon.insert((2, 7_399_300), "canon300".into());
    node.canon.insert((5, 7_372_639), "3vd0hYPX".into());
    // A lists the canonical rows; B lists the same plus one in an orphaned block at a height
    // where both have a canonical row, and one at a height A has no row.
    let a_rows = json!([
        row("t1", 2, 7_399_318, "OHz-ZmnP"),
        row("t0", 2, 7_399_300, "canon300")
    ]);
    let b_rows = json!([
        row("t1", 2, 7_399_318, "OHz-ZmnP"),
        row("o1", 2, 7_399_318, "oC2lnmOL"),
        row("t0", 2, 7_399_300, "canon300"),
        row("o2", 5, 7_372_639, "zbojrfLx"),
    ]);
    let a = SideMock {
        search: a_rows.clone(),
        ..SideMock::default()
    };
    let b = SideMock {
        search: b_rows,
        ..SideMock::default()
    };
    let (ctx, calls) = setup(node, a, b, out.path()).await;
    let req = "/txs/search?search=coin.transfer&minheight=7372000&maxheight=7400000&limit=10";
    let (class, ids, paths) = compare(&ctx, req).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec!["oracle-orphan".to_string()]);
    // Decided on the cut's branch, never by the plain header range.
    let calls = calls.lock().unwrap().clone();
    assert!(calls.iter().any(|c| c.contains("/header/branch")));
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
    // A B-only row in the canonical block is no orphan: it stays a diff.
    let mut node = NodeMock {
        tip: 7_400_500,
        ..NodeMock::default()
    };
    node.canon.insert((2, 7_399_318), "OHz-ZmnP".into());
    node.canon.insert((2, 7_399_300), "canon300".into());
    let b = SideMock {
        search: json!([
            row("t1", 2, 7_399_318, "OHz-ZmnP"),
            row("x9", 2, 7_399_318, "OHz-ZmnP"),
            row("t0", 2, 7_399_300, "canon300"),
        ]),
        ..SideMock::default()
    };
    let a = SideMock {
        search: a_rows,
        ..SideMock::default()
    };
    let out2 = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, a, b, out2.path()).await;
    let (class, ids, _) = compare(&ctx, req).await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
}

/// Full `pactid` pages (limit 4): rows at or past the last row of a full page leave both
/// sides, then chainweb-data's orphan row is classified.
#[tokio::test]
async fn pactid_orphan_on_full_pages() {
    let out = tempfile::tempdir().unwrap();
    let node = canon_node(&[2], 7_399_000..7_399_010);
    let a = SideMock {
        search: json!([
            row("r9", 2, 7_399_009, "c7399009"),
            row("r8", 2, 7_399_008, "c7399008"),
            row("r7", 2, 7_399_007, "c7399007"),
            row("r6", 2, 7_399_006, "c7399006"),
        ]),
        ..SideMock::default()
    };
    let b = SideMock {
        search: json!([
            row("r9", 2, 7_399_009, "c7399009"),
            row("o8", 2, 7_399_008, "orphan8"),
            row("r8", 2, 7_399_008, "c7399008"),
            row("r7", 2, 7_399_007, "c7399007"),
        ]),
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, a, b, out.path()).await;
    let (class, ids, paths) = compare(&ctx, "/txs/search?pactid=9INv2Zb3&limit=4").await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec!["oracle-orphan".to_string()]);
}

/// A node whose canonical block at (c, h) is `c{h}` for every chain in `chains`.
fn canon_node(chains: &[u8], heights: std::ops::Range<u64>) -> NodeMock {
    let mut node = NodeMock {
        tip: 7_400_500,
        ..NodeMock::default()
    };
    for &c in chains {
        for h in heights.clone() {
            node.canon.insert((c, h), format!("c{h}"));
        }
    }
    node
}

/// chainweb-data's tip as `/txs/recent` shows it.
pub(super) fn recent_at(h: u64) -> Value {
    json!([row("x", 7, h, "any")])
}

/// Rows kda-indexer lists and chainweb-data lacks: above chainweb-data's tip they are
/// oracle lag, settled without the node.
#[tokio::test]
async fn search_rows_above_oracle_tip_are_oracle_lag() {
    let out = tempfile::tempdir().unwrap();
    let node = canon_node(&[0], 7_400_000..7_400_400);
    let a = SideMock {
        search: json!([
            row("new2", 0, 7_400_313, "c7400313"),
            row("new1", 0, 7_400_312, "c7400312"),
            row("old", 0, 7_400_064, "c7400064"),
        ]),
        ..SideMock::default()
    };
    let b = SideMock {
        search: json!([row("old", 0, 7_400_064, "c7400064")]),
        recent: recent_at(7_400_200),
        ..SideMock::default()
    };
    let (ctx, calls) = setup(node, a, b, out.path()).await;
    let req = "/txs/search?search=5unn&minheight=7400000&maxheight=7400400&limit=10";
    let (class, ids, paths) = compare(&ctx, req).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec!["oracle-tip-lag".to_string()]);
    assert!(!calls.lock().unwrap().iter().any(|c| c.contains("/poll")));
}

/// Rows kda-indexer lists and chainweb-data lacks below its tip: oracle gap only when the
/// node's /poll puts the tx in kda-indexer's block, that block is canonical, and the row is
/// the node's command (`fullrow::search_gap_proves_the_command_and_the_term`).
#[tokio::test]
async fn search_rows_the_node_confirms_are_oracle_gap() {
    use fullrow::NodeTx;
    let req = "/txs/search?search=Au4cjML8&minheight=7392000&maxheight=7392500&limit=10";
    let h2 = NodeTx::exec(1, 7_392_417, "(free.Au4cjML8.g 2)");
    let h1 = NodeTx::exec(1, 7_392_368, "(free.Au4cjML8.f 1)");
    let a_rows = json!([
        h2.search_row(),
        h1.search_row(),
        row("t0", 1, 7_392_000, "c7392000"),
    ]);
    let b = || SideMock {
        search: json!([row("t0", 1, 7_392_000, "c7392000")]),
        recent: recent_at(7_400_400),
        ..SideMock::default()
    };
    let a = || SideMock {
        search: a_rows.clone(),
        ..SideMock::default()
    };
    let node = || {
        let mut node = canon_node(&[1], 7_392_000..7_392_500);
        h2.install(&mut node);
        h1.install(&mut node);
        node
    };
    // Both confirmed.
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node(), a(), b(), out.path()).await;
    let (class, ids, paths) = compare(&ctx, req).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec!["oracle-gap".to_string()]);
    // The node puts h1 in another block: h1 stays a diff.
    let out = tempfile::tempdir().unwrap();
    let mut n = node();
    n.polls.get_mut(&h1.rk).unwrap().1["metaData"]["blockHash"] = json!("other");
    let (ctx, _) = setup(n, a(), b(), out.path()).await;
    let (class, _, _) = compare(&ctx, req).await;
    assert_eq!(class, "diff");
    // /poll agrees but the block is not canonical on the cut's branch: still a diff.
    let out = tempfile::tempdir().unwrap();
    let mut n = node();
    n.branch.remove(&(1, 7_392_368));
    n.canon.insert((1, 7_392_368), "canonical".into());
    let (ctx, _) = setup(n, a(), b(), out.path()).await;
    let (class, _, _) = compare(&ctx, req).await;
    assert_eq!(class, "diff");
}

/// A full kda-indexer `pactid` page whose newest row chainweb-data lacks: the node puts it
/// in ours' canonical block, but a `pactid` row is a continuation (its history is not
/// proven) and the query is not one the arm reads, so it stays a diff (PR #111 round 3;
/// before, oracle-gap).
#[tokio::test]
async fn pactid_gap_on_a_full_page_is_refused() {
    let out = tempfile::tempdir().unwrap();
    let mut node = canon_node(&[2], 7_399_000..7_399_400);
    node.poll.insert("n1".into(), (2, "c7399313".into()));
    let a = SideMock {
        search: json!([
            row("n1", 2, 7_399_313, "c7399313"),
            row("r9", 2, 7_399_009, "c7399009"),
            row("r8", 2, 7_399_008, "c7399008"),
        ]),
        ..SideMock::default()
    };
    let b_rows = json!([
        row("r9", 2, 7_399_009, "c7399009"),
        row("r8", 2, 7_399_008, "c7399008"),
        row("r7", 2, 7_399_007, "c7399007"),
    ]);
    let b = SideMock {
        search: b_rows,
        recent: recent_at(7_400_400),
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, a, b, out.path()).await;
    let (class, ids, paths) = compare(&ctx, "/txs/search?pactid=Zq9GapPact&limit=3").await;
    assert_eq!(class, "diff", "{ids:?} {paths:?}");
    assert!(!ids.contains(&"oracle-gap".to_string()), "{ids:?}");
}

/// /coins against a chainweb-data 145 heights behind: 2,621.7 KDA lower is that gap (the
/// coinbase minted over it is 2,621.73 KDA). With the tips equal it is a diff.
#[tokio::test]
async fn coins_lag_scales_with_the_tip_gap() {
    let side = |coins: &str, tip: u64| SideMock {
        coins: coins.into(),
        recent: recent_at(tip),
        ..SideMock::default()
    };
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(
        canon_node(&[], 0..0),
        side("379699987.13176", 7_400_100),
        side("379697365.43176", 7_399_955),
        out.path(),
    )
    .await;
    let (class, ids, paths) = compare(&ctx, "/coins").await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec!["oracle-tip-lag".to_string()]);
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(
        canon_node(&[], 0..0),
        side("379699987.13176", 7_400_100),
        side("379697365.43176", 7_400_100),
        out.path(),
    )
    .await;
    let (class, _, paths) = compare(&ctx, "/coins").await;
    assert_eq!((class.as_str(), paths), ("diff", vec!["/".to_string()]));
}

/// A capped `pactid` answer (X-Search-Truncated) that lacks chainweb-data's old successful
/// continuation is the `pactid-cap` class; the same answer without the header is a diff.
#[tokio::test]
async fn pactid_cap_needs_kda_indexers_header() {
    let failed = |mut r: Value| {
        r["result"] = json!("TxFailed");
        r
    };
    let a_rows = json!([
        failed(row("f9", 1, 7_399_009, "c7399009")),
        failed(row("f8", 1, 7_399_008, "c7399008")),
    ]);
    let b_rows = json!([
        row("ok", 1, 6_072_365, "c6072365"),
        failed(row("f9", 1, 7_399_009, "c7399009")),
        failed(row("f8", 1, 7_399_008, "c7399008")),
    ]);
    for (truncated, class, ids) in [
        (true, "allowlisted", vec!["pactid-cap".to_string()]),
        (false, "diff", vec![]),
    ] {
        let out = tempfile::tempdir().unwrap();
        let mut node = canon_node(&[1], 7_399_000..7_399_010);
        node.canon.insert((1, 6_072_365), "c6072365".into());
        let a = SideMock {
            search: a_rows.clone(),
            truncated,
            ..SideMock::default()
        };
        let b = SideMock {
            search: b_rows.clone(),
            ..SideMock::default()
        };
        let (ctx, _) = setup(node, a, b, out.path()).await;
        let got = compare(&ctx, "/txs/search?pactid=wfSVcapped").await;
        assert_eq!((got.0.as_str(), got.1), (class, ids), "{:?}", got.2);
    }
}

/// Cadence: the oracle lane holds only the oracle pairs; the node and native pairs
/// run in their own lane, so the oracle limiter does not pace them.
#[tokio::test]
async fn graphql_lanes_split_oracle_and_node_pairs() {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let own = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["gql", "oracle"], ["gql", "node"], ["gql", "native"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = {own:?}
[targets.gql]
url = "http://127.0.0.1:9/graphql"
kind = "kda_indexer_graphql"
[targets.native]
url = "http://127.0.0.1:9"
kind = "kda_indexer_native"
[targets.oracle]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 6000000
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let name = |(pi, op): &(usize, Arc<crate::graphql::GqlOp>)| {
        format!("{}|{}", op.stem, ctx.cfg.pairs[*pi].1)
    };
    let oracle: Vec<String> = ctx.lane_jobs(true).iter().map(name).collect();
    let node: Vec<String> = ctx.lane_jobs(false).iter().map(name).collect();
    assert!(oracle.iter().all(|j| j.ends_with("|oracle")), "{oracle:?}");
    assert!(oracle.iter().any(|j| j == "QBlock|oracle"), "{oracle:?}");
    let mut node_sorted = node.clone();
    node_sorted.sort();
    assert_eq!(
        node_sorted,
        [
            "NodeBalance|native",
            "NodeBalance|node",
            "NodeBlock|node",
            "NodeTx|node"
        ]
    );
    assert_eq!(oracle.len() + node.len(), ctx.gql_jobs().len());
}

/// `coins_every_secs` puts one `/coins` request into the pipeline per period and
/// stops once the pipeline closes.
#[tokio::test]
async fn coins_cadence_feeds_the_pipeline_until_it_closes() {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Request>(4);
    let task = tokio::spawn(super::coins_cadence(
        tx.downgrade(),
        std::time::Duration::from_millis(20),
    ));
    for _ in 0..3 {
        let q = rx.recv().await.unwrap();
        assert_eq!(q.path_and_query, "/coins");
        assert_eq!(q.route, crate::normalize::RouteKind::Coins);
    }
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .expect("the cadence task ends once the pipeline closes")
        .unwrap();
}

/// Our GraphQL (A) for the row rules' own reads: `block(hash)` and `fungibleAccount`.
async fn gql_server(blocks: Value, accounts: Value) -> String {
    let app = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let (blocks, accounts) = (blocks.clone(), accounts.clone());
            async move {
                let q = req["query"].as_str().unwrap_or("");
                let v = &req["variables"];
                let pick = |m: &Value, k: &Value| m.get(k.as_str().unwrap_or("")).cloned();
                Json(if q.contains("block(hash") {
                    json!({"data": {"block": pick(&blocks, &v["h"])}})
                } else if q.contains("fungibleAccount(") {
                    json!({"data": {"fungibleAccount": pick(&accounts, &v["a"])}})
                } else {
                    json!({"data": null})
                })
            }
        }),
    );
    format!("{}graphql", serve(app).await)
}

/// Row rules against the node: an oracle copy of a request key leaves only when the
/// node's canonical header is our copy's block, and an extra by-key row of ours leaves only
/// when the node's guard holds the key. The node reads are single-row `coin.details` calls on
/// the chain ours lists for the key, and `header/branch` at one height; never a scan.
#[tokio::test]
async fn r58_row_rules_follow_the_node_with_single_row_reads() {
    use crate::graphql::{base64_std, compare_answers, Answer};
    use crate::graphql_norm::{BY_KEY_EXTRA_PATH, ORPHAN_DUPES_PATH};
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 6_400_000,
        ..NodeMock::default()
    };
    node.canon.insert((0, 6_300_256), "XJfQNVV9".into());
    node.canon.insert((19, 6_293_362), "Q0p95P2u".into());
    let guard = |k: &str| json!({"keys": [k], "pred": "keys-all"});
    node.local.insert(
        (7, "k:251efb06".into()),
        json!({"balance": 0.0, "guard": guard("251efb06")}),
    );
    node.local.insert(
        (1, "k:other".into()),
        json!({"balance": 1.0, "guard": guard("zzz")}),
    );
    let calls = node.calls.clone();
    let node_calls = node.calls.clone();
    let nu = node_server(node).await;
    let chains = |cs: &[(&str, &str)]| {
        let rows: Vec<Value> = cs
            .iter()
            .map(|(c, k)| json!({"chainId": c, "guard": {"keys": [k]}}))
            .collect();
        json!({ "chainAccounts": rows })
    };
    let au = gql_server(
        json!({"XJfQNVV9": {"chainId": 0, "height": 6_300_256},
               "VpOurs": {"chainId": "19", "height": 6_293_362}}),
        json!({"k:251efb06": chains(&[("3", "x"), ("7", "251efb06")]),
               "k:other": chains(&[("1", "251efb06")])}),
    )
    .await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
field_rules = [
  {{ field = "transactionsByPublicKey", rule = "oracle_orphan_dupes" }},
  {{ field = "fungibleAccountsByPublicKey", rule = "by_key_extra_row" }},
]
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 6400000
"#
    ))
    .unwrap();
    cfg.validate().unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let ta = &ctx.targets["a"];
    let ans = |body: Value| Answer {
        body,
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let e = |b: &str, rk: &str| {
        let id = base64_std(format!("Transaction:[\"{b}\",\"{rk}\"]").as_bytes());
        json!({"node": {"id": id, "hash": rk}})
    };
    let conn = |n: u64, edges: Vec<Value>| {
        ans(
            json!({"data": {"transactionsByPublicKey": {"totalCount": n, "edges": edges,
            "pageInfo": {"hasNextPage": false}}}}),
        )
    };
    // aYo73A6i: ours in XJfQNVV9, the node's canonical block at c0 h6300256; the oracle also
    // lists it in Ye2tcl_c. VpiDdEFw: the node's canonical at our copy's height is neither
    // copy, so nothing is settled and the oracle keeps both.
    let ours = || {
        conn(
            3,
            vec![
                e("XJfQNVV9", "aYo73A6i"),
                e("VpOurs", "VpiDdEFw"),
                e("B1", "r3"),
            ],
        )
    };
    let mut a = ours();
    let mut b = conn(
        5,
        vec![
            e("XJfQNVV9", "aYo73A6i"),
            e("Ye2tcl_c", "aYo73A6i"),
            e("VpOurs", "VpiDdEFw"),
            e("3JSVsmL1", "VpiDdEFw"),
            e("B1", "r3"),
        ],
    );
    let none = serde_json::Map::new();
    assert_eq!(
        ctx.gql_row_rules(ta, &none, &mut a, &mut b).await,
        [ORPHAN_DUPES_PATH]
    );
    let kept = &b.body["data"]["transactionsByPublicKey"];
    assert_eq!(kept["totalCount"], 4);
    assert_eq!(kept["edges"].as_array().unwrap().len(), 4);
    assert!(!kept["edges"].to_string().contains("Ye2tcl_c"));
    // The unsettled copy is still a difference (a row and the count).
    let d = compare_answers(
        &mut a,
        &mut b,
        u64::MAX,
        10_000,
        &ctx.cfg.graphql.field_rules,
    );
    assert!(
        d.iter()
            .any(|x| x.path == "/data/transactionsByPublicKey/totalCount"),
        "{d:?}"
    );
    // With only the settled duplicate, the compare is the visible hit alone.
    let mut a = ours();
    let mut b = conn(
        4,
        vec![
            e("XJfQNVV9", "aYo73A6i"),
            e("Ye2tcl_c", "aYo73A6i"),
            e("VpOurs", "VpiDdEFw"),
            e("B1", "r3"),
        ],
    );
    a.body["data"]["transactionsByPublicKey"]["totalCount"] = json!(3);
    let hits = ctx.gql_row_rules(ta, &none, &mut a, &mut b).await;
    assert_eq!(hits, [ORPHAN_DUPES_PATH]);
    assert!(compare_answers(&mut a, &mut b, u64::MAX, 10_000, &[]).is_empty());

    // By key: k:251efb06 is ours only and the node's c7 guard holds the key; k:other is ours
    // only but the node's c1 guard does not hold it, so it stays a diff.
    let acct = |n: &str| json!({"accountName": n, "fungibleName": "coin"});
    let list = |rows: Vec<Value>| ans(json!({"data": {"fungibleAccountsByPublicKey": rows}}));
    let mut vars = serde_json::Map::new();
    vars.insert("publicKey".into(), json!("251efb06"));
    vars.insert("fungibleName".into(), json!("coin"));
    let mut a = list(vec![acct("251efb06"), acct("k:251efb06"), acct("k:other")]);
    let mut b = list(vec![acct("251efb06")]);
    let hits = ctx.gql_row_rules(ta, &vars, &mut a, &mut b).await;
    assert_eq!(hits, [BY_KEY_EXTRA_PATH]);
    assert_eq!(
        a.body["data"]["fungibleAccountsByPublicKey"],
        json!([acct("251efb06"), acct("k:other")])
    );
    let d = compare_answers(&mut a, &mut b, u64::MAX, 10_000, &[]);
    assert_eq!(d.len(), 1, "{d:?}");
    assert_eq!(d[0].path, "/data/fungibleAccountsByPublicKey/1");
    // The node saw two single-row details reads, on the chains ours lists for the key.
    let calls = calls.lock().unwrap().clone();
    let local: Vec<&String> = calls.iter().filter(|c| c.starts_with("local ")).collect();
    assert_eq!(
        local,
        [
            "local 7 (coin.details (read-msg \"a\")) k:251efb06",
            "local 1 (coin.details (read-msg \"a\")) k:other"
        ]
    );
    assert!(calls.iter().all(|c| !c.contains("/header?")), "{calls:?}");
    // A row with a field the node read does not prove (a balance, a chain) stays a diff,
    // though the node's guard holds the key. RED (dropped) with the field guard reverted.
    for (k, v) in [("totalBalance", json!(9.9)), ("chainId", json!("7"))] {
        let mut rich = acct("k:251efb06");
        rich[k] = v;
        let mut a = list(vec![acct("251efb06"), rich.clone()]);
        let mut b = list(vec![acct("251efb06")]);
        let hits = ctx.gql_row_rules(ta, &vars, &mut a, &mut b).await;
        assert!(hits.is_empty(), "{k}: {hits:?}");
        assert_eq!(
            a.body["data"]["fungibleAccountsByPublicKey"],
            json!([acct("251efb06"), rich])
        );
    }
    // The row rules' node reads count against the referee's run cap. Spent,
    // they read nothing and drop nothing (the rows stay a diff); the orphan check alike.
    ctx.gql
        .node_budget
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let mut a = list(vec![acct("251efb06"), acct("k:251efb06")]);
    let mut b = list(vec![acct("251efb06")]);
    assert!(ctx
        .gql_row_rules(ta, &vars, &mut a, &mut b)
        .await
        .is_empty());
    ctx.canon.lock().unwrap().clear();
    let mut a = ours();
    let mut b = conn(
        4,
        vec![
            e("XJfQNVV9", "aYo73A6i"),
            e("Ye2tcl_c", "aYo73A6i"),
            e("VpOurs", "VpiDdEFw"),
            e("B1", "r3"),
        ],
    );
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    let after = node_calls.lock().unwrap().len();
    assert_eq!(after, calls.len(), "no node read past the cap");
}

/// The one-block skew accepts a coinbase only from the canonical block at the height. A
/// fork the cut's branch does not settle (the mock's branch answers no header where two are
/// stored and none is `canon`) leaves the diff.
#[tokio::test]
async fn n2_mined_at_needs_a_single_header_at_the_height() {
    let dir = tempfile::tempdir().unwrap();
    let cb = |to: &str| {
        let v = json!({"result": {"status": "success"}, "events": [{"name": "TRANSFER",
            "module": {"name": "coin", "namespace": null}, "params": ["", to, 0.9]}]});
        json!({"coinbase": kdx_types::hash::b64url_encode(v.to_string().as_bytes())})
    };
    let hd = |h: &str, p: &str| json!({"hash": h, "payloadHash": p, "height": 100, "chainId": 0});
    let mut node = NodeMock::default();
    node.headers.insert((0, 100), vec![hd("h1", "p1")]);
    node.headers
        .insert((1, 100), vec![hd("h1", "p1"), hd("h2", "p2")]);
    node.payloads.insert("p1".into(), cb("k:miner"));
    node.payloads.insert("p2".into(), cb("k:miner"));
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), dir.path()).await;
    assert!(ctx.mined_at(0, 100, "k:miner", &mut Reads::default()).await);
    assert!(!ctx.mined_at(0, 100, "k:other", &mut Reads::default()).await);
    // Two headers at the height: a fork, even though both coinbases pay the miner.
    assert!(!ctx.mined_at(1, 100, "k:miner", &mut Reads::default()).await);
}

/// `mined_at` takes the canonical block from the cut's branch (the window referee
/// helper), never the `/header` range by height, which holds orphans too.
#[tokio::test]
async fn c4_mined_at_takes_the_canonical_block_from_the_cuts_branch() {
    let dir = tempfile::tempdir().unwrap();
    let cb = |to: &str| {
        let v = json!({"result": {"status": "success"}, "events": [{"name": "TRANSFER",
            "module": {"name": "coin", "namespace": null}, "params": ["", to, 0.9]}]});
        json!({"coinbase": kdx_types::hash::b64url_encode(v.to_string().as_bytes())})
    };
    let hd = |h: &str, p: &str, at: u64, c: u8| json!({"hash": h, "payloadHash": p, "height": at, "chainId": c});
    let mut node = NodeMock {
        tip: 200,
        branch_top: Some(120),
        ..NodeMock::default()
    };
    // Chain 2: the range holds only an orphan, whose coinbase pays the miner; the cut's
    // branch holds the canonical block, whose coinbase pays another account.
    node.headers
        .insert((2, 100), vec![hd("orphan2", "po2", 100, 2)]);
    node.branch.insert((2, 100), hd("canon2", "pc2", 100, 2));
    node.payloads.insert("po2".into(), cb("k:miner"));
    node.payloads.insert("pc2".into(), cb("k:other"));
    // Chain 3: a fork in the range; the cut's branch names the block that pays the miner.
    node.headers.insert(
        (3, 100),
        vec![hd("orphan3", "po3", 100, 3), hd("canon3", "pc3", 100, 3)],
    );
    node.canon.insert((3, 100), "canon3".into());
    node.payloads.insert("po3".into(), cb("k:other"));
    node.payloads.insert("pc3".into(), cb("k:miner"));
    // Chain 4: one header at a height above the cut (the branch holds none there).
    node.headers
        .insert((4, 150), vec![hd("above4", "pa4", 150, 4)]);
    node.payloads.insert("pa4".into(), cb("k:miner"));
    let (ctx, calls) = setup(node, SideMock::default(), SideMock::default(), dir.path()).await;
    assert!(
        !ctx.mined_at(2, 100, "k:miner", &mut Reads::default()).await,
        "an orphan at the height is not taken as canonical"
    );
    assert!(
        ctx.mined_at(2, 100, "k:other", &mut Reads::default()).await,
        "the canonical block's coinbase"
    );
    assert!(
        ctx.mined_at(3, 100, "k:miner", &mut Reads::default()).await,
        "the branch settles a fork"
    );
    assert!(!ctx.mined_at(3, 100, "k:other", &mut Reads::default()).await);
    assert!(
        !ctx.mined_at(4, 150, "k:miner", &mut Reads::default()).await,
        "above the cut: not settled"
    );
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.contains("header/branch")),
        "the canonical block is read through the cut's branch"
    );
}

/// A request key whose copy in our data is at height 0 (genesis keys repeat across
/// chains) is never settled by `oracle_orphan_dupes`: the oracle keeps both copies.
#[tokio::test]
async fn r3_genesis_request_keys_are_not_deduped() {
    use crate::graphql::{base64_std, Answer};
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 100,
        ..NodeMock::default()
    };
    node.canon.insert((0, 0), "GenOurs".into());
    let nu = node_server(node).await;
    let au = gql_server(json!({"GenOurs": {"chainId": 0, "height": 0}}), json!({})).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
field_rules = [
  {{ field = "transactionsByPublicKey", rule = "oracle_orphan_dupes" }},
]
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 100
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let ta = &ctx.targets["a"];
    let e = |b: &str, rk: &str| {
        let id = base64_std(format!("Transaction:[\"{b}\",\"{rk}\"]").as_bytes());
        json!({"node": {"id": id, "hash": rk}})
    };
    let conn = |n: u64, edges: Vec<Value>| Answer {
        body: json!({"data": {"transactionsByPublicKey": {"totalCount": n, "edges": edges,
            "pageInfo": {"hasNextPage": false}}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let mut a = conn(1, vec![e("GenOurs", "genesis-rk")]);
    let mut b = conn(
        2,
        vec![e("GenOurs", "genesis-rk"), e("GenOther", "genesis-rk")],
    );
    let none = serde_json::Map::new();
    let hits = ctx.gql_row_rules(ta, &none, &mut a, &mut b).await;
    assert!(hits.is_empty(), "{hits:?}");
    let kept = &b.body["data"]["transactionsByPublicKey"];
    assert_eq!(kept["totalCount"], 2);
    assert_eq!(kept["edges"].as_array().unwrap().len(), 2);
}

/// A GraphQL server of whole block lists for the harness's list query (the bounded-list set
/// compare): it pages `lists[<block hash>]` two rows at a time (whatever `first` asks), the cursor
/// being the next index, and counts its calls.
async fn list_server(lists: Value, calls: Arc<Mutex<usize>>) -> String {
    keyed_list_server(lists, calls, 2, None, false).await
}

/// [`list_server`] with `per` rows a page and, with `fail`, a 500 for that (block, page).
/// Each edge also answers the harness's key read (`kdxKey`, the harness-limit rule): a list entry
/// is a node (its key is its `hash`) or a `[key, node]` pair. A read whose `first` is not the
/// harness's page size (the one-page retry) answers that many rows. With `oracle_cursor`,
/// a block named `CUR…` fails every cursor page (`after` set), as the oracle's
/// `Block.events` does, and `DEAD…` also fails the one-page retry.
async fn keyed_list_server(
    lists: Value,
    calls: Arc<Mutex<usize>>,
    per: usize,
    fail: Option<(&'static str, usize)>,
    oracle_cursor: bool,
) -> String {
    let app = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let (lists, calls) = (lists.clone(), calls.clone());
            async move {
                *calls.lock().unwrap() += 1;
                let v = &req["variables"];
                let p = v["p"].as_str().unwrap_or("");
                let rows = lists[p].as_array().cloned().unwrap_or_default();
                let at: usize = v["after"].as_str().map_or(0, |c| c.parse().unwrap());
                let q = req["query"].as_str().unwrap_or("");
                let first: usize = q
                    .split_once("(first: ")
                    .and_then(|(_, r)| r.split(|c: char| !c.is_ascii_digit()).next())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(per);
                let one = first != crate::graphql_scope::PAGE_SIZE as usize;
                let per = if one { first } else { per };
                let cursor = v["after"].is_string();
                if fail == Some((p, at / per))
                    || (oracle_cursor && p.starts_with("CUR") && cursor)
                    || (oracle_cursor && p.starts_with("DEAD") && (cursor || one))
                {
                    let err = json!({"errors": [{"message": "invalid input syntax for type integer",
                        "extensions": {"code": "INTERNAL_SERVER_ERROR"}}], "data": null});
                    return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, Json(err))
                        .into_response();
                }
                let end = (at + per).min(rows.len());
                // REP: a cursor page repeats the last row of the page before it.
                let start = if p.starts_with("REP") && cursor {
                    at - 1
                } else {
                    at
                };
                let edges: Vec<Value> = rows[start..end]
                    .iter()
                    .map(|r| match r {
                        Value::Array(kn) => json!({"node": kn[1], "kdxKey": {"hash": kn[0]}}),
                        n => json!({"node": n, "kdxKey": {"hash": n["hash"]}}),
                    })
                    .collect();
                Json(json!({"data": {"block": {"c": {
                    "pageInfo": {"hasNextPage": end < rows.len(), "endCursor": end.to_string()},
                    "edges": edges}}}}))
                .into_response()
            }
        }),
    );
    format!("{}graphql", serve(app).await)
}

/// The bounded-list set compare: a nested block list cut on either side is read to its end on both
/// sides at each target's rate, and the full sets compare: the same rows in another order and cut
/// at other members are not a diff; a row only one side's full list has stays a diff; a list
/// past `MAX_PAGES` pages, or with no parent hash in the answer, is left as it was.
#[tokio::test]
async fn h2_cut_block_lists_are_finished_and_compared_as_sets() {
    use crate::graphql::{compare_answers_with, parse_op, Answer};
    use crate::graphql_scope::MAX_PAGES;
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let t = |i: u32| json!({"id": format!("T{i}"), "hash": format!("h{i}")});
    let all: Vec<Value> = (1..=7).map(t).collect();
    let long: Vec<Value> = (1..=(2 * MAX_PAGES as u32 + 2)).map(t).collect();
    let (ca, cb) = (Arc::new(Mutex::new(0)), Arc::new(Mutex::new(0)));
    // Ours lacks T7 in block "M"; both have the whole of "B" and the over-long "L".
    let au = list_server(json!({"B": all, "M": all[..6], "L": long}), ca.clone()).await;
    let bu = list_server(json!({"B": all, "M": all, "L": long}), cb.clone()).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.b]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let op = parse_op(
        "QBlock",
        "query QBlock($hash: String!) { block(hash: $hash) { hash transactions(first: 5) { totalCount pageInfo { hasNextPage } edges { cursor node { id hash } } } } }",
        false,
    )
    .unwrap();
    let page = |hash: Option<&str>, total: usize, ids: &[u32]| {
        let edges: Vec<Value> = ids
            .iter()
            .map(|i| json!({"cursor": "x", "node": t(*i)}))
            .collect();
        let mut block = json!({"transactions": {"totalCount": total,
            "pageInfo": {"hasNextPage": total > ids.len()}, "edges": edges}});
        if let Some(h) = hash {
            block["hash"] = json!(h);
        }
        Answer {
            body: json!({"data": {"block": block}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    };
    let (ctx, op) = (&ctx, &op);
    let run = |mut a: Answer, mut b: Answer| async move {
        let (n, _) = ctx
            .gql_finish_lists(op, &serde_json::Map::new(), ta, tb, &mut a, &mut b)
            .await;
        let d = compare_answers_with(&mut a, &mut b, u64::MAX, 10_000, &[], false);
        let paths: Vec<String> = d.into_iter().map(|e| e.path).collect();
        (n, paths)
    };
    // Block B: both pages cut at other members and in another order: finished, no diff.
    let (n, d) = run(
        page(Some("B"), 7, &[5, 4, 3, 2, 1]),
        page(Some("B"), 7, &[3, 4, 5, 6, 7]),
    )
    .await;
    assert_eq!((n, d.clone()), (1, vec![]), "{d:?}");
    assert_eq!((*ca.lock().unwrap(), *cb.lock().unwrap()), (4, 4));
    // Block M: ours' full list lacks T7, a real difference: both pages claim 7 (so the count
    // does not differ), ours finishes to 6 rows, and the missing row stays a diff in the edges.
    let (n, d) = run(
        page(Some("M"), 7, &[1, 2, 3, 4, 5]),
        page(Some("M"), 7, &[1, 2, 3, 4, 5]),
    )
    .await;
    assert_eq!(n, 1);
    assert!(
        d.iter()
            .any(|p| p.starts_with("/data/block/transactions/edges")),
        "{d:?}"
    );
    // Block L: past MAX_PAGES pages: not finished; the cut pages stay a diff.
    let (n, d) = run(
        page(Some("L"), 42, &[1, 2, 3, 4, 5]),
        page(Some("L"), 42, &[2, 3, 4, 5, 6]),
    )
    .await;
    assert_eq!(n, 0);
    assert!(
        d.iter()
            .any(|p| p.starts_with("/data/block/transactions/edges")),
        "{d:?}"
    );
    // No parent hash in the answer: not finished, no reads.
    let before = *ca.lock().unwrap();
    let (n, d) = run(
        page(None, 7, &[5, 4, 3, 2, 1]),
        page(None, 7, &[3, 4, 5, 6, 7]),
    )
    .await;
    assert_eq!(n, 0);
    assert!(!d.is_empty());
    assert_eq!(*ca.lock().unwrap(), before);
    // Not cut on either side: compared as a set with no reads (order only).
    let (n, d) = run(
        page(Some("B"), 3, &[3, 1, 2]),
        page(Some("B"), 3, &[1, 2, 3]),
    )
    .await;
    assert_eq!((n, d), (0, vec![]));
    assert_eq!(*ca.lock().unwrap(), before);
}

/// A context for direct GraphQL oracle-pair checks against `node` (the targets are not read).
async fn gql_ctx(node: NodeMock, out: &std::path::Path) -> Ctx {
    gql_ctx_at(node, out, "http://127.0.0.1:9/graphql").await
}

/// [`gql_ctx`] with ours (A) at `a_url`.
async fn gql_ctx_at(node: NodeMock, out: &std::path::Path, a_url: &str) -> Ctx {
    gql_ctx_ab(node, out, a_url, "https://oracle.invalid/graphql").await
}

/// [`gql_ctx_at`] with the oracle (`b`) at `b_url`.
async fn gql_ctx_ab(node: NodeMock, out: &std::path::Path, a_url: &str, b_url: &str) -> Ctx {
    let nu = node_server(node).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{a_url}"
kind = "kda_indexer_graphql"
[targets.b]
url = "{b_url}"
kind = "graphql_oracle"
max_height = 7000000
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// A transaction row of Transactions' shape: a relay id (block, request key), a height and
/// the sender's `creationTime` (the oracle's sort key).
fn h7_tx(rk: &str, h: u64, block: &str, ct: &str) -> Value {
    let id = crate::graphql::base64_std(format!("Transaction:[\"{block}\",\"{rk}\"]").as_bytes());
    // Ours sends `.mmmZ` (checks the form), so the fixture does too.
    let ct = match ct.strip_suffix('Z') {
        Some(t) if !t.contains('.') => format!("{t}.000Z"),
        _ => ct.to_string(),
    };
    json!({"cursor": "c", "node": {"id": id, "hash": rk,
        "cmd": {"meta": {"chainId": "0", "creationTime": ct}},
        "result": {"height": h, "block": {"hash": block, "chainId": 0}}}})
}

/// Backs every `/poll` entry of `node` with the node's own copy of the signed
/// command, so a one-sided `h7_tx` row that selects `cmd { meta { chainId creationTime } }` is
/// settled against the node: a header at the poll's height (the block the poll names, and the
/// only one stored there) whose payload holds the key's command. Ours' fixture rows sit in
/// `B<height>`, so a poll that names another block (the node places the key elsewhere) is left
/// unbacked. `cts` gives a key's creationTime (ours' form); other keys take `default_ct`.
fn h7_back_cmds(node: &mut NodeMock, default_ct: &str, cts: &[(&str, &str)]) {
    let polls: Vec<(String, u8, String, u64)> = node
        .polls
        .iter()
        .filter_map(|(rk, (c, v))| {
            Some((
                rk.clone(),
                *c,
                v.pointer("/metaData/blockHash")?.as_str()?.to_string(),
                v.pointer("/metaData/blockHeight")?.as_u64()?,
            ))
        })
        .collect();
    for (rk, c, block, h) in polls {
        if block != format!("B{h}") {
            continue;
        }
        let ct = cts
            .iter()
            .find(|(k, _)| *k == rk)
            .map_or(default_ct, |(_, t)| *t);
        let secs = crate::graphql_window::parse_utc(ct).unwrap().0;
        let cmd = json!({"meta": {"chainId": c.to_string(), "creationTime": secs}});
        let w = json!({"hash": rk, "sigs": [], "cmd": cmd.to_string()}).to_string();
        let ph = format!("P{block}");
        let heads = node.headers.entry((c, h)).or_default();
        if !heads.iter().any(|x| x["hash"] == json!(block)) {
            heads.push(json!({"hash": block, "height": h, "chainId": c, "payloadHash": ph}));
        }
        let pl = node
            .payloads
            .entry(ph)
            .or_insert_with(|| json!({"transactions": []}));
        pl["transactions"]
            .as_array_mut()
            .unwrap()
            .push(json!([kdx_types::hash::b64url_encode(w.as_bytes()), ""]));
    }
}

/// A node `/poll` entry: the request key in `block` at `h`, with these events.
fn h7_poll(rk: &str, block: &str, h: u64, events: Value) -> (String, (u8, Value)) {
    (
        rk.to_string(),
        (
            0,
            json!({"reqKey": rk, "metaData": {"blockHash": block, "blockHeight": h},
                "events": events}),
        ),
    )
}

/// A root connection page.
fn h7_page(root: &str, more: bool, edges: Vec<Value>) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body: json!({"data": {root: {"totalCount": 40,
            "pageInfo": {"hasNextPage": more}, "edges": edges}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    }
}

/// The window referee (it replaces the earlier page-cut rule, whose cases stay below as the
/// window referee's cases). Rows match by identity (request key, index, block, chain); each side's
/// window is its own sort key (ours by height, the oracle's by `creationTime`); every one-sided row
/// gets a single-row node read. The sort-key shape seen live, an oracle orphan and a
/// node-confirmed oracle gap are explained; the page-join shape, an ours-only row the node
/// rejects, two rows equal in value under different request keys and a node failure stay
/// diffs. The node reads per compare are in the record.
#[tokio::test]
async fn h7_window_referee_accounts_for_every_row_with_node_evidence() {
    use crate::graphql::Answer;
    use crate::graphql_window::{ROW_PATH, WINDOW_PATH};
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    // The earlier page-cut rule's transfers: request key -> (block, height, receiver).
    let canon = [
        ("t1", "B1", 101, "r"),
        ("t2", "B2", 100, "r"),
        ("t3", "B2", 100, "r"),
        ("t4", "B2", 100, "r"),
        ("t6", "B1", 101, "r"),
        ("t7", "B3", 99, "r"),
        ("w1", "B2", 100, "k:miner-a"),
        ("w2", "B2", 100, "k:miner-a"),
        ("k1", "B2", 100, "r"),
        ("k2", "B2", 100, "r"),
    ];
    for (rk, b, h, to) in canon {
        let (k, v) = h7_poll(
            rk,
            b,
            h,
            json!([{"name": "TRANSFER", "params": ["s", to, 1.5]}]),
        );
        node.polls.insert(k, v);
    }
    // Transactions: r100..r105 in B<h>; z104 is in Q104 on the node (ours lists it in B104).
    for (rk, h) in [
        ("r100", 100),
        ("r103", 103),
        ("r104", 104),
        ("r105", 105),
        ("x104", 104),
    ] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    let (k, v) = h7_poll("z104", "Q104", 104, json!([]));
    node.polls.insert(k, v);
    h7_back_cmds(
        &mut node,
        "2024-01-01T10:01:00Z",
        &[
            ("r105", "2024-01-01T10:05:00Z"),
            ("r103", "2024-01-01T10:04:00Z"),
        ],
    );
    let calls = node.calls.clone();
    let ctx = gql_ctx(node.clone(), dir.path()).await;
    let ctx = &ctx;
    let polls = || {
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.starts_with("poll"))
            .count()
    };
    let run = |mut a: Answer, mut b: Answer| async move {
        let ta = &ctx.targets["a"];
        let vars = serde_json::Map::new();
        ctx.gql_settle(ta, &vars, &mut a, &mut b, 7_000_000, false)
            .await
    };
    let hit = |d: &[crate::report::DiffEntry]| d.iter().find(|e| e.path == WINDOW_PATH).cloned();
    let explained = |d: &[crate::report::DiffEntry]| {
        hit(d).is_some()
            && d.iter()
                .all(|e| e.path.starts_with("/~") && e.path != ROW_PATH)
    };
    let stays_diff = |d: &[crate::report::DiffEntry]| {
        d.iter()
            .any(|e| !e.path.starts_with("/~") || e.path == ROW_PATH)
    };
    let txs = |more: bool, rows: &[(&str, u64, &str)]| {
        h7_page(
            "transactions",
            more,
            rows.iter()
                .map(|(rk, h, ct)| h7_tx(rk, *h, &format!("B{h}"), ct))
                .collect(),
        )
    };
    let t = |m: &str| format!("2024-01-01T10:{m}Z");
    let (t05, t01, t04, t03, t02) = (t("05:00"), t("01:00"), t("04:00"), t("03:00"), t("02:00"));

    // 1. The sort-key shape seen live: ours the top 3 by height, the oracle the top 3 by
    //    creationTime. r104 (ours only) sits below the oracle's lowest creationTime; r100
    //    (oracle only) below our lowest height. Both canonical: explained, 2 single-row reads.
    let before = polls();
    let (d, _) = run(
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ],
        ),
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r100", 100, &t03),
            ],
        ),
    )
    .await;
    assert!(explained(&d), "{d:?}");
    let ev = hit(&d).unwrap();
    let text = format!("{} {}", ev.a.clone().unwrap(), ev.b.clone().unwrap());
    assert!(text.contains("outside-oracle-window"), "{text}");
    assert!(text.contains("below-our-window"), "{text}");
    // Two polls, plus the cut, the branch header and the payload that check ours-only r104's
    // `cmd`.
    assert_eq!(ev.b.clone().unwrap()["nodeReads"], json!(5), "{text}");
    assert_eq!(polls() - before, 2);
    //    The same rows on full pages, in the oracle's creationTime order: explained, no read.
    let before = polls();
    let (d, _) = run(
        txs(
            false,
            &[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ],
        ),
        txs(
            false,
            &[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r104", 104, &t01),
            ],
        ),
    )
    .await;
    assert!(explained(&d), "{d:?}");
    assert_eq!(polls(), before);
    //    Ours out of height order is our defect, never explained, though every row would
    //    otherwise be accounted for (r104 ours-only and canonical, r100 below our window).
    let (d, note) = run(
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r104", 104, &t01),
            ],
        ),
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r100", 100, &t03),
            ],
        ),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("descending height order"));
    let (d, _) = run(
        txs(
            false,
            &[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r104", 104, &t01),
            ],
        ),
        txs(
            false,
            &[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ],
        ),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");

    // 2. The page-join shape: x104, canonical, only on the oracle's page and strictly
    //    inside our window (above our lowest height 103): a diff, the row named.
    let (d, note) = run(
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ],
        ),
        txs(
            true,
            &[
                ("r105", 105, &t05),
                ("x104", 104, &t02),
                ("r104", 104, &t01),
            ],
        ),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    let row = d.iter().find(|e| e.path == ROW_PATH).expect("the row");
    assert!(
        row.b.as_ref().unwrap().to_string().contains("x104"),
        "{row:?}"
    );
    assert!(note.unwrap_or_default().contains("inside our window"));

    // 3. An oracle orphan: the oracle's copy of r104 in block X104, the node's is B104.
    let mut orphan = h7_tx("r104", 104, "X104", &t01);
    orphan["node"]["result"]["block"]["hash"] = json!("X104");
    let mut b = txs(false, &[("r105", 105, &t05), ("r104", 104, &t01)]);
    b.body["data"]["transactions"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(orphan);
    let (d, _) = run(txs(false, &[("r105", 105, &t05), ("r104", 104, &t01)]), b).await;
    assert!(explained(&d), "{d:?}");
    assert!(hit(&d).unwrap().b.unwrap().to_string().contains("orphan"));

    // 4. A node-confirmed oracle gap: r104 canonical, inside the oracle's complete list.
    let (d, _) = run(
        txs(
            false,
            &[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ],
        ),
        txs(false, &[("r105", 105, &t05), ("r103", 103, &t04)]),
    )
    .await;
    assert!(explained(&d), "{d:?}");
    assert!(hit(&d)
        .unwrap()
        .a
        .unwrap()
        .to_string()
        .contains("oracle-gap"));

    // 5. An ours-only row the node puts in another block: a diff.
    let mut z = h7_tx("z104", 104, "B104", &t01);
    z["node"]["result"]["block"]["hash"] = json!("B104");
    let mut a = txs(false, &[("r105", 105, &t05)]);
    a.body["data"]["transactions"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(z);
    let (d, _) = run(a, txs(false, &[("r105", 105, &t05)])).await;
    assert!(stays_diff(&d), "{d:?}");

    // 6. Two rows equal in value under different request keys (k1 ours, k2 the oracle's),
    //    both canonical, our list complete: k2 is a row ours lacks, a diff.
    let xfer = |rk: &str| {
        json!({"cursor": "c", "node": {"amount": 1.5, "senderAccount": "s",
            "receiverAccount": "r", "block": {"chainId": "0", "height": 100}, "requestKey": rk}})
    };
    let (d, _) = run(
        h7_page("transfers", false, vec![xfer("k1")]),
        h7_page("transfers", false, vec![xfer("k2")]),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");

    // The earlier page-cut rule's cases, now the window referee's. QTransfersByAccount's rows: a
    // block hash, no height (the node gives it). Transfers-825fa035's rows: a height, no block
    // hash.
    let by_block = |rk: &str, b: &str| {
        // No relay id: cross-checks a selected `id` with the row's fields.
        json!({"cursor": "c", "node": {"amount": "1.5", "senderAccount": "s",
            "receiverAccount": "r", "chainId": 0, "blockHash": b, "requestKey": rk}})
    };
    let by_height = |rk: &str, h: u64, to: &str| {
        json!({"cursor": "c", "node": {"amount": 1.5, "senderAccount": "s",
            "receiverAccount": to, "block": {"chainId": "0", "height": h}, "requestKey": rk}})
    };
    let page = |edges: Vec<Value>| h7_page("transfers", true, edges);
    // With the document, our longer read (first = our rows + 50, no
    // `after`) answers the first rows of `longer`.
    let run_i1 = |a: Answer, b: Answer, longer: Vec<Value>| {
        let (node, dir) = (node.clone(), dir.path().to_path_buf());
        async move {
            let url = ours_fn_server(longer_reply("transfers", &longer)).await;
            let c = gql_ctx_at(node, &dir, &url).await;
            let (mut a, mut b) = (a, b);
            let mut vars = serde_json::Map::new();
            vars.insert("first".into(), json!(3));
            let op = h7_op("transfers");
            c.gql_settle_op(
                &c.targets["a"],
                Some(&op),
                &vars,
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    // The shape seen live: each side a different canonical subset of the boundary height; one
    // single-row /poll per (chain, request key): ours' heights (t1, t2, t3) and t4.
    // t4 sits at our boundary height: excused only because our longer read lists it after
    // our page. Without the document there is no such read: not explained.
    let cg3 = || {
        (
            page(vec![
                by_block("t1", "B1"),
                by_block("t2", "B2"),
                by_block("t3", "B2"),
            ]),
            page(vec![
                by_block("t1", "B1"),
                by_block("t2", "B2"),
                by_block("t4", "B2"),
            ]),
        )
    };
    let (a, b) = cg3();
    let (d, note) = run(a, b).await;
    assert!(stays_diff(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("no document"));
    let before = polls();
    let (a, b) = cg3();
    let longer = ["t1", "t2", "t3", "t4"]
        .iter()
        .map(|rk| by_block(rk, if *rk == "t1" { "B1" } else { "B2" }))
        .collect();
    let (d, _) = run_i1(a, b, longer).await;
    assert!(explained(&d), "{d:?}");
    assert!(hit(&d)
        .unwrap()
        .b
        .unwrap()
        .to_string()
        .contains("after-our-cut"));
    let log: Vec<String> = calls.lock().unwrap().clone();
    let polled: Vec<&String> = log.iter().filter(|c| c.starts_with("poll")).collect();
    assert_eq!(polled.len() - before, 4, "{polled:?}");
    assert!(polled.iter().all(|c| c.ends_with(" 1")), "{polled:?}");
    // The reviewer's shape: node order t2, t3, t4 at height 100; ours
    // [t2, t4] (t3 skipped), the oracle [t3, t2]. Our longer read lists t2, t4, then t7 at
    // 99: t3 is not after our page, a row we skipped: a diff.
    let (d, note) = run_i1(
        page(vec![by_height("t2", 100, "r"), by_height("t4", 100, "r")]),
        page(vec![by_height("t3", 100, "r"), by_height("t2", 100, "r")]),
        vec![
            by_height("t2", 100, "r"),
            by_height("t4", 100, "r"),
            by_height("t7", 99, "r"),
        ],
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("a row we skipped"));
    //    Its neighbour, the whole page at one height: ours [t2, t3], the oracle [t4, t2], our
    //    longer read t2, t3, t4: t4 lies after our page: explained.
    let (d, _) = run_i1(
        page(vec![by_height("t2", 100, "r"), by_height("t3", 100, "r")]),
        page(vec![by_height("t4", 100, "r"), by_height("t2", 100, "r")]),
        vec![
            by_height("t2", 100, "r"),
            by_height("t3", 100, "r"),
            by_height("t4", 100, "r"),
        ],
    )
    .await;
    assert!(explained(&d), "{d:?}");
    //    Our page not a prefix of our own longer read (a cursor join): a diff.
    let (d, note) = run_i1(
        page(vec![by_height("t2", 100, "r"), by_height("t3", 100, "r")]),
        page(vec![by_height("t4", 100, "r"), by_height("t2", 100, "r")]),
        vec![
            by_height("t3", 100, "r"),
            by_height("t2", 100, "r"),
            by_height("t4", 100, "r"),
        ],
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("not a prefix"));
    // A swap above the boundary (t1 against the canonical t6 at 101): a diff.
    let (d, _) = run(
        page(vec![
            by_block("t1", "B1"),
            by_block("t2", "B2"),
            by_block("t3", "B2"),
        ]),
        page(vec![
            by_block("t6", "B1"),
            by_block("t2", "B2"),
            by_block("t3", "B2"),
        ]),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    // The same row (w1) paid to another receiver on our side: a field diff.
    let (d, _) = run(
        page(vec![
            by_height("t2", 100, "r"),
            by_height("w1", 100, "k:miner-b"),
        ]),
        page(vec![
            by_height("t2", 100, "r"),
            by_height("w1", 100, "k:miner-a"),
        ]),
    )
    .await;
    assert!(stays_diff(&d), "{d:?}");
    // The oracle's w1 and w2 pay another receiver than the node's, in the node's canonical
    // block: never orphans by content, but off the node's chain by its
    // transaction: explained as oracle-row-not-in-node-tx.
    let (d, _) = run(
        page(vec![
            by_height("t1", 101, "r"),
            by_height("t2", 100, "r"),
            by_height("t3", 100, "r"),
            by_height("t7", 99, "r"),
        ]),
        page(vec![
            by_height("t1", 101, "r"),
            by_height("t2", 100, "r"),
            by_height("w1", 100, "k:miner-b"),
            by_height("w2", 100, "k:miner-b"),
        ]),
    )
    .await;
    assert!(!stays_diff(&d), "{d:?}");
    assert!(
        format!("{d:?}").contains(crate::graphql_window::NOT_IN_NODE_TX),
        "{d:?}"
    );
    // One such copy in the oracle's last slot: off the node's transaction too.
    let (d, _) = run(
        page(vec![
            by_height("t1", 101, "r"),
            by_height("t2", 100, "r"),
            by_height("t3", 100, "r"),
            by_height("t7", 99, "r"),
        ]),
        page(vec![
            by_height("t1", 101, "r"),
            by_height("t3", 100, "r"),
            by_height("t2", 100, "r"),
            by_height("w1", 100, "k:miner-b"),
        ]),
    )
    .await;
    assert!(!stays_diff(&d), "{d:?}");
    // The same rows on both pages in another order, no height selected: the order rules
    // decide, no node read.
    let before = calls.lock().unwrap().len();
    let (d, _) = run(
        page(vec![
            by_block("t1", "B1"),
            by_block("t2", "B2"),
            by_block("t3", "B2"),
        ]),
        page(vec![
            by_block("t3", "B2"),
            by_block("t1", "B1"),
            by_block("t2", "B2"),
        ]),
    )
    .await;
    assert!(d.is_empty(), "{d:?}");
    assert_eq!(calls.lock().unwrap().len(), before);

    // 7. A node failure: the shape seen live stays a diff, with the reason in the note.
    let failing = gql_ctx(
        NodeMock {
            poll_fail: true,
            ..node
        },
        dir.path(),
    )
    .await;
    let mut a = txs(
        true,
        &[
            ("r105", 105, &t05),
            ("r104", 104, &t01),
            ("r103", 103, &t04),
        ],
    );
    let mut b = txs(
        true,
        &[
            ("r105", 105, &t05),
            ("r103", 103, &t04),
            ("r100", 100, &t03),
        ],
    );
    let vars = serde_json::Map::new();
    let (d, note) = failing
        .gql_settle(
            &failing.targets["a"],
            &vars,
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    assert!(stays_diff(&d) && hit(&d).is_none(), "{d:?}");
    assert!(note.unwrap_or_default().contains("did not settle"));
}

/// Ours (A) as a GraphQL mock answering every request with `f(request)`.
async fn ours_fn_server<F>(f: F) -> String
where
    F: Fn(&Value) -> Value + Clone + Send + Sync + 'static,
{
    // One shared handler: cloning `f` per request would copy every row a walk's reply closure
    // holds (20,000 rows x 200 pages for the referee's walk), which is quadratic in the rows.
    let f = Arc::new(f);
    let app = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let f = Arc::clone(&f);
            async move { Json(f(&req)) }
        }),
    );
    format!("{}graphql", serve(app).await)
}

/// Ours answering a list read with the first `first` rows of `rows` under `root`.
fn longer_reply(root: &str, rows: &[Value]) -> impl Fn(&Value) -> Value + Clone + Send + Sync {
    let (root, rows) = (root.to_string(), rows.to_vec());
    move |req: &Value| {
        let n = req["variables"]["first"].as_u64().unwrap_or(0) as usize;
        let page: Vec<Value> = rows.iter().take(n).cloned().collect();
        json!({"data": {root.as_str(): {"pageInfo": {"hasNextPage": n < rows.len()},
            "edges": page}}})
    }
}

/// A list document over `root` with the arguments the window referee's filter reads.
fn h7_op(root: &str) -> crate::graphql::GqlOp {
    let q = format!(
        "query QH7($accountName: String, $first: Int, $after: String) {{ {root}(accountName: \
         $accountName, first: $first, after: $after) {{ totalCount pageInfo {{ hasNextPage \
         endCursor }} edges {{ cursor node {{ requestKey }} }} }} }}"
    );
    crate::graphql::parse_op("QH7", &q, false).unwrap()
}

/// A node `/poll` entry with one coin TRANSFER event `from -> to` of `amount`.
fn h7_xfer_poll(
    rk: &str,
    block: &str,
    h: u64,
    from: &str,
    to: &str,
    amount: Value,
) -> (String, (u8, Value)) {
    h7_poll(
        rk,
        block,
        h,
        json!([{"name": "TRANSFER", "module": {"name": "coin"}, "params": [from, to, amount]}]),
    )
}

/// A transfer row with a height and no index (Transfers-825fa035's shape), selecting the
/// amount only, or also its sender and receiver.
fn h7_xrow(rk: &str, h: u64, amount: Value, accounts: Option<(&str, &str)>) -> Value {
    let mut n = json!({"amount": amount, "block": {"chainId": "0", "height": h},
        "requestKey": rk});
    if let Some((s, r)) = accounts {
        n["senderAccount"] = json!(s);
        n["receiverAccount"] = json!(r);
    }
    json!({"cursor": "c", "node": n})
}

fn only_hits(d: &[crate::report::DiffEntry]) -> bool {
    d.iter()
        .all(|e| e.path.starts_with("/~") && e.path != crate::graphql_window::ROW_PATH)
}

fn h7_vars(pairs: &[(&str, Value)]) -> serde_json::Map<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// An ours-only canonical row is checked against the query's own filter
/// (here `accountName` and the height window), by its own fields or else the node's event.
/// A row the node holds that does not match the filter is a served bug: a diff.
#[tokio::test]
async fn h7_ours_only_rows_outside_the_filter_stay_diffs() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h, to) in [
        ("e1", 100, "acct"),
        ("e2", 100, "other"),
        ("e3", 100, "acct"),
        ("e4", 99, "acct"),
    ] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "s", to, json!(1.5));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let row = |rk: &&str| h7_xrow(rk, if *rk == "e4" { 99 } else { 100 }, json!(1.5), None);
    let run = |a: Vec<&str>, b: Vec<&str>, vars: serde_json::Map<String, Value>| {
        let ctx = &ctx;
        let a: Vec<Value> = a.iter().map(row).collect();
        let b: Vec<Value> = b.iter().map(row).collect();
        async move {
            let mut a = h7_page("transfers", false, a);
            let mut b = h7_page("transfers", false, b);
            ctx.gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
                .await
        }
    };
    let acct = || h7_vars(&[("accountName", json!("acct"))]);
    // e2 pays "other": the node holds it, but not for this account.
    let (d, note) = run(vec!["e1", "e2"], vec!["e1"], acct()).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note
        .unwrap_or_default()
        .contains("outside the query's account"));
    // e3 pays the account: explained (a node-confirmed oracle gap).
    let (d, _) = run(vec!["e1", "e3"], vec!["e1"], acct()).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?}");
    // e4 sits below minHeight 100: a diff.
    let mut v = acct();
    v.insert("minHeight".into(), json!(100));
    let (d, note) = run(vec!["e1", "e4"], vec!["e1"], v).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("height window"));
}

/// An oracle-only row is an orphan only by block. A key
/// `/poll` does not know, at a height whose only block has another coinbase, is unknown,
/// not an orphan: a diff. A row in another block than the node's only block at its height
/// is an orphan: explained.
#[tokio::test]
async fn h7_orphans_only_by_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("t2", "B100", 100, "s", "r", json!(1.5));
    node.polls.insert(k, v);
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": "B100", "height": 100, "payloadHash": "P100", "chainId": 0})],
    );
    let cb = json!({"reqKey": "cb100", "events": []}).to_string();
    node.payloads.insert(
        "P100".into(),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    let ctx = gql_ctx(node, dir.path()).await;
    let row = |rk: &str, block: Option<&str>| {
        let mut e = h7_xrow(rk, 100, json!(1.5), Some(("s", "r")));
        if let Some(b) = block {
            e["node"]["blockHash"] = json!(b);
        }
        e
    };
    let vars = serde_json::Map::new();
    // q: /poll answers {} for it, and the node's only block at 100 has another coinbase.
    let mut a = h7_page("transfers", false, vec![row("t2", None)]);
    let mut b = h7_page("transfers", false, vec![row("t2", None), row("q", None)]);
    let (d, note) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("did not settle"));
    // The same row in block X100 while the node's only block at 100 is B100: an orphan.
    let mut a = h7_page("transfers", false, vec![row("t2", Some("B100"))]);
    let mut b = h7_page(
        "transfers",
        false,
        vec![row("t2", Some("B100")), row("q", Some("X100"))],
    );
    let (d, _) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    assert!(only_hits(&d), "{d:?}");
    assert!(format!("{d:?}").contains("orphan"), "{d:?}");
}

/// Rows without `orderIndex` or `id` within one request key compare as a
/// multiset on every selected field. The same two transfers of u in another order with an
/// ours-only canonical row are explained; a row ours lists more often than the node holds
/// it, and an oracle row the node does not hold, stay diffs.
#[tokio::test]
async fn h7_rows_without_an_index_compare_as_a_multiset() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let ev =
        |a: f64| json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", a]});
    let (k, v) = h7_poll("u", "B100", 100, json!([ev(1.0), ev(2.0)]));
    node.polls.insert(k, v);
    let (k, v) = h7_xfer_poll("x", "B101", 101, "s", "r", json!(1.5));
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let u = |a: &str| h7_xrow("u", 100, json!(a), Some(("s", "r")));
    let x = h7_xrow("x", 101, json!("1.5"), Some(("s", "r")));
    let run = |a: Vec<Value>, b: Vec<Value>| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page("transfers", false, a);
            let mut b = h7_page("transfers", false, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = run(
        vec![x.clone(), u("1.0"), u("2.0")],
        vec![u("2.0"), u("1.0")],
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // Ours lists u's 1.0 twice; the node's transaction holds it once.
    let (d, note) = run(vec![u("1.0"), u("1.0")], vec![u("1.0")]).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("holds it 1 times"));
    // The oracle's 3.0 is not the node's: off the node's transaction, while
    // ours' 2.0 is a node-confirmed oracle gap.
    let (d, _) = run(vec![u("1.0"), u("2.0")], vec![u("1.0"), u("3.0")]).await;
    assert!(only_hits(&d), "{d:?}");
    assert!(format!("{d:?}").contains("oracle-row-not-in-node-tx"));
    // Selecting the amount alone, the oracle's 3.0 cannot be placed off the node's chain
    // (E needs the sender, receiver and amount): unknown, a diff.
    let v = |a: &str| h7_xrow("u", 100, json!(a), None);
    let (d, _) = run(vec![v("1.0"), v("2.0")], vec![v("1.0"), v("3.0")]).await;
    assert!(!only_hits(&d), "{d:?}");
}

/// At most 300 node reads per compare; a spent cap leaves the pair
/// unexplained, with the reason.
#[tokio::test]
async fn h7_per_compare_cap_is_300_node_reads() {
    use crate::graphql_window::{Reads, NODE_READS};
    assert_eq!(NODE_READS, 300);
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("r100", 100), ("r104", 104)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let mut st = Reads::default();
    st.node = NODE_READS - 1;
    assert!(ctx.h7_take(&mut st).is_ok());
    let err = ctx.h7_take(&mut st).unwrap_err();
    assert!(err.contains("300 node reads per compare"), "{err}");
    let t = |m: &str| format!("2024-01-01T10:{m}Z");
    let txs = |rows: &[(&str, u64, String)]| {
        h7_page(
            "transactions",
            true,
            rows.iter()
                .map(|(rk, h, ct)| h7_tx(rk, *h, &format!("B{h}"), ct))
                .collect(),
        )
    };
    let (mut a, mut b) = (
        txs(&[
            ("r105", 105, t("05:00")),
            ("r104", 104, t("01:00")),
            ("r103", 103, t("04:00")),
        ]),
        txs(&[
            ("r105", 105, t("05:00")),
            ("r103", 103, t("04:00")),
            ("r100", 100, t("03:00")),
        ]),
    );
    let vars = serde_json::Map::new();
    let (d, note) = ctx
        .gql_window_referee(
            &ctx.targets["a"],
            None,
            &vars,
            &mut a,
            &mut b,
            7_000_000,
            false,
            &mut st,
        )
        .await;
    assert!(
        d.iter()
            .all(|e| e.path != crate::graphql_window::WINDOW_PATH),
        "{d:?}"
    );
    assert!(note
        .unwrap_or_default()
        .contains("300 node reads per compare"));
}

/// A coinbase row with a block hash and no height is read by the node's
/// header-by-hash route; its block's height then gives the node's block and coinbase. An
/// ours-only coinbase row is explained; an oracle coinbase row in another block than the
/// node's at that height is an orphan; a block the node does not know stays a diff.
#[tokio::test]
async fn h7_coinbase_rows_by_block_hash_read_the_header_by_hash() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("t1", "B1", 801, "s", "r", json!(1.5));
    node.polls.insert(k, v);
    let c7 = json!({"hash": "C7", "height": 700, "payloadHash": "PC7", "chainId": 0});
    node.headers.insert((0, 700), vec![c7]);
    node.headers.insert(
        (0, 1),
        vec![json!({"hash": "O7", "height": 700, "chainId": 0})],
    );
    let cb = json!({"reqKey": "cbk", "events": [{"name": "TRANSFER", "module": {"name": "coin"},
        "params": ["", "k:miner", 2.3]}]})
    .to_string();
    node.payloads.insert(
        "PC7".into(),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    let calls = node.calls.clone();
    let ctx = gql_ctx(node, dir.path()).await;
    let row = |rk: &str, b: &str, to: &str, amount: &str| {
        json!({"cursor": "c", "node": {"amount": amount, "senderAccount": if rk == "t1" { "s" } else { "" },
            "receiverAccount": to, "chainId": 0, "blockHash": b, "requestKey": rk}})
    };
    let t1 = row("t1", "B1", "r", "1.5");
    let run = |a: Vec<Value>, b: Vec<Value>| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page("transfers", false, a);
            let mut b = h7_page("transfers", false, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = run(
        vec![t1.clone(), row("cbk", "C7", "k:miner", "2.3")],
        vec![t1.clone()],
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .any(|c| c == "header-by-hash C7"));
    // The oracle's copy in O7, which the node holds at 700 beside its only canonical C7.
    let (d, note) = run(
        vec![t1.clone()],
        vec![t1.clone(), row("cbk", "O7", "k:miner", "2.3")],
    )
    .await;
    assert!(only_hits(&d), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("orphan"), "{d:?}");
    // A block the node does not know: unknown, a diff.
    let (d, _) = run(
        vec![t1.clone(), row("cbk", "Z7", "k:miner", "2.3")],
        vec![t1],
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// The window referee covers ascending lists (`blocksFromHeight`) symmetrically: our boundary
/// is our highest height, an oracle-only row above it is outside our window. A row skipped
/// inside our window and ours in descending order stay diffs.
#[tokio::test]
async fn h7_ascending_lists_are_refereed_symmetrically() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for h in 10..=13u64 {
        node.headers.insert(
            (0, h),
            vec![json!({"hash": format!("B{h}"), "height": h, "chainId": 0})],
        );
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let blk = |h: u64| json!({"cursor": "c", "node": {"hash": format!("B{h}"), "height": h, "chainId": 0}});
    let run = |a: &[u64], b: &[u64]| {
        let ctx = &ctx;
        let (a, b): (Vec<Value>, Vec<Value>) = (
            a.iter().map(|h| blk(*h)).collect(),
            b.iter().map(|h| blk(*h)).collect(),
        );
        async move {
            let mut a = h7_page("blocksFromHeight", true, a);
            let mut b = h7_page("blocksFromHeight", true, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = run(&[10, 11, 12], &[10, 11, 13]).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("above-our-window"), "{d:?}");
    let (d, note) = run(&[10, 12], &[10, 11]).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note
        .unwrap_or_default()
        .contains("strictly inside our window"));
    let (d, note) = run(&[12, 11, 10], &[10, 11, 13]).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("ascending height order"));
}

/// The content of a one-sided row is checked on every selected field the
/// node's entry holds: an event's parameters (by value), a tx's gas. An ours-only row with
/// one changed parameter, or another gas, stays a diff; the node's values are explained.
#[tokio::test]
async fn h7_content_of_one_sided_rows_is_the_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let xfer = json!([{"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", 1.5]}]);
    // The event rows' keys and block as 32-byte hashes: their events are read from the
    // block payload (committed before the tx rows' blocks get theirs).
    let (k1, k5, blk) = (fullrow::key("e1"), fullrow::key("e5"), fullrow::key("B100"));
    for rk in [&k1, &k5] {
        let (k, v) = h7_poll(rk, &blk, 100, xfer.clone());
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": blk, "height": 100, "chainId": 0})],
    );
    fullrow::commit_polls(&mut node, &HashMap::new(), json!([]));
    for (rk, h) in [("r105", 105), ("r104", 104)] {
        let (k, mut v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        v.1["gas"] = json!(50);
        node.polls.insert(k, v);
    }
    h7_back_cmds(&mut node, "2024-01-01T10:00:00Z", &[]);
    let ctx = gql_ctx(node, dir.path()).await;
    let ev = |rk: &str, params: &str| {
        json!({"cursor": "c", "node": {"name": "TRANSFER", "qualifiedName": "coin.TRANSFER",
            "orderIndex": 0, "parameters": params, "chainId": "0",
            "block": {"hash": blk, "height": 100}, "requestKey": rk}})
    };
    let settle = |a: Vec<Value>, b: Vec<Value>, root: &'static str| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page(root, false, a);
            let mut b = h7_page(root, false, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let e1 = ev(&k1, r#"["s","r",1.5]"#);
    let (d, note) = settle(
        vec![e1.clone(), ev(&k5, r#"["s","r",2.5]"#)],
        vec![e1.clone()],
        "events",
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // Unsettled (the node's block for the key is the row's), not "not canonical".
    let note = note.unwrap_or_default();
    assert!(
        note.contains("the node's transaction lacks the row") && !note.contains("not canonical"),
        "{note}"
    );
    let (d, _) = settle(
        vec![e1.clone(), ev(&k5, r#"["s","r",1.50]"#)],
        vec![e1],
        "events",
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?}");
    let tx = |rk: &str, h: u64, gas: u64| {
        let mut e = h7_tx(rk, h, &format!("B{h}"), "2024-01-01T10:00:00Z");
        e["node"]["result"]["gas"] = json!(gas);
        e
    };
    let (d, _) = settle(
        vec![tx("r105", 105, 50), tx("r104", 104, 999)],
        vec![tx("r105", 105, 50)],
        "transactions",
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    let (d, _) = settle(
        vec![tx("r105", 105, 50), tx("r104", 104, 50)],
        vec![tx("r105", 105, 50)],
        "transactions",
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?}");
}

/// PR #124 M1 (`h7_payload_result`, the event branch): an ours-only event row is settled on
/// the block payload output's event, never on `/poll`'s re-rendering (a module reference's
/// `refSpec` sorted). Ours equal to the payload: only visible hits (RED, a diff, with the event
/// read from `/poll`). Ours in `/poll`'s order, or another interface: a diff (RED, hits, for
/// the first with the event read from `/poll`). A payload the header does not commit to:
/// unsettled, never hits.
#[tokio::test]
async fn h7_event_rows_are_settled_on_the_payload_output_not_poll() {
    let modref = |spec: [&str; 2]| {
        json!({"refSpec": [{"name": spec[0], "namespace": null},
            {"name": spec[1], "namespace": null}], "refName": {"name": "tok", "namespace": "ns"}})
    };
    let committed = ["fungible-xchain-v1", "fungible-v2"];
    let sorted = ["fungible-v2", "fungible-xchain-v1"];
    let ev_of = |spec| {
        json!([{"name": "TRANSFER", "module": {"name": "coin"},
            "params": ["s", "r", modref(spec)], "moduleHash": "MH"}])
    };
    let (k1, k5, blk) = (fullrow::key("e1"), fullrow::key("e5"), fullrow::key("B100"));
    let build = |tamper: bool| {
        let mut node = NodeMock::default();
        let (k, v) = h7_poll(
            &k1,
            &blk,
            100,
            json!([{"name": "TRANSFER",
            "module": {"name": "coin"}, "params": ["s", "r", 1.5], "moduleHash": "MH"}]),
        );
        node.polls.insert(k, v);
        let (k, v) = h7_poll(&k5, &blk, 100, ev_of(sorted));
        node.polls.insert(k, v);
        node.headers.insert(
            (0, 100),
            vec![json!({"hash": blk, "height": 100, "chainId": 0})],
        );
        fullrow::commit_polls(
            &mut node,
            &HashMap::from([(k5.clone(), ev_of(committed))]),
            json!([]),
        );
        if tamper {
            use kdx_types::hash::{b64url_decode, b64url_encode};
            for p in node.payloads.values_mut() {
                for t in p["transactions"].as_array_mut().unwrap() {
                    let raw = b64url_decode(t[1].as_str().unwrap()).unwrap();
                    let mut out: Value = serde_json::from_slice(&raw).unwrap();
                    out["logs"] = json!("tampered");
                    t[1] = json!(b64url_encode(out.to_string().as_bytes()));
                }
            }
        }
        node
    };
    let ev = |rk: &str, params: &str| {
        json!({"cursor": "c", "node": {"name": "TRANSFER", "qualifiedName": "coin.TRANSFER",
            "orderIndex": 0, "parameters": params, "chainId": "0",
            "block": {"hash": blk, "height": 100}, "requestKey": rk}})
    };
    let p = |spec| serde_json::to_string(&json!(["s", "r", modref(spec)])).unwrap();
    let e1 = ev(&k1, r#"["s","r",1.5]"#);
    let settle = |node: NodeMock, ours5: String| {
        let e1 = e1.clone();
        let k5 = k5.clone();
        let ev = &ev;
        async move {
            let dir = tempfile::tempdir().unwrap();
            let ctx = gql_ctx(node, dir.path()).await;
            let mut a = h7_page("events", false, vec![e1.clone(), ev(&k5, &ours5)]);
            let mut b = h7_page("events", false, vec![e1]);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = settle(build(false), p(committed)).await;
    assert!(
        only_hits(&d) && !d.is_empty(),
        "ours = payload: {d:?} {note:?}"
    );
    let (d, _) = settle(build(false), p(sorted)).await;
    assert!(!only_hits(&d), "ours = /poll: {d:?}");
    let (d, _) = settle(build(false), p(["fungible-v2", "other"])).await;
    assert!(!only_hits(&d), "a real diff: {d:?}");
    for spec in [committed, sorted] {
        let (d, note) = settle(build(true), p(spec)).await;
        assert!(!only_hits(&d), "uncommitted payload: {d:?}");
        assert!(
            note.unwrap_or_default().contains("payload"),
            "undecided on the payload"
        );
    }
}

/// A follow page that errors fails the fetch (a-error), never a cut page; a
/// cut page of ours shorter than first × the pages fetched is not a window.
#[tokio::test]
async fn h7_failed_or_short_follow_pages_are_not_windows() {
    let dir = tempfile::tempdir().unwrap();
    let url = ours_fn_server(|req: &Value| {
        if req["variables"]["after"].is_null() {
            json!({"data": {"transfers": {"pageInfo": {"hasNextPage": true, "endCursor": "c1"},
                "edges": [{"cursor": "c1", "node": {"requestKey": "k1"}}]}}})
        } else {
            json!({"errors": [{"message": "limit", "extensions": {"code": "LIMIT"}}], "data": null})
        }
    })
    .await;
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &url).await;
    let op = h7_op("transfers");
    let vars = h7_vars(&[("first", json!(1))]);
    let Err(err) = crate::graphql::fetch_pages(&ctx.targets["a"], &op, &vars, 3, true).await else {
        panic!("a follow page with errors was read as a cut page");
    };
    assert!(
        format!("{err:#}").contains("follow page 2 failed"),
        "{err:#}"
    );
    // A short cut page: the sort-key shape seen live, but ours fetched 2 pages of first 5.
    let mut node = NodeMock::default();
    for (rk, h) in [("r100", 100), ("r104", 104)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let t = |m: &str| format!("2024-01-01T10:{m}Z");
    let txs = |rows: &[(&str, u64, String)]| {
        h7_page(
            "transactions",
            true,
            rows.iter()
                .map(|(rk, h, ct)| h7_tx(rk, *h, &format!("B{h}"), ct))
                .collect(),
        )
    };
    let mut a = txs(&[
        ("r105", 105, t("05:00")),
        ("r104", 104, t("01:00")),
        ("r103", 103, t("04:00")),
    ]);
    a.ms = vec![1, 1];
    let mut b = txs(&[
        ("r105", 105, t("05:00")),
        ("r103", 103, t("04:00")),
        ("r100", 100, t("03:00")),
    ]);
    let vars = h7_vars(&[("first", json!(5))]);
    let (d, note) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("short page"));
}

/// An amount of ours must equal the node's exactly; only the oracle's may be
/// the f64-rounded form.
#[tokio::test]
async fn h7_amounts_of_ours_are_exact() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("t2", 100), ("m1", 100), ("m2", 99)] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let f64ish = json!("1.50000000000000001");
    let run = |a: Vec<Value>, b: Vec<Value>, cut: bool| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page("transfers", cut, a);
            let mut b = h7_page("transfers", cut, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let t2 = h7_xrow("t2", 100, json!("1.5"), Some(("s", "r")));
    let (d, _) = run(
        vec![
            t2.clone(),
            h7_xrow("m1", 100, f64ish.clone(), Some(("s", "r"))),
        ],
        vec![t2.clone()],
        false,
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    let (d, note) = run(
        vec![t2.clone()],
        vec![t2, h7_xrow("m2", 99, f64ish, Some(("s", "r")))],
        true,
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
}

/// The orderIndex check (`Transfer.orderIndex`) on the node: ours numbers a transfer
/// by its TRANSFER event's index in the transaction, the oracle by its rank among the
/// transaction's TRANSFER events. One node `/poll` per request key gives both: the oracle's
/// value r must be the rank of the node's TRANSFER event with the row's content, and the
/// row takes that event's index, which then checks ours. Ours 0, 1, 2, 5 against the
/// oracle's 0, 1, 2, 3 is explained; the oracle's 0, 1, 3, 2, ours numbering 4 where the
/// node says 5, a transfer ours lacks and a document with no content fields stay diffs.
#[tokio::test]
async fn h8_transfer_order_index_is_the_rank_of_ours() {
    use crate::graphql_window::ORDER_INDEX_PATH;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let t =
        |a: f64| json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", a]});
    let x = json!({"name": "X", "module": {"name": "coin"}, "params": []});
    let (k, v) = h7_poll(
        "u1",
        "B9",
        9,
        json!([t(1.0), t(2.0), t(3.0), x.clone(), x, t(4.0)]),
    );
    node.polls.insert(k, v);
    let xfer = |idx: i64, amount: &str| {
        let id = crate::graphql::base64_std(
            format!("Transfer:[\"B9\",\"0\",\"{idx}\",\"mh\",\"u1\"]").as_bytes(),
        );
        json!({"id": id, "amount": amount, "creationTime": "2024-01-01T10:00:00Z",
            "orderIndex": idx, "senderAccount": "s", "receiverAccount": "r",
            "moduleName": "coin", "chainId": "0", "blockHash": "B9", "requestKey": "u1"})
    };
    let page = |rows: &[(i64, &str)]| {
        h7_page(
            "transfers",
            false,
            rows.iter()
                .map(|(i, a)| json!({"cursor": "c", "node": xfer(*i, a)}))
                .collect(),
        )
    };
    let ctx = gql_ctx(node, dir.path()).await;
    let vars = h7_vars(&[("requestKey", json!("u1"))]);
    let settle = |mut a: crate::graphql::Answer, mut b: crate::graphql::Answer| {
        let (ctx, vars) = (&ctx, &vars);
        async move {
            ctx.gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, true)
                .await
                .0
        }
    };
    let only = |d: &[crate::report::DiffEntry]| d.iter().all(|e| e.path.starts_with("/~"));
    let ours = [(0, "1.0"), (1, "2.0"), (2, "3.0"), (5, "4.0")];
    let d = settle(
        page(&ours),
        page(&[(0, "1.0"), (1, "2.0"), (2, "3.0"), (3, "4.0")]),
    )
    .await;
    assert!(only(&d), "{d:?}");
    let hit = d
        .iter()
        .find(|e| e.path == ORDER_INDEX_PATH)
        .expect("orderIndex check hit");
    assert!(
        hit.b.as_ref().unwrap().to_string().contains("u1"),
        "{hit:?}"
    );
    // The oracle's 0, 1, 3, 2: its 3 sits on the transfer ranked 2: a diff.
    let d = settle(
        page(&ours),
        page(&[(0, "1.0"), (1, "2.0"), (3, "3.0"), (2, "4.0")]),
    )
    .await;
    assert!(!only(&d), "{d:?}");
    assert!(d.iter().all(|e| e.path != ORDER_INDEX_PATH), "{d:?}");
    // Ours numbers the fourth transfer 4; the node's event index is 5: a diff.
    let d = settle(
        page(&[(0, "1.0"), (1, "2.0"), (2, "3.0"), (4, "4.0")]),
        page(&[(0, "1.0"), (1, "2.0"), (2, "3.0"), (3, "4.0")]),
    )
    .await;
    assert!(!only(&d), "{d:?}");
    // A transfer ours lacks (ours 0, 1, 5; the oracle's 0, 1, 2, 3): a diff.
    let d = settle(
        page(&[(0, "1.0"), (1, "2.0"), (5, "4.0")]),
        page(&[(0, "1.0"), (1, "2.0"), (2, "3.0"), (3, "4.0")]),
    )
    .await;
    assert!(!only(&d), "{d:?}");
    // No content field selected (only the id, orderIndex and the key): no remap, a diff.
    let bare = |rows: &[i64]| {
        h7_page(
            "transfers",
            false,
            rows.iter()
                .map(|i| {
                    let mut n = xfer(*i, "0");
                    n.as_object_mut()
                        .unwrap()
                        .retain(|k, _| ["id", "orderIndex", "requestKey"].contains(&k.as_str()));
                    json!({"cursor": "c", "node": n})
                })
                .collect(),
        )
    };
    let d = settle(bare(&[0, 1, 2, 5]), bare(&[0, 1, 2, 3])).await;
    assert!(!only(&d), "{d:?}");
    assert!(d.iter().all(|e| e.path != ORDER_INDEX_PATH), "{d:?}");
}

/// The window referee paths that had no test. An oracle duplicate of a canonical row of ours
/// is explained, and stays a diff when the node rejects ours; ours listing a row twice, and
/// a row whose identity cannot be decided, stay diffs; rows above the oracle's ceiling are
/// set aside with the stall hit.
#[tokio::test]
async fn h7_duplicates_twice_ceiling_and_undecidable_rows() {
    use crate::graphql::ORACLE_STALL_PATH;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, b, h) in [
        ("r100", "B100", 100),
        ("r103", "B103", 103),
        ("r104", "B104", 104),
        ("r105", "B105", 105),
        ("z104", "Q104", 104),
    ] {
        let (k, v) = h7_poll(rk, b, h, json!([]));
        node.polls.insert(k, v);
    }
    h7_back_cmds(&mut node, "2024-01-01T10:00:00Z", &[]);
    let ctx = gql_ctx(node, dir.path()).await;
    let ct = "2024-01-01T10:00:00Z";
    let tx = |rk: &str, h: u64| h7_tx(rk, h, &format!("B{h}"), ct);
    let run = |a: Vec<Value>, b: Vec<Value>, cut: bool, max: u64| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page("transactions", cut, a);
            let mut b = h7_page("transactions", cut, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                max,
                false,
            )
            .await
        }
    };
    let (d, _) = run(
        vec![tx("r105", 105), tx("r104", 104)],
        vec![tx("r105", 105), tx("r104", 104), tx("r104", 104)],
        false,
        7_000_000,
    )
    .await;
    assert!(
        only_hits(&d) && format!("{d:?}").contains("duplicate"),
        "{d:?}"
    );
    let (d, _) = run(
        vec![tx("r105", 105), tx("z104", 104)],
        vec![tx("r105", 105), tx("z104", 104), tx("z104", 104)],
        false,
        7_000_000,
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    let (d, note) = run(
        vec![tx("r105", 105), tx("r104", 104), tx("r104", 104)],
        vec![tx("r105", 105), tx("r104", 104)],
        false,
        7_000_000,
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("twice"));
    // The ceiling at 104: r105 is set aside on both sides; the rest is accounted for.
    let (d, _) = run(
        vec![tx("r105", 105), tx("r104", 104), tx("r103", 103)],
        vec![tx("r105", 105), tx("r103", 103), tx("r100", 100)],
        true,
        104,
    )
    .await;
    assert!(only_hits(&d), "{d:?}");
    assert!(d.iter().any(|e| e.path == ORACLE_STALL_PATH), "{d:?}");
    // A transfer row without a request key: the window referee is not applied; the pages stay a
    // diff.
    let bad = || {
        h7_page(
            "transfers",
            false,
            vec![json!({"cursor": "c", "node": {"amount": 1}})],
        )
    };
    let ok = h7_page(
        "transfers",
        false,
        vec![h7_xrow("t2", 100, json!(1.5), None)],
    );
    let (mut a, mut b) = (bad(), ok);
    let (d, note) = ctx
        .gql_settle(
            &ctx.targets["a"],
            &serde_json::Map::new(),
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    assert!(!d.is_empty() && !only_hits(&d), "{d:?}");
    assert!(note
        .unwrap_or_default()
        .contains("identity cannot be decided"));
}

/// `payload.data`: ours sends the node's null `cont.data` as the text `"null"`,
/// the oracle `"{}"`. Explained only in that direction, only on a continuation, and only
/// where the node's command for the request key has `cont.data` null (single-row reads:
/// `/poll`, the header at its height, that block's payload). An exec payload, the reverse
/// direction and a node `cont.data` that is not null stay diffs. (an exec
/// payload is explained when ours equals the node's `exec.data`.)
#[tokio::test]
async fn r62_payload_data_null_only_where_the_node_cont_data_is_null() {
    use crate::graphql_window::PAYLOAD_DATA_PATH;
    use kdx_types::hash::b64url_encode;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let cmd = |rk: &str, payload: Value| {
        let c = json!({"payload": payload, "meta": {"chainId": "0"}}).to_string();
        let w = json!({"hash": rk, "sigs": [], "cmd": c}).to_string();
        json!([b64url_encode(w.as_bytes()), b64url_encode(b"{}")])
    };
    let cont = |data: Value| json!({"cont": {"pactId": "p", "step": 1, "rollback": false, "data": data, "proof": null}});
    node.payloads.insert(
        "PP".into(),
        json!({"transactions": [
            cmd("c1", cont(Value::Null)),
            cmd("e1", json!({"exec": {"code": "(+ 1 2)", "data": null}})),
            cmd("c2", cont(json!({"x": 1}))),
        ]}),
    );
    node.headers.insert(
        (0, 50),
        vec![json!({"hash": "BP", "height": 50, "payloadHash": "PP"})],
    );
    for rk in ["c1", "e1", "c2"] {
        let (k, v) = h7_poll(rk, "BP", 50, json!([]));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let tx = |rk: &str, data: &str| crate::graphql::Answer {
        body: json!({"data": {"transaction": {"hash": rk,
            "cmd": {"meta": {"chainId": "0"}, "payload": {"data": data}}}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let vars = serde_json::Map::new();
    let settle = |mut a: crate::graphql::Answer, mut b: crate::graphql::Answer| {
        let (ctx, vars) = (&ctx, &vars);
        async move {
            ctx.gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let only_hits = |d: &[crate::report::DiffEntry]| d.iter().all(|e| e.path.starts_with("/~"));
    // A continuation whose node cont.data is null: ours "null", the oracle's "{}".
    let d = settle(tx("c1", "null"), tx("c1", "{}")).await;
    assert!(only_hits(&d), "{d:?}");
    let hit = d.iter().find(|e| e.path == PAYLOAD_DATA_PATH).expect("hit");
    assert!(
        hit.b.as_ref().unwrap().to_string().contains("c1"),
        "{hit:?}"
    );
    // An exec payload: extends the matcher to it (ours "null" = the node's
    // exec.data null), so it is explained now; d2_j_k_l_tx_fields_against_the_nodes_command
    // holds its negatives.
    let d = settle(tx("e1", "null"), tx("e1", "{}")).await;
    assert!(only_hits(&d), "{d:?}");
    // Ours "{}" against the oracle's "null": a diff.
    let d = settle(tx("c1", "{}"), tx("c1", "null")).await;
    assert!(!only_hits(&d), "{d:?}");
    // The node's cont.data is not null: a diff.
    let d = settle(tx("c2", "null"), tx("c2", "{}")).await;
    assert!(!only_hits(&d), "{d:?}");
}

/// `kda-compare referee` on a stored record log and a mock node: the GraphQL
/// oracle-pair records still unexplained are re-refereed with the window referee, the orderIndex
/// check, the creationTime-fraction rule and `payload.data` (single-row node reads under the run's
/// cap and rate). The output counts the classes and lists every record still unexplained with its
/// evidence; a spent cap leaves a record unexplained, and records of other pairs are left alone.
#[tokio::test]
async fn referee_reruns_the_node_verdicts_on_a_stored_log() {
    use crate::referee::{run, Opts};
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    for (rk, h) in [
        ("r100", 100),
        ("r103", 103),
        ("r104", 104),
        ("r105", 105),
        ("x104", 104),
    ] {
        // The sender k:x pays the gas: the query's account filter.
        let gas = json!([{"name": "TRANSFER", "params": ["k:x", "k:miner", 0.01],
            "module": {"name": "coin"}}]);
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, gas);
        node.polls.insert(k, v);
    }
    h7_back_cmds(
        &mut node,
        "2024-01-01T10:01:00Z",
        &[
            ("r105", "2024-01-01T10:05:00Z"),
            ("r103", "2024-01-01T10:04:00Z"),
            ("r100", "2024-01-01T10:03:00Z"),
            ("x104", "2024-01-01T10:02:00Z"),
        ],
    );
    let nu = node_server(node).await;
    let ops = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = {ops:?}
field_rules = [{{ field = "transfers.creationTime", rule = "creation_time_half_even" }}]
[targets.a]
url = "http://127.0.0.1:9/graphql"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 7000000
"#
    ))
    .unwrap();
    let t = |m: &str| format!("2024-01-01T10:{m}Z");
    let (t05, t01, t04, t03, t02) = (t("05:00"), t("01:00"), t("04:00"), t("03:00"), t("02:00"));
    let txs = |rows: &[(&str, u64, &str)]| {
        h7_page(
            "transactions",
            true,
            rows.iter()
                .map(|(rk, h, ct)| h7_tx(rk, *h, &format!("B{h}"), ct))
                .collect(),
        )
        .body
        .to_string()
    };
    let xfer = |ct: &str| {
        json!({"data": {"transfers": {"pageInfo": {"hasNextPage": false}, "edges": [
            {"cursor": "c", "node": {"amount": "1.5", "creationTime": ct, "orderIndex": 0,
            "senderAccount": "s", "receiverAccount": "r", "chainId": "0", "blockHash": "B9",
            "requestKey": "u1"}}]}}})
        .to_string()
    };
    let rec = |stem: &str, vars: Value, b_target: &str, a: String, b: String, cap: bool| {
        let mut r = json!({"ts": "2026-11-14T20:00:00Z", "route": format!("graphql:{stem}"),
            "request": format!("{stem} {vars}"), "a_target": "a", "b_target": b_target,
            "a_status": 200, "b_status": 200, "a_body_trimmed": a, "b_body_trimmed": b,
            "diff": [{"path": "/data", "kind": "Changed"}], "class": "diff",
            "curl": ""});
        if cap {
            r["body_cap"] = json!("bodies cut at the 8 MiB body limit");
        }
        r["a_pages"] = json!(1);
        r.to_string()
    };
    // The same with its stored diff holding the harness-limit rule's entry `path`, or with no
    // page count.
    let with = |line: String, f: &dyn Fn(&mut Value)| {
        let mut v: Value = serde_json::from_str(&line).unwrap();
        f(&mut v);
        v.to_string()
    };
    let h6 = |path: &'static str| {
        move |v: &mut Value| {
            v["diff"] = json!([{"path": path, "kind": "Changed",
                "b": {"lists": ["/data/block/events"]}}]);
        }
    };
    let acct = json!({"accountName": "k:x", "first": 3});
    let lines = [
        // The sort-key shape seen live: explained by the window referee (2 node reads).
        rec(
            "QTransactionsByAccount",
            acct.clone(),
            "b",
            txs(&[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ]),
            txs(&[
                ("r105", 105, &t05),
                ("r103", 103, &t04),
                ("r100", 100, &t03),
            ]),
            false,
        ),
        // The page-join shape: still unexplained, with the row.
        rec(
            "QTransactionsByAccount",
            acct.clone(),
            "b",
            txs(&[
                ("r105", 105, &t05),
                ("r104", 104, &t01),
                ("r103", 103, &t04),
            ]),
            txs(&[
                ("r105", 105, &t05),
                ("x104", 104, &t02),
                ("r104", 104, &t01),
            ]),
            false,
        ),
        // A creationTime fraction: explained by the creationTime-fraction rule, no node read.
        rec(
            "QTransfersByRequestKey",
            json!({"requestKey": "u1"}),
            "b",
            xfer("2024-01-01T10:00:15.000Z"),
            xfer("2024-01-01T10:00:15.290Z"),
            false,
        ),
        // A body cut by the log cap: not refereed.
        rec(
            "QTransactionsByAccount",
            acct.clone(),
            "b",
            "{".into(),
            "{".into(),
            true,
        ),
        // Another pair's record (B the node, not an oracle here) and a B
        // target this config does not know: listed, not refereed.
        rec("QBlock", json!({}), "node", "{}".into(), "{}".into(), false),
        rec("QBlock", json!({}), "c", "{}".into(), "{}".into(), false),
        //    A line cut part way (a crash during an append, a full disk): listed with its line.
        r#"{"ts": "2026-11-14T20:00:00Z", "route": "graphql:QTransac"#.to_string(),
        // The creationTime-fraction rule's record with a list the live run did not finish (the
        // oracle's cursor) or left for its budget: the harness-limit rule's entries keep it
        // unexplained, by class.
        with(
            rec(
                "QTransfersByRequestKey",
                json!({"requestKey": "u1"}),
                "b",
                xfer("2024-01-01T10:00:15.000Z"),
                xfer("2024-01-01T10:00:15.290Z"),
                false,
            ),
            &h6(crate::graphql_scope::UNFINISHED_PATH),
        ),
        with(
            rec(
                "QTransfersByRequestKey",
                json!({"requestKey": "u1"}),
                "b",
                xfer("2024-01-01T10:00:15.000Z"),
                xfer("2024-01-01T10:00:15.290Z"),
                false,
            ),
            &h6(crate::graphql_scope::HARNESS_LIMIT_PATH),
        ),
        //    A record with no page count of ours (the window referee's short-page check needs it).
        with(
            rec(
                "QTransactionsByAccount",
                acct.clone(),
                "b",
                txs(&[("r105", 105, &t05)]),
                txs(&[("r103", 103, &t04)]),
                false,
            ),
            &|v| {
                v.as_object_mut().unwrap().remove("a_pages");
            },
        ),
    ];
    let log = out.join("diffs-2026-11-14.jsonl");
    std::fs::write(&log, lines.join("\n") + "\n").unwrap();
    let opts = Opts {
        logs: vec![log.clone()],
        max_reads: 6_000,
        rps: 10,
    };
    let rep = run(cfg.clone(), &opts).await.unwrap();
    assert_eq!(
        (
            rep.records,
            rep.refereed,
            rep.explained,
            rep.unexplained,
            rep.not_refereed
        ),
        (10, 9, 2, 3, 5),
        "{rep:?}"
    );
    assert!(!rep.passed());
    let class = |rep: &crate::referee::Report, c: &str| rep.by_class.get(c).copied();
    assert_eq!(
        class(&rep, "not refereed: B is not an oracle in this config"),
        Some(2)
    );
    assert_eq!(class(&rep, "not refereed: not a diff record"), Some(1));
    assert_eq!(
        class(&rep, "unexplained: h6-unfinished"),
        Some(1),
        "{rep:?}"
    );
    assert_eq!(
        class(&rep, "unexplained: harness-limit"),
        Some(1),
        "{rep:?}"
    );
    let listed = |rep: &crate::referee::Report, at: &str| {
        rep.still_unexplained
            .iter()
            .any(|v| v["at"] == json!(format!("{}:{at}", log.display())))
    };
    for at in ["5", "6", "7", "10"] {
        assert!(listed(&rep, at), "line {at}: {:?}", rep.still_unexplained);
    }
    assert_eq!(
        rep.by_class.get("graphql-h7-window-referee"),
        Some(&1),
        "{rep:?}"
    );
    assert_eq!(
        rep.by_class.get("graphql-h9-creation-time-fraction"),
        Some(&1),
        "{rep:?}"
    );
    assert_eq!(rep.by_class.get("unexplained: h7-row"), Some(&1), "{rep:?}");
    // The node's chain graph, then two reads per the window referee record, and three more (the
    // cut, the branch header, the payload) for each of the two records whose ours-only row has its
    // `cmd` checked.
    assert_eq!(rep.node_reads, 11, "{rep:?}");
    let still = serde_json::to_string(&rep.still_unexplained).unwrap();
    assert!(
        still.contains("x104") && still.contains("inside our window"),
        "{still}"
    );
    // A cap of two node reads (the chain graph and one): the sort-key record
    // cannot be settled and says so; every record after it is unread, never passed, the
    // creationTime-fraction rule record (no node read) among them.
    let rep = run(
        cfg,
        &Opts {
            max_reads: 2,
            ..opts
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (rep.explained, rep.unexplained, rep.not_refereed),
        (0, 1, 9),
        "{rep:?}"
    );
    assert_eq!(class(&rep, crate::referee::UNREAD), Some(6), "{rep:?}");
    assert_eq!(rep.node_reads, 2, "{rep:?}");
    assert!(!rep.passed());
    let still = serde_json::to_string(&rep.still_unexplained).unwrap();
    assert!(still.contains("node read cap"), "{still}");
}

/// The harness-limit rule (ruling (3)): the nested `transactions` of large blocks (BlocksByHeight:
/// no key selected, only `gasPrice`) are paged to the end on both sides within the page budget
/// and compared as one multiset per block with its totalCount. The 147-tx shape (equal sets,
/// different page subsets, five cut blocks in one answer) is explained; one changed field, a
/// list one row short (unequal lengths), a page that fails part way, a key twice on one side
/// and a spent budget each stay a diff, the last marked as a harness limit.
#[tokio::test]
async fn h6_large_block_lists_are_paged_to_the_end_within_the_budget() {
    use crate::graphql::{compare_answers_with, parse_op};
    use crate::graphql_scope::{HARNESS_LIMIT_PATH, MAX_PAGES_PATH, UNFINISHED_PATH};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let gp = |i: usize| json!({"cmd": {"meta": {"gasPrice": if i.is_multiple_of(3) { 1e-6 } else { 1e-7 }}}});
    let block =
        |n: usize| -> Vec<Value> { (0..n).map(|i| json!([format!("k{i}"), gp(i)])).collect() };
    let big = block(147);
    let mut changed = big.clone();
    changed[50] = json!(["k50", {"cmd": {"meta": {"gasPrice": 2e-7}}}]);
    // The oracle's paging repeats k3 where k6 belongs: the same value, so only the key shows.
    let mut twice = big.clone();
    twice[6] = big[3].clone();
    let mut short = big.clone();
    short.pop();
    let huge = block(1001);
    let ours = json!({"CVQ6": big, "B1": block(30), "B2": block(30), "B3": block(30),
        "B4": block(30), "CH": big, "FAIL": big, "TW": big, "SH": short, "CUR": big,
        "DEAD": big, "HUGE": huge, "REP": big});
    let oracle = json!({"CVQ6": big, "B1": block(30), "B2": block(30), "B3": block(30),
        "B4": block(30), "CH": changed, "FAIL": big, "TW": twice, "SH": big, "CUR": big,
        "DEAD": big, "HUGE": huge, "REP": big});
    let calls = Arc::new(Mutex::new(0));
    let au = keyed_list_server(ours.clone(), calls.clone(), 50, Some(("FAIL", 1)), false).await;
    // The oracle as a live run found it: its `Block.events` cursor fails past the first page.
    let bu = keyed_list_server(oracle.clone(), calls.clone(), 50, None, true).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg = |budget: usize| -> CompareConfig {
        toml::from_str(&format!(
            r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
list_page_budget = {budget}
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.b]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
        ))
        .unwrap()
    };
    let ctx = Ctx::new(cfg(40)).await.unwrap();
    let small = Ctx::new(cfg(2)).await.unwrap();
    let op = parse_op(
        "BlocksByHeight",
        "query BlocksByHeight($startHeight: Int!, $endHeight: Int) { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight) { edges { node { chainId creationTime transactions { totalCount edges { node { cmd { meta { gasPrice } } } } } height coinbase hash canonical } } } }",
        false,
    )
    .unwrap();
    // One answer: per block its hash, the totalCount it claims and the rows of its page
    // (ours the first 20, the oracle's the last 20 in reverse).
    fn answer(src: &Value, blocks: &[(&str, usize)], head: bool) -> crate::graphql::Answer {
        let edges: Vec<Value> = blocks
            .iter()
            .map(|(h, total)| {
                let rows = src[*h].as_array().unwrap();
                let idx: Vec<usize> = if head {
                    (0..20).collect()
                } else {
                    (rows.len() - 20..rows.len()).rev().collect()
                };
                let tx: Vec<Value> = idx.iter().map(|i| json!({"node": rows[*i][1]})).collect();
                json!({"node": {"chainId": 0, "hash": h, "height": 4968386,
                    "transactions": {"totalCount": total, "edges": tx}}})
            })
            .collect();
        crate::graphql::Answer {
            body: json!({"data": {"blocksFromHeight": {"edges": edges}}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    }
    async fn run(
        ctx: &Ctx,
        op: &crate::graphql::GqlOp,
        src: (&Value, &Value),
        blocks: &[(&str, usize)],
    ) -> (usize, Vec<String>, Vec<String>) {
        run_with(ctx, op, src, blocks, false).await
    }
    // `same`: the oracle's page is ours' page (equal cut pages).
    async fn run_with(
        ctx: &Ctx,
        op: &crate::graphql::GqlOp,
        src: (&Value, &Value),
        blocks: &[(&str, usize)],
        same: bool,
    ) -> (usize, Vec<String>, Vec<String>) {
        let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
        let (mut a, mut b) = (answer(src.0, blocks, true), answer(src.1, blocks, same));
        let (n, entries) = ctx
            .gql_finish_lists(op, &serde_json::Map::new(), ta, tb, &mut a, &mut b)
            .await;
        let d = compare_answers_with(&mut a, &mut b, u64::MAX, 10_000, &[], false);
        (
            n,
            entries.into_iter().map(|e| e.path).collect(),
            // The `cutBoth` entry (`b: None` at the unfinished path) is named, so
            // a test can tell it from the harness-limit rule's own entry at the same path.
            d.into_iter()
                .map(|e| match e.path.as_str() {
                    UNFINISHED_PATH
                        if e.b.is_none() && format!("{:?}", e.a).contains("cutBoth") =>
                    {
                        CUT_BOTH.to_string()
                    }
                    _ => e.path,
                })
                .collect(),
        )
    }
    const CUT_BOTH: &str = "/~graphql-h6-unfinished#cutBoth";
    let src = (&ours, &oracle);
    // The 147-tx shape in five cut blocks: every list finished, no diff.
    let five = [
        ("CVQ6", 147),
        ("B1", 30),
        ("B2", 30),
        ("B3", 30),
        ("B4", 30),
    ];
    let (n, limit, d) = run(&ctx, &op, src, &five).await;
    assert_eq!((n, limit, d.clone()), (5, vec![], vec![]), "{d:?}");
    // One changed field in one nested row: finished, and the row stays a diff.
    let (n, _, d) = run(&ctx, &op, src, &[("CH", 147)]).await;
    assert_eq!(n, 1);
    assert!(
        d.iter()
            .any(|p| p.starts_with("/data/blocksFromHeight/edges/0/node/transactions/edges")),
        "{d:?}"
    );
    // Ours' full list one row short of its totalCount: finished, the missing row a diff.
    let (n, _, d) = run(&ctx, &op, src, &[("SH", 147)]).await;
    assert_eq!(n, 1);
    assert!(
        d.iter()
            .any(|p| p.starts_with("/data/blocksFromHeight/edges/0/node/transactions/edges")),
        "{d:?}"
    );
    // The oracle (CUR) fails every cursor page, as its `Block.events` does:
    // it is read again in one page of its totalCount, with the key checks, and finished.
    let (n, limit, d) = run(&ctx, &op, src, &[("CUR", 147)]).await;
    assert_eq!((n, limit, d.clone()), (1, vec![], vec![]), "CUR: {d:?}");
    // The retry is the oracle's only. Ours' page 2 answering 500 (FAIL), or
    // repeating a key (REP), leaves the list unfinished: a cursor-page defect of ours.
    for h in ["FAIL", "REP"] {
        let (n, limit, d) = run(&ctx, &op, src, &[(h, 147)]).await;
        assert_eq!((n, limit), (0, vec![UNFINISHED_PATH.to_string()]), "{h}");
        // Both cut pages (no `pageInfo`) are now G's `cutBoth` candidate, an
        // unfinished entry until the node settles it; the harness-limit rule's own unfinished entry
        // stays.
        assert!(d.iter().any(|p| p == CUT_BOTH), "{h}: {d:?}");
    }
    // The oracle cannot be paged to its end (DEAD: the retry fails too), or its paging gives
    // k3 twice (in place of k6, the same value): not finished, the cut pages stay a diff, and
    // the record says why (no allowlist entry matches it).
    for h in ["DEAD", "TW"] {
        let (n, limit, d) = run(&ctx, &op, src, &[(h, 147)]).await;
        assert_eq!((n, limit), (0, vec![UNFINISHED_PATH.to_string()]), "{h}");
        // Or G's `cutBoth` unfinished entry, as above.
        assert!(d.iter().any(|p| p == CUT_BOTH), "{h}: {d:?}");
    }
    // Equal cut pages are no match without the full lists: the entry stays.
    let (n, limit, d) = run_with(&ctx, &op, src, &[("DEAD", 147)], true).await;
    assert_eq!(
        (n, limit, d),
        (0, vec![UNFINISHED_PATH.to_string()], vec![])
    );
    // Past MAX_PAGES (1,001 rows in pages of 50): a harness limit, marked.
    let (n, limit, _) = run(&ctx, &op, src, &[("HUGE", 1001)]).await;
    assert_eq!((n, limit), (0, vec![MAX_PAGES_PATH.to_string()]));
    // A budget of 2 pages a side: the 3-page list is not read to its end; a diff marked as a
    // harness limit.
    let (n, limit, d) = run(&small, &op, src, &[("CVQ6", 147)]).await;
    assert_eq!((n, limit), (0, vec![HARNESS_LIMIT_PATH.to_string()]));
    assert!(!d.is_empty());
}

/// a harness checklist item: `/txs/search?search=` rows within one height
/// compare as a set against chainweb-data (its query leaves the order inside a height to
/// Postgres), with the visible hit `/~search-tie-order`; across heights the order still
/// counts, and a row listed twice stays a diff.
#[tokio::test]
async fn search_ties_within_a_height_compare_as_a_set() {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let rows = |order: &[(&str, u64)]| {
        Value::Array(
            order
                .iter()
                .map(|(rk, h)| row(rk, 0, *h, &format!("B{h}")))
                .collect(),
        )
    };
    let ours = SideMock {
        search: rows(&[("x", 10), ("y", 10), ("w", 10), ("z", 9)]),
        ..SideMock::default()
    };
    let path = "/txs/search?search=coin.transfer&limit=10";
    let case = |b: &[(&str, u64)]| {
        let b = SideMock {
            search: rows(b),
            ..SideMock::default()
        };
        let (node, ours, out) = (node.clone(), ours.clone(), dir.path().to_path_buf());
        async move {
            let (ctx, _) = setup(node, ours, b, &out).await;
            compare(&ctx, path).await
        }
    };
    // The same rows of height 10 in another order: explained, with the visible hit.
    let (class, ids, paths) = case(&[("w", 10), ("x", 10), ("y", 10), ("z", 9)]).await;
    assert_eq!(class, "allowlisted", "{paths:?}");
    assert!(ids.contains(&"search-tie-order".to_string()), "{ids:?}");
    // The same rows with heights in another order: a diff.
    let (class, _, paths) = case(&[("z", 9), ("x", 10), ("y", 10), ("w", 10)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // A row listed twice inside the height (in place of w): a diff.
    let (class, _, paths) = case(&[("y", 10), ("x", 10), ("x", 10), ("z", 9)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
}

/// A `search=` answer of ours cut at a whole height (`X-Search-Truncated` and a pending
/// `Chainweb-Next`, fewer rows than the limit) that is a prefix of stock's list is the
/// `search-page-cut` class; a hole, an extra row or a different row inside the heights ours
/// covers (its last height included) stays a diff.
#[tokio::test]
async fn a_cut_search_prefix_of_stock_is_a_page_cut() {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let rows = |order: &[(&str, u64)]| {
        Value::Array(
            order
                .iter()
                .map(|(rk, h)| row(rk, 0, *h, &format!("B{h}")))
                .collect(),
        )
    };
    // Stock: a full page of 10 with more pending.
    let stock = SideMock {
        search: rows(&[
            ("x", 10),
            ("y", 10),
            ("z", 9),
            ("u", 8),
            ("v", 8),
            ("w", 7),
            ("p", 6),
            ("q", 5),
            ("r", 4),
            ("s", 3),
        ]),
        next: true,
        ..SideMock::default()
    };
    let path = "/txs/search?search=coin.transfer&limit=10";
    let case = |a: &[(&str, u64)]| {
        let a = SideMock {
            search: rows(a),
            truncated: true,
            next: true,
            ..SideMock::default()
        };
        let (node, stock, out) = (node.clone(), stock.clone(), dir.path().to_path_buf());
        async move {
            let (ctx, _) = setup(node, a, stock, &out).await;
            compare(&ctx, path).await
        }
    };
    // The prefix down to the whole height 8: explained, with the visible hit only.
    let (class, ids, paths) = case(&[("x", 10), ("y", 10), ("z", 9), ("u", 8), ("v", 8)]).await;
    assert_eq!(class, "allowlisted", "{paths:?}");
    assert_eq!(ids, vec!["search-page-cut".to_string()]);
    // A hole inside the range (z at 9): a diff.
    let (class, _, paths) = case(&[("x", 10), ("y", 10), ("u", 8), ("v", 8)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // A hole at ours' last (whole) height (v at 8): a diff.
    let (class, _, paths) = case(&[("x", 10), ("y", 10), ("z", 9), ("u", 8)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // An extra row inside the range: a diff.
    let (class, _, paths) =
        case(&[("x", 10), ("y", 10), ("e", 9), ("z", 9), ("u", 8), ("v", 8)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // A different row inside the range (e in place of z): a diff.
    let (class, _, paths) = case(&[("x", 10), ("y", 10), ("e", 9), ("u", 8), ("v", 8)]).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
}

/// A kda-indexer height-done token at `done` (kdx-api `cursor.rs` layout).
fn height_done_token(done: u32) -> String {
    let mut b = [0u8; 15];
    b[0] = 1;
    b[1..5].copy_from_slice(&done.to_be_bytes());
    b[9..11].copy_from_slice(&u16::MAX.to_be_bytes());
    kdx_types::hash::b64url_encode(&b)
}

/// Edge cases of ours' whole-height `search=` cut against a stock page of 10: an `offset`,
/// an answer with no rows, a header other than `true`, the height-done token's floor, and
/// stock's `cont` rows (dropped) on a whole cut.
#[tokio::test]
async fn cut_search_edge_cases() {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let rows = |order: &[(&str, u64)]| {
        Value::Array(
            order
                .iter()
                .map(|(rk, h)| {
                    let mut r = row(rk, 0, *h, &format!("B{h}"));
                    // `c*` rows are cont txs stock matches through their initial code.
                    if rk.starts_with('c') {
                        r["code"] = Value::Null;
                        r["initialCode"] = json!("(coin.transfer)");
                    }
                    r
                })
                .collect(),
        )
    };
    let stock_rows: &[(&str, u64)] = &[
        ("x", 10),
        ("y", 10),
        ("z", 9),
        ("u", 8),
        ("v", 8),
        ("w", 7),
        ("p", 6),
        ("q", 5),
        ("r", 4),
        ("s", 3),
    ];
    let prefix: &[(&str, u64)] = &[("x", 10), ("y", 10), ("z", 9), ("u", 8), ("v", 8)];
    let case = |a: &[(&str, u64)],
                stock: &[(&str, u64)],
                path: &'static str,
                header: Option<&'static str>,
                token: Option<String>| {
        let a = SideMock {
            search: rows(a),
            truncated: true,
            truncated_value: header,
            next: true,
            next_value: token,
            ..SideMock::default()
        };
        let b = SideMock {
            search: rows(stock),
            next: true,
            ..SideMock::default()
        };
        let (node, out) = (node.clone(), dir.path().to_path_buf());
        async move {
            let (ctx, _) = setup(node, a, b, &out).await;
            compare(&ctx, path).await
        }
    };
    let path = "/txs/search?search=coin.transfer&limit=10";
    let cut = vec!["search-page-cut".to_string()];
    // offset > 0: the prefix is still the explained cut.
    let (class, ids, paths) = case(
        prefix,
        stock_rows,
        "/txs/search?search=coin.transfer&limit=10&offset=2",
        None,
        None,
    )
    .await;
    assert_eq!((class.as_str(), &ids), ("allowlisted", &cut), "{paths:?}");
    // Ours truncated with no rows: nothing to cut by, the full compare shows the gap.
    let (class, ids, paths) = case(&[], stock_rows, path, None, None).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert!(!ids.contains(&cut[0]), "{ids:?}");
    // A header other than `true`: not a whole cut, never the search-page-cut class.
    let (_, ids, paths) = case(prefix, stock_rows, path, Some("1"), None).await;
    assert!(!ids.contains(&cut[0]), "{ids:?} {paths:?}");
    // A height-done token at 8 (ours' last height): the explained cut.
    let (class, ids, paths) =
        case(prefix, stock_rows, path, None, Some(height_done_token(8))).await;
    assert_eq!((class.as_str(), &ids), ("allowlisted", &cut), "{paths:?}");
    // A height-done token at 7, below ours' last row: stock's w at 7 is in ours' range, so
    // ours' hole there shows.
    let (class, _, paths) = case(prefix, stock_rows, path, None, Some(height_done_token(7))).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // Stock lists a cont row (dropped) inside ours' range: ours' rows of its last height are
    // not trimmed by stock's remaining count, so an extra row of ours at 8 shows.
    let stock_c: &[(&str, u64)] = &[
        ("x", 10),
        ("y", 10),
        ("z", 9),
        ("c", 9),
        ("u", 8),
        ("v", 8),
        ("w", 7),
        ("p", 6),
        ("q", 5),
        ("r", 4),
    ];
    let extra: &[(&str, u64)] = &[("x", 10), ("y", 10), ("z", 9), ("u", 8), ("v", 8), ("e", 8)];
    let (class, _, paths) = case(extra, stock_c, path, None, None).await;
    assert_eq!(class, "diff");
    assert!(paths.iter().any(|p| !p.starts_with("/~")), "{paths:?}");
    // The same without the extra row: no row diff.
    let (_, _, paths) = case(prefix, stock_c, path, None, None).await;
    assert!(paths.iter().all(|p| p.starts_with("/~")), "{paths:?}");
}

/// Replica pair: two cut `search=` answers of different length compare on the heights both
/// cover (no difference); a different row inside that common range is one.
#[tokio::test]
async fn replica_cut_searches_compare_on_their_common_range() {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let side = |order: &[(&str, u64)]| SideMock {
        search: Value::Array(
            order
                .iter()
                .map(|(rk, h)| row(rk, 0, *h, &format!("B{h}")))
                .collect(),
        ),
        truncated: true,
        next: true,
        ..SideMock::default()
    };
    let path = "/txs/search?search=coin.transfer&limit=10";
    let case = |a: &[(&str, u64)], b: &[(&str, u64)]| {
        let (a, b) = (side(a), side(b));
        let (node, out) = (node.clone(), dir.path().to_path_buf());
        async move {
            let (ctx, _) = setup_with(node, a, b, &out, "kda_indexer_compat").await;
            compare(&ctx, path).await
        }
    };
    let long = [("x", 10), ("y", 10), ("z", 9), ("u", 8), ("w", 7)];
    // Ours cut shorter than the peer, the peer shorter than ours: equal on the common range.
    let (class, _, paths) = case(&long[..3], &long).await;
    assert_eq!(class, "match", "{paths:?}");
    let (class, _, paths) = case(&long, &long[..4]).await;
    assert_eq!(class, "match", "{paths:?}");
    // A row missing inside the common range (z at 9 on the peer): not equal.
    let (class, _, _) = case(&long[..4], &[("x", 10), ("y", 10), ("u", 8), ("w", 7)]).await;
    assert_ne!(class, "match");
    // A different row inside the common range: not equal.
    let (class, _, _) = case(&long[..3], &[("x", 10), ("y", 10), ("e", 9), ("u", 8)]).await;
    assert_ne!(class, "match");
}

/// The referee runs the live compare's rules with the document, so the
/// longer read of ours runs there too. An oracle-only row at our boundary height that our
/// longer read lists after our page is explained, and a row we skipped stays a diff, in the
/// live run and in the referee alike.
#[tokio::test]
async fn boundary_rows_settle_alike_in_the_live_run_and_the_referee() {
    use crate::graphql::{Answer, H6};
    use crate::normalize::RouteKind;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    for (rk, b, h) in [("t2", "B2", 100), ("t3", "B2", 100), ("t4", "B2", 100)] {
        let (k, v) = h7_xfer_poll(rk, b, h, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let nu = node_server(node).await;
    let row = |rk: &str, h: u64| {
        json!({"cursor": "c", "node": {"amount": 1.5, "senderAccount": "s",
            "receiverAccount": "r", "block": {"chainId": "0", "height": h}, "requestKey": rk}})
    };
    // Ours: the longer read (first = 2 + 50) by account: "s" lists t2, t3, t4 (t4 after our
    // page), "r" lists t2, t4, t7 (t3, the oracle's, absent: a row we skipped).
    let (excused, skipped) = (
        vec![row("t2", 100), row("t3", 100), row("t4", 100)],
        vec![row("t2", 100), row("t4", 100), row("t7", 99)],
    );
    let au = ours_fn_server(move |req: &Value| {
        let rows = if req["variables"]["accountName"] == json!("s") {
            &excused
        } else {
            &skipped
        };
        longer_reply("transfers", rows)(req)
    })
    .await;
    let op = h7_op("transfers");
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(
        ops.join("QH7.graphql"),
        format!("# kdx: oracle\n{}\n", op.query),
    )
    .unwrap();
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = {ops:?}
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 7000000
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg.clone()).await.unwrap();
    let page = |edges: Vec<Value>| Answer {
        ms: vec![0],
        ..h7_page("transfers", true, edges)
    };
    let cases = [
        // Ours [t2, t3], the oracle [t4, t2]: t4 lies after our page.
        (
            "s",
            vec![row("t2", 100), row("t3", 100)],
            vec![row("t4", 100), row("t2", 100)],
            true,
        ),
        // Ours [t2, t4] (t3 skipped), the oracle [t3, t2].
        (
            "r",
            vec![row("t2", 100), row("t4", 100)],
            vec![row("t3", 100), row("t2", 100)],
            false,
        ),
    ];
    for (acct, ours, oracle, ok) in cases {
        let vars = h7_vars(&[("accountName", json!(acct)), ("first", json!(2))]);
        let (mut a, mut b) = (page(ours), page(oracle));
        let (a_body, b_body) = (a.body.to_string(), b.body.to_string());
        // The live run.
        let (d, note) = ctx
            .gql_rules(
                &ctx.targets["a"],
                H6::Live(&ctx.targets["b"]),
                &op,
                &vars,
                &mut a,
                &mut b,
                7_000_000,
            )
            .await;
        let (un, _) = ctx
            .allow
            .classify_request(&RouteKind::Other, "graphql:QH7", &[], &d);
        assert_eq!(un.is_empty(), ok, "live {acct}: {un:?} {note:?}");
        // The referee, on the record the run would log.
        let rec = json!({"ts": "2026-11-14T20:00:00Z", "route": "graphql:QH7",
            "request": format!("QH7 {}", Value::Object(vars.clone())), "a_target": "a",
            "b_target": "b", "a_status": 200, "b_status": 200, "a_body_trimmed": a_body,
            "b_body_trimmed": b_body, "diff": [], "class": "diff", "curl": "", "a_pages": 1});
        let log = out.join(format!("diffs-{acct}.jsonl"));
        std::fs::write(&log, format!("{rec}\n")).unwrap();
        let opts = crate::referee::Opts {
            logs: vec![log],
            max_reads: 6_000,
            rps: 10,
        };
        let rep = crate::referee::run(cfg.clone(), &opts).await.unwrap();
        assert_eq!(
            (rep.explained, rep.unexplained, rep.not_refereed),
            (usize::from(ok), usize::from(!ok), 0),
            "referee {acct}: {rep:?}"
        );
        if !ok {
            let still = serde_json::to_string(&rep.still_unexplained).unwrap();
            assert!(still.contains("a row we skipped"), "{still}");
        }
    }
}

/// The window referee's header-by-hash reads (their own client, 1 r/s, one in flight) and the
/// node client (at `node_max_rps` − 1) together stay within `node_max_rps` on the node.
#[tokio::test]
async fn header_reads_and_the_node_client_stay_within_node_max_rps() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let out = dir.path();
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
out_dir = {out:?}
node_max_rps = 4
allowlist = {allow:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "http://127.0.0.1:9/graphql"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
"#
    ))
    .unwrap();
    assert_eq!(cfg.node_client_rps(), 3);
    let ctx = Ctx::new(cfg).await.unwrap();
    let ctx = &ctx;
    let t0 = tokio::time::Instant::now();
    let until = t0 + Duration::from_secs(2);
    // Reads completed inside the two seconds, each side as fast as its limiter allows.
    let node = async move {
        let mut n = 0;
        while tokio::time::Instant::now() < until {
            let ok = ctx.node.cut().await.is_ok();
            n += usize::from(ok && tokio::time::Instant::now() < until);
        }
        n
    };
    let header = async move {
        let mut n = 0;
        for i in 0.. {
            if tokio::time::Instant::now() >= until {
                break;
            }
            let mut st = crate::graphql_window::Reads::default();
            let ok = ctx
                .h7_block_height(0, &format!("H{i}"), &mut st)
                .await
                .is_ok();
            n += usize::from(ok && tokio::time::Instant::now() < until);
        }
        n
    };
    let (n, h) = tokio::join!(node, header);
    assert!(n >= 1 && h >= 1, "{n} {h}");
    // 4 r/s for 2 s, plus one: the limiters' first reads are not delayed.
    assert!(n + h <= 4 * 2 + 1, "node {n} + header {h} reads in 2 s");
}

// ---------------------------------------------------------------------------------------------
// A re-review's findings.

/// A config with ours at `au`, the oracle at `bu`, the documents of `ops`, and `extra` lines
/// at the top level.
fn c3_cfg(
    nu: &str,
    au: &str,
    bu: &str,
    out: &std::path::Path,
    ops: &std::path::Path,
    extra: &str,
) -> CompareConfig {
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
{extra}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = {ops:?}
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.b]
url = "{bu}"
kind = "graphql_oracle"
max_height = 7000000
rate_rps = 1000.0
"#
    ))
    .unwrap()
}

/// The paths of `d` no allowlist entry explains.
fn c3_unexplained(ctx: &Ctx, d: &[crate::report::DiffEntry]) -> Vec<String> {
    let (un, _) =
        ctx.allow
            .classify_request(&crate::normalize::RouteKind::Other, "graphql:QH7", &[], d);
    un.into_iter().map(|e| e.path).collect()
}

/// An ops dir holding QH7 over `transfers`.
fn c3_ops(dir: &std::path::Path) -> std::path::PathBuf {
    let ops = dir.join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(
        ops.join("QH7.graphql"),
        format!("# kdx: oracle\n{}\n", h7_op("transfers").query),
    )
    .unwrap();
    ops
}

/// A cut page of ours shorter than `first` × the pages fetched is a diff
/// (`/~graphql-h7-short-page`), never the allowlisted common prefix. The one exception is
/// ours' page cap, a page of exactly min(first, 100) × pages, which the window referee takes as a
/// window.
#[tokio::test]
async fn c3_a_short_page_of_ours_is_not_explained() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let (k, v) = h7_poll("x", "B10", 10, json!([]));
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let t = |i: u64| {
        h7_tx(
            &format!("t{i}"),
            1000 - i,
            &format!("B{}", 1000 - i),
            "2024-01-01T10:00:00Z",
        )
    };
    let page = |rows: Vec<Value>, pages: usize| crate::graphql::Answer {
        ms: vec![1; pages],
        ..h7_page("transactions", true, rows)
    };
    // The review's scenario: first 5, two pages. Ours ends with 8 rows (a cursor join lost
    // t9 and t10); the oracle lists t1 to t10. The prefix is equal.
    let mut a = page((1..=8).map(t).collect(), 2);
    let mut b = page((1..=10).map(t).collect(), 2);
    let vars = h7_vars(&[("first", json!(5))]);
    let (d, note) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    let un = c3_unexplained(&ctx, &d);
    assert!(
        un.iter().any(|p| p == "/~graphql-h7-short-page"),
        "{un:?} {note:?}"
    );
    // Ours' cap: first 150, one page of 100 rows. The oracle's 101st row lies below our
    // window: explained by the window referee.
    let mut a = page((1..=100).map(t).collect(), 1);
    let mut rows: Vec<Value> = (1..=100).map(t).collect();
    rows.push(h7_tx("x", 10, "B10", "2024-01-01T09:00:00Z"));
    let mut b = page(rows, 1);
    let vars = h7_vars(&[("first", json!(150))]);
    let (d, note) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?} {note:?}");
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_window::WINDOW_PATH),
        "{d:?}"
    );
}

/// A follow page of ours that answers HTTP 200 with GraphQL `errors`,
/// no `data` or no root connection is class `diff` with `/~graphql-follow-page-fault`; a
/// 503 stays `a-error`.
#[tokio::test]
async fn c3_a_follow_page_fault_of_ours_is_a_diff_and_a_5xx_an_error() {
    use axum::http::StatusCode;
    let dir = tempfile::tempdir().unwrap();
    let app = Router::new().route(
        "/graphql",
        post(|Json(req): Json<Value>| async move {
            let v = &req["variables"];
            if v["after"].is_null() {
                return Json(json!({"data": {"transfers": {
                    "pageInfo": {"hasNextPage": true, "endCursor": "c1"},
                    "edges": [{"cursor": "c1", "node": {"requestKey": "k1"}}]}}}))
                .into_response();
            }
            match v["accountName"].as_str().unwrap_or("") {
                "errors" => {
                    Json(json!({"errors": [{"message": "cursor"}], "data": null})).into_response()
                }
                "no-data" => Json(json!({})).into_response(),
                "no-root" => Json(json!({"data": {"other": 1}})).into_response(),
                _ => (StatusCode::SERVICE_UNAVAILABLE, "busy").into_response(),
            }
        }),
    );
    let au = format!("{}graphql", serve(app).await);
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &au).await;
    let op = h7_op("transfers");
    for (mode, class) in [
        ("errors", "diff"),
        ("no-data", "diff"),
        ("no-root", "diff"),
        ("busy", "a-error"),
    ] {
        let vars = h7_vars(&[("accountName", json!(mode)), ("first", json!(1))]);
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, class, "{mode}: {o:?}");
        let rec = o.record.unwrap();
        let fault = rec
            .diff
            .iter()
            .any(|e| e.path == "/~graphql-follow-page-fault");
        assert_eq!(fault, class == "diff", "{mode}: {rec:?}");
        if fault {
            let (un, _) = ctx.allow.classify_request(
                &crate::normalize::RouteKind::Other,
                "graphql:QH7",
                &[],
                &rec.diff,
            );
            assert_eq!(un.len(), 1, "{mode}");
        }
    }
}

/// An ours-only block row is checked on every selected field against the
/// node's canonical header, in ours' encodings. One changed field stays a diff; a field the
/// header cannot give (`powHash` of an undecodable header) leaves the row unsettled.
#[tokio::test]
async fn c3_ours_only_block_rows_are_checked_on_every_selected_field() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let ones = kdx_types::hash::b64url_encode(&[0xffu8; 32]);
    let mut other = [0xffu8; 32];
    other[0] = 0xfe;
    let other = kdx_types::hash::b64url_encode(&other);
    // 2024-01-01T10:00:00.123456Z in microseconds.
    let ct: u64 = 1_704_103_200_123_456;
    for h in 10..=12u64 {
        node.headers.insert(
            (0, h),
            vec![
                json!({"hash": format!("B{h}"), "height": h, "chainId": 0, "nonce": "777",
                "creationTime": ct, "epochStart": ct - 1_000_000, "target": ones,
                "weight": ones, "payloadHash": format!("P{h}"),
                "parent": format!("B{}", h - 1)}),
            ],
        );
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let blk = |h: u64| {
        json!({"cursor": "c", "node": {"hash": format!("B{h}"), "height": h, "chainId": 0,
            "nonce": "777", "creationTime": "2024-01-01T10:00:00.123Z",
            "epoch": "2024-01-01T09:59:59.123Z", "target": ones, "weight": ones,
            "difficulty": 1, "payloadHash": format!("P{h}"),
            "parent": {"hash": format!("B{}", h - 1)}}})
    };
    let run = |last: Value| {
        let ctx = &ctx;
        let (a, b) = (vec![blk(10), blk(11), last], vec![blk(10), blk(11)]);
        async move {
            let mut a = h7_page("blocksFromHeight", false, a);
            let mut b = h7_page("blocksFromHeight", false, b);
            let (d, note) = ctx
                .gql_settle(
                    &ctx.targets["a"],
                    &serde_json::Map::new(),
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            (c3_unexplained(ctx, &d), note.unwrap_or_default())
        }
    };
    // Every field the node's: a node-confirmed oracle gap.
    let (un, note) = run(blk(12)).await;
    assert!(un.is_empty(), "{un:?} {note}");
    for (field, value) in [
        ("nonce", json!("778")),
        ("creationTime", json!("2024-01-01T10:00:00.124Z")),
        ("epoch", json!("2024-01-01T09:59:58.123Z")),
        ("target", json!(other)),
        ("weight", json!(other)),
        ("difficulty", json!(2)),
        ("payloadHash", json!("PX")),
        ("parent", json!({"hash": "BX"})),
    ] {
        let mut row = blk(12);
        row["node"][field] = value;
        let (un, note) = run(row).await;
        assert!(!un.is_empty(), "{field}: {note}");
        assert!(note.contains(field), "{field}: {note}");
    }
    let mut row = blk(12);
    row["node"]["powHash"] = json!("00ab");
    let (un, note) = run(row).await;
    assert!(!un.is_empty(), "powHash: {note}");
    assert!(note.contains("powHash"), "{note}");
}

/// An ours-only row is excused only when the harness checked every root
/// argument with a non-null value or a literal (`first`, `after`, `last`, `before` aside).
#[tokio::test]
async fn c3_root_filters_the_harness_does_not_check_refuse_the_excuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("t1", 101), ("t2", 100)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    for h in [11u64, 12] {
        node.headers.insert(
            (0, h),
            vec![json!({"hash": format!("B{h}"), "height": h, "chainId": 0})],
        );
    }
    let au = ours_fn_server(|_: &Value| json!({"data": {"block": {"chainId": "0"}}})).await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let parse = |stem: &str, q: &str| crate::graphql::parse_op(stem, q, false).unwrap();
    let by_key = parse(
        "QTransactionsByPublicKey",
        "query QTransactionsByPublicKey($publicKey: String, $first: Int, $after: String) { \
         transactionsByPublicKey(publicKey: $publicKey, first: $first, after: $after) { \
         totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash result { \
         ... on TransactionResult { height block { hash height chainId } } } } } } }",
    );
    let plain = parse(
        "QTxs",
        "query QTxs($first: Int, $after: String) { transactions(first: $first, after: $after) \
         { totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash } } } }",
    );
    let heights = |literal: &str| {
        parse(
            "QCompletedBlockHeights",
            &format!(
                "query QCompletedBlockHeights($chainIds: [String!], $first: Int) {{ \
                 completedBlockHeights(chainIds: $chainIds,{literal} first: $first) {{ \
                 pageInfo {{ hasNextPage }} edges {{ node {{ height chainId hash }} }} }} }}"
            ),
        )
    };
    let tx = |rk: &str, h: u64| {
        let id = crate::graphql::base64_std(format!("Transaction:[\"B{h}\",\"{rk}\"]").as_bytes());
        // The rows our QTransactionsByPublicKey document selects (the block's
        // height, chain and hash), so the window referee places them.
        json!({"cursor": "c", "node": {"id": id, "hash": rk, "result": {"height": h,
            "block": {"hash": format!("B{h}"), "height": h, "chainId": 0}}}})
    };
    let blk = |h: u64| json!({"cursor": "c", "node": {"height": h, "chainId": 0, "hash": format!("B{h}")}});
    let run = |op: crate::graphql::GqlOp,
               root: &'static str,
               a: Vec<Value>,
               b: Vec<Value>,
               vars: serde_json::Map<String, Value>| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page(root, false, a);
            let mut b = h7_page(root, false, b);
            let (d, note) = ctx
                .gql_settle_op(
                    &ctx.targets["a"],
                    Some(&op),
                    &vars,
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            (c3_unexplained(ctx, &d), note.unwrap_or_default())
        }
    };
    let txs = || (vec![tx("t1", 101), tx("t2", 100)], vec![tx("t1", 101)]);
    // QTransactionsByPublicKey: t2 is canonical; checks the key against the
    // signers of the node's command, which this node cannot serve: unsettled, a diff.
    let (a, b) = txs();
    let vars = h7_vars(&[("publicKey", json!("pk")), ("first", json!(2))]);
    let (un, note) = run(by_key.clone(), "transactionsByPublicKey", a, b, vars).await;
    assert!(!un.is_empty(), "{note}");
    assert!(
        note.contains("under a publicKey filter the node did not settle"),
        "{note}"
    );
    // The same rows with the key null, and on a list with no filter: explained.
    let (a, b) = txs();
    let vars = h7_vars(&[("publicKey", Value::Null), ("first", json!(2))]);
    let (un, note) = run(by_key, "transactionsByPublicKey", a, b, vars).await;
    assert!(un.is_empty(), "{un:?} {note}");
    let (a, b) = txs();
    let (un, note) = run(plain, "transactions", a, b, h7_vars(&[("first", json!(2))])).await;
    assert!(un.is_empty(), "{un:?} {note}");
    // A literal `heightCount`: B11 is canonical, but the literal is not checked.
    let vars = || h7_vars(&[("chainIds", json!(["0"])), ("first", json!(2))]);
    let (un, note) = run(
        heights(" heightCount: 3,"),
        "completedBlockHeights",
        vec![blk(12), blk(11)],
        vec![blk(12)],
        vars(),
    )
    .await;
    assert!(!un.is_empty(), "{note}");
    assert!(
        note.contains("a filter the harness does not check: heightCount"),
        "{note}"
    );
    let (un, note) = run(
        heights(""),
        "completedBlockHeights",
        vec![blk(12), blk(11)],
        vec![blk(12)],
        vars(),
    )
    .await;
    assert!(un.is_empty(), "{un:?} {note}");
}

/// The harness-limit rule's entries survive the record's 50-entry cap, so the referee keeps a
/// record with an unfinished list unexplained even behind 60 field diffs.
#[tokio::test]
async fn c3_the_referee_keeps_h6_past_the_records_entry_cap() {
    use crate::report::{DiffEntry, DiffKind, DiffRecord};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let ops = c3_ops(dir.path());
    let cfg = c3_cfg(
        &nu,
        "http://127.0.0.1:9/graphql",
        "https://oracle.invalid/graphql",
        dir.path(),
        &ops,
        "",
    );
    let body = json!({"data": {"transfers": {"totalCount": 1, "pageInfo": {"hasNextPage": false},
        "edges": [{"cursor": "c", "node": {"requestKey": "k1"}}]}}})
    .to_string();
    let mut diff: Vec<DiffEntry> = (0..60)
        .map(|i| DiffEntry {
            path: format!("/data/transfers/edges/0/node/f{i}"),
            kind: DiffKind::Changed,
            a: Some(json!(1)),
            b: Some(json!(2)),
        })
        .collect();
    diff.push(DiffEntry {
        path: crate::graphql_scope::UNFINISHED_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!({"lists": []})),
        b: Some(json!({"lists": [{"list": "/data/x", "why": "a page read failed"}]})),
    });
    let rec = DiffRecord {
        ts: "2026-11-14T20:00:00Z".into(),
        route: "graphql:QH7".into(),
        request: format!("QH7 {}", json!({"first": 1})),
        a_target: "a".into(),
        b_target: "b".into(),
        a_status: Some(200),
        b_status: Some(200),
        a_body_trimmed: body.clone(),
        b_body_trimmed: body,
        diff,
        class: "diff".into(),
        allowlisted: None,
        known_gap: None,
        curl: String::new(),
        note: None,
        body_cap: None,
        a_pages: Some(1),
        a_tip_height: None,
        a_lowest_height: None,
    };
    let log = dir.path().join("diffs-cap.jsonl");
    let line = serde_json::to_string(&rec.bounded()).unwrap();
    std::fs::write(&log, format!("{line}\n")).unwrap();
    let opts = crate::referee::Opts {
        logs: vec![log],
        max_reads: 100,
        rps: 10,
    };
    let rep = crate::referee::run(cfg, &opts).await.unwrap();
    assert_eq!((rep.explained, rep.unexplained), (0, 1), "{rep:?}");
    let still = serde_json::to_string(&rep.still_unexplained).unwrap();
    assert!(still.contains("h6-unfinished"), "{still}");
}

/// `node_max_rps` below 2 is refused in `Ctx::new` while header reads are
/// on (an oracle target), so `referee --rps 1` is refused too.
#[tokio::test]
async fn c3_node_max_rps_below_2_is_refused_with_header_reads() {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let none = dir.path().join("no-ops");
    let cfg = |extra: &str| {
        c3_cfg(
            &nu,
            "http://127.0.0.1:9/graphql",
            "https://oracle.invalid/graphql",
            dir.path(),
            &none,
            extra,
        )
    };
    for n in [0, 1] {
        let Err(e) = Ctx::new(cfg(&format!("node_max_rps = {n}"))).await else {
            panic!("node_max_rps {n} was accepted");
        };
        assert!(format!("{e:#}").contains("node_max_rps"), "{e:#}");
    }
    assert!(Ctx::new(cfg("node_max_rps = 2")).await.is_ok());
    let log = dir.path().join("empty.jsonl");
    std::fs::write(&log, "").unwrap();
    let opts = |rps| crate::referee::Opts {
        logs: vec![log.clone()],
        max_reads: 10,
        rps,
    };
    assert!(crate::referee::run(cfg(""), &opts(1)).await.is_err());
    assert!(crate::referee::run(cfg(""), &opts(2)).await.is_ok());
}

/// Merged bytes per side are capped at 32 MiB; past it the record is a diff
/// with `/~harness-limit/graphql-merged-bytes`, which no allowlist entry matches.
#[tokio::test]
async fn c3_merged_bytes_per_side_are_capped_at_32_mib() {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    // Pages of 7 MiB with a next page each time: six pages (follow_depth 5) are 42 MiB.
    let big = ours_fn_server(|req: &Value| {
        let n: u64 = req["variables"]["after"]
            .as_str()
            .map_or(0, |c| c.parse().unwrap());
        json!({"data": {"transfers": {"pageInfo": {"hasNextPage": true,
            "endCursor": (n + 1).to_string()},
            "edges": [{"cursor": "c", "node": {"requestKey": format!("k{n}"),
                "memo": "x".repeat(7 << 20)}}]}}})
    })
    .await;
    let small = ours_fn_server(|_: &Value| {
        json!({"data": {"transfers": {"pageInfo": {"hasNextPage": false},
            "edges": [{"cursor": "c", "node": {"requestKey": "k0"}}]}}})
    })
    .await;
    let none = dir.path().join("no-ops");
    let op = h7_op("transfers");
    let vars = h7_vars(&[("first", json!(1))]);
    for (au, bu) in [(&big, &small), (&small, &big)] {
        let ctx = Ctx::new(c3_cfg(&nu, au, bu, dir.path(), &none, "follow_depth = 5"))
            .await
            .unwrap();
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, "diff", "{:?}", o.record.as_ref().map(|r| &r.note));
        let rec = o.record.unwrap();
        let un = c3_unexplained(&ctx, &rec.diff);
        assert!(
            un.iter()
                .any(|p| p == "/~harness-limit/graphql-merged-bytes"),
            "{un:?}"
        );
    }
}

/// The referee reads lines as bytes; a line that is not UTF-8 is listed as
/// not refereed and the run goes on.
#[tokio::test]
async fn c3_the_referee_lists_a_line_that_is_not_utf8_and_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let ops = c3_ops(dir.path());
    let cfg = c3_cfg(
        &nu,
        "http://127.0.0.1:9/graphql",
        "https://oracle.invalid/graphql",
        dir.path(),
        &ops,
        "",
    );
    let body = json!({"data": {"transfers": {"pageInfo": {"hasNextPage": false},
        "edges": [{"cursor": "c", "node": {"requestKey": "k1"}}]}}})
    .to_string();
    let rec = json!({"ts": "2026-11-14T20:00:00Z", "route": "graphql:QH7",
        "request": format!("QH7 {}", json!({"first": 1})), "a_target": "a", "b_target": "b",
        "a_status": 200, "b_status": 200, "a_body_trimmed": body, "b_body_trimmed": body,
        "diff": [], "class": "diff", "curl": "", "a_pages": 1});
    let mut bytes = b"{\"class\": \"diff\", \"note\": \"cut \xe2\x82".to_vec();
    bytes.extend_from_slice(b"\xff\n");
    bytes.extend_from_slice(format!("{rec}\n").as_bytes());
    let log = dir.path().join("diffs-utf8.jsonl");
    std::fs::write(&log, bytes).unwrap();
    let opts = crate::referee::Opts {
        logs: vec![log],
        max_reads: 100,
        rps: 10,
    };
    let rep = crate::referee::run(cfg, &opts)
        .await
        .expect("the run goes on past a line that is not UTF-8");
    assert_eq!(
        (rep.records, rep.explained, rep.not_refereed),
        (2, 1, 1),
        "{rep:?}"
    );
    let still = serde_json::to_string(&rep.still_unexplained).unwrap();
    assert!(
        still.contains("not UTF-8") && still.contains("diffs-utf8.jsonl:1"),
        "{still}"
    );
}

/// The window referee decides canonicity through the node's cut branch, not the `/header`
/// range by height (which holds orphans, and above the cut can lack the canonical block).
#[tokio::test]
async fn c3_h7_canonicity_comes_through_the_cuts_branch() {
    let dir = tempfile::tempdir().unwrap();
    let hd = |h: &str| json!({"hash": h, "height": 50, "chainId": 0});
    let blk =
        |h: &str, n: u64| json!({"cursor": "c", "node": {"hash": h, "height": n, "chainId": 0}});
    let b51 = || blk("B51", 51);
    let node = |range: &[&str], canon: Option<&str>, top: Option<u64>| {
        let mut n = NodeMock {
            branch_top: top,
            ..NodeMock::default()
        };
        n.headers.insert(
            (0, 51),
            vec![json!({"hash": "B51", "height": 51, "chainId": 0})],
        );
        n.headers
            .insert((0, 50), range.iter().map(|h| hd(h)).collect());
        if let Some(c) = canon {
            n.canon.insert((0, 50), c.to_string());
        }
        n
    };
    let run = |n: NodeMock, a: Vec<Value>, b: Vec<Value>| {
        let dir = dir.path().to_path_buf();
        async move {
            let ctx = gql_ctx(n, &dir).await;
            let mut a = h7_page("blocksFromDepth", false, a);
            let mut b = h7_page("blocksFromDepth", false, b);
            let (d, note) = ctx
                .gql_settle(
                    &ctx.targets["a"],
                    &serde_json::Map::new(),
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            let row = d.iter().any(|e| e.path == crate::graphql_window::ROW_PATH);
            (
                c3_unexplained(&ctx, &d),
                row,
                format!("{d:?}"),
                note.unwrap_or_default(),
            )
        }
    };
    // An ours-only row in the orphan O50, where the range holds only O50 (the canonical X50
    // not stored there) or both: not canonical, a diff.
    for range in [&["O50"][..], &["O50", "X50"][..]] {
        let (un, row, _, note) = run(
            node(range, Some("X50"), None),
            vec![b51(), blk("O50", 50)],
            vec![b51()],
        )
        .await;
        assert!(!un.is_empty() && row, "{range:?}: {note}");
        assert!(note.contains("not canonical"), "{range:?}: {note}");
    }
    // An oracle-only row in the canonical X50, where the range holds only O50: canonical, so
    // not an orphan; our list is complete, so a diff.
    let (un, _, d, note) = run(
        node(&["O50"], Some("X50"), None),
        vec![b51()],
        vec![b51(), blk("X50", 50)],
    )
    .await;
    assert!(!un.is_empty(), "{note}");
    assert!(!d.contains("orphan"), "{d}");
    // The neighbour: an oracle-only row in O50 beside the canonical X50 is an orphan.
    let (un, _, d, note) = run(
        node(&["X50", "O50"], Some("X50"), None),
        vec![b51()],
        vec![b51(), blk("O50", 50)],
    )
    .await;
    assert!(un.is_empty(), "{un:?} {note}");
    assert!(d.contains("orphan"), "{d}");
    // Above the cut (the branch ends at 49): no canonical block at 50 yet, so unsettled.
    let (un, row, _, note) = run(
        node(&["X50"], None, Some(49)),
        vec![b51(), blk("X50", 50)],
        vec![b51()],
    )
    .await;
    assert!(!un.is_empty() && !row, "{note}");
}

/// Our longer read keeps its `hasNextPage`. A row absent from a read that ours
/// capped (100 rows) with a next page is "undecided: our longer read was capped", at
/// n = 100 and at n = 60; a row within the capped read is still explained.
#[tokio::test]
async fn c3_a_row_absent_from_our_capped_longer_read_is_undecided() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["x", "r59", "r99"] {
        let (k, v) = h7_poll(rk, "B941", 941, json!([]));
        node.polls.insert(k, v);
    }
    // Ours' whole list: 59 rows above height 941, then rows at 941 with x at `xAt`.
    fn full(x_at: usize) -> Vec<Value> {
        let h = |i: usize| if i < 59 { 1000 - i as u64 } else { 941 };
        let t = |rk: &str, h: u64| h7_tx(rk, h, &format!("B{h}"), "2024-01-01T10:00:00Z");
        let mut v: Vec<Value> = (0..x_at).map(|i| t(&format!("r{i}"), h(i))).collect();
        v.push(t("x", 941));
        v.extend((x_at..x_at + 10).map(|i| t(&format!("r{i}"), 941)));
        v
    }
    let au = ours_fn_server(|req: &Value| {
        let x_at: usize = req["variables"]["xAt"].as_str().unwrap().parse().unwrap();
        let rows = full(x_at);
        let n = (req["variables"]["first"].as_u64().unwrap_or(0) as usize).min(100);
        let page: Vec<Value> = rows.iter().take(n).cloned().collect();
        json!({"data": {"transactions": {"pageInfo": {"hasNextPage": n < rows.len()},
            "edges": page}}})
    })
    .await;
    h7_back_cmds(&mut node, "2024-01-01T10:00:00Z", &[]);
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let op = h7_op("transactions");
    for (n, x_at, explained) in [(100, 105, false), (60, 105, false), (60, 80, true)] {
        let rows = full(x_at);
        let ours: Vec<Value> = rows.iter().take(n).cloned().collect();
        // The oracle lists x in place of our last row (canonical: an oracle gap).
        let mut oracle = ours[..n - 1].to_vec();
        oracle.push(rows[x_at].clone());
        let mut a = crate::graphql::Answer {
            ms: vec![1],
            ..h7_page("transactions", true, ours)
        };
        let mut b = h7_page("transactions", true, oracle);
        let vars = h7_vars(&[("xAt", json!(x_at.to_string())), ("first", json!(n))]);
        let (d, note) = ctx
            .gql_settle_op(
                &ctx.targets["a"],
                Some(&op),
                &vars,
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        let note = note.unwrap_or_default();
        let un = c3_unexplained(&ctx, &d);
        assert_eq!(
            un.is_empty(),
            explained,
            "n {n}, x at {x_at}: {un:?} {note}"
        );
        if !explained {
            assert!(
                note.contains("undecided: our longer read was capped"),
                "n {n}: {note}"
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// `/v1/txs` answers over the body cap

/// `/v1/txs` rows of `pad` bytes of code each.
fn v1_rows(n: usize, pad: usize) -> Vec<Value> {
    (0..n)
        .map(|i| {
            json!({"requestKey": format!("rk{i:04}"), "chain": i % 20,
                "height": 7_000_000 - i as u64, "blockHash": format!("b{i}"), "amount": 1.5,
                "code": "x".repeat(pad), "events": [], "gasLimit": 600})
        })
        .collect()
}

/// A server answering `body` on every path.
async fn bytes_server(body: Vec<u8>) -> String {
    let body = bytes::Bytes::from(body);
    let app = Router::new().fallback(move || {
        let b = body.clone();
        async move { ([("content-type", "application/json")], b) }
    });
    serve(app).await
}

/// A context comparing compat (`a`) with kda-txs (`b`) on `/v1/txs`, each answering its bytes.
async fn v1_setup(a: Vec<u8>, b: Vec<u8>, out: &std::path::Path) -> Ctx {
    v1_setup_node(a, b, out, NodeMock::default()).await
}

/// [`v1_setup`] with its own node mock.
async fn v1_setup_node(a: Vec<u8>, b: Vec<u8>, out: &std::path::Path, node: NodeMock) -> Ctx {
    bytes_pair_setup(a, b, out, node, "kda_txs").await
}

/// A context comparing compat (`a`) with an oracle of `b_kind` (`b`), each answering its
/// bytes on every path.
async fn bytes_pair_setup(
    a: Vec<u8>,
    b: Vec<u8>,
    out: &std::path::Path,
    node: NodeMock,
    b_kind: &str,
) -> Ctx {
    let (nu, au, bu) = (
        node_server(node).await,
        bytes_server(a).await,
        bytes_server(b).await,
    );
    urls_pair_setup(&nu, &au, &bu, out, b_kind, 0).await
}

/// A context comparing the servers at `au` (compat) and `bu` (`b_kind`) with `depth` follow-up
/// pages per paged answer.
async fn urls_pair_setup(
    nu: &str,
    au: &str,
    bu: &str,
    out: &std::path::Path,
    b_kind: &str,
    depth: u32,
) -> Ctx {
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = {depth}
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 20000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{bu}"
kind = "{b_kind}"
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// One `/v1/txs` compare of the pair, without `process`'s 30 s kda-txs retry.
async fn v1_compare(ctx: &Ctx, path: &str) -> super::Outcome {
    let req = Request::new(path.to_string(), Origin::Seed, None);
    ctx.vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
        .await
}

/// Item 2: two answers over the 32 MiB cap (here about 40 MiB each) compare by a
/// streamed hash of the normalized rows: equal sets pass (order and kda-txs's `_id` aside),
/// one differing row is a diff that names the row, with both copies from a bounded second
/// read. Never an a-error, never cut.
#[tokio::test]
async fn c4_large_v1txs_answers_are_compared_by_streamed_hash() {
    let dir = tempfile::tempdir().unwrap();
    let rows = v1_rows(250, 168_000);
    let a = serde_json::to_vec(&rows).unwrap();
    assert!(a.len() > 40 << 20, "{} bytes", a.len());
    assert!(
        a.len() > crate::graphql::MERGED_BYTES_CAP,
        "{} bytes",
        a.len()
    );
    let mut same = rows.clone();
    same.reverse();
    same[3]["_id"] = json!("cache-3");
    let ctx = v1_setup(a.clone(), serde_json::to_vec(&same).unwrap(), dir.path()).await;
    let o = v1_compare(&ctx, "/v1/txs/k:big/coin/250").await;
    assert_eq!(o.class, "match", "{:?}", o.record.map(|r| (r.note, r.diff)));
    let mut one = rows.clone();
    one[137]["amount"] = json!(2.5);
    let ctx = v1_setup(a, serde_json::to_vec(&one).unwrap(), dir.path()).await;
    let o = v1_compare(&ctx, "/v1/txs/k:big/coin/250").await;
    let rec = o.record.expect("a record");
    assert_eq!(o.class, "diff", "{:?} {:?}", rec.note, rec.diff);
    let hash = rec
        .diff
        .iter()
        .find(|e| e.path == crate::streamed::HASH_PATH)
        .expect("the hash entry");
    assert_ne!(hash.a, hash.b);
    let row = rec
        .diff
        .iter()
        .find(|e| e.path == format!("{}/rk0137", crate::streamed::ROW_PATH))
        .expect("the first differing row is named");
    assert_eq!(row.a.as_ref().unwrap()["amount"], json!(1.5));
    assert_eq!(row.b.as_ref().unwrap()["amount"], json!(2.5));
    // No allowlist entry explains either entry, on any /v1/txs request.
    let (left, ids) = ctx.allow.classify_request(
        &crate::normalize::RouteKind::V1Txs,
        "/v1/txs/k:d7bf62aa/coin/250",
        &[],
        &rec.diff,
    );
    assert_eq!(left.len(), rec.diff.len(), "{ids:?}");
}

/// A `/v1/txs` answer of about 12 MiB a side (over the old 8 MiB cap,
/// under 32 MiB) keeps the normal in-memory compare with every rule. Here kda-txs stops one
/// row short of the limit, which `oracle-limit-edge` explains: allowlisted, not streamed (the
/// streamed compare has no rules, so this was a diff at 17a6058).
#[tokio::test]
async fn c4_a_12_mib_v1txs_pair_keeps_its_rules() {
    let dir = tempfile::tempdir().unwrap();
    let rows = v1_rows(250, 51_000);
    let a = serde_json::to_vec(&rows).unwrap();
    let b = serde_json::to_vec(&rows[..249]).unwrap();
    assert!(
        a.len() > 12 << 20 && b.len() > 12 << 20,
        "{} {}",
        a.len(),
        b.len()
    );
    assert!(a.len() < crate::graphql::MERGED_BYTES_CAP);
    let ctx = v1_setup(a, b, dir.path()).await;
    let o = v1_compare(&ctx, "/v1/txs/k:big/coin/250").await;
    // An explained answer keeps no diff record (its allowlisted record is logged);
    // a streamed compare would have kept a diff.
    assert_eq!(
        o.class,
        "allowlisted",
        "{:?}",
        o.record.as_ref().map(|r| (&r.note, &r.diff))
    );
    assert!(o.record.is_some_and(|r| r.class == "allowlisted"));
}

/// Item 3 (a live-run residual): ours' 250-row page over the 32 MiB cap (`/v1/txs/
/// 669bd564…/coin/250`, an a-error at the body cap) goes through the same streamed path while
/// kda-txs's answer is under the cap and read as usual: the same rows pass; kda-txs lacking a
/// row is a diff naming it (no limit-edge or lag rule applies to a streamed compare).
#[tokio::test]
async fn c4_a_250_row_page_over_the_cap_goes_through_the_streamed_path() {
    let dir = tempfile::tempdir().unwrap();
    let rows = v1_rows(250, 130_000);
    let b = serde_json::to_vec(&rows).unwrap();
    // Ours: the same rows, with whitespace that takes the answer over the cap.
    let mut a = b.clone();
    let end = a.pop().unwrap();
    a.extend(std::iter::repeat_n(b' ', 2_000_000));
    a.push(end);
    let cap = crate::graphql::MERGED_BYTES_CAP;
    assert!(a.len() > cap && b.len() < cap, "{} {}", a.len(), b.len());
    let path = "/v1/txs/k:669bd564/coin/250";
    let ctx = v1_setup(a.clone(), b, dir.path()).await;
    let o = v1_compare(&ctx, path).await;
    assert_eq!(o.class, "match", "{:?}", o.record.map(|r| (r.note, r.diff)));
    let short = serde_json::to_vec(&rows[..249]).unwrap();
    let ctx = v1_setup(a, short, dir.path()).await;
    let o = v1_compare(&ctx, path).await;
    let rec = o.record.expect("a record");
    assert_eq!(o.class, "diff", "{:?} {:?}", rec.note, rec.diff);
    let row = rec
        .diff
        .iter()
        .find(|e| e.path == format!("{}/rk0249", crate::streamed::ROW_PATH))
        .expect("the row only ours lists is named");
    assert!(row.a.is_some() && row.b.is_none(), "{row:?}");
}

/// A composed `kda_txs_via_cwd` answer over the 32 MiB cap is a
/// `BodyOverCap` that carries its capture, so the streamed compare hashes the capture and
/// takes the differing row's copy from it: chainweb-data is composed once per compare, never
/// twice. Equal rows → `match`; one row ours lacks → `diff` naming the row, with the
/// composed side's copy only.
#[tokio::test]
async fn c4_an_over_cap_composed_kda_txs_via_cwd_answer_is_composed_once_and_streamed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    // 250 transactions of about 140 KB, so that the composed answer passes 32 MiB.
    let mut rows = v1_rows(250, 140_000);
    for (i, r) in rows.iter_mut().enumerate() {
        r["requestKey"] = json!(format!("{i:043}"));
    }
    let keys: Vec<Value> = rows
        .iter()
        .map(|r| json!({"requestKey": r["requestKey"]}))
        .collect();
    let account_calls = Arc::new(AtomicUsize::new(0));
    let detail_calls = Arc::new(AtomicUsize::new(0));
    let (ac, dc) = (account_calls.clone(), detail_calls.clone());
    let details = rows.clone();
    let app = Router::new()
        .route(
            "/txs/account/{a}",
            get(move || {
                ac.fetch_add(1, Ordering::SeqCst);
                let k = keys.clone();
                async move { Json(k) }
            }),
        )
        .route(
            "/txs/txs",
            get(move |Query(q): Query<HashMap<String, String>>| {
                dc.fetch_add(1, Ordering::SeqCst);
                let found: Vec<Value> = details
                    .iter()
                    .filter(|d| d["requestKey"].as_str() == q.get("requestkey").map(String::as_str))
                    .cloned()
                    .collect();
                async move { Json(found) }
            }),
        );
    let (nu, cu) = (node_server(NodeMock::default()).await, serve(app).await);
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let path = "/v1/txs/k:big/coin/250";
    let ctx_for = |a: Vec<u8>| {
        let (nu, cu, allow) = (nu.clone(), cu.clone(), allow.clone());
        async move {
            let au = bytes_server(a).await;
            let cfg: CompareConfig = toml::from_str(&format!(
                r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 60000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{cu}"
kind = "kda_txs_via_cwd"
"#
            ))
            .unwrap();
            Ctx::new(cfg).await.unwrap()
        }
    };
    let a = serde_json::to_vec(&rows).unwrap();
    assert!(
        a.len() > crate::graphql::MERGED_BYTES_CAP,
        "{} bytes",
        a.len()
    );
    let ctx = ctx_for(a).await;
    let o = v1_compare(&ctx, path).await;
    assert_eq!(o.class, "match", "{:?}", o.record.map(|r| (r.note, r.diff)));
    assert_eq!(account_calls.load(Ordering::SeqCst), 1);
    assert_eq!(detail_calls.load(Ordering::SeqCst), 250);
    // Ours lacks one row: a diff naming it, whose second read is the capture, not a recompose.
    account_calls.store(0, Ordering::SeqCst);
    detail_calls.store(0, Ordering::SeqCst);
    let mut short = rows.clone();
    let gone = short.remove(100);
    let ctx = ctx_for(serde_json::to_vec(&short).unwrap()).await;
    let o = v1_compare(&ctx, path).await;
    let rec = o.record.expect("a record");
    assert_eq!(o.class, "diff", "{:?} {:?}", rec.note, rec.diff);
    let key = gone["requestKey"].as_str().unwrap();
    let row = rec
        .diff
        .iter()
        .find(|e| e.path == format!("{}/{key}", crate::streamed::ROW_PATH))
        .expect("the row ours lacks is named");
    assert!(row.a.is_none() && row.b.is_some(), "{row:?}");
    assert_eq!(account_calls.load(Ordering::SeqCst), 1, "composed twice");
    assert_eq!(detail_calls.load(Ordering::SeqCst), 250, "composed twice");
}

/// An ours-only transaction row is excused only when every `cmd` field it
/// selects was checked against the node's signed command (one cached `payload_with_outputs`
/// read per block); a selected field the harness does not check refuses the excuse.
#[tokio::test]
async fn c4_ours_only_tx_rows_have_their_cmd_fields_checked_against_the_node() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("t1", 101), ("t2", 100)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": "B100", "height": 100, "chainId": 0, "payloadHash": "P100"})],
    );
    let cmd = json!({"networkId": "mainnet01", "nonce": "n2",
        "meta": {"chainId": "0", "sender": "alice", "gasLimit": 600, "gasPrice": 1.0e-8,
            "ttl": 28800, "creationTime": 1_700_000_000},
        "payload": {"exec": {"code": "(coin.transfer \"alice\" \"bob\" 1.0)", "data": {"k": 1}}},
        "signers": [{"pubKey": "pk1", "clist": [{"name": "coin.GAS", "args": []}]}]});
    let w = json!({"hash": "t2", "sigs": [], "cmd": cmd.to_string()}).to_string();
    node.payloads.insert(
        "P100".into(),
        json!({"transactions": [[kdx_types::hash::b64url_encode(w.as_bytes()), ""]]}),
    );
    let au = ours_fn_server(|_: &Value| json!({"data": {"block": {"chainId": "0"}}})).await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let plain = crate::graphql::parse_op(
        "QTxs",
        "query QTxs($first: Int, $after: String) { transactions(first: $first, after: $after) \
         { totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash cmd { \
         networkId nonce meta { chainId sender gasLimit gasPrice ttl creationTime } payload { \
         ... on ExecutionPayload { code data } } signers { pubkey clist { name args } } } } } } }",
        false,
    )
    .unwrap();
    let ours_cmd = json!({"networkId": "mainnet01", "nonce": "n2",
        "meta": {"chainId": 0, "sender": "alice", "gasLimit": "600", "gasPrice": "0.00000001",
            "ttl": "28800", "creationTime": "2023-11-14T22:13:20.000Z"},
        "payload": {"code": "\"(coin.transfer \\\"alice\\\" \\\"bob\\\" 1.0)\"", "data": "{\"k\":1}"},
        "signers": [{"pubkey": "pk1", "clist": [{"name": "coin.GAS", "args": "[]"}]}]});
    let tx = |rk: &str, h: u64, c: &Value| {
        let id = crate::graphql::base64_std(format!("Transaction:[\"B{h}\",\"{rk}\"]").as_bytes());
        json!({"cursor": "c", "node": {"id": id, "hash": rk, "cmd": c}})
    };
    let run = |c: Value| {
        let ctx = &ctx;
        let op = plain.clone();
        let t1 = tx("t1", 101, &json!({"nonce": "n1"}));
        async move {
            let mut a = h7_page("transactions", false, vec![t1.clone(), tx("t2", 100, &c)]);
            let mut b = h7_page("transactions", false, vec![t1]);
            let (d, note) = ctx
                .gql_settle_op(
                    &ctx.targets["a"],
                    Some(&op),
                    &h7_vars(&[("first", json!(2))]),
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            (c3_unexplained(ctx, &d), note.unwrap_or_default())
        }
    };
    // Every selected cmd field is the node's: a node-confirmed oracle gap.
    let (un, note) = run(ours_cmd.clone()).await;
    assert!(un.is_empty(), "{un:?} {note}");
    // A wrong sender (and each other checked field) on the ours-only row: a diff.
    for (ptr, value, name) in [
        ("/meta/sender", json!("mallory"), "cmd.meta.sender"),
        ("/meta/gasLimit", json!("601"), "cmd.meta.gasLimit"),
        (
            "/meta/creationTime",
            json!("2023-11-14T22:13:21.000Z"),
            "cmd.meta.creationTime",
        ),
        ("/nonce", json!("nX"), "cmd.nonce"),
        (
            "/payload/code",
            json!("\"(coin.details \\\"alice\\\")\""),
            "cmd.payload.code",
        ),
        ("/payload/data", json!("{\"k\":2}"), "cmd.payload.data"),
        ("/signers/0/pubkey", json!("pk2"), "cmd.signers.pubkey"),
        (
            "/signers/0/clist/0/args",
            json!("[1]"),
            "cmd.signers.clist.args",
        ),
    ] {
        let mut c = ours_cmd.clone();
        *c.pointer_mut(ptr).unwrap() = value;
        let (un, note) = run(c).await;
        assert!(!un.is_empty(), "{name}: {note}");
        assert!(note.contains(name), "{name}: {note}");
    }
    // A selected cmd field the harness does not check: the excuse is refused.
    for (ptr, value, name) in [
        ("/signers/0/scheme", json!("ED25519"), "cmd.signers.scheme"),
        // A `__typename` that is not the schema type at its level.
        (
            "/meta/__typename",
            json!("TransactionCommand"),
            "cmd.meta.__typename",
        ),
    ] {
        let mut c = ours_cmd.clone();
        let (parent, key) = ptr.rsplit_once('/').unwrap();
        c.pointer_mut(parent).unwrap()[key] = value;
        let (un, note) = run(c).await;
        assert!(!un.is_empty(), "{name}: {note}");
        assert!(
            note.contains(&format!("unchecked field: {name}")),
            "{name}: {note}"
        );
    }
    // The schema type there is explained.
    let mut c = ours_cmd.clone();
    c["meta"]["__typename"] = json!("TransactionMeta");
    let (un, note) = run(c).await;
    assert!(
        un.is_empty(),
        "cmd.meta.__typename TransactionMeta: {un:?} {note}"
    );
}

/// An ours-only row is excused only when every field it selects was checked
/// against the node. A per-kind whitelist walk over the whole row refuses any other field
/// ("unchecked field: <path>", an empty `cmd.payload` included); identity fields selected more
/// than once must agree; a transfer's `creationTime` is the node's command's.
#[tokio::test]
async fn c5_ours_only_rows_have_every_selected_field_checked() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("t1", 101), ("t2", 100)] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "alice", "bob", json!(1.0));
        node.polls.insert(k, v);
    }
    h7_back_cmds(&mut node, "2023-11-14T22:13:20Z", &[]);
    let au = ours_fn_server(|_: &Value| json!({"data": {"block": {"chainId": "0"}}})).await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let run = |op: crate::graphql::GqlOp, vars: Vec<(&'static str, Value)>, ours: Vec<Value>| {
        let ctx = &ctx;
        async move {
            let root = if op.stem == "QTxs" {
                "transactions"
            } else {
                "transfers"
            };
            let mut a = h7_page(root, false, ours.clone());
            let mut b = h7_page(root, false, vec![ours[0].clone()]);
            let (d, note) = ctx
                .gql_settle_op(
                    &ctx.targets["a"],
                    Some(&op),
                    &h7_vars(&vars),
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            (c3_unexplained(ctx, &d), note.unwrap_or_default())
        }
    };
    // QTransfersByAccount: a transfer's creationTime against the node's command.
    let xop = crate::graphql::parse_op(
        "QTransfersByAccount",
        "query QTransfersByAccount($accountName: String!, $first: Int, $after: String) { \
         transfers(accountName: $accountName, first: $first, after: $after) { totalCount \
         pageInfo { hasNextPage endCursor } edges { cursor node { amount block { chainId \
         height } requestKey senderAccount receiverAccount creationTime } } } }",
        false,
    )
    .unwrap();
    let x = |rk: &str, h: u64, ct: &str| {
        let mut e = h7_xrow(rk, h, json!("1.0"), Some(("alice", "bob")));
        e["node"]["creationTime"] = json!(ct);
        e
    };
    let xvars = || vec![("accountName", json!("alice")), ("first", json!(2))];
    let ok = "2023-11-14T22:13:20.000Z";
    let (un, note) = run(
        xop.clone(),
        xvars(),
        vec![x("t1", 101, ok), x("t2", 100, ok)],
    )
    .await;
    assert!(un.is_empty(), "a correct transfer: {un:?} {note}");
    let late = "2023-11-14T22:13:21.000Z";
    let (un, note) = run(
        xop.clone(),
        xvars(),
        vec![x("t1", 101, ok), x("t2", 100, late)],
    )
    .await;
    assert!(!un.is_empty(), "creationTime + 1 s: {note}");
    assert!(note.contains("creationTime"), "{note}");
    // A transaction row of QTransactionsByAccount's shape (no account filter here).
    let top = crate::graphql::parse_op(
        "QTxs",
        "query QTxs($first: Int, $after: String) { transactions(first: $first, after: $after) \
         { totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash sigs { \
         sig } cmd { payload { ... on ExecutionPayload { code } } } result { ... on \
         TransactionResult { height logs block { hash height chainId } } } } } } }",
        false,
    )
    .unwrap();
    let tx = |rk: &str, h: u64| {
        let id = crate::graphql::base64_std(format!("Transaction:[\"B{h}\",\"{rk}\"]").as_bytes());
        json!({"cursor": "c", "node": {"id": id, "hash": rk,
            "result": {"height": h, "block": {"hash": format!("B{h}"), "height": h, "chainId": 0}}}})
    };
    let tvars = || vec![("first", json!(2))];
    let (un, note) = run(top.clone(), tvars(), vec![tx("t1", 101), tx("t2", 100)]).await;
    assert!(un.is_empty(), "a correct tx: {un:?} {note}");
    let other_id = crate::graphql::base64_std(b"Transaction:[\"B99\",\"t2\"]");
    for (ptr, value, name) in [
        ("/node/hash", json!("t9"), "hash"),
        ("/node/result/block/height", json!(99), "height"),
        ("/node/id", json!(other_id), "block"),
        ("/node/sigs", json!([{"sig": "s"}]), "unchecked field: sigs"),
        (
            "/node/result/logs",
            json!("L"),
            "unchecked field: result.logs",
        ),
        // A payload with no field of its member is checked against the node's
        // (here a node without the command): still a diff.
        ("/node/cmd", json!({"payload": {}}), "cmd.payload"),
    ] {
        let mut t2 = tx("t2", 100);
        let (parent, key) = ptr.rsplit_once('/').unwrap();
        t2.pointer_mut(parent).unwrap()[key] = value;
        let (un, note) = run(top.clone(), tvars(), vec![tx("t1", 101), t2]).await;
        assert!(!un.is_empty(), "{name}: {note}");
        assert!(note.contains(name), "{name}: {note}");
    }
    // A nested `__typename` is a constant, checked against the schema type at
    // its level: the right one is explained, a wrong one is a diff.
    let typed = |result: &str, block: &str| {
        let mut t2 = tx("t2", 100);
        t2["node"]["__typename"] = json!("Transaction");
        t2["node"]["result"]["__typename"] = json!(result);
        t2["node"]["result"]["block"]["__typename"] = json!(block);
        t2
    };
    let (un, note) = run(
        top.clone(),
        tvars(),
        vec![tx("t1", 101), typed("TransactionResult", "Block")],
    )
    .await;
    assert!(un.is_empty(), "the right nested __typename: {un:?} {note}");
    for (result, block, name) in [
        (
            "TransactionResult",
            "Transaction",
            "result.block.__typename",
        ),
        ("TransactionMempoolInfo", "Block", "result.__typename"),
    ] {
        let (un, note) = run(
            top.clone(),
            tvars(),
            vec![tx("t1", 101), typed(result, block)],
        )
        .await;
        assert!(!un.is_empty(), "{name}: {note}");
        assert!(
            note.contains(&format!("unchecked field: {name}")),
            "{name}: {note}"
        );
    }
}

/// The page size also comes from the root's literal `first`; when no page
/// size is known (a null `$first`, no `first`) and ours' cut page holds fewer rows than the
/// oracle's, it is a short page ("page size unknown"), never a window.
#[tokio::test]
async fn c5_a_literal_null_or_absent_first_keeps_the_short_page_check() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for i in 1..=5u64 {
        let h = 1000 - i;
        let (k, v) = h7_poll(&format!("t{i}"), &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let t = |i: u64| {
        h7_tx(
            &format!("t{i}"),
            1000 - i,
            &format!("B{}", 1000 - i),
            "2024-01-01T10:00:00Z",
        )
    };
    let body = "{ totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash \
                cmd { meta { chainId creationTime } } result { height block { hash chainId } } \
                } } }";
    for (args, vars, what) in [
        ("first: 5, after: $after", vec![], "a literal first"),
        (
            "first: $first, after: $after",
            vec![("first", Value::Null)],
            "a null $first",
        ),
        ("after: $after", vec![], "no first"),
    ] {
        let q = format!("query QL($first: Int, $after: String) {{ transactions({args}) {body} }}");
        let op = crate::graphql::parse_op("QL", &q, false).unwrap();
        let mut a = crate::graphql::Answer {
            ms: vec![1],
            ..h7_page("transactions", true, (1..=3).map(t).collect())
        };
        let mut b = h7_page("transactions", true, (1..=5).map(t).collect());
        let (d, note) = ctx
            .gql_settle_op(
                &ctx.targets["a"],
                Some(&op),
                &h7_vars(&vars),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        let un = c3_unexplained(&ctx, &d);
        assert!(
            un.iter()
                .any(|p| p == crate::graphql_window::SHORT_PAGE_PATH),
            "{what}: {un:?} {note:?}"
        );
    }
}

/// `mined_at` reads the cut per attempt, and a height above the cached cut (the tip
/// moved since it was read) drops the cut and that height's entry once and reads again. Here
/// the second read is one block past the first cut: the coinbase there is found.
#[tokio::test]
async fn c5_mined_at_rereads_the_cut_once_when_the_tip_moved() {
    let dir = tempfile::tempdir().unwrap();
    let cb = |to: &str| {
        let v = json!({"result": {"status": "success"}, "events": [{"name": "TRANSFER",
            "module": {"name": "coin", "namespace": null}, "params": ["", to, 0.9]}]});
        json!({"coinbase": kdx_types::hash::b64url_encode(v.to_string().as_bytes())})
    };
    let cut = Arc::new(Mutex::new(0u64));
    let mut node = NodeMock {
        tip: 100,
        moving_cut: Some(cut.clone()),
        ..NodeMock::default()
    };
    for h in [100u64, 101] {
        let ph = format!("p{h}");
        node.headers.insert(
            (0, h),
            vec![json!({"hash": format!("h{h}"), "payloadHash": ph, "height": h, "chainId": 0})],
        );
        node.payloads.insert(ph, cb("k:miner"));
    }
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), dir.path()).await;
    // The run's own cut reads at setup do not count: the compare's first cut is at 100.
    *cut.lock().unwrap() = 0;
    let mut st = Reads::default();
    assert!(ctx.mined_at(0, 100, "k:miner", &mut st).await);
    // The tip moved to 101 after the cut was read: one re-read finds the block there.
    assert!(
        ctx.mined_at(0, 101, "k:miner", &mut st).await,
        "a height above the cached cut re-reads the cut once"
    );
    assert_eq!(*cut.lock().unwrap(), 2, "one cut read more");
    // Above the newest cut too: the re-read happens once, then the diff stays.
    assert!(!ctx.mined_at(0, 105, "k:miner", &mut st).await);
    assert_eq!(*cut.lock().unwrap(), 3, "one re-read per height, no loop");
}

/// The one-block skew is excused only when ours' tip on the chain is
/// `node_h - 1` (one read of ours) and the node stores exactly one header at `node_h`, the cut
/// branch's, whose coinbase paid the account.
#[tokio::test]
async fn c5_n2_skew_needs_ours_one_below_and_a_single_header() {
    let dir = tempfile::tempdir().unwrap();
    let cb = |to: &str| {
        let v = json!({"result": {"status": "success"}, "events": [{"name": "TRANSFER",
            "module": {"name": "coin", "namespace": null}, "params": ["", to, 0.9]}]});
        // S reads the whole payload: a block's transaction list too (empty here).
        json!({"coinbase": kdx_types::hash::b64url_encode(v.to_string().as_bytes()),
            "transactions": []})
    };
    let hd =
        |h: &str, p: &str, c: u8| json!({"hash": h, "payloadHash": p, "height": 100, "chainId": c});
    let mut node = NodeMock::default();
    node.headers.insert((0, 100), vec![hd("x0", "p0", 0)]);
    node.headers.insert((1, 100), vec![hd("x1", "p1", 1)]);
    // Chain 2: a fork at node_h; the cut's branch names the block that pays the miner.
    node.headers
        .insert((2, 100), vec![hd("x2", "p2", 2), hd("y2", "q2", 2)]);
    node.canon.insert((2, 100), "x2".into());
    for p in ["p0", "p1", "p2", "q2"] {
        node.payloads.insert(p.into(), cb("k:miner"));
    }
    // Ours' block at its tip (99) is the cut branch's header there.
    for c in [0u8, 2] {
        let h =
            json!({"hash": format!("t{c}-99"), "payloadHash": "pt", "height": 99, "chainId": c});
        node.headers.insert((c, 99), vec![h]);
    }
    // Ours: one block below node_h on chains 0 and 2; already at node_h on chain 1.
    let au = ours_fn_server(|req: &Value| {
        let c = req["variables"]["c"][0].as_str().unwrap_or("0").to_string();
        let start = req["variables"]["h"].as_u64().unwrap_or(0);
        let tip = if c == "1" { 100 } else { 99 };
        let edges: Vec<Value> = (start..=tip)
            .take(2)
            .map(|h| json!({"node": {"height": h, "chainId": c, "hash": format!("t{c}-{h}")}}))
            .collect();
        json!({"data": {"blocksFromHeight": {"pageInfo": {"hasNextPage": tip >= start + 2},
            "edges": edges}}})
    })
    .await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let ta = &ctx.targets["a"];
    let skew = |c: u8| {
        let ctx = &ctx;
        async move {
            // Replaced the coinbase-only check: the same cases hold under it.
            ctx.s_skew(ta, c, 100, "k:miner", 10.0, "10.9", &mut Reads::default())
                .await
                .is_ok()
        }
    };
    assert!(skew(0).await, "the true skew");
    assert!(!skew(1).await, "ours at node_h: no skew");
    assert!(!skew(2).await, "a fork at node_h");
}

/// (m-3, on the first page): ours' first page with HTTP 200 and a
/// body that is not JSON, or a 4xx other than 408/429, is a diff with its own entry, which no
/// allowlist entry matches; a 503 or a 429 stays an error.
#[tokio::test]
async fn c5_a_first_page_fault_of_ours_is_a_diff_and_a_5xx_an_error() {
    use axum::http::StatusCode;
    let dir = tempfile::tempdir().unwrap();
    let app = Router::new().route(
        "/graphql",
        post(|Json(req): Json<Value>| async move {
            match req["variables"]["accountName"].as_str().unwrap_or("") {
                "text" => (StatusCode::OK, "<html>oops</html>").into_response(),
                "bad-request" => (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"errors": [{"message": "invalid"}]})),
                )
                    .into_response(),
                "not-found" => (StatusCode::NOT_FOUND, "no").into_response(),
                "rate" => (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response(),
                _ => (StatusCode::SERVICE_UNAVAILABLE, "busy").into_response(),
            }
        }),
    );
    let au = format!("{}graphql", serve(app).await);
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &au).await;
    let op = h7_op("transfers");
    for (mode, class) in [
        ("text", "diff"),
        ("bad-request", "diff"),
        ("not-found", "diff"),
        ("rate", "a-error"),
        ("busy", "a-error"),
    ] {
        let vars = h7_vars(&[("accountName", json!(mode)), ("first", json!(1))]);
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, class, "{mode}: {o:?}");
        if class == "diff" {
            let rec = o.record.unwrap();
            assert!(
                rec.diff
                    .iter()
                    .any(|e| e.path == crate::graphql::FIRST_PAGE_FAULT_PATH),
                "{mode}: {rec:?}"
            );
            let (un, _) = ctx.allow.classify_request(
                &crate::normalize::RouteKind::Other,
                "graphql:QH7",
                &[],
                &rec.diff,
            );
            assert_eq!(un.len(), 1, "{mode}");
        }
    }
}

/// `oracle-limit-edge` cuts only when kda-txs is short by exactly one at the
/// limit (`nb + 1 == na == limit`). kda-txs short by two, or ours short by one, stays a diff.
/// So does ours lacking kda-txs's lowest row while it holds one more below.
#[tokio::test]
async fn c5_the_limit_edge_needs_the_oracle_one_short_at_the_limit() {
    let rows = v1_rows(11, 10);
    let gap = [&rows[..8], &rows[9..11]].concat();
    let cases: [(&[Value], &[Value], &str); 4] = [
        (&rows[..10], &rows[..9], "allowlisted"),
        (&rows[..10], &rows[..8], "diff"),
        (&rows[..9], &rows[..10], "diff"),
        (&gap, &rows[..9], "diff"),
    ];
    for (a, b, class) in cases {
        let (na, nb) = (a.len(), b.len());
        let dir = tempfile::tempdir().unwrap();
        let a = serde_json::to_vec(a).unwrap();
        let b = serde_json::to_vec(b).unwrap();
        let ctx = v1_setup(a, b, dir.path()).await;
        // Every row below the oracle-lag window, so the limit edge alone decides.
        ctx.tips.set_a_tip(7_000_000 + 2 * super::ORACLE_HORIZON);
        let o = v1_compare(&ctx, "/v1/txs/k:big/coin/10").await;
        assert_eq!(
            o.class,
            class,
            "ours {na}, kda-txs {nb}, class {class}: {:?}",
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The oracle-lag rule explained rows ours lacks

/// In the oracle-lag window a row only kda-txs lists is no lag. Ours short by
/// one there is a diff; kda-txs lacking recent rows (the rule's case) and a kda-txs row the
/// node shows is an orphan stay explained, as does a row near A's tip.
#[tokio::test]
async fn c5b_the_lag_window_explains_only_rows_the_oracle_lacks() {
    // Heights 7_000_000 down to 6_999_990; A's tip (its /txs/recent) is the highest, so every
    // row is in the window and rows down to 6_999_995 are near the tip.
    let rows = v1_rows(11, 10);
    let orphan = {
        let mut r = rows[9].clone();
        r["blockHash"] = json!("orphan9");
        r
    };
    let node = || NodeMock {
        canon: HashMap::from([((9, 6_999_991), "b9".to_string())]),
        ..NodeMock::default()
    };
    let cases: [(&str, Vec<Value>, Vec<Value>, &str); 4] = [
        (
            "ours short by one",
            rows[..9].to_vec(),
            rows[..10].to_vec(),
            "diff",
        ),
        (
            "kda-txs lacks recent rows",
            rows[..10].to_vec(),
            rows[3..10].to_vec(),
            "allowlisted",
        ),
        (
            "kda-txs keeps an orphan",
            rows[..10].to_vec(),
            [&rows[..10], &[orphan]].concat(),
            "allowlisted",
        ),
        (
            "near A's tip",
            rows[1..10].to_vec(),
            rows[..10].to_vec(),
            "allowlisted",
        ),
    ];
    for (name, a, b, class) in cases {
        let dir = tempfile::tempdir().unwrap();
        let tip = a.iter().filter_map(|r| r["height"].as_u64()).max().unwrap();
        let ctx = v1_setup_node(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&b).unwrap(),
            dir.path(),
            node(),
        )
        .await;
        ctx.tips.set_a_tip(tip.max(7_000_000));
        let o = v1_compare(&ctx, "/v1/txs/k:big/coin/10").await;
        assert_eq!(
            o.class,
            class,
            "{name}: {:?}",
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

/// When the window drops rows, the cut at a full side's lowest height drops
/// only the other side's surplus there. A row the limiting side (kda-txs, full) has at its
/// lowest height and ours (not full) lacks stays a diff; kda-txs lagging and reaching lower
/// (the cut's case) stays explained.
#[tokio::test]
async fn c5b_the_lag_cut_keeps_a_row_only_the_limiting_side_has() {
    let rows = v1_rows(11, 10);
    let cases: [(&str, Vec<Value>, Vec<Value>, &str); 2] = [
        (
            "ours short by one",
            rows[..9].to_vec(),
            rows[..10].to_vec(),
            "diff",
        ),
        (
            "kda-txs lags and reaches lower",
            rows[..10].to_vec(),
            rows[1..11].to_vec(),
            "allowlisted",
        ),
    ];
    for (name, a, b, class) in cases {
        let dir = tempfile::tempdir().unwrap();
        let ctx = v1_setup(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&b).unwrap(),
            dir.path(),
        )
        .await;
        // Only height 7_000_000 is in the window, far from A's tip.
        ctx.tips.set_a_tip(7_000_000 + super::ORACLE_HORIZON - 1);
        let o = v1_compare(&ctx, "/v1/txs/k:big/coin/10").await;
        assert_eq!(
            o.class,
            class,
            "{name}: {:?}",
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

/// The node-confirmed rule cuts two full sides at the higher lowest
/// height. kda-txs's row there that ours lacks (ours holding one more row below) stays a diff.
#[tokio::test]
async fn c5b_the_node_gap_cut_keeps_a_row_only_the_limiting_side_has() {
    let rows = v1_rows(11, 10);
    let a = [&rows[..9], &rows[10..11]].concat();
    let dir = tempfile::tempdir().unwrap();
    let ctx = v1_setup(
        serde_json::to_vec(&a).unwrap(),
        serde_json::to_vec(&rows[..10]).unwrap(),
        dir.path(),
    )
    .await;
    ctx.tips.set_a_tip(7_000_000 + 2 * super::ORACLE_HORIZON);
    let o = v1_compare(&ctx, "/v1/txs/k:big/coin/10").await;
    assert_eq!(o.class, "diff", "{:?}", o.record.map(|r| (r.note, r.diff)));
}

// ---------------------------------------------------------------------------------------------
// Memory bounds

/// The harness-limit rule's nested pages count per side against `MERGED_BYTES_CAP`. A cut list
/// whose pages pass it (300 rows of about 120 KiB, 6 MiB pages) is left unread, with the
/// `/~harness-limit/` merged-bytes entry, and its cut page stays a diff.
#[tokio::test]
async fn c5b_h6_nested_pages_count_against_the_merged_bytes_cap() {
    use crate::graphql::{compare_answers_with, parse_op, MERGED_BYTES_PATH};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let rows: Vec<Value> = (0..300)
        .map(|i| json!([format!("k{i}"), {"cmd": {"meta": {"gasPrice": i as f64 * 1e-9, "pad": "x".repeat(120 << 10)}}}]))
        .collect();
    let lists = json!({ "FAT": rows });
    let calls = Arc::new(Mutex::new(0));
    let au = keyed_list_server(lists.clone(), calls.clone(), 50, None, false).await;
    let bu = keyed_list_server(lists.clone(), calls.clone(), 50, None, false).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
list_page_budget = 40
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.b]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let op = parse_op(
        "BlocksByHeight",
        "query BlocksByHeight($startHeight: Int!, $endHeight: Int) { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight) { edges { node { chainId creationTime transactions { totalCount edges { node { cmd { meta { gasPrice } } } } } height coinbase hash canonical } } } }",
        false,
    )
    .unwrap();
    // Ours' cut page is the first 20 rows, the oracle's the last 20.
    let answer = |head: bool| {
        let r = lists["FAT"].as_array().unwrap();
        let idx: Vec<usize> = if head {
            (0..20).collect()
        } else {
            (280..300).collect()
        };
        let tx: Vec<Value> = idx.iter().map(|i| json!({"node": r[*i][1]})).collect();
        crate::graphql::Answer {
            body: json!({"data": {"blocksFromHeight": {"edges": [{"node": {"chainId": 0,
                "hash": "FAT", "height": 4968386,
                "transactions": {"totalCount": 300, "edges": tx}}}]}}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    };
    let (mut a, mut b) = (answer(true), answer(false));
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let (n, entries) = ctx
        .gql_finish_lists(&op, &serde_json::Map::new(), ta, tb, &mut a, &mut b)
        .await;
    let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!((n, paths), (0, vec![MERGED_BYTES_PATH]), "{entries:?}");
    let d = compare_answers_with(&mut a, &mut b, u64::MAX, 10_000, &[], false);
    assert!(!d.is_empty());
}

/// An in-memory `/v1/txs` compare with a side over 8 MiB waits for the
/// process-wide permit: while another large compare holds it, this one does not finish; a
/// small one does. Released, the large one finishes. The two positive checks
/// are bounded at 60 s (another test's large compare may take the permit first); the
/// negative check keeps `wait`, since the permit is held through it.
#[tokio::test]
async fn c5b_the_semaphore_serialises_large_v1txs_answers() {
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    // About 9 MiB a side: over the 8 MiB mark, under the 32 MiB cap (in memory).
    let large = serde_json::to_vec(&v1_rows(60, 160_000)).unwrap();
    assert!(large.len() > super::V1TXS_LARGE_BYTES && large.len() < 16 << 20);
    let ctx = v1_setup(large.clone(), large, dir.path()).await;
    let small_dir = tempfile::tempdir().unwrap();
    let small = serde_json::to_vec(&v1_rows(10, 10)).unwrap();
    let small_ctx = v1_setup(small.clone(), small, small_dir.path()).await;
    // The time a large compare takes unhindered (under the permit, released at once).
    let t0 = Instant::now();
    let o = v1_compare(&ctx, "/v1/txs/k:big/coin/60").await;
    assert_eq!(o.class, "allowlisted", "{:?}", o.record.map(|r| r.diff));
    let wait = (t0.elapsed() * 3).max(Duration::from_secs(2));
    // Another large compare holds the permit.
    let held = super::V1TXS_LARGE.acquire().await.unwrap();
    let blocked = tokio::time::timeout(wait, v1_compare(&ctx, "/v1/txs/k:big/coin/60")).await;
    assert!(blocked.is_err(), "a large compare ran beside another");
    let positive = Duration::from_secs(60);
    let o = tokio::time::timeout(positive, v1_compare(&small_ctx, "/v1/txs/k:big/coin/10")).await;
    assert!(o.is_ok(), "a small compare waited for the permit");
    drop(held);
    let o = tokio::time::timeout(positive, v1_compare(&ctx, "/v1/txs/k:big/coin/60")).await;
    assert!(
        o.is_ok(),
        "the large compare did not finish once the permit was free"
    );
}

// ---------------------------------------------------------------------------------------------
// The oracle-lag window's floor and cut

/// When ours holds its limit, a row only kda-txs lists at
/// or below ours' lowest height is ours' limit, not evidence, and goes with the window: the
/// oracle one block behind and tie order at ours' lowest height stay explained. The cut is
/// taken from both sides' lowest heights before the window drops rows, so kda-txs's rows
/// below the window, under ours' page, go too. Ours not full stays a diff.
#[tokio::test]
async fn c6_the_lag_window_floor_is_ours_lowest_height_at_its_limit() {
    // Heights 7_000_000 down to 6_999_985.
    let rows = v1_rows(16, 10);
    let at_9 = |rk: &str| {
        let mut r = rows[9].clone();
        r["requestKey"] = json!(rk);
        r
    };
    // Every row in the window, rows down to 6_999_995 near A's tip.
    let all_in = 7_000_000;
    // The window above 6_999_988: ours' page (down to 6_999_991) lies wholly inside it.
    let below = 6_999_988 + super::ORACLE_HORIZON;
    // (name, ours, kda-txs, A's tip, class).
    type Case = (&'static str, Vec<Value>, Vec<Value>, u64, &'static str);
    let cases: [Case; 5] = [
        (
            "kda-txs one block behind",
            rows[..10].to_vec(),
            rows[1..11].to_vec(),
            all_in,
            "allowlisted",
        ),
        (
            "tie order at ours' lowest height",
            [&rows[..9], &[at_9("rkX")]].concat(),
            [&rows[..9], &[at_9("rkY")]].concat(),
            all_in,
            "allowlisted",
        ),
        (
            "ours not full, short by one",
            rows[..9].to_vec(),
            rows[1..11].to_vec(),
            all_in,
            "diff",
        ),
        (
            "kda-txs reaches below the window",
            rows[..10].to_vec(),
            rows[5..15].to_vec(),
            below,
            "allowlisted",
        ),
        (
            "kda-txs reaches below the window, ours not full",
            rows[..9].to_vec(),
            rows[5..15].to_vec(),
            below,
            "diff",
        ),
    ];
    for (name, a, b, tip, class) in cases {
        let dir = tempfile::tempdir().unwrap();
        let ctx = v1_setup_node(
            serde_json::to_vec(&a).unwrap(),
            serde_json::to_vec(&b).unwrap(),
            dir.path(),
            NodeMock::default(),
        )
        .await;
        ctx.tips.set_a_tip(tip);
        let o = v1_compare(&ctx, "/v1/txs/k:big/coin/10").await;
        assert_eq!(
            o.class,
            class,
            "{name}: {:?}",
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

/// `/txs/events` carries no limit, so neither side is cut
/// at its lowest height: ours lacking the lowest row of an otherwise equal answer is a diff,
/// with rows in the oracle-lag window or not.
#[tokio::test]
async fn c6_an_unknown_limit_is_not_full_in_the_lag_cut() {
    let rows = v1_rows(11, 10);
    let path = "/txs/events?modulename=coin&name=TRANSFER&minheight=6999900&maxheight=7000100";
    // 5 of 11 rows in the window (above 6_999_995), or none.
    for tip in [
        6_999_995 + super::ORACLE_HORIZON,
        7_000_000 + 2 * super::ORACLE_HORIZON,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let ctx = bytes_pair_setup(
            serde_json::to_vec(&rows[..10]).unwrap(),
            serde_json::to_vec(&rows).unwrap(),
            dir.path(),
            NodeMock::default(),
            "chainweb_data",
        )
        .await;
        ctx.tips.set_a_tip(tip);
        let o = v1_compare(&ctx, path).await;
        assert_eq!(
            o.class,
            "diff",
            "tip {tip}: {:?}",
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The first-page fault is ours only

/// A GraphQL server answering every request with HTTP 400 and a JSON `errors` body.
async fn gql_400_server() -> String {
    use axum::http::StatusCode;
    let app = Router::new().route(
        "/graphql",
        post(|| async {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"errors": [{"message": "invalid"}]})),
            )
                .into_response()
        }),
    );
    format!("{}graphql", serve(app).await)
}

/// The oracle's first page keeps the plain parse, so its
/// HTTP 400 JSON answer against ours' 200 is compared (a diff), not a `b-error`.
#[tokio::test]
async fn c6_an_oracle_first_page_client_error_is_compared() {
    let dir = tempfile::tempdir().unwrap();
    let au = ours_fn_server(|_: &Value| {
        json!({"data": {"transfers": {"totalCount": 0,
            "pageInfo": {"hasNextPage": false, "endCursor": null}, "edges": []}}})
    })
    .await;
    let bu = gql_400_server().await;
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let op = h7_op("transfers");
    let vars = h7_vars(&[("accountName", json!("k:x")), ("first", json!(1))]);
    let o = ctx
        .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
        .await;
    assert_eq!(o.class, "diff", "{o:?}");
}

/// Ours' first-page fault (here HTTP 400 JSON) is the
/// `/~graphql-first-page-fault` diff in the NOT_SUPPORTED lane and in a node lane, not an
/// `a-error`.
#[tokio::test]
async fn c6_ours_first_page_fault_is_a_diff_in_the_node_lanes() {
    let dir = tempfile::tempdir().unwrap();
    let au = gql_400_server().await;
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &au).await;
    let ta = &ctx.targets["a"];
    let fault = |o: &super::Outcome, lane: &str| {
        assert_eq!(o.class, "diff", "{lane}: {o:?}");
        let rec = o.record.as_ref().unwrap();
        assert!(
            rec.diff
                .iter()
                .any(|e| e.path == crate::graphql::FIRST_PAGE_FAULT_PATH),
            "{lane}: {rec:?}"
        );
    };
    let ns = crate::graphql::parse_op(
        "p",
        "query($q: [String!]!) { pactQuery(pactQuery: $q) { chainId } }",
        true,
    )
    .unwrap();
    let o = ctx
        .gql_not_supported(ta, &ns, &h7_vars(&[("q", json!(["(+ 1 2)"]))]))
        .await;
    fault(&o, "not-supported");
    let nb = crate::graphql::parse_op(
        "NodeBalance",
        "# kdx: node-balance\nquery NodeBalance($accountName: String!) { fungibleAccount(accountName: $accountName) { chainAccounts { chainId balance } } }",
        false,
    )
    .unwrap();
    let sample = crate::graphql::Sample {
        chain: 0,
        height: 100,
        block_hash: "b".into(),
        request_key: "rk".into(),
        accounts: vec!["k:x".into()],
        header: json!({}),
        meta: json!({}),
        signers: json!([]),
    };
    let o = ctx
        .gql_node_balance(ta, &nb, &h7_vars(&[("accountName", json!("k:x"))]), &sample)
        .await;
    fault(&o, "node-balance");
}

// ---------------------------------------------------------------------------------------------
// A null leaf is not an unselected field

/// An ours-only event row whose `parameters` is null is not
/// excused (the checks read a null as "not selected"): it stays a diff. The same row with
/// the node's parameters is explained.
#[tokio::test]
async fn c6_an_ours_only_event_with_null_parameters_stays_a_diff() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let xfer = json!([{"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", 1.5]}]);
    // Request keys and block as 32-byte hashes: the events are read from the block payload.
    let (k1, k5, blk) = (fullrow::key("e1"), fullrow::key("e5"), fullrow::key("B100"));
    for rk in [&k1, &k5] {
        let (k, v) = h7_poll(rk, &blk, 100, xfer.clone());
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": blk, "height": 100, "chainId": 0})],
    );
    fullrow::commit_polls(&mut node, &HashMap::new(), json!([]));
    let ctx = gql_ctx(node, dir.path()).await;
    let ev = |rk: &str, params: Value| {
        json!({"cursor": "c", "node": {"name": "TRANSFER", "qualifiedName": "coin.TRANSFER",
            "orderIndex": 0, "parameters": params, "chainId": "0",
            "block": {"hash": blk, "height": 100}, "requestKey": rk}})
    };
    let e1 = ev(&k1, json!(r#"["s","r",1.5]"#));
    for (e5, explained) in [
        (ev(&k5, json!(r#"["s","r",1.5]"#)), true),
        (ev(&k5, Value::Null), false),
    ] {
        let mut a = h7_page("events", false, vec![e1.clone(), e5.clone()]);
        let mut b = h7_page("events", false, vec![e1.clone()]);
        let (d, _) = ctx
            .gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        assert_eq!(only_hits(&d) && !d.is_empty(), explained, "{e5}: {d:?}");
    }
    // Under a tx's `result` and `cmd` a null is compared as a value, so it is no refusal.
    use crate::graphql_window::{unchecked_field, Kind};
    let tx = json!({"result": {"continuation": null}, "cmd": {"payload": {"data": null,
        "code": "(+ 1 2)"}}});
    assert_eq!(unchecked_field(Some(Kind::Tx), &tx), None);
    let ev = json!({"name": "TRANSFER", "parameters": null});
    assert_eq!(
        unchecked_field(Some(Kind::Event), &ev).as_deref(),
        Some("parameters")
    );
}

// ---------------------------------------------------------------------------------------------
// The lag-window floor is for the single-page route only

/// A server answering `rows` in pages of `size`: no `next` is page 0, `next=n` is page n. Each
/// page with a successor sets `Chainweb-Next`; with `pending` the last page sets one too, as
/// chainweb-data does when more rows exist than the pages followed.
async fn paged_server(rows: Vec<Value>, size: usize, pending: bool) -> String {
    let pages: Vec<Vec<Value>> = rows.chunks(size).map(<[Value]>::to_vec).collect();
    let app = Router::new().fallback(move |uri: Uri| {
        let pages = pages.clone();
        async move {
            let n: usize = uri
                .query()
                .and_then(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .find(|(k, _)| k == "next")
                        .and_then(|(_, v)| v.parse().ok())
                })
                .unwrap_or(0);
            let body = serde_json::to_vec(pages.get(n).unwrap_or(&Vec::new())).unwrap();
            let mut r = ([("content-type", "application/json")], body).into_response();
            if n + 1 < pages.len() || pending {
                r.headers_mut()
                    .insert("chainweb-next", (n + 1).to_string().parse().unwrap());
            }
            r
        }
    });
    serve(app).await
}

/// One `/txs/events` compare of paged answers (`chainweb_data` oracle, three pages followed),
/// A's tip 7_000_000 so every row lies in the lag window.
async fn paged_compare(
    (a, a_size, a_pending): (Vec<Value>, usize, bool),
    (b, b_size, b_pending): (Vec<Value>, usize, bool),
    limit: Option<usize>,
) -> (String, String) {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let au = paged_server(a, a_size, a_pending).await;
    let bu = paged_server(b, b_size, b_pending).await;
    let ctx = urls_pair_setup(&nu, &au, &bu, dir.path(), "chainweb_data", 3).await;
    ctx.tips.set_a_tip(7_000_000);
    let lim = limit.map_or(String::new(), |l| format!("&limit={l}"));
    let path = format!(
        "/txs/events?modulename=coin&name=TRANSFER&minheight=6999900&maxheight=7000100{lim}"
    );
    let o = v1_compare(&ctx, &path).await;
    let note = format!("{:?}", o.record.map(|r| (r.note, r.diff)));
    (o.class.to_string(), note)
}

/// Case: ours answers 8 rows on one page and says it is complete; the oracle is cut after four
/// pages of three. Ours lacks the 3 rows at 6_999_992 to 6_999_990: a diff, not lag.
#[tokio::test]
async fn c7_a_page_cut_does_not_explain_rows_ours_lacks() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..8].to_vec(), 8, false),
        (rows[..12].to_vec(), 3, true),
        None,
    )
    .await;
    assert_eq!(class, "diff", "{note}");
}

/// Case: `&limit=3`, both complete over merged pages (ours 8 rows in 3 pages, the oracle 11 in
/// 4). Ours lacks the lowest 3 rows: a diff, not ours' limit edge.
#[tokio::test]
async fn c7_a_known_limit_over_merged_pages_does_not_floor_the_window() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..8].to_vec(), 3, false),
        (rows[..11].to_vec(), 3, false),
        Some(3),
    )
    .await;
    assert_eq!(class, "diff", "{note}");
}

/// Case: the oracle one block behind (it lacks the newest row), both cut after four pages.
#[tokio::test]
async fn c7_oracle_one_block_behind_both_truncated_is_allowlisted() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..12].to_vec(), 3, true),
        (rows[1..13].to_vec(), 3, true),
        None,
    )
    .await;
    assert_eq!(class, "allowlisted", "{note}");
}

/// Case: the oracle one block behind, both complete at `limit=3`.
#[tokio::test]
async fn c7_oracle_one_block_behind_both_complete_is_allowlisted() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..11].to_vec(), 3, false),
        (rows[1..11].to_vec(), 3, false),
        Some(3),
    )
    .await;
    assert_eq!(class, "allowlisted", "{note}");
}

/// Case: ours cut after four pages, the oracle complete.
#[tokio::test]
async fn c7_ours_truncated_oracle_complete_is_allowlisted() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..12].to_vec(), 3, true),
        (rows[..11].to_vec(), 3, false),
        None,
    )
    .await;
    assert_eq!(class, "allowlisted", "{note}");
}

/// Case: equal answers, both cut after four pages (the page cut alone is allowlisted).
#[tokio::test]
async fn c7_equal_page_cut_answers_are_allowlisted() {
    let rows = v1_rows(16, 10);
    let (class, note) = paged_compare(
        (rows[..12].to_vec(), 3, true),
        (rows[..12].to_vec(), 3, true),
        None,
    )
    .await;
    assert_eq!(class, "allowlisted", "{note}");
}

// ---------------------------------------------------------------------------------------------
// 5E regression through the merged lag block: `clamp_lists` and its unit test are
// gone; these two cases keep what it covered.

/// One `/v1/txs`-shaped row at height `h`; the same height gives the same row on both sides.
fn row_at(h: u64) -> Value {
    json!({"requestKey": format!("rk{h}"), "chain": h % 20, "height": h,
        "blockHash": format!("b{h}"), "amount": 1.5, "code": "x", "events": [], "gasLimit": 600})
}

/// A kda-indexer replica: `/txs/recent` shows one row at its `tip`, every other path `rows`.
async fn replica_server(tip: u64, rows: Vec<Value>) -> String {
    let app = Router::new().fallback(move |uri: Uri| {
        let body = if uri.path() == "/txs/recent" {
            json!([row_at(tip)])
        } else {
            Value::Array(rows.clone())
        };
        async move { Json(body) }
    });
    serve(app).await
}

/// 5E (ac2013f's case), `/v1/txs/.../5` on a replica pair, tips 7_000_030 and 7_000_000 (clamp
/// 6_999_995). One side's full page, 7_000_030 down to 6_999_998, lies wholly above the clamp,
/// the other side's reaches below it. Both held their limit, so nothing below the first page's
/// lowest row is comparable: no diff (before ac2013f the lower rows were reported as missing
/// on the first side). Both orientations: ours as the page above the clamp, and as the one below.
#[tokio::test]
async fn r74_v1_txs_a_full_page_wholly_above_the_clamp_bounds_the_other_side() {
    const B: u64 = 6_999_900;
    let above: Vec<Value> = [130, 128, 126, 100, 98].map(|x| row_at(B + x)).to_vec();
    let below: Vec<Value> = [100, 98, 90, 88, 86].map(|x| row_at(B + x)).to_vec();
    for (ours_above, ours, oracle) in [
        (false, below.clone(), above.clone()),
        (true, above.clone(), below.clone()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(NodeMock::default()).await;
        let (ta, tb) = if ours_above {
            (B + 130, B + 100)
        } else {
            (B + 100, B + 130)
        };
        let (au, bu) = (
            replica_server(ta, ours).await,
            replica_server(tb, oracle).await,
        );
        let ctx = urls_pair_setup(&nu, &au, &bu, dir.path(), "kda_indexer_compat", 0).await;
        let o = v1_compare(&ctx, "/v1/txs/k:big/coin/5").await;
        assert!(
            o.class != "diff" && o.class != "a-error",
            "ours above: {ours_above}: {} {:?}",
            o.class,
            o.record.map(|r| (r.note, r.diff))
        );
    }
}

/// 5E on a paginated route: `/txs/account`, the oracle cut after four pages of three rows
/// (7_000_000 down to 6_999_989) with every page above the clamp (6_999_985), and ours one
/// complete page that reaches below the oracle's last page. Ours' rows below it are not
/// diffs: the page cut covers them, and the rows above the clamp are dropped on both sides.
#[tokio::test]
async fn r74_account_oracle_cut_with_every_page_above_the_clamp_is_no_diff() {
    let rows = v1_rows(20, 10);
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let au = paged_server(rows.clone(), 20, false).await;
    let bu = paged_server(rows[..12].to_vec(), 3, true).await;
    let ctx = urls_pair_setup(&nu, &au, &bu, dir.path(), "chainweb_data", 3).await;
    ctx.tips.set_a_tip(6_999_985 + super::ORACLE_HORIZON);
    let o = v1_compare(&ctx, "/txs/account/k:big?token=coin").await;
    assert!(
        o.class != "diff" && o.class != "a-error",
        "{} {:?}",
        o.class,
        o.record.map(|r| (r.note, r.diff))
    );
}

// ---------------------------------------------------------------------------------------------
// A live run's identity and structure classes

/// A 43-character coinbase key (a parent block hash) from a short tag.
fn d1_key(tag: &str) -> String {
    format!("{tag:_<43}")
}

/// A node holding block `B<h>` at height `h` on chain 0 whose parent is `parent` and whose
/// coinbase (key `cb_key`) pays `miner` 1.5.
fn d1_coinbase_node(h: u64, parent: &str, cb_key: &str) -> NodeMock {
    let mut node = NodeMock::default();
    node.headers.insert(
        (0, h),
        vec![json!({"hash": format!("B{h}"), "height": h, "chainId": 0,
            "parent": parent, "payloadHash": format!("P{h}")})],
    );
    let cb = json!({"reqKey": cb_key, "events": [{"name": "TRANSFER",
        "module": {"name": "coin"}, "params": ["", "miner", 1.5]}]})
    .to_string();
    node.payloads.insert(
        format!("P{h}"),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    node
}

/// The node's coinbase key in its two eras: 60 characters of base64url over the
/// JSON-quoted parent hash, or 58 characters of base64 over the bare parent hash.
fn c86_node_key(parent: &str, era60: bool) -> String {
    if era60 {
        kdx_types::hash::b64url_encode(format!("\"{parent}\"").as_bytes())
    } else {
        crate::graphql::base64_std(parent.as_bytes())
            .trim_end_matches('=')
            .to_string()
    }
}

/// A row whose key is not a 43-character hash is a coinbase row, paired by its
/// place and settled on the coinbase path only (the canonical header at its height and the
/// payload's coinbase output reqKey), never `/poll`. Ours' key must be the node's byte for
/// byte, in either era; the oracle's is excused only as that header's bare parent hash or as
/// base64 of its own hash (`/~graphql-coinbase-oracle-key-form`). An oracle key that decodes
/// to another hash, or ours differing from the node, stays a diff.
#[tokio::test]
async fn e1_c_coinbase_keys_in_both_node_eras_and_both_oracle_forms() {
    let dir = tempfile::tempdir().unwrap();
    let parent = d1_key("Y_oq3-w1");
    let row = |rk: &str| h7_xrow(rk, 100, json!(1.5), Some(("", "miner")));
    let run = |node: NodeMock, a: Vec<Value>, b: Vec<Value>| {
        let dir = dir.path().to_path_buf();
        async move {
            let calls = node.calls.clone();
            let ctx = gql_ctx(node, &dir).await;
            let mut a = h7_page("transfers", false, a);
            let mut b = h7_page("transfers", false, b);
            let out = ctx
                .gql_settle(
                    &ctx.targets["a"],
                    &serde_json::Map::new(),
                    &mut a,
                    &mut b,
                    7_000_000,
                    false,
                )
                .await;
            let polls = calls
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c.contains("poll"))
                .count();
            (out, polls)
        }
    };
    let form = |d: &[crate::report::DiffEntry]| {
        d.iter()
            .any(|e| e.path == crate::graphql_window::COINBASE_FORM_PATH)
    };
    // The oracle's base64 of the block's own hash.
    let hash = d1_key("B100_own");
    let own = crate::graphql::base64_std(hash.as_bytes())
        .trim_end_matches('=')
        .to_string();
    let node = |k: &str| {
        let mut n = d1_coinbase_node(100, &parent, k);
        n.headers.get_mut(&(0, 100)).unwrap()[0]["hash"] = json!(hash);
        n
    };
    for era60 in [true, false] {
        let k = c86_node_key(&parent, era60);
        assert_eq!(k.len(), if era60 { 60 } else { 58 });
        for oracle in [parent.clone(), own.clone()] {
            let ((d, note), polls) = run(node(&k), vec![row(&k)], vec![row(&oracle)]).await;
            assert!(
                only_hits(&d) && form(&d),
                "era60 {era60} oracle {oracle}: {d:?} {note:?}"
            );
            assert_eq!(polls, 0, "a coinbase row is never polled");
        }
    }
    let k = c86_node_key(&parent, true);
    // An oracle key that decodes to another hash than the header's own: a diff.
    let other = crate::graphql::base64_std(d1_key("Z_other").as_bytes())
        .trim_end_matches('=')
        .to_string();
    let ((d, _), polls) = run(node(&k), vec![row(&k)], vec![row(&other)]).await;
    assert!(!only_hits(&d) && !form(&d), "{d:?}");
    assert_eq!(polls, 0);
    // A bare hash that is not the header's parent: a diff.
    let ((d, _), _) = run(node(&k), vec![row(&k)], vec![row(&d1_key("Z_other"))]).await;
    assert!(!only_hits(&d) && !form(&d), "{d:?}");
    // Ours' key in the other era's encoding than the node's: a diff, though the oracle's
    // bare parent hash is that header's.
    let ((d, _), _) = run(
        node(&k),
        vec![row(&c86_node_key(&parent, false))],
        vec![row(&parent)],
    )
    .await;
    assert!(!only_hits(&d) && !form(&d), "{d:?}");
}

/// Runs the window referee and the diff on one pair of `transfers` pages (no variables).
async fn d1_settle(
    ctx: &Ctx,
    a: Vec<Value>,
    b: Vec<Value>,
    cut: (bool, bool),
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let mut a = h7_page("transfers", cut.0, a);
    let mut b = h7_page("transfers", cut.1, b);
    ctx.gql_settle(
        &ctx.targets["a"],
        &serde_json::Map::new(),
        &mut a,
        &mut b,
        7_000_000,
        false,
    )
    .await
}

/// An ours-only transfer row's `crossChainTransfer` is checked against the node:
/// null iff the node's transaction has no TRANSFER_XCHAIN for that transfer, else the target
/// chain and receiver of that event. A TRANSFER_XCHAIN row with a null `crossChainTransfer`,
/// or one that names another chain, stays a diff.
#[tokio::test]
async fn d1_a_cross_chain_transfer_is_checked_against_the_nodes_xchain_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["x0", "x1"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let ev = |name: &str, p: Value| json!({"name": name, "module": {"name": "coin"}, "params": p});
    let (k, v) = h7_poll(
        "x2",
        "B100",
        100,
        json!([
            ev("TRANSFER", json!(["s", "", 1.5])),
            ev("TRANSFER_XCHAIN", json!(["s", "r", 1.5, "1"]))
        ]),
    );
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let row = |rk: &str, to: &str, x: Value| {
        let mut e = h7_xrow(rk, 100, json!(1.5), Some(("s", to)));
        e["node"]["crossChainTransfer"] = x;
        e
    };
    let x0 = row("x0", "r", Value::Null);
    let settle = |ours: Value| {
        d1_settle(
            &ctx,
            vec![x0.clone(), ours],
            vec![x0.clone()],
            (false, false),
        )
    };
    // No TRANSFER_XCHAIN in the node's transaction: ours' null is the node's.
    let (d, note) = settle(row("x1", "r", Value::Null)).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // The transfer's TRANSFER_XCHAIN to chain 1 and r: ours names both.
    let xc = json!({"__typename": "Transfer", "chainId": "1", "receiverAccount": "r"});
    let (d, note) = settle(row("x2", "", xc)).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // A TRANSFER_XCHAIN row with crossChainTransfer null: a diff.
    let (d, note) = settle(row("x2", "", Value::Null)).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("crossChainTransfer"));
    // Another target chain: a diff.
    let xc = json!({"chainId": "2", "receiverAccount": "r"});
    let (d, _) = settle(row("x2", "", xc)).await;
    assert!(!only_hits(&d), "{d:?}");
    // A link where the node's transaction has none: a diff.
    let xc = json!({"chainId": "1", "receiverAccount": "r"});
    let (d, _) = settle(row("x1", "r", xc)).await;
    assert!(!only_hits(&d), "{d:?}");
}

/// An ours-only tx row's `result.block.canonical` is accepted when it equals
/// the window referee's own verdict: the node places the row in the block that is the canonical one
/// at its height on the cut's branch. `false` against that verdict, or `true` for a block the cut's
/// branch does not hold at the height, stays a diff.
#[tokio::test]
async fn d1_b_result_block_canonical_is_h7s_own_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let tx = |rk: &str, canonical: Value| {
        let id = crate::graphql::base64_std(format!("Transaction:[\"B100\",\"{rk}\"]").as_bytes());
        json!({"cursor": "c", "node": {"id": id, "hash": rk, "result": {"height": 100,
            "block": {"hash": "B100", "chainId": 0, "height": 100, "canonical": canonical}}}})
    };
    let node = |branch: Option<&str>| {
        let mut n = NodeMock::default();
        for rk in ["t0", "t1"] {
            let (k, v) = h7_poll(rk, "B100", 100, json!([]));
            n.polls.insert(k, v);
        }
        n.headers.insert(
            (0, 100),
            vec![json!({"hash": "B100", "height": 100, "chainId": 0, "payloadHash": "P100"})],
        );
        if let Some(b) = branch {
            n.branch.insert(
                (0, 100),
                json!({"hash": b, "height": 100, "chainId": 0, "payloadHash": "PX"}),
            );
        }
        n
    };
    let run = |n: NodeMock, ours: Value| {
        let dir = dir.path().to_path_buf();
        async move {
            let ctx = gql_ctx(n, &dir).await;
            let t0 = tx("t0", json!(true));
            let mut a = h7_page("transactions", false, vec![t0.clone(), ours]);
            let mut b = h7_page("transactions", false, vec![t0]);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = run(node(None), tx("t1", json!(true))).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // Ours says false where the node places the row on the cut's branch: a diff.
    let (d, note) = run(node(None), tx("t1", json!(false))).await;
    assert!(!only_hits(&d), "{d:?}");
    assert!(note.unwrap_or_default().contains("canonical"));
    // The cut's branch holds another block at 100: ours' true is not the window referee's verdict.
    let (d, _) = run(node(Some("X100")), tx("t1", json!(true))).await;
    assert!(!only_hits(&d), "{d:?}");
}

/// [`gql_ctx`] with the oracle-pair field rule `transfers.amount = oracle_f64_rounded`.
async fn d1_ctx_f64(node: NodeMock, out: &std::path::Path) -> Ctx {
    let nu = node_server(node).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
field_rules = [{{ field = "transfers.amount", rule = "oracle_f64_rounded" }}]
[targets.a]
url = "http://127.0.0.1:9/graphql"
kind = "kda_indexer_graphql"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 7000000
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// Rows without an index match as a multiset after the ruled field matchers
/// (here `oracle_f64_rounded`): ours' exact amount pairs with the oracle's f64-rounded one
/// (live records #136, #348). The node-confirmed duplicate excuse applies to rows without an index:
/// the oracle lists a transfer twice that the node's transaction and ours hold once (#84).
/// An amount that is not the f64 rounding, and an oracle copy the node also holds, stay diffs.
#[tokio::test]
async fn d1_d_multiset_identity_runs_the_ruled_matchers_and_the_duplicate_excuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let exact = "65913.172664045997";
    let (k, v) = h7_xfer_poll("f", "B100", 100, "s", "r", json!({ "decimal": exact }));
    node.polls.insert(k, v);
    let (k, v) = h7_xfer_poll("u", "B100", 100, "s", "r", json!(1.0));
    node.polls.insert(k, v);
    let ev = json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", 2.0]});
    let (k, v) = h7_poll("w", "B100", 100, json!([ev.clone(), ev]));
    node.polls.insert(k, v);
    let ctx = d1_ctx_f64(node, dir.path()).await;
    let x = |rk: &str, a: &str| h7_xrow(rk, 100, json!(a), Some(("s", "r")));
    // The oracle's amount is ours' as an f64.
    let (d, note) = d1_settle(
        &ctx,
        vec![x("f", exact)],
        vec![x("f", "65913.172664046")],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // The oracle lists u twice; the node's transaction and ours hold it once.
    let (d, note) = d1_settle(
        &ctx,
        vec![x("u", "1.0")],
        vec![x("u", "1.0"), x("u", "1.0")],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("duplicate"), "{d:?}");
    // Not the f64 rounding of ours (rows selecting the amount alone, so E does not apply).
    let y = |a: &str| h7_xrow("f", 100, json!(a), None);
    let (d, _) = d1_settle(&ctx, vec![y(exact)], vec![y("65913.17")], (false, false)).await;
    assert!(!only_hits(&d), "{d:?}");
    // The node holds w twice, ours once: the oracle's second copy is a row ours lacks.
    let (d, _) = d1_settle(
        &ctx,
        vec![x("w", "2.0")],
        vec![x("w", "2.0"), x("w", "2.0")],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// Transfer rows that select a `requestKey` but no `orderIndex`, block or
/// transfer field (Transfers-8c8a0f56) get their identity by request-key multiset under the
/// `transfers` root, so the window referee runs; a row ours lacks stays a diff. When `prepare`
/// fails, the record always says why the window referee was not applied.
#[tokio::test]
async fn d1_f_key_only_transfer_rows_get_a_request_key_identity_and_a_note() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("u", 101), ("v", 100), ("w", 100)] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let r = |rk: &str| json!({"cursor": "c", "node": {"chainId": "0", "requestKey": rk}});
    // Paired by request key; ours' v is a node-confirmed oracle gap.
    let (d, note) = d1_settle(&ctx, vec![r("u"), r("v")], vec![r("u")], (false, false)).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_window::WINDOW_PATH),
        "{d:?}"
    );
    // An oracle row the node holds inside our complete list: a diff.
    let (d, _) = d1_settle(
        &ctx,
        vec![r("u"), r("v")],
        vec![r("v"), r("w"), r("u")],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // A row whose identity cannot be decided: the window referee says so.
    let bare = json!({"cursor": "c", "node": {"amountText": "1"}});
    let (_, note) = d1_settle(&ctx, vec![bare, r("u")], vec![r("u")], (false, false)).await;
    assert!(note.unwrap_or_default().starts_with("H7 not applied"));
}

/// A nested list whose rows select no key (BlocksByHeight's
/// `transactions { cmd { meta { gasPrice } } }`, here with each row's `creationTime` so the
/// tie sort leaves the order alone) compares as a multiset of the selected values
/// per parent, only when both sides' lists are complete with equal `totalCount`; otherwise it
/// is `/~graphql-h6-unfinished` with why. A value one side lacks stays a diff.
#[test]
fn d1_g_unkeyed_nested_lists_compare_as_multisets_only_when_complete() {
    use crate::graphql::{compare_answers_with, Answer};
    let page = |total: u64, prices: &[&str]| {
        let edges: Vec<Value> = prices
            .iter()
            .map(|p| {
                // Each row its own creationTime, so the tie sort does not order them.
                let ct = format!("2026-01-01T00:00:0{}Z", &p[..1]);
                json!({"node": {"cmd": {"meta": {"creationTime": ct, "gasPrice": p}}}})
            })
            .collect();
        Answer {
            body: json!({"data": {"completedBlockHeights": {"pageInfo": {"hasNextPage": false},
                "edges": [{"node": {"hash": "B1", "height": 1, "chainId": 0,
                    "transactions": {"totalCount": total, "edges": edges}}}]}}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    };
    let run = |a: Answer, b: Answer| {
        let (mut a, mut b) = (a, b);
        compare_answers_with(&mut a, &mut b, u64::MAX, 10_000, &[], false)
    };
    let unfinished = |d: &[crate::report::DiffEntry]| {
        d.iter()
            .any(|e| e.path == crate::graphql_scope::UNFINISHED_PATH)
    };
    // Complete on both sides, equal totalCount, another order: explained.
    let d = run(page(2, &["1e-8", "2e-8"]), page(2, &["2e-8", "1e-8"]));
    assert!(only_hits(&d) && !d.is_empty(), "{d:?}");
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_scope::NESTED_MULTISET_PATH),
        "{d:?}"
    );
    // A value the oracle's block lacks: a diff.
    let d = run(page(2, &["1e-8", "2e-8"]), page(2, &["2e-8", "3e-8"]));
    assert!(!only_hits(&d), "{d:?}");
    // Cut on both sides (totalCount above the rows): unfinished, with why.
    let d = run(page(3, &["1e-8", "2e-8"]), page(3, &["2e-8", "1e-8"]));
    assert!(unfinished(&d), "{d:?}");
    // Unequal totalCount: unfinished.
    let d = run(
        page(2, &["1e-8", "2e-8"]),
        page(3, &["2e-8", "1e-8", "3e-8"]),
    );
    assert!(unfinished(&d), "{d:?}");
}

/// And M. E: an oracle-only transfer row whose request key's canonical
/// transaction on the node holds no TRANSFER with its (sender, receiver, amount) is off the
/// node's chain (live record #23: another miner's gas row): explained as
/// `oracle-row-not-in-node-tx`. The node holding the transfer, or no canonical transaction for the
/// key, stays a diff. M: an oracle row whose block is not the node's for the key, at another
/// height, is an orphan by block; ours must place the row at the node's block.
#[tokio::test]
async fn d1_e_m_oracle_rows_off_the_nodes_tx_or_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, to) in [("x0", "r"), ("e", "r"), ("m", "r")] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", to, json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let x = |rk: &str, to: &str, amount: f64| h7_xrow(rk, 100, json!(amount), Some(("s", to)));
    let x0 = x("x0", "r", 1.0);
    // E: the oracle's gas row to another miner, which the node's transaction of e lacks.
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), x("e", "miner2", 0.0000323)],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(
        format!("{d:?}").contains("oracle-row-not-in-node-tx"),
        "{d:?}"
    );
    // The node holds e's transfer: a row ours lacks, a diff.
    let (d, _) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), x("e", "r", 1.0)],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // No canonical transaction for the key on the node: a diff.
    let (d, _) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), x("q", "miner2", 0.5)],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // M: the oracle places m in X90 at height 90; the node's block for m is B100.
    let at = |b: &str, h: u64| {
        let mut e = h7_xrow("m", h, json!(1.0), Some(("s", "r")));
        e["node"]["blockHash"] = json!(b);
        e
    };
    let (d, note) = d1_settle(
        &ctx,
        vec![at("B100", 100)],
        vec![at("X90", 90)],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("orphan"), "{d:?}");
    // Ours places m in X90 too: not the node's block, a diff.
    let (d, _) = d1_settle(
        &ctx,
        vec![x0.clone(), at("X90", 90)],
        vec![x0.clone()],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// Our own QTransactionsByPublicKey selects each row's block height, chain and
/// hash, so the window referee can place its rows (seen live: 6 records had only `id hash`).
#[test]
fn d1_h_transactions_by_public_key_selects_the_block_to_place_rows() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
    let text = std::fs::read_to_string(dir.join("QTransactionsByPublicKey.graphql")).unwrap();
    let op = crate::graphql::parse_op("QTransactionsByPublicKey", &text, false).unwrap();
    assert!(
        op.query.contains("block { hash height chainId }"),
        "{}",
        op.query
    );
    // A row of that shape is placed: height, chain and block.
    let e = json!({"node": {"id": "x", "hash": "rk", "result": {"height": 7,
        "block": {"hash": "B7", "height": 7, "chainId": 3}}}});
    let id = crate::graphql_window::row_id(&e);
    assert_eq!(
        (id.height, id.chain, id.block.as_deref()),
        (Some(7), Some(3), Some("B7"))
    );
}

// ---------------------------------------------------------------------------------------
// An earlier cleanup's harness part
// ---------------------------------------------------------------------------------------

/// (E's leak, the ~06:25Z ruling): E's node match runs the ruled amount
/// matchers first. Ours lacks a real node transfer and the oracle lists it with its
/// f64-rounded amount: the oracle row is the node's transfer, so it stays a diff.
#[tokio::test]
async fn d2_0_e_matches_an_f64_rounded_oracle_amount_before_calling_the_row_off_chain() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let exact = "65913.172664045997";
    for (rk, amount) in [
        ("x0", json!(1.0)),
        ("e", json!({ "decimal": exact })),
        ("en", serde_json::from_str::<Value>(exact).unwrap()),
    ] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", amount);
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let x0 = h7_xrow("x0", 100, json!(1.0), Some(("s", "r")));
    for rk in ["e", "en"] {
        // The oracle's f64-rounded amount of the node's real transfer; ours lacks the row.
        let rounded = h7_xrow(rk, 100, json!("65913.172664046"), Some(("s", "r")));
        let (d, note) = d1_settle(
            &ctx,
            vec![x0.clone()],
            vec![x0.clone(), rounded],
            (false, false),
        )
        .await;
        assert!(!only_hits(&d), "{rk}: {d:?} {note:?}");
        assert!(
            !format!("{d:?}").contains(crate::graphql_window::NOT_IN_NODE_TX),
            "{rk}: {d:?}"
        );
    }
    // Negative: an oracle amount that is no rounding of the node's (another value) is still
    // off the node's transaction.
    let wrong = h7_xrow("e", 100, json!("65913.1726"), Some(("s", "r")));
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), wrong],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
}

fn d2_answer(body: Value) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body,
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    }
}

fn d2_shipped() -> crate::allowlist::Allowlist {
    crate::allowlist::Allowlist::load(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml"),
    )
    .unwrap()
}

/// As leaves it: the operation's entry stays (no removals), but
/// `oracle_counts_heights` no longer takes ours' count without the walk, below ours or above;
/// a nested count is never the root's.
#[test]
fn d2_i_oracle_counts_heights_only_below_ours_on_transactions_9e58b95d() {
    use crate::config::{FieldRule, FieldRuleKind};
    use crate::graphql_norm::ORACLE_COUNTS_HEIGHTS_PATH;
    let rules = [FieldRule::new(
        "transactions.totalCount",
        FieldRuleKind::OracleCountsHeights,
    )];
    let conn = |n: u64| {
        json!({"data": {"transactions": {"totalCount": n, "edges": [],
            "pageInfo": {"hasNextPage": true}}}})
    };
    let cmp = |a: u64, b: u64| {
        crate::graphql::compare_answers_with(
            &mut d2_answer(conn(a)),
            &mut d2_answer(conn(b)),
            50,
            10_000,
            &rules,
            false,
        )
    };
    let al = d2_shipped();
    // The operation's name comes from its entry (no capture stem in the sources).
    let op = al
        .entries
        .iter()
        .find(|e| e.id == "graphql-r75-oracle-counts-heights")
        .and_then(|e| e.request_contains.clone())
        .unwrap();
    assert!(op.len() > "graphql:".len(), "{op}");
    // Removed I's "oracle below ours" condition: the count difference stays in
    // the diff, above or below ours, for the count walk to settle on the node.
    for (x, y) in [(4, 1), (4, 5)] {
        let d = cmp(x, y);
        assert!(
            d.iter().any(|e| e.path == "/data/transactions/totalCount"),
            "{d:?}"
        );
        assert!(d.iter().all(|e| e.path != ORACLE_COUNTS_HEIGHTS_PATH));
    }
    assert!(cmp(4, 4).is_empty());
    // A nested count is not the root's.
    let nested =
        |n: u64| json!({"data": {"block": {"transactions": {"totalCount": n, "edges": []}}}});
    let d = crate::graphql::compare_answers_with(
        &mut d2_answer(nested(4)),
        &mut d2_answer(nested(1)),
        50,
        10_000,
        &rules,
        false,
    );
    assert!(
        d.iter().all(|e| e.path != ORACLE_COUNTS_HEIGHTS_PATH),
        "{d:?}"
    );
    assert!(!d.is_empty());
}

/// A node with one block (BJ at height 60, payload PJ) holding the commands `cmds`.
fn d2_cmd_node(cmds: &[(&str, Value)]) -> NodeMock {
    use kdx_types::hash::b64url_encode;
    let mut node = NodeMock::default();
    let txs: Vec<Value> = cmds
        .iter()
        .map(|(rk, cmd)| {
            let w = json!({"hash": rk, "sigs": [], "cmd": cmd.to_string()}).to_string();
            json!([b64url_encode(w.as_bytes()), b64url_encode(b"{}")])
        })
        .collect();
    node.payloads
        .insert("PJ".into(), json!({ "transactions": txs }));
    node.headers.insert(
        (0, 60),
        vec![json!({"hash": "BJ", "height": 60, "payloadHash": "PJ"})],
    );
    for (rk, _) in cmds {
        let (k, v) = h7_poll(rk, "BJ", 60, json!([]));
        node.polls.insert(k, v);
    }
    node
}

/// `payload.rollback`, exec `payload.data` and `signers.address` are
/// explained only when ours equals the node's command (`cont.rollback`, `exec.data`, the
/// signer's `addr`). Each negative neighbour (ours not the node's) stays a diff.
#[tokio::test]
async fn d2_j_k_l_tx_fields_against_the_nodes_command() {
    use crate::graphql_window::{EXEC_PAYLOAD_DATA_PATH, ROLLBACK_PATH, SIGNER_ADDRESS_PATH};
    let dir = tempfile::tempdir().unwrap();
    let cont = |rb: bool| {
        json!({"payload": {"cont": {"pactId": "p", "step": 1, "rollback": rb, "data": {},
            "proof": null}}, "meta": {"chainId": "0"}, "signers": []})
    };
    let exec = |data: Value| {
        json!({"payload": {"exec": {"code": "(+ 1 2)", "data": data}},
            "meta": {"chainId": "0"},
            "signers": [{"pubKey": "pk1", "addr": "6a3a7c76"}, {"pubKey": "pk2"}]})
    };
    let node = d2_cmd_node(&[
        ("j1", cont(false)),
        ("k1", exec(Value::Null)),
        ("k2", exec(json!({"ks": ["a"]}))),
    ]);
    let ctx = gql_ctx(node, dir.path()).await;
    let tx = |rk: &str, payload: Value, signers: Value| {
        d2_answer(json!({"data": {"transaction": {"hash": rk,
            "cmd": {"meta": {"chainId": "0"}, "payload": payload, "signers": signers}}}}))
    };
    let vars = serde_json::Map::new();
    let settle = |mut a: crate::graphql::Answer, mut b: crate::graphql::Answer| {
        let (ctx, vars) = (&ctx, &vars);
        async move {
            ctx.gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    // J: ours false = the node's cont.rollback, the oracle's true.
    let rb = |x: bool| json!({"rollback": x});
    let d = settle(
        tx("j1", rb(false), json!([])),
        tx("j1", rb(true), json!([])),
    )
    .await;
    assert!(only_hits(&d) && has(&d, ROLLBACK_PATH), "{d:?}");
    // Ours true against the node's false: a diff.
    let d = settle(
        tx("j1", rb(true), json!([])),
        tx("j1", rb(false), json!([])),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // K: an exec payload, ours "null" = the node's exec.data null, the oracle's "{}".
    let data = |x: &str| json!({ "data": x });
    let d = settle(
        tx("k1", data("null"), json!([])),
        tx("k1", data("{}"), json!([])),
    )
    .await;
    assert!(only_hits(&d) && has(&d, EXEC_PAYLOAD_DATA_PATH), "{d:?}");
    // By value: ours' JSON text of the node's object.
    let d = settle(
        tx("k2", data(r#"{"ks":["a"]}"#), json!([])),
        tx("k2", data("{}"), json!([])),
    )
    .await;
    assert!(only_hits(&d), "{d:?}");
    // Ours "{}" where the node's exec.data is null: a diff.
    let d = settle(
        tx("k1", data("{}"), json!([])),
        tx("k1", data("null"), json!([])),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // L: ours' address = the node's signer addr, the oracle's null.
    let sg = |pk: &str, addr: Value| json!([{ "pubkey": pk, "address": addr }]);
    let d = settle(
        tx("k1", data("null"), sg("pk1", json!("6a3a7c76"))),
        tx("k1", data("null"), sg("pk1", Value::Null)),
    )
    .await;
    assert!(only_hits(&d) && has(&d, SIGNER_ADDRESS_PATH), "{d:?}");
    // Ours' address is not the node's addr: a diff.
    let d = settle(
        tx("k1", data("null"), sg("pk1", json!("ffff0000"))),
        tx("k1", data("null"), sg("pk1", Value::Null)),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
    // The node's signer at that index has another public key: a diff.
    let d = settle(
        tx("k1", data("null"), sg("pkX", json!("6a3a7c76"))),
        tx("k1", data("null"), sg("pkX", Value::Null)),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// The orderIndex check on a transfer list nested in a transaction (QTransactionByKey): the
/// oracle's rank among the node's TRANSFER events takes the node's event index, ours'
/// numbering. Ours with another index stays a diff.
#[tokio::test]
async fn d2_o_h8_applies_to_nested_transfer_lists() {
    use crate::graphql_window::NESTED_ORDER_INDEX_PATH as ORDER_INDEX_PATH;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let ev = json!([
        {"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "k:miner", 0.01]},
        {"name": "OTHER", "module": {"name": "coin"}, "params": []},
        {"name": "TRANSFER", "module": {"name": "coin"}, "params": ["s", "r", 1.0]}
    ]);
    let (k, v) = h7_poll("o1", "BO", 70, ev);
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let tx = |idx: Value| {
        d2_answer(json!({"data": {"transaction": {"hash": "o1",
            "cmd": {"meta": {"chainId": "0"}},
            "result": {"transfers": {"edges": [{"node": {"orderIndex": idx,
                "amount": 1.0, "senderAccount": "s", "receiverAccount": "r"}}]}}}}}))
    };
    let vars = serde_json::Map::new();
    let settle = |mut a: crate::graphql::Answer, mut b: crate::graphql::Answer| {
        let (ctx, vars) = (&ctx, &vars);
        async move {
            ctx.gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let d = settle(tx(json!(2)), tx(json!(1))).await;
    assert!(
        only_hits(&d) && d.iter().any(|e| e.path == ORDER_INDEX_PATH),
        "{d:?}"
    );
    // Ours 3: not the node's event index, a diff.
    let d = settle(tx(json!(3)), tx(json!(1))).await;
    assert!(!only_hits(&d), "{d:?}");
    // The oracle's 0 is the gas transfer's rank, not this content: a diff.
    let d = settle(tx(json!(2)), tx(json!(0))).await;
    assert!(!only_hits(&d), "{d:?}");
}

/// Ours lacks a chain row the oracle lists. The oracle's extra row leaves and
/// one marker stays, carrying the missing key; the rows both hold still compare. A row only
/// ours holds stays a plain diff.
#[test]
fn d2_q_missing_chain_rows_become_one_marker() {
    use crate::graphql_norm::MISSING_CHAIN_ROWS_PATH;
    let row = |c: &str, bal: &str| json!({"chainId": c, "balance": bal, "accountName": "k:a"});
    let acct = |rows: Vec<Value>| {
        d2_answer(
            json!({"data": {"fungibleAccount": {"accountName": "k:a", "chainAccounts": rows}}}),
        )
    };
    let cmp = |a: Vec<Value>, b: Vec<Value>| {
        crate::graphql::compare_answers_with(&mut acct(a), &mut acct(b), 50, 10_000, &[], false)
    };
    let d = cmp(
        vec![row("0", "1.5"), row("2", "3")],
        vec![row("0", "1.5"), row("1", "0"), row("2", "3")],
    );
    assert_eq!(d.len(), 1, "{d:?}");
    assert_eq!(d[0].path, MISSING_CHAIN_ROWS_PATH);
    assert!(
        d[0].b.as_ref().unwrap().to_string().contains("\"1\""),
        "{d:?}"
    );
    // A row both hold with another balance still shows.
    let d = cmp(
        vec![row("0", "1.5"), row("2", "4")],
        vec![row("0", "1.5"), row("1", "0"), row("2", "3")],
    );
    assert!(d.iter().any(|e| e.path.ends_with("/balance")), "{d:?}");
    // A row only ours holds: no marker.
    let d = cmp(vec![row("0", "1.5"), row("5", "1")], vec![row("0", "1.5")]);
    assert!(d.iter().all(|e| e.path != MISSING_CHAIN_ROWS_PATH), "{d:?}");
    assert!(!d.is_empty());
}

/// An allowlisted REST record is logged with its entry id (its
/// hit counted once, from the record), bodies cut to `ALLOWLISTED_BODY`.
#[tokio::test]
async fn d2_rest_allowlisted_records_are_logged_with_the_entry_id() {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let rows = |order: &[(&str, u64)]| {
        Value::Array(
            order
                .iter()
                .map(|(rk, h)| row(rk, 0, *h, &format!("B{h}")))
                .collect(),
        )
    };
    let ours = SideMock {
        search: rows(&[("x", 10), ("y", 10), ("w", 10), ("z", 9)]),
        ..SideMock::default()
    };
    let b = SideMock {
        search: rows(&[("w", 10), ("x", 10), ("y", 10), ("z", 9)]),
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, ours, b, dir.path()).await;
    let req = Request::new(
        "/txs/search?search=coin.transfer&limit=10".to_string(),
        Origin::Seed,
        None,
    );
    let o = ctx.process(&req).await.remove(0);
    assert_eq!(o.class, "allowlisted");
    let rec = o.record.as_ref().expect("an allowlisted record");
    assert_eq!(rec.allowlisted.as_deref(), Some("search-tie-order"));
    assert!(rec.a_body_trimmed.len() <= crate::run::ALLOWLISTED_BODY + 64);
    let s = ctx.summary.lock().unwrap();
    assert_eq!(s.allowlist_hits.get("search-tie-order"), Some(&1));
    drop(s);
    let log: String = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("diffs-"))
        .map(|e| std::fs::read_to_string(e.path()).unwrap())
        .collect();
    assert!(
        log.contains("\"class\":\"allowlisted\"") && log.contains("search-tie-order"),
        "{log}"
    );
}

// ---------------------------------------------------------------------------------------------
// A page cut inside one block, and the NodeBalance skew

/// A block of the node at (chain 0, `h`): its header (the only one at the height, so the
/// cut's branch holds it) and a payload whose transactions are `rks` in that order.
fn d3_block(node: &mut NodeMock, blk: &str, h: u64, rks: &[String]) {
    let ph = format!("P{blk}");
    node.headers.insert(
        (0, h),
        vec![json!({"hash": blk, "height": h, "chainId": 0, "payloadHash": ph})],
    );
    let txs: Vec<Value> = rks
        .iter()
        .map(|rk| {
            let w = json!({"hash": rk, "sigs": [], "cmd": "{}"}).to_string();
            json!([kdx_types::hash::b64url_encode(w.as_bytes()), ""])
        })
        .collect();
    node.payloads.insert(ph, json!({"transactions": txs}));
}

/// A QTransactionsByBlock row: the relay id (block, request key) and the request key.
fn d3_row(blk: &str, rk: &str) -> Value {
    let id = crate::graphql::base64_std(format!("Transaction:[\"{blk}\",\"{rk}\"]").as_bytes());
    json!({"cursor": "c", "node": {"id": id, "hash": rk}})
}

async fn d3_n_run(
    ctx: &Ctx,
    vars: &serde_json::Map<String, Value>,
    ours: &[String],
    oracle: &[String],
) -> (
    Vec<crate::report::DiffEntry>,
    Option<String>,
    crate::graphql::Answer,
    crate::graphql::Answer,
) {
    let op = crate::graphql::parse_op(
        "QTransactionsByBlock",
        "query QTransactionsByBlock($blockHash: String, $first: Int, $after: String) { \
         transactions(blockHash: $blockHash, first: $first, after: $after) { totalCount \
         pageInfo { hasNextPage endCursor } edges { cursor node { id hash } } } }",
        false,
    )
    .unwrap();
    let page = |keys: &[String]| {
        h7_page(
            "transactions",
            true,
            keys.iter().map(|k| d3_row("BLK612", k)).collect(),
        )
    };
    let (mut a, mut b) = (page(ours), page(oracle));
    let (d, note) = ctx
        .gql_window_referee(
            &ctx.targets["a"],
            Some(&op),
            vars,
            &mut a,
            &mut b,
            7_000_000,
            false,
            &mut Reads::default(),
        )
        .await;
    (d, note, a, b)
}

/// A page cut inside one block is explained iff ours' rows are the node's block
/// transactions in the node's order from ours' cursor position, and every oracle row is in
/// that node block (one cached payload read per block). Live record #612's shape: 233 node txs, two
/// 200-row pages in different orders, ours in node order. Ours in another order, a row of
/// ours or of the oracle's outside the block, or a request that starts after a cursor (ours'
/// position unknown) stay diffs.
#[tokio::test]
async fn d3_n_a_single_block_cut_is_the_nodes_order_from_ours_cursor() {
    use crate::graphql_window::{ROW_PATH, SINGLE_BLOCK_PATH, UNDECIDED_PATH};
    let dir = tempfile::tempdir().unwrap();
    let rks: Vec<String> = (0..233).map(|i| format!("t{i:03}")).collect();
    let mut node = NodeMock::default();
    d3_block(&mut node, "BLK612", 5_607_111, &rks);
    let calls = node.calls.clone();
    let au = ours_fn_server(|req: &Value| {
        if req["query"].as_str().unwrap_or("").contains("block(hash") {
            json!({"data": {"block": {"chainId": "0"}}})
        } else {
            json!({"data": null})
        }
    })
    .await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let vars = h7_vars(&[("blockHash", json!("BLK612")), ("first", json!(200))]);
    // Ours: the node's first 200 in its order. The oracle: 200 others of the block, reversed.
    let ours: Vec<String> = rks[..200].to_vec();
    let oracle: Vec<String> = rks[33..].iter().rev().cloned().collect();
    let (d, note, a, b) = d3_n_run(&ctx, &vars, &ours, &oracle).await;
    assert!(
        d.iter().any(|e| e.path == SINGLE_BLOCK_PATH),
        "{d:?} {note:?}"
    );
    assert!(only_hits(&d) && note.is_none(), "{d:?} {note:?}");
    let edges = |x: &crate::graphql::Answer| x.body["data"]["transactions"]["edges"].clone();
    let (ea, eb) = (edges(&a), edges(&b));
    assert_eq!(
        ea.as_array().unwrap().len(),
        167,
        "the rows both sides hold, paired"
    );
    assert_eq!(ea[0]["node"]["hash"], json!("t033"), "in ours' order");
    assert_eq!(eb[0]["node"]["hash"], json!("t033"));
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.contains("header-by-hash BLK612"))
            .count(),
        1,
        "the block is located once"
    );
    let diff = |d: &[crate::report::DiffEntry], note: &Option<String>, what: &str| {
        assert!(
            d.iter().all(|e| e.path != SINGLE_BLOCK_PATH),
            "{what}: {d:?}"
        );
        assert!(
            d.iter()
                .any(|e| e.path == UNDECIDED_PATH || e.path == ROW_PATH),
            "{what}: {d:?}"
        );
        let n = note.clone().unwrap_or_default();
        assert!(
            n.contains("single-block order check not explained"),
            "{what}: {n}"
        );
    };
    // Ours in another order than the node's.
    let mut swapped = ours.clone();
    swapped.swap(10, 11);
    let (d, note, ..) = d3_n_run(&ctx, &vars, &swapped, &oracle).await;
    diff(&d, &note, "ours out of the node's order");
    // A row of ours the node block does not hold.
    let mut foreign = ours.clone();
    foreign[199] = "zzz".into();
    let (d, note, ..) = d3_n_run(&ctx, &vars, &foreign, &oracle).await;
    diff(&d, &note, "ours holds a row outside the block");
    // An oracle row the node block does not hold.
    let mut stray = oracle.clone();
    stray[0] = "yyy".into();
    let (d, note, ..) = d3_n_run(&ctx, &vars, &ours, &stray).await;
    diff(&d, &note, "an oracle row outside the block");
    // Ours' cursor position is not known when the request starts after a cursor.
    let mut after = vars.clone();
    after.insert("after".into(), json!("someCursor"));
    let (d, note, ..) = d3_n_run(&ctx, &after, &ours, &oracle).await;
    diff(&d, &note, "a request after a cursor");
}

/// A node payload with outputs: a coinbase whose events are `cb`, and transactions whose
/// outputs hold these events.
fn d3_payload(cb: Value, txs: &[Value]) -> Value {
    let enc = |v: Value| kdx_types::hash::b64url_encode(v.to_string().as_bytes());
    let out = |ev: &Value| json!({"result": {"status": "success"}, "events": ev});
    let t: Vec<Value> = txs
        .iter()
        .enumerate()
        .map(|(i, ev)| {
            let w = json!({"hash": format!("rk{i}"), "sigs": [], "cmd": "{}"});
            json!([enc(w), enc(out(ev))])
        })
        .collect();
    json!({"transactions": t, "coinbase": enc(out(&cb))})
}

/// A `coin.TRANSFER` event; `amount` is the node's JSON number text.
fn d3_xfer(from: &str, to: &str, amount: &str) -> Value {
    json!({"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
        "params": [from, to, serde_json::from_str::<Value>(amount).unwrap()]})
}

/// Ours answering the skew check's tip read: chain `c`'s blocks from `h`, at most `first`, to its
/// tip.
async fn d3_ours_tips(tips: &'static [(u8, u64)]) -> String {
    ours_fn_server(move |req: &Value| {
        let v = &req["variables"];
        let c = v["c"][0].as_str().unwrap_or("0").to_string();
        let start = v["h"].as_u64().unwrap_or(0);
        let first = v["first"].as_u64().unwrap_or(2);
        let tip = tips
            .iter()
            .find(|(x, _)| x.to_string() == c)
            .map_or(0, |(_, t)| *t);
        let edges: Vec<Value> = (start..=tip)
            .take(first as usize)
            .map(|h| {
                let x = (b'a' + c.parse::<u8>().unwrap_or(0)) as char;
                json!({"node": {"height": h, "chainId": c, "hash": format!("{x}{h}")}})
            })
            .collect();
        json!({"data": {"blocksFromHeight": {"pageInfo": {"hasNextPage": tip >= start + first},
            "edges": edges}}})
    })
    .await
}

/// The NodeBalance skew is allowed when ours' tip is 1 or 2 blocks below
/// `node_h`, with exactly one header per height on the cut branch, and the node's balance less
/// ours is exactly the net of the coin TRANSFER events touching the account in the node's
/// blocks above ours' tip (gas fees and coinbase included). Live record #77's shape (a miner one
/// block behind) and two blocks behind with a fee-paying tx are explained; a net one unit off,
/// three blocks behind, a fork at a skipped height and ours at `node_h` are diffs.
#[tokio::test]
async fn d3_s_node_balance_skew_is_the_event_net_of_one_or_two_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let hd = |c: u8, h: u64, x: &str| json!({"hash": x, "payloadHash": format!("p-{x}"), "height": h, "chainId": c});
    let mut node = NodeMock::default();
    let block = |node: &mut NodeMock, c: u8, h: u64, x: &str, p: Value| {
        node.headers.entry((c, h)).or_default().push(hd(c, h, x));
        node.payloads.insert(format!("p-{x}"), p);
    };
    let cb_miner = || d3_payload(json!([d3_xfer("", "k:miner", "0.904046")]), &[]);
    let cb_other = |txs: &[Value]| d3_payload(json!([d3_xfer("", "k:m2", "0.904046")]), txs);
    // Chain 0 (live record #77): ours one block behind; the node's block 100 paid the miner.
    block(&mut node, 0, 100, "a100", cb_miner());
    // Chain 1: two behind; at 99 the account pays 1.5 and its gas (0.0000123 to the miner of
    // that block), and a non-coin TRANSFER that does not move its coin balance; at 100 a
    // transfer between others.
    let paid = json!([
        d3_xfer("k:miner", "k:bob", "1.5"),
        {"name": "TRANSFER", "module": {"name": "token", "namespace": "free"},
            "params": ["k:miner", "k:x", 7.0]},
        d3_xfer("k:miner", "k:m2", "0.0000123")
    ]);
    block(&mut node, 1, 99, "b99", cb_other(&[paid]));
    block(
        &mut node,
        1,
        100,
        "b100",
        cb_other(&[json!([d3_xfer("k:carol", "k:dave", "3.0")])]),
    );
    // Chain 2: as chain 0; the balances are one unit (1e-12) off the net.
    block(&mut node, 2, 100, "c100", cb_miner());
    // Chain 3: three behind, every block paying the miner.
    for h in 98..=100 {
        block(&mut node, 3, h, &format!("d{h}"), cb_miner());
    }
    // Chain 4: two behind with a fork at 99 (the branch names x99); the net would hold.
    block(&mut node, 4, 99, "x99", cb_other(&[]));
    block(&mut node, 4, 99, "y99", cb_miner());
    node.canon.insert((4, 99), "x99".into());
    block(&mut node, 4, 100, "e100", cb_miner());
    // Chain 5: ours already at node_h.
    block(&mut node, 5, 100, "f100", cb_miner());
    // Ours' block at its tip is the cut branch's header there.
    for (c, h) in [(0, 99), (1, 98), (2, 99), (3, 97), (4, 98)] {
        let x = (b'a' + c) as char;
        block(&mut node, c, h, &format!("{x}{h}"), cb_other(&[]));
    }
    // Chain 6: ours one behind on a fork at its tip (ours g99, the branch z99); the block
    // above pays the miner, so the net would hold.
    block(&mut node, 6, 99, "z99", cb_other(&[]));
    block(&mut node, 6, 100, "g100", cb_miner());
    static TIPS: [(u8, u64); 7] = [
        (0, 99),
        (1, 98),
        (2, 99),
        (3, 97),
        (4, 98),
        (5, 100),
        (6, 99),
    ];
    let au = d3_ours_tips(&TIPS).await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let ta = &ctx.targets["a"];
    let skew = |c: u8, ours: f64, node: &'static str| {
        let ctx = &ctx;
        async move {
            ctx.s_skew(ta, c, 100, "k:miner", ours, node, &mut Reads::default())
                .await
        }
    };
    let ok = skew(0, 10.0, "10.904046").await;
    assert!(ok.is_ok(), "live record #77's shape: {ok:?}");
    let ok = skew(1, 6.5000123, "5.0").await;
    assert!(ok.is_ok(), "two behind with a fee-paying tx: {ok:?}");
    assert!(
        skew(1, 6.5, "5.0").await.is_err(),
        "the gas fee is part of the net"
    );
    assert!(
        skew(2, 10.0, "10.904046000001").await.is_err(),
        "a net one unit off"
    );
    assert!(
        skew(2, 10.000000000001, "10.904046").await.is_err(),
        "a net one unit off, the other way"
    );
    assert!(
        skew(3, 10.0, "12.712138").await.is_err(),
        "three blocks behind"
    );
    let fork = skew(4, 10.0, "10.904046").await;
    assert!(
        fork.as_ref().is_err_and(|w| w.contains("header")),
        "a fork at a skipped height: {fork:?}"
    );
    assert!(skew(5, 10.0, "10.904046").await.is_err(), "ours at node_h");
    let fork = skew(6, 10.0, "10.904046").await;
    assert!(
        fork.as_ref().is_err_and(|w| w.contains("tip")),
        "ours on a fork at its tip: {fork:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The harness findings of two reviews.

/// A transfer row at height 100 with sender, receiver, amount and the index `i`.
fn d4a_irow(rk: &str, to: &str, amount: f64, i: i64) -> Value {
    let mut e = h7_xrow(rk, 100, json!(amount), Some(("s", to)));
    e["node"]["orderIndex"] = json!(i);
    e
}

/// E's verdict is per row, never shared by key and index. CASE1: the
/// oracle lists tx e twice at index 0, another miner's gas row first and the node's own event
/// 0 second; ours lacks e. The node's own row is not explained by the gas row's class. Two
/// copies of the gas row both take E's class.
#[tokio::test]
async fn d4a_h1_i1_e_verdict_is_per_row_not_per_key_and_index() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["x0", "e"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let x0 = d4a_irow("x0", "r", 1.0, 0);
    let gas = d4a_irow("e", "miner2", 0.0000323, 0);
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), gas.clone(), d4a_irow("e", "r", 1.0, 0)],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "CASE1: {d:?} {note:?}");
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), gas.clone(), gas],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(
        format!("{d:?}").contains(crate::graphql_window::NOT_IN_NODE_TX),
        "{d:?}"
    );
}

/// E matches only (sender, receiver, amount). CASE2: the oracle
/// lists the node's transfer with another module name (or module hash); ours lacks it. The
/// row is not off the node's chain, so it stays a diff. A triple the node lacks, with the
/// module selected, stays explained.
#[tokio::test]
async fn d4a_h1_i2_e_matches_sender_receiver_and_amount_only() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["x0", "e"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let x0 = h7_xrow("x0", 100, json!(1.0), Some(("s", "r")));
    let with = |to: &str, amount: f64, k: &str, v: &str| {
        let mut e = h7_xrow("e", 100, json!(amount), Some(("s", to)));
        e["node"][k] = json!(v);
        e
    };
    for (k, v) in [("moduleName", "n_abc.coin"), ("moduleHash", "zzz")] {
        let (d, note) = d1_settle(
            &ctx,
            vec![x0.clone()],
            vec![x0.clone(), with("r", 1.0, k, v)],
            (false, false),
        )
        .await;
        assert!(!only_hits(&d), "CASE2 {k}: {d:?} {note:?}");
    }
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), with("miner2", 0.0000323, "moduleName", "coin")],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(
        format!("{d:?}").contains(crate::graphql_window::NOT_IN_NODE_TX),
        "{d:?}"
    );
}

/// E refuses when the node's `/poll` entry has no `events`. CASE5: the
/// oracle row stays a diff. An entry whose `events` is an empty list is the node's word that
/// the transaction holds no TRANSFER: E explains.
#[tokio::test]
async fn d4a_h1_m2_e_refuses_a_poll_entry_without_events() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("x0", "B100", 100, "s", "r", json!(1.0));
    node.polls.insert(k, v);
    let meta = json!({"blockHash": "B100", "blockHeight": 100});
    node.polls
        .insert("e".into(), (0, json!({"reqKey": "e", "metaData": meta})));
    node.polls.insert(
        "f".into(),
        (0, json!({"reqKey": "f", "metaData": meta, "events": []})),
    );
    let ctx = gql_ctx(node, dir.path()).await;
    let x = |rk: &str| h7_xrow(rk, 100, json!(1.0), Some(("s", "r")));
    let (d, note) = d1_settle(&ctx, vec![x("x0")], vec![x("x0"), x("e")], (false, false)).await;
    assert!(!only_hits(&d), "CASE5: {d:?} {note:?}");
    let (d, note) = d1_settle(&ctx, vec![x("x0")], vec![x("x0"), x("f")], (false, false)).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
}

/// F's key-only rows are checked against the node transfers the request's
/// filter selects. CASE3: under `accountName: r`, tx k holds one TRANSFER naming r and a gas
/// TRANSFER; ours lists k twice, the oracle once: a diff. Under `accountName: s` both
/// TRANSFERs are inside the filter, and the same pages are explained. An account no node
/// TRANSFER names is a diff.
#[tokio::test]
async fn d4a_h1_i3_key_only_rows_count_the_node_transfers_inside_the_filter() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let ev = |from: &str, to: &str, a: f64| json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": [from, to, a]});
    let (k, v) = h7_poll(
        "k",
        "B100",
        100,
        json!([ev("s", "r", 1.0), ev("s", "miner", 0.01)]),
    );
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let op = h7_op("transfers");
    let r = || json!({"cursor": "c", "node": {"chainId": "0", "requestKey": "k"}});
    let settle = |account: &'static str, a: Vec<Value>, b: Vec<Value>| {
        let (ctx, op) = (&ctx, &op);
        async move {
            let vars = h7_vars(&[("accountName", json!(account))]);
            let (mut a, mut b) = (
                h7_page("transfers", false, a),
                h7_page("transfers", false, b),
            );
            ctx.gql_settle_op(
                &ctx.targets["a"],
                Some(op),
                &vars,
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let (d, note) = settle("r", vec![r(), r()], vec![r()]).await;
    assert!(!only_hits(&d), "CASE3: {d:?} {note:?}");
    let (d, note) = settle("s", vec![r(), r()], vec![r()]).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    let (d, note) = settle("zed", vec![r()], vec![]).await;
    assert!(!only_hits(&d), "{d:?} {note:?}");
}

/// A judges an ambiguous row against each node event it matches. CASE4:
/// a row selecting the amount and `crossChainTransfer: null` but no sender matches a plain
/// TRANSFER and the TRANSFER of a cross-chain send; the events disagree, so the row is a
/// diff. Two plain TRANSFERs of that amount agree on null: explained.
#[tokio::test]
async fn d4a_h1_m1_cross_chain_link_is_judged_against_every_matching_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let ev = |name: &str, p: Value| json!({"name": name, "module": {"name": "coin"}, "params": p});
    let (k, v) = h7_xfer_poll("x0", "B100", 100, "s", "r", json!(5.0));
    node.polls.insert(k, v);
    let (k, v) = h7_poll(
        "x3",
        "B100",
        100,
        json!([
            ev("TRANSFER", json!(["s2", "r2", 5.0])),
            ev("TRANSFER", json!(["s1", "", 5.0])),
            ev("TRANSFER_XCHAIN", json!(["s1", "r", 5.0, "1"]))
        ]),
    );
    node.polls.insert(k, v);
    let (k, v) = h7_poll(
        "x4",
        "B100",
        100,
        json!([
            ev("TRANSFER", json!(["s2", "r2", 5.0])),
            ev("TRANSFER", json!(["s3", "r3", 5.0]))
        ]),
    );
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let x0 = h7_xrow("x0", 100, json!(5.0), Some(("s", "r")));
    let row = |rk: &str| {
        let mut e = h7_xrow(rk, 100, json!(5.0), None);
        e["node"]["crossChainTransfer"] = Value::Null;
        e
    };
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone(), row("x3"), row("x3")],
        vec![x0.clone()],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "CASE4: {d:?} {note:?}");
    assert!(note.unwrap_or_default().contains("crossChainTransfer"));
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone(), row("x4"), row("x4")],
        vec![x0.clone()],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
}

/// The settle of `transfers` pages with the document `query` and `vars`.
async fn d4a_settle(
    ctx: &Ctx,
    query: &str,
    vars: &serde_json::Map<String, Value>,
    a: Vec<Value>,
    b: Vec<Value>,
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let op = crate::graphql::parse_op("QD4a", query, false).unwrap();
    let mut a = h7_page("transfers", false, a);
    let mut b = h7_page("transfers", false, b);
    ctx.gql_settle_op(
        &ctx.targets["a"],
        Some(&op),
        vars,
        &mut a,
        &mut b,
        7_000_000,
        false,
    )
    .await
}

/// E and F read the selection's field names, never the aliases. A row
/// selection with an alias (`senderAccount: receiverAccount`) makes the window referee refuse, so E
/// cannot read a swapped pair as off the node's chain; a root aliased `transfers: events(...)` is
/// not F's `transfers`. The harness's own `kdxKey` alias and plain names stay explained.
#[tokio::test]
async fn d4a_h1_m3_e_and_f_read_field_names_not_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("x0", 100), ("e", 100), ("u", 101), ("v", 100)] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let vars = serde_json::Map::new();
    // E: the oracle's row of e is the node's s -> r, under swapped aliases.
    let swapped = "query Q($first: Int) { transfers(first: $first) { totalCount pageInfo { \
                   hasNextPage endCursor } edges { cursor node { requestKey block { chainId \
                   height } senderAccount: receiverAccount receiverAccount: senderAccount \
                   amount } } } }";
    let x0 = h7_xrow("x0", 100, json!(1.0), Some(("r", "s")));
    let e = h7_xrow("e", 100, json!(1.0), Some(("r", "s")));
    let (d, note) = d4a_settle(&ctx, swapped, &vars, vec![x0.clone()], vec![x0.clone(), e]).await;
    assert!(!only_hits(&d), "{d:?} {note:?}");
    assert!(note.unwrap_or_default().contains("alias"));
    // F: key-only rows under `transfers: events(...)`.
    let r = |rk: &str| json!({"cursor": "c", "node": {"chainId": "0", "requestKey": rk}});
    let q = |root: &str, key: &str| {
        format!(
            "query Q($first: Int) {{ {root}(first: $first) {{ totalCount pageInfo {{ \
             hasNextPage endCursor }} edges {{ cursor node {{ chainId requestKey }} {key} }} }} }}"
        )
    };
    let (d, note) = d4a_settle(
        &ctx,
        &q("transfers: events", ""),
        &vars,
        vec![r("u"), r("v")],
        vec![r("u")],
    )
    .await;
    assert!(!only_hits(&d), "{d:?} {note:?}");
    for key in ["", "kdxKey: node { requestKey orderIndex }"] {
        let (d, note) = d4a_settle(
            &ctx,
            &q("transfers", key),
            &vars,
            vec![r("u"), r("v")],
            vec![r("u")],
        )
        .await;
        assert!(only_hits(&d) && !d.is_empty(), "{key}: {d:?} {note:?}");
    }
}

/// The N case of `d3_n_run` with the document `query`.
async fn d4a_n_run(
    ctx: &Ctx,
    query: &str,
    vars: &serde_json::Map<String, Value>,
    ours: &[String],
    oracle: &[String],
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let op = crate::graphql::parse_op("QTransactionsByBlock", query, false).unwrap();
    let page = |keys: &[String]| {
        h7_page(
            "transactions",
            true,
            keys.iter().map(|k| d3_row("BLK612", k)).collect(),
        )
    };
    let (mut a, mut b) = (page(ours), page(oracle));
    ctx.gql_window_referee(
        &ctx.targets["a"],
        Some(&op),
        vars,
        &mut a,
        &mut b,
        7_000_000,
        false,
        &mut Reads::default(),
    )
    .await
}

/// N applies only when the request's filter names nothing beyond block,
/// chain and height. With `accountName` set, ours' rows being the node block's first 200 does
/// not show they are the account's: a diff. `chainId` with the block still takes N.
#[tokio::test]
async fn d4a_h2_m5_n_only_under_a_block_chain_or_height_filter() {
    use crate::graphql_window::{ROW_PATH, SINGLE_BLOCK_PATH, UNDECIDED_PATH};
    let dir = tempfile::tempdir().unwrap();
    let rks: Vec<String> = (0..233).map(|i| format!("t{i:03}")).collect();
    let mut node = NodeMock::default();
    d3_block(&mut node, "BLK612", 5_607_111, &rks);
    let au = ours_fn_server(|req: &Value| {
        if req["query"].as_str().unwrap_or("").contains("block(hash") {
            json!({"data": {"block": {"chainId": "0"}}})
        } else {
            json!({"data": null})
        }
    })
    .await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let ours: Vec<String> = rks[..200].to_vec();
    let oracle: Vec<String> = rks[33..].iter().rev().cloned().collect();
    let q = |arg: &str, def: &str| {
        format!(
            "query QTransactionsByBlock($blockHash: String, {def} $first: Int, $after: String) \
             {{ transactions(blockHash: $blockHash, {arg} first: $first, after: $after) {{ \
             totalCount pageInfo {{ hasNextPage endCursor }} edges {{ cursor node {{ id hash }} \
             }} }} }}"
        )
    };
    let base = h7_vars(&[("blockHash", json!("BLK612")), ("first", json!(200))]);
    let mut vars = base.clone();
    vars.insert("accountName".into(), json!("k:someone"));
    let (d, note) = d4a_n_run(
        &ctx,
        &q("accountName: $accountName,", "$accountName: String,"),
        &vars,
        &ours,
        &oracle,
    )
    .await;
    assert!(
        d.iter().all(|e| e.path != SINGLE_BLOCK_PATH)
            && d.iter()
                .any(|e| e.path == UNDECIDED_PATH || e.path == ROW_PATH),
        "{d:?} {note:?}"
    );
    let mut vars = base.clone();
    vars.insert("chainId".into(), json!("0"));
    let (d, note) = d4a_n_run(
        &ctx,
        &q("chainId: $chainId,", "$chainId: String,"),
        &vars,
        &ours,
        &oracle,
    )
    .await;
    assert!(
        d.iter().any(|e| e.path == SINGLE_BLOCK_PATH) && only_hits(&d),
        "{d:?} {note:?}"
    );
}

/// The not-in-node-tx check, the per-block check, the nested orderIndex check and the exec-payload-data
/// check each emit a visible hit of their own, which only its own allowlist entry explains. A window
/// settled without the first two emits no off-chain hit.
#[tokio::test]
async fn d4a_h2_i2_e_m_o_k_have_their_own_visible_hits_and_proposed_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, h) in [("x0", 100), ("e", 100), ("v", 100)] {
        let (k, v) = h7_xfer_poll(rk, &format!("B{h}"), h, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let off = "/~graphql-r75-h7-off-chain";
    let x = |rk: &str, to: &str, amount: f64| h7_xrow(rk, 100, json!(amount), Some(("s", to)));
    let x0 = x("x0", "r", 1.0);
    // E.
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), x("e", "miner2", 0.0000323)],
        (false, false),
    )
    .await;
    assert!(
        only_hits(&d) && d.iter().any(|e| e.path == off),
        "{d:?} {note:?}"
    );
    // M: the oracle places e in X90 at height 90.
    let mut m = h7_xrow("e", 90, json!(1.0), Some(("s", "r")));
    m["node"]["blockHash"] = json!("X90");
    let mut ours = h7_xrow("e", 100, json!(1.0), Some(("s", "r")));
    ours["node"]["blockHash"] = json!("B100");
    let (d, note) = d1_settle(&ctx, vec![ours], vec![m], (false, false)).await;
    assert!(
        only_hits(&d) && d.iter().any(|e| e.path == off),
        "{d:?} {note:?}"
    );
    // A node-confirmed oracle gap only: no off-chain hit.
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone(), x("v", "r", 1.0)],
        vec![x0.clone()],
        (false, false),
    )
    .await;
    assert!(
        only_hits(&d) && d.iter().all(|e| e.path != off),
        "{d:?} {note:?}"
    );
    // Each new hit is explained by its own PROPOSED entry, and only by it.
    let allow = d2_shipped();
    for (path, id) in [
        (off, "graphql-r75-h7-off-chain"),
        (
            "/~graphql-r75-nested-order-index",
            "graphql-r75-nested-order-index",
        ),
        (
            "/~graphql-r75-exec-payload-data",
            "graphql-r75-exec-payload-data",
        ),
    ] {
        let hit = crate::report::DiffEntry {
            path: path.into(),
            kind: crate::report::DiffKind::Changed,
            a: None,
            b: None,
        };
        let (un, ids) = allow.classify_request(
            &crate::normalize::RouteKind::Other,
            "graphql:QD4a",
            &[],
            &[hit],
        );
        assert!(un.is_empty() && ids == [id], "{path}: {un:?} {ids:?}");
        let e = allow.entries.iter().find(|e| e.id == id).unwrap();
        // Flipped K and O to ACCEPTED on a live run's node checks.
        let flipped = e.status == crate::allowlist::Status::Accepted
            && e.ruling.contains("after a sampled review")
            && e.owner_note
                .starts_with("ACCEPTED after a sampled review (node")
            && [
                "graphql-r75-exec-payload-data",
                "graphql-r75-nested-order-index",
            ]
            .contains(&id);
        assert!(
            (flipped
                || e.status == crate::allowlist::Status::Proposed
                    && e.owner_note.starts_with("PROPOSED")
                    && e.ruling.starts_with("Added after review")),
            "{id}: {e:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The findings of a later review.

/// The settle counts in the window hit's evidence, on ours' side or the oracle's.
fn d5_settled(d: &[crate::report::DiffEntry], ours: bool) -> Value {
    let w = d
        .iter()
        .find(|e| e.path == crate::graphql_window::WINDOW_PATH)
        .expect("the window hit");
    let side = if ours { &w.a } else { &w.b };
    side.as_ref()
        .and_then(|s| s.get("settled"))
        .cloned()
        .unwrap_or(Value::Null)
}

/// The four settle classes names, with these counts.
fn d5_counts(gap: u64, outside: u64, duplicate: u64, key_only: u64) -> Value {
    json!({"oracle-gap": gap, "outside-oracle-window": outside, "duplicate": duplicate,
        "key-only": key_only})
}

/// The rows the unindexed hit lists on ours' side and the oracle's.
fn d5_unindexed(d: &[crate::report::DiffEntry], path: &str) -> Option<(usize, usize)> {
    let e = d.iter().find(|e| e.path == path)?;
    let n = |s: &Option<Value>| {
        s.as_ref()
            .and_then(|s| s.get("rows"))
            .and_then(Value::as_array)
            .map_or(0, Vec::len)
    };
    Some((n(&e.a), n(&e.b)))
}

/// Rows the window referee settles without an index, D's node-confirmed duplicates and F's
/// key-only rows, emit their own visible hit next to the window hit, which only its own
/// PROPOSED entry explains; an indexed canonical row does not. The window hit's evidence
/// counts each side's one-sided rows per settle class.
#[tokio::test]
async fn d5_m1_rows_settled_without_an_index_have_their_own_visible_hit() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["u", "v"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let un = "/~graphql-r75-h7-unindexed";
    // D: the oracle lists u twice; the node's transaction and ours hold it once.
    let x = |rk: &str| h7_xrow(rk, 100, json!(1.0), Some(("s", "r")));
    let (d, note) = d1_settle(&ctx, vec![x("u")], vec![x("u"), x("u")], (false, false)).await;
    assert!(only_hits(&d), "D: {d:?} {note:?}");
    assert_eq!(d5_unindexed(&d, un), Some((0, 1)), "D: {d:?}");
    assert_eq!(d5_settled(&d, false), d5_counts(0, 0, 1, 1), "D: {d:?}");
    assert_eq!(d5_settled(&d, true), d5_counts(0, 0, 0, 0), "D: {d:?}");
    // F: key-only rows; ours' v is a node-confirmed oracle gap.
    let r = |rk: &str| json!({"cursor": "c", "node": {"chainId": "0", "requestKey": rk}});
    let (d, note) = d1_settle(&ctx, vec![r("u"), r("v")], vec![r("u")], (false, false)).await;
    assert!(only_hits(&d), "F: {d:?} {note:?}");
    assert_eq!(d5_unindexed(&d, un), Some((1, 0)), "F: {d:?}");
    assert_eq!(d5_settled(&d, true), d5_counts(1, 0, 0, 1), "F: {d:?}");
    assert_eq!(d5_settled(&d, false), d5_counts(0, 0, 0, 0), "F: {d:?}");
    // The neighbour: an indexed canonical row settled the same way emits no unindexed hit.
    let i = |rk: &str| d4a_irow(rk, "r", 1.0, 0);
    let (d, note) = d1_settle(&ctx, vec![i("u"), i("v")], vec![i("u")], (false, false)).await;
    assert!(only_hits(&d), "indexed: {d:?} {note:?}");
    assert_eq!(d5_unindexed(&d, un), None, "indexed: {d:?}");
    assert_eq!(
        d5_settled(&d, true),
        d5_counts(1, 0, 0, 0),
        "indexed: {d:?}"
    );
    // The hit is explained by its own PROPOSED entry, and only by it.
    let allow = d2_shipped();
    let hit = crate::report::DiffEntry {
        path: un.into(),
        kind: crate::report::DiffKind::Changed,
        a: None,
        b: None,
    };
    let (left, ids) = allow.classify_request(
        &crate::normalize::RouteKind::Other,
        "graphql:QD5",
        &[],
        &[hit],
    );
    let id = "graphql-r75-h7-unindexed";
    assert!(left.is_empty() && ids == [id], "{left:?} {ids:?}");
    let e = allow.entries.iter().find(|e| e.id == id).unwrap();
    assert!(
        e.status == crate::allowlist::Status::Proposed
            && e.owner_note.starts_with("PROPOSED")
            && e.ruling.starts_with("Added after review")
            && !e.reason.is_empty(),
        "{e:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The harness changes after a sampled run

/// (widened): `/poll` puts the key in B100 and the node does not hold the oracle
/// row's block X9 (a header-by-hash 404, read twice): the oracle row is an orphan by block
/// (live record #226). A row with only a height, at another height than the node's for the key, is
/// an orphan by height only when ours has the row at the node's block (#1997); otherwise it
/// stays a diff.
#[tokio::test]
async fn e1_m_orphans_by_an_unknown_block_and_by_height() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["x0", "m"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.0));
        node.polls.insert(k, v);
    }
    let calls = node.calls.clone();
    let ctx = gql_ctx(node, dir.path()).await;
    let x0 = h7_xrow("x0", 100, json!(1.0), Some(("s", "r")));
    let at = |b: Option<&str>, h: Option<u64>| {
        let mut e = h7_xrow("m", 0, json!(1.0), Some(("s", "r")));
        let blk = &mut e["node"]["block"];
        match h {
            Some(h) => blk["height"] = json!(h),
            None => {
                blk.as_object_mut().unwrap().remove("height");
            }
        }
        if let Some(b) = b {
            blk["hash"] = json!(b);
        }
        e
    };
    // The unknown-block orphan: X9 is not a block the node holds; no height on the row.
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone(), at(Some("B100"), Some(100))],
        vec![x0.clone(), at(Some("X9"), None)],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("orphan"), "{d:?}");
    let reads = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.as_str() == "header-by-hash X9")
        .count();
    assert_eq!(reads, 2, "the 404 is read twice");
    // The height-only orphan: the oracle's m at 99, the node's at 100 (B100), ours at B100.
    let (d, note) = d1_settle(
        &ctx,
        vec![x0.clone(), at(None, Some(100))],
        vec![x0.clone(), at(None, Some(99))],
        (false, false),
    )
    .await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    assert!(format!("{d:?}").contains("orphan by height"), "{d:?}");
    // Height-only, but ours lacks the row at the node's block: a diff.
    let (d, _) = d1_settle(
        &ctx,
        vec![x0.clone()],
        vec![x0.clone(), at(None, Some(99))],
        (false, false),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// A single-block cut where ours lists the node's block in exactly its reverse
/// order (live record #178: 219 node txs, ours' 200 are the node's 218..19) is explained; a
/// shuffled order of the same rows is not.
#[tokio::test]
async fn e1_n_ours_in_the_nodes_block_order_reversed() {
    use crate::graphql_window::SINGLE_BLOCK_PATH;
    let dir = tempfile::tempdir().unwrap();
    let rks: Vec<String> = (0..219).map(|i| format!("t{i:03}")).collect();
    let mut node = NodeMock::default();
    d3_block(&mut node, "BLK612", 4_476_191, &rks);
    let au = ours_fn_server(|req: &Value| {
        if req["query"].as_str().unwrap_or("").contains("block(hash") {
            json!({"data": {"block": {"chainId": "0"}}})
        } else {
            json!({"data": null})
        }
    })
    .await;
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let vars = h7_vars(&[("blockHash", json!("BLK612")), ("first", json!(200))]);
    let ours: Vec<String> = rks.iter().rev().take(200).cloned().collect();
    assert_eq!((ours[0].as_str(), ours[199].as_str()), ("t218", "t019"));
    let oracle: Vec<String> = rks[..200].to_vec();
    let (d, note, ..) = d3_n_run(&ctx, &vars, &ours, &oracle).await;
    assert!(
        d.iter().any(|e| e.path == SINGLE_BLOCK_PATH),
        "{d:?} {note:?}"
    );
    assert!(only_hits(&d) && note.is_none(), "{d:?} {note:?}");
    // The same rows shuffled: neither the node's order nor its reverse.
    let mut shuffled = ours.clone();
    shuffled.swap(0, 100);
    let (d, note, ..) = d3_n_run(&ctx, &vars, &shuffled, &oracle).await;
    assert!(d.iter().all(|e| e.path != SINGLE_BLOCK_PATH), "{d:?}");
    assert!(!only_hits(&d) || note.is_some(), "{d:?} {note:?}");
    assert!(note
        .unwrap_or_default()
        .contains("single-block order check not explained"));
}

/// An ours-only failed tx whose `badResult` differs from the node's error only
/// in `info` (ours "", the node "<toplevel>:0": the ACCEPTED `failed-tx-error-info` class) is
/// judged after that equivalence (live record #1010): canonical, an oracle gap. A `badResult` that
/// differs in another field stays a diff, and is never called "not canonical" when the
/// node's block for the key is the row's.
#[tokio::test]
async fn e1_nc_failed_tx_error_info_before_judging_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let err = json!({"info": "<toplevel>:0", "message": "boom", "type": "TxFailure"});
    let (t0, t1) = (fullrow::key("t0"), fullrow::key("t1"));
    let outs: Vec<Value> = [&t0, &t1]
        .iter()
        .map(|rk| {
            json!({"reqKey": rk, "gas": 1, "logs": null, "events": [], "metaData": null,
            "continuation": null, "txId": null,
            "result": {"status": "failure", "error": err}})
        })
        .collect();
    let blk = fullrow::install_block(&mut node, 0, 100, &outs);
    for rk in [&t0, &t1] {
        let (k, mut v) = h7_poll(rk, &blk, 100, json!([]));
        v.1["result"] = json!({"status": "failure", "error": err});
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let tx = |rk: &str, info: &str, message: &str| {
        let bad = json!({"info": info, "message": message, "type": "TxFailure"}).to_string();
        json!({"cursor": "c", "node": {"hash": rk, "result": {"badResult": bad,
            "block": {"hash": blk, "height": 100, "chainId": "0"}}}})
    };
    let settle = |a: Vec<Value>, b: Vec<Value>| {
        let ctx = &ctx;
        async move {
            let mut a = h7_page("transactions", false, a);
            let mut b = h7_page("transactions", false, b);
            ctx.gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await
        }
    };
    let r0 = tx(&t0, "<toplevel>:0", "boom");
    // Ours' t1 with info "": the accepted equivalence, so the node holds it: an oracle gap.
    let (d, note) = settle(vec![r0.clone(), tx(&t1, "", "boom")], vec![r0.clone()]).await;
    assert!(only_hits(&d) && !d.is_empty(), "{d:?} {note:?}");
    // Another message: a diff, but not "not canonical" (the node's block is the row's).
    let (d, note) = settle(vec![r0.clone(), tx(&t1, "", "other")], vec![r0.clone()]).await;
    assert!(!only_hits(&d), "{d:?}");
    let all = format!("{d:?} {note:?}");
    assert!(!all.contains("not canonical"), "{all}");
}

/// An ours-only tx row's `goodResult`/`badResult` is judged against the block payload's
/// output, not `/poll` (seen live 2026-12-03: for older txs `/poll` drops a guard's `refInfo`,
/// and gives a failure `callStack: []` and `info: "<toplevel>:0"`). Ours equal to the payload
/// output while `/poll` is cut down: the node holds the row, an oracle gap. Ours equal to the
/// cut-down `/poll` but not to the payload output: still a difference. No payload output to
/// read: never settled as the node's.
#[tokio::test]
async fn e1_nc_tx_result_is_the_payload_outputs_not_a_cut_down_poll() {
    let (ok0, ok1, bad1) = (
        fullrow::key("ok0"),
        fullrow::key("ok1"),
        fullrow::key("bad1"),
    );
    let guard = |refs: bool| {
        let mut g = json!({"fun": "coin.gas-only", "args": ["k:a"]});
        if refs {
            g["args"] = json!(["k:a", {"refSpec": [{"name": "fungible-v2"}],
                "refName": {"name": "flux", "namespace": "runonflux"}}]);
        }
        json!({"guard": g})
    };
    let err = |full: bool| {
        if full {
            json!({"callStack": ["coin.transfer"], "info": "<interactive>:0:12881",
                "message": "boom", "type": "TxFailure"})
        } else {
            json!({"callStack": [], "info": "<toplevel>:0", "message": "boom",
                "type": "TxFailure"})
        }
    };
    let out = |rk: &str, res: Value| {
        json!({"reqKey": rk, "gas": 1, "logs": null, "events": [], "metaData": null,
            "continuation": null, "txId": null, "result": res})
    };
    let good = |full: bool| json!({"status": "success", "data": guard(full)});
    let bad = |full: bool| json!({"status": "failure", "error": err(full)});
    let node_with = |payload: bool| {
        let mut node = NodeMock::default();
        let blk = if payload {
            let outs = [
                out(&ok0, good(true)),
                out(&ok1, good(true)),
                out(&bad1, bad(true)),
            ];
            fullrow::install_block(&mut node, 0, 100, &outs)
        } else {
            fullrow::key("block 0 100")
        };
        for (rk, res) in [
            (&ok0, good(false)),
            (&ok1, good(false)),
            (&bad1, bad(false)),
        ] {
            let (k, mut v) = h7_poll(rk, &blk, 100, json!([]));
            v.1["result"] = res;
            node.polls.insert(k, v);
        }
        (node, blk)
    };
    let row = |blk: &str, rk: &str, res: &Value| {
        let mut r = json!({"block": {"hash": blk, "height": 100, "chainId": "0"}});
        match res["status"].as_str() {
            Some("success") => r["goodResult"] = json!(res["data"].to_string()),
            _ => r["badResult"] = json!(res["error"].to_string()),
        }
        json!({"cursor": "c", "node": {"hash": rk, "result": r}})
    };
    let settle = |node: NodeMock, a: Vec<Value>, b: Vec<Value>| async move {
        let dir = tempfile::tempdir().unwrap();
        let ctx = gql_ctx(node, dir.path()).await;
        let mut a = h7_page("transactions", false, a);
        let mut b = h7_page("transactions", false, b);
        let (d, _) = ctx
            .gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        only_hits(&d) && !d.is_empty()
    };
    let blk = fullrow::key("block 0 100");
    let r0 = row(&blk, &ok0, &good(true));
    // Ours' success and failure equal to the payload output, /poll cut down: the node's.
    for (rk, res) in [(&ok1, good(true)), (&bad1, bad(true))] {
        let (n, _) = node_with(true);
        assert!(
            settle(n, vec![r0.clone(), row(&blk, rk, &res)], vec![r0.clone()]).await,
            "{rk}: ours equal to the payload output"
        );
    }
    // Ours equal to the cut-down /poll, not to the payload output: a difference.
    for (rk, res) in [(&ok1, good(false)), (&bad1, bad(false))] {
        let (n, _) = node_with(true);
        assert!(
            !settle(n, vec![r0.clone(), row(&blk, rk, &res)], vec![r0.clone()]).await,
            "{rk}: ours equal to the cut-down /poll only"
        );
    }
    // No payload to read: not settled as the node's.
    let (n, blk) = node_with(false);
    let r0 = row(&blk, &ok0, &good(true));
    assert!(
        !settle(
            n,
            vec![r0.clone(), row(&blk, &ok1, &good(true))],
            vec![r0.clone()]
        )
        .await,
        "no payload output"
    );
}

/// Ours' longer read pages on by `endCursor` until it passes our boundary
/// height. Live record #25: ours lists 312 rows at one height; the oracle-only row sits at ours'
/// position 200, past `first` + 50: found after our cut, explained. A tie set too long for
/// the read's page budget is "our longer read was capped", never "a row we skipped".
#[tokio::test]
async fn e1_sk_the_longer_read_pages_past_the_boundary_height() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["r19", "r200", "r1500"] {
        let (k, v) = h7_poll(rk, "B941", 941, json!([]));
        node.polls.insert(k, v);
    }
    // Ours' whole list: 5 rows above 941, then `ties` rows at 941, then 3 rows at 940.
    fn full(ties: usize) -> Vec<Value> {
        let h = |i: usize| match i {
            i if i < 5 => 1000 - i as u64,
            i if i < 5 + ties => 941,
            _ => 940,
        };
        (0..5 + ties + 3)
            .map(|i| {
                let hi = h(i);
                let mut e = h7_tx(
                    &format!("r{i}"),
                    hi,
                    &format!("B{hi}"),
                    "2024-01-01T10:00:00Z",
                );
                e["cursor"] = json!(i.to_string());
                e
            })
            .collect()
    }
    let au = ours_fn_server(|req: &Value| {
        let ties: usize = req["variables"]["ties"].as_str().unwrap().parse().unwrap();
        let rows = full(ties);
        let from = req["variables"]["after"]
            .as_str()
            .map_or(0, |c| c.parse::<usize>().unwrap() + 1);
        let n = (req["variables"]["first"].as_u64().unwrap_or(0) as usize).min(100);
        let page: Vec<Value> = rows.iter().skip(from).take(n).cloned().collect();
        let end = page
            .last()
            .map(|e| e["cursor"].clone())
            .unwrap_or(Value::Null);
        json!({"data": {"transactions": {"pageInfo": {"hasNextPage": from + n < rows.len(),
            "endCursor": end}, "edges": page}}})
    })
    .await;
    h7_back_cmds(&mut node, "2024-01-01T10:00:00Z", &[]);
    let ctx = gql_ctx_at(node, dir.path(), &au).await;
    let op = h7_op("transactions");
    for (ties, x, explained) in [(312, "r200", true), (2000, "r1500", false)] {
        let rows = full(ties);
        let ours: Vec<Value> = rows.iter().take(20).cloned().collect();
        // The oracle lists x in place of our last row (canonical: an oracle gap).
        let mut oracle = ours[..19].to_vec();
        oracle.push(
            rows.iter()
                .find(|e| e["node"]["hash"] == json!(x))
                .unwrap()
                .clone(),
        );
        let mut a = crate::graphql::Answer {
            ms: vec![1],
            ..h7_page("transactions", true, ours)
        };
        let mut b = h7_page("transactions", true, oracle);
        let vars = h7_vars(&[("ties", json!(ties.to_string())), ("first", json!(20))]);
        let (d, note) = ctx
            .gql_settle_op(
                &ctx.targets["a"],
                Some(&op),
                &vars,
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        let note = note.unwrap_or_default();
        let un = c3_unexplained(&ctx, &d);
        assert_eq!(un.is_empty(), explained, "ties {ties}: {un:?} {note}");
        assert!(!note.contains("a row we skipped"), "ties {ties}: {note}");
        if !explained {
            assert!(note.contains("our longer read was capped"), "{note}");
        }
    }
}

/// Transfers-8c8a0f56 selects no `pageInfo` (live records #28, #58, #78), so its root
/// list is not a connection the window referee can window: the record says the window referee
/// was not applied because the root list selects no pageInfo, and stays a diff. Its rows (`requestKey`, `block {
/// height chainId }`, no hash, no `orderIndex`) get an identity by request-key multiset.
#[tokio::test]
async fn e1_f_a_root_list_without_page_info_gets_the_note() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["u", "v"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let r = |rk: &str| {
        json!({"node": {"amount": 1.5, "requestKey": rk,
            "block": {"height": 100, "chainId": "0"}}})
    };
    let page = |edges: Vec<Value>| crate::graphql::Answer {
        body: json!({"data": {"transfers": {"edges": edges}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let (mut a, mut b) = (page(vec![r("u"), r("v")]), page(vec![r("u")]));
    let (d, note) = ctx
        .gql_settle(
            &ctx.targets["a"],
            &serde_json::Map::new(),
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    assert!(!only_hits(&d), "{d:?}");
    assert_eq!(
        note.as_deref(),
        Some("H7 not applied: the root list selects no pageInfo"),
        "{d:?}"
    );
    // The rows' identity: transfers by request-key multiset (no index, no block hash).
    let conn = |rows: Vec<Value>| json!({"pageInfo": {"hasNextPage": false}, "edges": rows});
    let p = crate::graphql_window::prepare_in(
        &conn(vec![r("u"), r("u")]),
        &conn(vec![r("u")]),
        "transfers",
    )
    .unwrap();
    assert!(p
        .a
        .iter()
        .all(|x| x.id.kind == Some(crate::graphql_window::Kind::Transfer)
            && x.id.index.is_none()
            && x.id.block.is_none()));
    assert_eq!(p.a[0].key, p.b[0].key);
}

/// BlocksByHeight's root rows at one height pair by block (chainId, height,
/// hash), not by position after the tie sort (live record #70: the oracle's c0 list is cut, so the
/// text sort put c0 and c19 in another order on each side). c19's lists, complete on both
/// sides, compare as a multiset; c0's cut list is `/~graphql-h6-unfinished` with why.
#[test]
fn e1_g_nested_lists_pair_by_their_parent_block() {
    use crate::graphql::{compare_answers_with, Answer};
    let blk = |chain: u64, total: u64, more: bool, prices: &[&str]| {
        let edges: Vec<Value> = prices
            .iter()
            .map(|p| {
                let ct = format!("2026-01-01T00:00:0{}Z", &p[..1]);
                json!({"node": {"cmd": {"meta": {"creationTime": ct, "gasPrice": p}}}})
            })
            .collect();
        json!({"node": {"transactions": {"totalCount": total,
            "pageInfo": {"hasNextPage": more}, "edges": edges},
            "hash": format!("H{chain}"), "height": 58, "chainId": chain}})
    };
    let page = |edges: Vec<Value>| Answer {
        body: json!({"data": {"completedBlockHeights": {"pageInfo": {"hasNextPage": false},
            "edges": edges}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let mut a = page(vec![
        blk(0, 3, false, &["1e-8", "2e-8", "3e-8"]),
        blk(19, 2, false, &["4e-8", "5e-8"]),
    ]);
    let mut b = page(vec![
        blk(0, 126, true, &["1e-8"]),
        blk(19, 2, false, &["5e-8", "4e-8"]),
    ]);
    let d = compare_answers_with(&mut a, &mut b, u64::MAX, 10_000, &[], false);
    let root = |e: &crate::report::DiffEntry| {
        e.path.ends_with("/node/chainId") || e.path.ends_with("/node/hash")
    };
    assert!(!d.iter().any(root), "parents paired by position: {d:?}");
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_scope::NESTED_MULTISET_PATH),
        "{d:?}"
    );
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_scope::UNFINISHED_PATH),
        "{d:?}"
    );
}

/// A stored GraphQL diff record of ours against the oracle (`a` against `b`), for the
/// referee (every rule settles a stored record).
fn e2_stored(
    stem: &str,
    vars: Value,
    a: Value,
    b: Value,
    diff: Vec<crate::report::DiffEntry>,
) -> crate::report::DiffRecord {
    crate::report::DiffRecord {
        ts: "2026-11-15T09:00:00Z".into(),
        route: format!("graphql:{stem}"),
        request: format!("{stem} {vars}"),
        a_target: "a".into(),
        b_target: "b".into(),
        a_status: Some(200),
        b_status: Some(200),
        a_body_trimmed: a.to_string(),
        b_body_trimmed: b.to_string(),
        diff,
        class: "diff".into(),
        allowlisted: None,
        known_gap: None,
        curl: String::new(),
        note: None,
        body_cap: None,
        a_pages: Some(1),
        a_tip_height: None,
        a_lowest_height: None,
    }
}

/// Writes `recs` as a diff log and runs the referee over it.
async fn e2_referee(
    cfg: CompareConfig,
    dir: &std::path::Path,
    recs: &[crate::report::DiffRecord],
) -> crate::referee::Report {
    e2_referee_capped(cfg, dir, recs, 200).await
}

/// [`e2_referee`] with the run's `--max-reads`.
async fn e2_referee_capped(
    cfg: CompareConfig,
    dir: &std::path::Path,
    recs: &[crate::report::DiffRecord],
    max_reads: usize,
) -> crate::referee::Report {
    let log = dir.join(format!("diffs-e2-{}.jsonl", recs.len()));
    let lines: Vec<String> = recs
        .iter()
        .map(|r| serde_json::to_string(&r.bounded()).unwrap())
        .collect();
    std::fs::write(&log, lines.join("\n") + "\n").unwrap();
    let opts = crate::referee::Opts {
        logs: vec![log],
        max_reads,
        rps: 10,
    };
    crate::referee::run(cfg, &opts).await.unwrap()
}

/// The referee reads a stored record's KNOWN-GAP hits with
/// the live run's request text. #520's shape (a follow-page fault on a P key) and #37's
/// (QFungibleAccount, ours without the oracle's one chain row) are known gaps, never
/// explained; the same fault on another account stays unexplained, and the same missing
/// chain row on QNonFungibleAccount is unexplained too (the NFT half was narrowed out).
#[tokio::test]
async fn e2_pq_the_referee_reads_known_gaps_on_stored_records() {
    use crate::report::{DiffEntry, DiffKind};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let ops = c3_ops(dir.path());
    std::fs::write(
        ops.join("QNonFungibleAccount.graphql"),
        "# kdx: oracle\nquery QNonFungibleAccount($accountName: String!) { nonFungibleAccount(\
         accountName: $accountName) { id accountName chainAccounts { id chainId accountName } } }\n",
    )
    .unwrap();
    std::fs::write(
        ops.join("QFungibleAccount.graphql"),
        "# kdx: oracle\nquery QFungibleAccount($accountName: String!) { fungibleAccount(\
         accountName: $accountName) { accountName chainAccounts { chainId accountName } } }\n",
    )
    .unwrap();
    let cfg = || {
        c3_cfg(
            &nu,
            "http://127.0.0.1:9/graphql",
            "https://oracle.invalid/graphql",
            dir.path(),
            &ops,
            "",
        )
    };
    let fault = vec![DiffEntry {
        path: crate::graphql::FOLLOW_PAGE_FAULT_PATH.into(),
        kind: DiffKind::Changed,
        a: Some(json!({"page": 2, "status": 200,
            "why": r#"errors: [{"message":"request deadline exceeded"}]"#})),
        b: None,
    }];
    let page = json!({"data": {"transfers": {"pageInfo": {"hasNextPage": false}, "edges": []}}});
    let k520 = "af7943004d0b08fe5402c23ec317f7a8d1bdd6ce4cc52414efcf8dbfa68ca256";
    let p = e2_stored(
        "QH7",
        json!({"accountName": k520, "first": 1}),
        page.clone(),
        page.clone(),
        fault.clone(),
    );
    let other = e2_stored(
        "QH7",
        json!({"accountName": "k:0000", "first": 1}),
        page.clone(),
        page,
        fault,
    );
    let nft = |rows: Value| {
        json!({"data": {"nonFungibleAccount": {"id": "n", "accountName": "k:a",
            "chainAccounts": rows}}})
    };
    let fung = |rows: Value| json!({"data": {"fungibleAccount": {"accountName": "k:a", "chainAccounts": rows}}});
    let row = json!({"id": "c8", "chainId": "8", "accountName": "k:a"});
    let frow = |c: &str| json!({"chainId": c, "accountName": "k:a"});
    let q = e2_stored(
        "QFungibleAccount",
        json!({"accountName": "k:a"}),
        fung(json!([frow("1")])),
        fung(json!([frow("1"), frow("8")])),
        vec![DiffEntry {
            path: "/data/fungibleAccount/chainAccounts/1".into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(frow("8")),
        }],
    );
    // The same missing chain row on the NFT operation is unexplained.
    let nq = e2_stored(
        "QNonFungibleAccount",
        json!({"accountName": "k:a"}),
        nft(json!([])),
        nft(json!([row.clone()])),
        vec![DiffEntry {
            path: "/data/nonFungibleAccount/chainAccounts/0".into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(row),
        }],
    );
    let rep = e2_referee(cfg(), dir.path(), &[p, q]).await;
    assert_eq!(
        (rep.explained, rep.unexplained, rep.known_gap),
        (0, 0, 2),
        "{rep:?}"
    );
    assert_eq!(
        rep.by_class
            .get("known-gap: known-gap-p-heavy-account-deadline"),
        Some(&1)
    );
    assert_eq!(
        rep.by_class
            .get("known-gap: known-gap-q-missing-chain-rows"),
        Some(&1)
    );
    assert!(rep.passed(), "a known gap is no unexplained record");
    let rep = e2_referee(cfg(), dir.path(), &[other]).await;
    assert_eq!((rep.unexplained, rep.known_gap), (1, 0), "{rep:?}");
    let rep = e2_referee(cfg(), dir.path(), &[nq]).await;
    assert_eq!((rep.unexplained, rep.known_gap), (1, 0), "{rep:?}");
    assert!(!rep.passed(), "an NFT chain-row difference is unexplained");
}

/// A ctx whose node holds tx `t2` at chain 0 height 100 (block B100, payload P100) with
/// the signed command `cmd`, and tx `t1` at 101.
async fn e2_cmd_ctx(dir: &std::path::Path, cmd: &Value) -> Ctx {
    let mut node = NodeMock::default();
    for (rk, h) in [("t1", 101), ("t2", 100)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, json!([]));
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": "B100", "height": 100, "chainId": 0, "payloadHash": "P100"})],
    );
    let w = json!({"hash": "t2", "sigs": [], "cmd": cmd.to_string()}).to_string();
    node.payloads.insert(
        "P100".into(),
        json!({"transactions": [[kdx_types::hash::b64url_encode(w.as_bytes()), ""]]}),
    );
    let au = ours_fn_server(|_: &Value| json!({"data": {"block": {"chainId": "0"}}})).await;
    gql_ctx_at(node, dir, &au).await
}

/// Settles ours [t1, t2 (node `n2`)] against the oracle's [t1] at root `root` with `doc`.
async fn e2_settle_tx(
    ctx: &Ctx,
    doc: &str,
    root: &str,
    vars: &[(&str, Value)],
    n2: Value,
) -> (Vec<String>, String) {
    let op = crate::graphql::parse_op("QE2", doc, false).unwrap();
    let tx = |rk: &str, h: u64, mut n: Value| {
        let id = crate::graphql::base64_std(format!("Transaction:[\"B{h}\",\"{rk}\"]").as_bytes());
        n["id"] = json!(id);
        n["hash"] = json!(rk);
        json!({"cursor": "c", "node": n})
    };
    let t1 = tx("t1", 101, json!({}));
    let mut a = h7_page(root, false, vec![t1.clone(), tx("t2", 100, n2)]);
    let mut b = h7_page(root, false, vec![t1]);
    let mut vs = h7_vars(&[("first", json!(2))]);
    vs.extend(h7_vars(vars));
    let (d, note) = ctx
        .gql_settle_op(
            &ctx.targets["a"],
            Some(&op),
            &vs,
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    (c3_unexplained(ctx, &d), note.unwrap_or_default())
}

/// (`cmd.payload`): a payload that selects no field of its member is the node's
/// only when the document's fragments select the other member alone. A continuation tx
/// under `... on ExecutionPayload { code }` is `{}`: explained; an exec tx served as `{}`
/// there, or `{}` under both fragments: a diff.
#[tokio::test]
async fn e2_t_a_payload_with_no_field_of_its_member() {
    let dir = tempfile::tempdir().unwrap();
    let doc = |frags: &str| {
        format!(
            "query QE2($first: Int, $after: String) {{ transactions(first: $first, after: \
             $after) {{ totalCount pageInfo {{ hasNextPage endCursor }} edges {{ cursor node {{ \
             id hash cmd {{ nonce payload {{ {frags} }} }} }} }} }} }}"
        )
    };
    let exec_only = doc("... on ExecutionPayload { code }");
    let both = doc("... on ExecutionPayload { code } ... on ContinuationPayload { pactId }");
    let cmd = |payload: Value| {
        json!({"networkId": "mainnet01", "nonce": "n2", "meta": {}, "payload": payload,
            "signers": []})
    };
    let cont = cmd(json!({"cont": {"pactId": "p", "step": 1, "rollback": false,
        "data": {}, "proof": null}}));
    let exec = cmd(json!({"exec": {"code": "(+ 1 2)", "data": {}}}));
    let row = |p: Value| json!({"cmd": {"nonce": "n2", "payload": p}});
    let ctx = e2_cmd_ctx(dir.path(), &cont).await;
    let (un, note) = e2_settle_tx(&ctx, &exec_only, "transactions", &[], row(json!({}))).await;
    assert!(un.is_empty(), "{un:?} {note}");
    let (un, note) = e2_settle_tx(&ctx, &both, "transactions", &[], row(json!({}))).await;
    assert!(!un.is_empty() && note.contains("cmd.payload"), "{note}");
    let ctx = e2_cmd_ctx(dir.path(), &exec).await;
    let (un, note) = e2_settle_tx(&ctx, &exec_only, "transactions", &[], row(json!({}))).await;
    assert!(!un.is_empty() && note.contains("cmd.payload"), "{note}");
}

/// `transactionsByPublicKey(publicKey)` is checked against the signers of the
/// node's command: a signer's key explains the ours-only row; a wrong key is a diff.
#[tokio::test]
async fn e2_u_the_public_key_filter_against_the_nodes_signers() {
    let dir = tempfile::tempdir().unwrap();
    let cmd = json!({"networkId": "mainnet01", "nonce": "n2", "meta": {},
        "payload": {"exec": {"code": "(+ 1 2)", "data": {}}},
        "signers": [{"pubKey": "pk0"}, {"pubKey": "pk1", "clist": []}]});
    let ctx = e2_cmd_ctx(dir.path(), &cmd).await;
    let doc = "query QE2($publicKey: String!, $first: Int, $after: String) { \
               transactionsByPublicKey(publicKey: $publicKey, first: $first, after: $after) { \
               totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash } } } }";
    let root = "transactionsByPublicKey";
    let (un, note) = e2_settle_tx(&ctx, doc, root, &[("publicKey", json!("pk1"))], json!({})).await;
    assert!(un.is_empty(), "{un:?} {note}");
    let (un, note) = e2_settle_tx(&ctx, doc, root, &[("publicKey", json!("pk9"))], json!({})).await;
    assert!(!un.is_empty(), "{note}");
    assert!(note.contains("publicKey: no signer"), "{note}");
}

/// Live: the native pair is labelled with its B target (`gql|native`), and a
/// gap is re-read once in the other order. A re-read that agrees is miner skew; one that
/// still differs stays a diff.
#[tokio::test]
async fn e2_s_the_native_pair_rereads_a_gap_in_the_other_order() {
    use std::sync::atomic::{AtomicUsize, Ordering as O};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let native = serve(Router::new().route(
        "/api/v1/accounts/{a}/balances",
        get(|| async {
            Json(json!({"items": [{"module": "coin", "chain": 0, "balance": "10.904046"}]}))
        }),
    ))
    .await;
    let run = |late: bool| {
        let (nu, native, dir) = (nu.clone(), native.clone(), dir.path().to_path_buf());
        async move {
            let n = Arc::new(AtomicUsize::new(0));
            let gql = ours_fn_server(move |_: &Value| {
                // The first read is a block behind; the re-read (when `late`) has caught up.
                let k = n.fetch_add(1, O::SeqCst);
                let bal = if late && k > 0 { "10.904046" } else { "10.0" };
                json!({"data": {"fungibleAccount": {"chainAccounts": [
                    {"chainId": "0", "balance": bal, "guard": null}]}}})
            })
            .await;
            let own =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
            let allow = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../compare/allowlist.toml");
            let cfg: CompareConfig = toml::from_str(&format!(
                "network = \"mainnet01\"\npairs = [[\"gql\", \"native\"]]\nallowlist = {allow:?}\n\
                 out_dir = {dir:?}\n[node]\nurl = \"{nu}\"\ntimeout_ms = 5000\n[graphql]\n\
                 own_ops_dir = {own:?}\n[targets.gql]\nurl = \"{gql}\"\n\
                 kind = \"kda_indexer_graphql\"\n[targets.native]\nurl = \"{native}\"\n\
                 kind = \"kda_indexer_native\"\n"
            ))
            .unwrap();
            let ctx = Ctx::new(cfg).await.unwrap();
            let op = ctx
                .gql
                .ops
                .iter()
                .find(|o| o.stem == "NodeBalance")
                .unwrap()
                .clone();
            let vars = h7_vars(&[("accountName", json!("k:m"))]);
            ctx.gql_native_balance(&ctx.targets["gql"], &ctx.targets["native"], &op, &vars)
                .await
        }
    };
    let o = run(true).await;
    assert_eq!(o.class, "allowlisted", "{:?}", o.record);
    assert!(o
        .allowlist_ids
        .contains(&"graphql-native-miner-skew".to_string()));
    let rec = o.record.unwrap();
    assert_eq!(rec.b_target, "native");
    let o = run(false).await;
    assert_eq!(o.class, "diff", "{:?}", o.record);
    let rec = o.record.unwrap();
    assert_eq!(rec.b_target, "native");
    assert!(
        rec.diff.iter().any(|e| e.path == "/chain0/balance"),
        "{:?}",
        rec.diff
    );
    // The re-read that still differs is kept as evidence.
    let ev = rec
        .diff
        .iter()
        .find(|e| e.path == "/~graphql-native-reread-differs")
        .unwrap_or_else(|| panic!("the re-read's evidence: {:?}", rec.diff));
    assert!(ev.a.is_some(), "{ev:?}");
}

/// FV day 1: the live re-read agrees when GraphQL's Float equals the native decimal as an
/// f64 (`78366.18873465271` against `78366.188734652711000000000000000000`).
#[tokio::test]
async fn e2_s_the_native_reread_agrees_up_to_f64() {
    use std::sync::atomic::{AtomicUsize, Ordering as O};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let native = serve(Router::new().route(
        "/api/v1/accounts/{a}/balances",
        get(|| async {
            Json(json!({"items": [{"module": "coin", "chain": 0,
                "balance": "78366.188734652711000000000000000000"}]}))
        }),
    ))
    .await;
    let n = Arc::new(AtomicUsize::new(0));
    let gql = ours_fn_server(move |_: &Value| {
        let bal = if n.fetch_add(1, O::SeqCst) > 0 {
            json!(78366.18873465271_f64)
        } else {
            json!(78365.28467607271_f64)
        };
        json!({"data": {"fungibleAccount": {"chainAccounts": [
            {"chainId": "0", "balance": bal, "guard": null}]}}})
    })
    .await;
    let own = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/graphql");
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let dirp = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        "network = \"mainnet01\"\npairs = [[\"gql\", \"native\"]]\nallowlist = {allow:?}\n\
         out_dir = {dirp:?}\n[node]\nurl = \"{nu}\"\ntimeout_ms = 5000\n[graphql]\n\
         own_ops_dir = {own:?}\n[targets.gql]\nurl = \"{gql}\"\n\
         kind = \"kda_indexer_graphql\"\n[targets.native]\nurl = \"{native}\"\n\
         kind = \"kda_indexer_native\"\n"
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let op = ctx
        .gql
        .ops
        .iter()
        .find(|o| o.stem == "NodeBalance")
        .unwrap()
        .clone();
    let vars = h7_vars(&[("accountName", json!("k:m"))]);
    let o = ctx
        .gql_native_balance(&ctx.targets["gql"], &ctx.targets["native"], &op, &vars)
        .await;
    assert_eq!(o.class, "allowlisted", "{:?}", o.record);
    assert!(o
        .allowlist_ids
        .contains(&"graphql-native-miner-skew".to_string()));
}

/// S′'s node: chain 0 at heights 85..=110, block time 30 s apart (height 100 at
/// the record's time). Each height's coinbase pays `k:m` 0.904046 when listed in `cb`, else
/// `k:o`; `txs` gives a height's transactions' events.
fn s_node(cb: &[u64], txs: &[(u64, Vec<Value>)]) -> NodeMock {
    s_node_at(cb, txs, 110, 30)
}

/// [`s_node`] with the tip at `tip` and `spacing` seconds a block (the heights 60 to `tip`).
/// A spacing under 30 s makes the search for the record's height take more steps.
fn s_node_at(cb: &[u64], txs: &[(u64, Vec<Value>)], tip: u64, spacing: i64) -> NodeMock {
    let base: u64 = 1_794_733_200;
    let mut node = NodeMock {
        tip,
        ..NodeMock::default()
    };
    let enc = |v: Value| kdx_types::hash::b64url_encode(v.to_string().as_bytes());
    for h in 60..=tip {
        let t = (base as i64 + (h as i64 - 100) * spacing) as u64 * 1_000_000;
        node.headers.insert(
            (0, h),
            vec![json!({"hash": format!("H{h}"), "height": h, "chainId": 0,
                "creationTime": t, "payloadHash": format!("P{h}")})],
        );
        let miner = if cb.contains(&h) { "k:m" } else { "k:o" };
        let coinbase = json!({"events": [s_transfer("", miner, json!(0.904046))]});
        let outs: Vec<Value> = txs
            .iter()
            .filter(|(x, _)| *x == h)
            .map(|(_, evs)| json!(["", enc(json!({"events": evs}))]))
            .collect();
        node.payloads.insert(
            format!("P{h}"),
            json!({"transactions": outs, "coinbase": enc(coinbase)}),
        );
    }
    node
}

fn s_transfer(from: &str, to: &str, amount: Value) -> Value {
    json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": [from, to, amount]})
}

/// The stored referee over one NodeBalance record of k:m on chain 0: ours' GraphQL `ours`
/// (a JSON number, as stored), native `native`.
async fn s_referee(node: NodeMock, ours: &str, native: &str) -> crate::referee::Report {
    s_referee_capped(node, ours, native, 200).await
}

/// [`s_referee`] with the run's `--max-reads`.
async fn s_referee_capped(
    node: NodeMock,
    ours: &str,
    native: &str,
    max_reads: usize,
) -> crate::referee::Report {
    use crate::report::{DiffEntry, DiffKind};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node).await;
    let ops = c3_ops(dir.path());
    std::fs::copy(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../compare/graphql/NodeBalance.graphql"),
        ops.join("NodeBalance.graphql"),
    )
    .unwrap();
    let cfg = c3_cfg(
        &nu,
        "http://127.0.0.1:9/graphql",
        "https://oracle.invalid/graphql",
        dir.path(),
        &ops,
        "",
    );
    let mut r = e2_stored(
        "NodeBalance",
        json!({"accountName": "k:m"}),
        Value::Null,
        Value::Null,
        vec![DiffEntry {
            path: "/chain0/balance".into(),
            kind: DiffKind::Changed,
            a: Some(serde_json::from_str(ours).unwrap()),
            b: Some(json!(native)),
        }],
    );
    r.b_target = "node".into();
    e2_referee_capped(cfg, dir.path(), &[r], max_reads).await
}

/// The gap native − GraphQL is explained when it equals the account's net
/// change on the node: the sum of its coin TRANSFER events in 1 to 3 consecutive canonical
/// blocks of the record's height window, exact-decimal, with half an f64 ulp on ours' number.
#[tokio::test]
async fn i_s_the_gap_is_the_accounts_net_change_on_the_node() {
    let ok = |rep: &crate::referee::Report, case: &str| {
        assert_eq!((rep.explained, rep.unexplained), (1, 0), "{case}: {rep:?}");
    };
    let no = |rep: &crate::referee::Report, case: &str| {
        assert_eq!((rep.explained, rep.unexplained), (0, 1), "{case}: {rep:?}");
    };
    // (a) #75's shape: one coinbase, ours' 60263.91224935622. The gap is measured
    // from the f64's exact value (2.78e-12 below that text), so the native text is one
    // coinbase above the text; it was one unit (1e-12) more under the text-based measure, a
    // value that is 3.78e-12 from the f64, past its half ulp of 3.64e-12.
    let rep = s_referee(
        s_node(&[100], &[]),
        "60263.91224935622",
        "60264.81629535622",
    )
    .await;
    ok(&rep, "a");
    // (b) a miner block: its coinbase and a fee of 1.08e-5 paid to k:m.
    let fee = vec![(100, vec![s_transfer("k:p", "k:m", json!(0.0000108))])];
    let rep = s_referee(s_node(&[100], &fee), "10.0", "10.9040568").await;
    ok(&rep, "b");
    // A residual of 1e-6 more: unexplained.
    let rep = s_referee(s_node(&[100], &fee), "10.0", "10.9040578").await;
    no(&rep, "b residual");
    // (c) #1711: 25 rows in one block (the coinbase and 24 receive legs), gap
    // 1,667.96549197 + the f64 rounding of ours' number.
    let mut legs: Vec<Value> = (0..23)
        .map(|_| s_transfer("", "k:m", json!(69.5)))
        .collect();
    legs.push(s_transfer("", "k:m", json!({"decimal": "68.56144597"})));
    let rep = s_referee(
        s_node(&[100], &[(100, legs)]),
        "60263.91224935622",
        "61931.87774132622",
    )
    .await;
    ok(&rep, "c");
    // (d) a negative gap equal to a debit of k:m.
    let debit = vec![(100, vec![s_transfer("k:m", "k:x", json!(2.5))])];
    let rep = s_referee(s_node(&[], &debit), "10.0", "7.5").await;
    ok(&rep, "d");
    // Credits of 1.0 in four consecutive blocks and a gap of 4.0: more than 3 blocks.
    let four: Vec<(u64, Vec<Value>)> = (98..=101)
        .map(|h| (h, vec![s_transfer("k:p", "k:m", json!(1.0))]))
        .collect();
    let rep = s_referee(s_node(&[], &four), "10.0", "14.0").await;
    no(&rep, "four blocks");
    let rep = s_referee(s_node(&[], &four), "10.0", "13.0").await;
    ok(&rep, "three of them");
    // Credits at 98 and 101 (gap 2.0) are not consecutive blocks within 3.
    let apart: Vec<(u64, Vec<Value>)> = [98, 101]
        .iter()
        .map(|h| (*h, vec![s_transfer("k:p", "k:m", json!(1.0))]))
        .collect();
    let rep = s_referee(s_node(&[], &apart), "10.0", "12.0").await;
    no(&rep, "non-adjacent blocks");
    // The read stop. The record's read budget (`--max-reads`) ends the window
    // before the credit at its far edge (113): unexplained, the cap named in the reason. With
    // the default budget the same record is explained. (`S_NET_READS` itself, 50 for the cut,
    // the search and the window, is never reached by the constants: at most 8 reads before the
    // window and 42 in it, and the check stops past 50.)
    let far = vec![(113, vec![s_transfer("k:p", "k:m", json!(1.0))])];
    let rep = s_referee_capped(s_node_at(&[], &far, 196, 15), "10.0", "11.0", 25).await;
    no(&rep, "far edge past the read budget");
    assert!(rep.node_reads <= 25, "{rep:?}");
    assert!(
        format!("{:?}", rep.still_unexplained).contains("cap"),
        "the cap reason: {rep:?}"
    );
    let rep = s_referee(s_node_at(&[], &far, 196, 15), "10.0", "11.0").await;
    ok(&rep, "the default budget reads the window");
}

/// The five stored S′ records of re-referee #3 (#117, #384, #524, #554, #584).
/// The gap is measured from the exact value of ours' f64, not from ours' printed shortest
/// text, which can itself be up to half an ulp off the f64. Each pair below is an f64 (ours'
/// GraphQL number) and a native text built from the report's gap and matching run: the
/// residual against the f64's exact value is 1.3 to 4.8e-12, inside its half ulp (3.64e-12,
/// or 7.28e-12 for #384), and 4e-12 to 9e-12 against the shortest text, outside it. Each
/// failed with the text-based measure.
#[tokio::test]
async fn k_s_the_gap_is_measured_from_the_exact_f64() {
    let fee = |x: Value| vec![(100, vec![s_transfer("k:p", "k:m", x)])];
    // #117: h280 a coinbase and 1.08e-5 of fees, h281 a coinbase (1.8081028).
    let rep = s_referee(
        s_node(&[100, 101], &fee(json!(0.0000108))),
        "54284.63192951972",
        "54286.440032319714",
    )
    .await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "#117: {rep:?}");
    // #384: one coinbase (ours in the binade above 65,536: half an ulp 7.28e-12).
    let rep = s_referee(
        s_node(&[100], &[]),
        "108658.8776613048",
        "108659.781707304791",
    )
    .await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "#384: {rep:?}");
    // #524: two coinbases, the node's value above (+3.2e-12 from the f64).
    let rep = s_referee(
        s_node(&[100, 101], &[]),
        "50055.71773775338",
        "50057.525829753384",
    )
    .await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "#524: {rep:?}");
    // #554: two coinbases, the node's value below.
    let rep = s_referee(
        s_node(&[100, 101], &[]),
        "51833.59778194551",
        "51835.405873945504",
    )
    .await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "#554: {rep:?}");
    // #584: a coinbase and 6.33e-5 of fees (0.9041093).
    let rep = s_referee(
        s_node(&[100], &fee(json!(0.0000633))),
        "39715.34511975433",
        "39716.249229054334",
    )
    .await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "#584: {rep:?}");
}

/// Fail closed: the tolerance is still half an ulp of the f64, from its exact
/// value. With one coinbase and ours 54284.63192951972 (half an ulp 3.64e-12), a native that
/// is 0.38 ulp from the exact value is explained; 0.58 ulp below and 0.66 ulp above (the
/// 12-place text cannot sit at exactly 0.6) stay unexplained.
#[tokio::test]
async fn k_s_more_than_half_an_ulp_from_the_exact_f64_stays_unexplained() {
    for (native, explained) in [
        ("54285.53597551972", 1usize),
        ("54285.535975519713", 0),
        ("54285.535975519722", 0),
    ] {
        let rep = s_referee(s_node(&[100], &[]), "54284.63192951972", native).await;
        assert_eq!(rep.explained, explained, "{native}: {rep:?}");
        assert_eq!(rep.unexplained, 1 - explained, "{native}: {rep:?}");
    }
}

/// Stored: a live NodeBalance record (labelled `node`) is miner
/// skew only when its gap is k (1 to 3) coinbases of one amount that the node's canonical
/// blocks in the record's height window pay the account. Here the node pays k:m at heights
/// 100 and 101 (the record's time is height 100's): a gap of one coinbase is explained; three
/// (the node shows two), or a gap that is no multiple, stay unexplained.
#[tokio::test]
async fn e2_s_the_referee_settles_a_stored_native_gap_by_the_nodes_coinbases() {
    use crate::report::{DiffEntry, DiffKind};
    let dir = tempfile::tempdir().unwrap();
    let base: u64 = 1_794_733_200;
    let mut node = NodeMock {
        tip: 110,
        ..NodeMock::default()
    };
    for h in 85..=110u64 {
        let t = (base as i64 + (h as i64 - 100) * 30) as u64 * 1_000_000;
        node.headers.insert(
            (0, h),
            vec![json!({"hash": format!("H{h}"), "height": h, "chainId": 0,
                "creationTime": t, "payloadHash": format!("P{h}")})],
        );
        let miner = if h == 100 || h == 101 { "k:m" } else { "k:o" };
        let cb = json!({"events": [{"name": "TRANSFER", "module": {"name": "coin"},
            "params": ["", miner, 0.904046]}]})
        .to_string();
        node.payloads.insert(
            format!("P{h}"),
            json!({"transactions": [], "coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
        );
    }
    let nu = node_server(node).await;
    let ops = c3_ops(dir.path());
    std::fs::copy(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../compare/graphql/NodeBalance.graphql"),
        ops.join("NodeBalance.graphql"),
    )
    .unwrap();
    let cfg = || {
        c3_cfg(
            &nu,
            "http://127.0.0.1:9/graphql",
            "https://oracle.invalid/graphql",
            dir.path(),
            &ops,
            "",
        )
    };
    let rec = |native: &str| {
        let mut r = e2_stored(
            "NodeBalance",
            json!({"accountName": "k:m"}),
            Value::Null,
            Value::Null,
            vec![DiffEntry {
                path: "/chain0/balance".into(),
                kind: DiffKind::Changed,
                a: Some(json!("10.0")),
                b: Some(json!(native)),
            }],
        );
        r.b_target = "node".into();
        r
    };
    let rep = e2_referee(cfg(), dir.path(), &[rec("10.904046")]).await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "{rep:?}");
    assert_eq!(rep.by_class.get("graphql-native-miner-skew"), Some(&1));
    // (#117's shape): the stored GraphQL balance is a JSON number, read as an
    // exact decimal: native's trailing zeros past 12 places are ignored. A number
    // whose gap is no coinbase multiple stays unexplained.
    for (ours, native, explained) in [
        ("10.0", "10.904046000000000", 1),
        ("10", "10.904046", 1),
        ("10.5", "10.904046", 0),
    ] {
        let mut r = rec(native);
        r.diff[0].a = Some(serde_json::from_str(ours).unwrap());
        let rep = e2_referee(cfg(), dir.path(), &[r]).await;
        assert_eq!(
            (rep.explained, rep.unexplained),
            (explained, 1 - explained),
            "{ours} {native}: {rep:?}"
        );
    }
    // 9.095954 is GraphQL one coinbase above native (a skew leaves GraphQL
    // below native only).
    for native in ["12.712138", "10.5", "9.095954"] {
        let rep = e2_referee(cfg(), dir.path(), &[rec(native)]).await;
        assert_eq!(
            (rep.explained, rep.unexplained),
            (0, 1),
            "{native}: {rep:?}"
        );
    }
    // A record whose live re-read still differed is refused.
    let mut r = rec("10.904046");
    r.diff.push(DiffEntry {
        path: "/~graphql-native-reread-differs".into(),
        kind: DiffKind::Changed,
        a: Some(json!({"reread": "differs"})),
        b: None,
    });
    let rep = e2_referee(cfg(), dir.path(), &[r]).await;
    assert_eq!((rep.explained, rep.unexplained), (0, 1), "{rep:?}");
    // FV day 1: a re-read that agrees up to f64 rendering (GraphQL's Float is the native
    // decimal rounded once) did not differ; the gap is settled like any other. A re-read
    // that differs beyond f64 is still refused.
    for (graphql, explained) in [("10.904046", 1), ("10.904047", 0)] {
        let mut r = rec("10.904046000000000");
        r.diff.push(DiffEntry {
            path: "/~graphql-native-reread-differs".into(),
            kind: DiffKind::Changed,
            a: Some(json!({"reread": [
                {"chain": "0", "native": "10.904046000000000", "graphql": graphql}]})),
            b: None,
        });
        let rep = e2_referee(cfg(), dir.path(), &[r]).await;
        assert_eq!(
            (rep.explained, rep.unexplained),
            (explained, 1 - explained),
            "{graphql}: {rep:?}"
        );
    }
}

/// A `Ctx` for the 2026-12-01 known-class tests: ours (`a`, of `a_kind`) at `a_url`, pairs
/// `pairs`, `field_rules` as given (TOML array text).
async fn known_class_ctx(
    node: NodeMock,
    out: &std::path::Path,
    a_kind: &str,
    a_url: &str,
    pairs: &str,
    field_rules: &str,
) -> Ctx {
    known_class_ctx_t(node, out, a_kind, a_url, pairs, field_rules, 5000).await
}

/// [`known_class_ctx`] with the node client's timeout `node_timeout_ms`.
async fn known_class_ctx_t(
    node: NodeMock,
    out: &std::path::Path,
    a_kind: &str,
    a_url: &str,
    pairs: &str,
    field_rules: &str,
    node_timeout_ms: u64,
) -> Ctx {
    let nu = node_server(node).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = {pairs}
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = {node_timeout_ms}
[graphql]
own_ops_dir = "no-such-dir"
field_rules = {field_rules}
[targets.a]
url = "{a_url}"
kind = "{a_kind}"
[targets.b]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
max_height = 7000000
"#
    ))
    .unwrap();
    cfg.validate().unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// `requestkey=<coinbase>` against the node pair (seen live every hour): the node is not
/// asked. Explained (`not-a-request-key`) only when ours rejects the key with a 4xx and no
/// row; ours answering 200 with a row, or 200 with an empty list, stays `bad-request-key`.
#[tokio::test]
async fn not_a_request_key_is_explained_only_where_ours_rejects_it() {
    let coinbase = "/txs/txs?requestkey=%3Ccoinbase%3E";
    let run_at = |path: &'static str, status: u16, body: &'static str, ctype: &'static str| async move {
        let dir = tempfile::tempdir().unwrap();
        let node = NodeMock::default();
        let calls = node.calls.clone();
        let app = Router::new().fallback(move || async move {
            (
                axum::http::StatusCode::from_u16(status).unwrap(),
                [("content-type", ctype)],
                body,
            )
        });
        let au = serve(app).await;
        let ctx = known_class_ctx(
            node,
            dir.path(),
            "kda_indexer_compat",
            au.trim_end_matches('/'),
            r#"[["a", "node"]]"#,
            "[]",
        )
        .await;
        let req = Request::new(path.into(), Origin::Replay, super::poll_oracle(path));
        let o = ctx.process(&req).await;
        assert_eq!(o.len(), 1);
        // The node is never asked for a key that is not one.
        assert!(
            !calls.lock().unwrap().iter().any(|c| c.contains("poll")),
            "{:?}",
            calls.lock().unwrap()
        );
        (o[0].class.clone(), o[0].allowlist_ids.clone())
    };
    let run = |status, body, ctype| run_at(coinbase, status, body, ctype);
    let (class, ids) = run(404, "Tx not found", "text/plain").await;
    assert_eq!(class, "allowlisted");
    assert_eq!(ids, ["not-a-request-key"]);
    let (class, _) = run(400, "bad request key", "text/plain").await;
    assert_eq!(class, "allowlisted");
    // Near misses: ours serves data, or a 2xx, for a key that is not one.
    let row = r#"[{"requestKey": "<coinbase>", "result": {"status": "success"}}]"#;
    assert_eq!(run(200, row, "application/json").await.0, "bad-request-key");
    assert_eq!(
        run(200, "[]", "application/json").await.0,
        "bad-request-key"
    );
    assert_eq!(run(404, row, "application/json").await.0, "bad-request-key");
    // Review finding 4: a real request key a client percent-encodes (`-` sent as `%2D`) is
    // not a request key as sent, but it decodes to one. Ours rejecting it is not explained.
    let encoded = "/txs/txs?requestkey=76FjB_p0%2DLrq2h4m8gDxxhorAx-f3CNtlQEWLyacxlM";
    assert!(!crate::gen::is_request_key(
        "76FjB_p0%2DLrq2h4m8gDxxhorAx-f3CNtlQEWLyacxlM"
    ));
    assert!(crate::gen::is_request_key(
        "76FjB_p0-Lrq2h4m8gDxxhorAx-f3CNtlQEWLyacxlM"
    ));
    assert_eq!(
        run_at(encoded, 404, "Tx not found", "text/plain").await.0,
        "bad-request-key"
    );
}

/// `blocksFromHeight` (`oracle_orphan_dupes` on a block connection): the oracle repeats a
/// block at one (chain, height) where ours lists one. Without `hash` selected (seen live:
/// chain 16 height 6286451), the equal copies leave once the node has a canonical block
/// there; with `hash` selected, only the rows that are not ours' block, once the node's
/// canonical block there is ours'. Near misses stay.
#[tokio::test]
async fn oracle_orphan_blocks_settled_on_the_nodes_canonical_header() {
    use crate::graphql::Answer;
    use crate::graphql_norm::ORPHAN_DUPES_PATH;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    node.canon.insert((16, 6_286_451), "7Mbp".into());
    node.canon.insert((4, 7_416_212), "FTUV".into());
    // (5, 100): canonical "C5", which is neither ours' nor the oracle's kept copy.
    node.canon.insert((5, 100), "C5".into());
    let ctx = known_class_ctx(
        node,
        dir.path(),
        "kda_indexer_graphql",
        "http://127.0.0.1:9/graphql",
        r#"[["a", "b"]]"#,
        r#"[{ field = "blocksFromHeight", rule = "oracle_orphan_dupes" }]"#,
    )
    .await;
    let ta = &ctx.targets["a"];
    let none = serde_json::Map::new();
    let ans = |rows: Vec<Value>| Answer {
        body: json!({"data": {"blocksFromHeight": {"edges": rows}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let blk = |c: &str, h: u64| json!({"node": {"chainId": c, "height": h}});
    let hb =
        |c: &str, h: u64, hash: &str| json!({"node": {"chainId": c, "height": h, "hash": hash}});
    let edges = |b: &Answer| b.body["data"]["blocksFromHeight"]["edges"].clone();
    // Seen live, no hash selected: chains 15, 14, 16 at 6286449..6286451.
    let ours = || {
        ans(vec![
            blk("16", 6_286_450),
            blk("16", 6_286_451),
            blk("15", 6_286_451),
        ])
    };
    let mut a = ours();
    let mut b = ans(vec![
        blk("16", 6_286_450),
        blk("16", 6_286_451),
        blk("16", 6_286_451),
        blk("15", 6_286_451),
    ]);
    assert_eq!(
        ctx.gql_row_rules(ta, &none, &mut a, &mut b).await,
        [ORPHAN_DUPES_PATH]
    );
    assert_eq!(edges(&b), edges(&ours()));
    // With hashes: the orphan UUwd leaves, ours' FTUV stays.
    let mut a = ans(vec![hb("4", 7_416_212, "FTUV")]);
    let mut b = ans(vec![hb("4", 7_416_212, "UUwd"), hb("4", 7_416_212, "FTUV")]);
    assert_eq!(
        ctx.gql_row_rules(ta, &none, &mut a, &mut b).await,
        [ORPHAN_DUPES_PATH]
    );
    assert_eq!(edges(&b), json!([hb("4", 7_416_212, "FTUV")]));
    // Near miss: ours' block is not the node's canonical one: both copies stay.
    let mut a = ans(vec![hb("5", 100, "X")]);
    let mut b = ans(vec![hb("5", 100, "Y"), hb("5", 100, "X")]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    assert_eq!(edges(&b).as_array().unwrap().len(), 2);
    // Near miss: no canonical block on the node there (above its cut).
    let mut a = ans(vec![blk("3", 7_000_005)]);
    let mut b = ans(vec![blk("3", 7_000_005), blk("3", 7_000_005)]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    // Near miss: the copies differ in a selected field (no hash): both stay.
    let ev = |n: u64| json!({"node": {"chainId": "16", "height": 6_286_451, "events": {"totalCount": n}}});
    let mut a = ans(vec![ev(2)]);
    let mut b = ans(vec![ev(2), ev(3)]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    // Near miss: ours lists no block there (ours lacks the canonical block): the oracle's stay.
    let mut a = ans(vec![blk("15", 6_286_451)]);
    let mut b = ans(vec![
        blk("16", 6_286_451),
        blk("16", 6_286_451),
        blk("15", 6_286_451),
    ]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    // Near miss: a single oracle-only block beside ours (two different hashes, ours not
    // among the oracle's): nothing.
    let mut a = ans(vec![hb("4", 7_416_212, "FTUV")]);
    let mut b = ans(vec![hb("4", 7_416_212, "UUwd"), hb("4", 7_416_212, "ZZZZ")]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
}

/// `oracle_orphan_dupes` on `blocksFromHeight`, the near misses the review listed (finding 5):
/// a node read that fails or times out, a spent node-read budget, a hash on some rows only,
/// ours listing two blocks at one (chain, height), and the oracle repeating ours' hash. Each
/// leaves the oracle's rows as they were (the difference stays reported).
#[tokio::test]
async fn oracle_orphan_blocks_near_misses_leave_the_rows() {
    use crate::graphql::Answer;
    let ans = |rows: Vec<Value>| Answer {
        body: json!({"data": {"blocksFromHeight": {"edges": rows}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let blk = |c: &str, h: u64| json!({"node": {"chainId": c, "height": h}});
    let hb =
        |c: &str, h: u64, hash: &str| json!({"node": {"chainId": c, "height": h, "hash": hash}});
    let edges = |b: &Answer| b.body["data"]["blocksFromHeight"]["edges"].clone();
    let rules = r#"[{ field = "blocksFromHeight", rule = "oracle_orphan_dupes" }]"#;
    let none = serde_json::Map::new();
    let node = |fail: bool, stall: u64| {
        let mut n = NodeMock {
            tip: 7_000_000,
            branch_fail: fail,
            branch_stall_ms: stall,
            ..NodeMock::default()
        };
        n.canon.insert((16, 6_286_451), "7Mbp".into());
        n.canon.insert((4, 7_416_212), "FTUV".into());
        n
    };
    // Hash-less copies (the live shape): the node's read fails, times out, or the budget is
    // spent. No canonical header is known, so nothing is dropped.
    for (fail, stall, spent) in [(true, 0, false), (false, 2_000, false), (false, 0, true)] {
        let dir = tempfile::tempdir().unwrap();
        let ctx = known_class_ctx_t(
            node(fail, stall),
            dir.path(),
            "kda_indexer_graphql",
            "http://127.0.0.1:9/graphql",
            r#"[["a", "b"]]"#,
            rules,
            300,
        )
        .await;
        if spent {
            ctx.gql
                .node_budget
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
        let ta = &ctx.targets["a"];
        let mut a = ans(vec![blk("16", 6_286_451)]);
        let oracle = vec![blk("16", 6_286_451), blk("16", 6_286_451)];
        let mut b = ans(oracle.clone());
        let hits = ctx.gql_row_rules(ta, &none, &mut a, &mut b).await;
        assert!(
            hits.is_empty(),
            "fail {fail} stall {stall} spent {spent}: {hits:?}"
        );
        assert_eq!(edges(&b), json!(oracle));
        // The same with hashes: the orphan UUwd stays beside ours' FTUV.
        let mut a = ans(vec![hb("4", 7_416_212, "FTUV")]);
        let oracle = vec![hb("4", 7_416_212, "UUwd"), hb("4", 7_416_212, "FTUV")];
        let mut b = ans(oracle.clone());
        assert!(ctx
            .gql_row_rules(ta, &none, &mut a, &mut b)
            .await
            .is_empty());
        assert_eq!(edges(&b), json!(oracle));
    }
    // A node that answers: the shape cases.
    let dir = tempfile::tempdir().unwrap();
    let ctx = known_class_ctx(
        node(false, 0),
        dir.path(),
        "kda_indexer_graphql",
        "http://127.0.0.1:9/graphql",
        r#"[["a", "b"]]"#,
        rules,
    )
    .await;
    let ta = &ctx.targets["a"];
    let cases: Vec<(Vec<Value>, Vec<Value>)> = vec![
        // A hash on some of the oracle's rows only.
        (
            vec![hb("4", 7_416_212, "FTUV")],
            vec![hb("4", 7_416_212, "FTUV"), blk("4", 7_416_212)],
        ),
        // Ours with a hash, the oracle's rows without.
        (
            vec![hb("4", 7_416_212, "FTUV")],
            vec![blk("4", 7_416_212), blk("4", 7_416_212)],
        ),
        // Ours without a hash, the oracle's rows with.
        (
            vec![blk("4", 7_416_212)],
            vec![hb("4", 7_416_212, "UUwd"), hb("4", 7_416_212, "FTUV")],
        ),
        // Ours lists two blocks at one (chain, height).
        (
            vec![blk("16", 6_286_451), blk("16", 6_286_451)],
            vec![
                blk("16", 6_286_451),
                blk("16", 6_286_451),
                blk("16", 6_286_451),
            ],
        ),
        (
            vec![hb("4", 7_416_212, "FTUV"), hb("4", 7_416_212, "UUwd")],
            vec![
                hb("4", 7_416_212, "FTUV"),
                hb("4", 7_416_212, "UUwd"),
                hb("4", 7_416_212, "QQQQ"),
            ],
        ),
        // The oracle repeats ours' hash (two rows carry FTUV, one UUwd).
        (
            vec![hb("4", 7_416_212, "FTUV")],
            vec![
                hb("4", 7_416_212, "FTUV"),
                hb("4", 7_416_212, "FTUV"),
                hb("4", 7_416_212, "UUwd"),
            ],
        ),
        (
            vec![hb("4", 7_416_212, "FTUV")],
            vec![hb("4", 7_416_212, "FTUV"), hb("4", 7_416_212, "FTUV")],
        ),
    ];
    for (ours, oracle) in cases {
        let mut a = ans(ours.clone());
        let mut b = ans(oracle.clone());
        let hits = ctx.gql_row_rules(ta, &none, &mut a, &mut b).await;
        assert!(hits.is_empty(), "{ours:?} / {oracle:?}: {hits:?}");
        assert_eq!(edges(&b), json!(oracle));
    }
}

/// A continuation's `payload.data` (seen live: WSt_lYb6..., ours the node's cont.data, the
/// oracle `"{}"`): explained only when the oracle sends exactly `"{}"` and ours, parsed,
/// is the node's `cont.data`.
#[tokio::test]
async fn cont_payload_data_only_where_ours_is_the_nodes_cont_data() {
    use crate::graphql_window::CONT_PAYLOAD_DATA_PATH;
    use kdx_types::hash::b64url_encode;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    let cmd = |rk: &str, payload: Value| {
        let c = json!({"payload": payload, "meta": {"chainId": "0"}}).to_string();
        let w = json!({"hash": rk, "sigs": [], "cmd": c}).to_string();
        json!([b64url_encode(w.as_bytes()), b64url_encode(b"{}")])
    };
    let cont = |data: Value| json!({"cont": {"pactId": "p", "step": 1, "rollback": false, "data": data, "proof": null}});
    let data = json!({"buyer": "k:40", "quote": {"price": 1}});
    node.payloads.insert(
        "PP".into(),
        json!({"transactions": [cmd("c3", cont(data.clone()))]}),
    );
    node.headers.insert(
        (0, 50),
        vec![json!({"hash": "BP", "height": 50, "payloadHash": "PP"})],
    );
    let (k, v) = h7_poll("c3", "BP", 50, json!([]));
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let tx = |data: &str| crate::graphql::Answer {
        body: json!({"data": {"transaction": {"hash": "c3",
            "cmd": {"meta": {"chainId": "0"}, "payload": {"data": data}}}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let vars = serde_json::Map::new();
    let settle = |mut a: crate::graphql::Answer, mut b: crate::graphql::Answer| {
        let (ctx, vars) = (&ctx, &vars);
        async move {
            ctx.gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let only_hits = |d: &[crate::report::DiffEntry]| d.iter().all(|e| e.path.starts_with("/~"));
    // Ours in another key order than the node's text: equal by value.
    let d = settle(tx(r#"{"quote":{"price":1},"buyer":"k:40"}"#), tx("{}")).await;
    assert!(only_hits(&d), "{d:?}");
    assert!(d.iter().any(|e| e.path == CONT_PAYLOAD_DATA_PATH), "{d:?}");
    // Near miss: ours is not the node's value.
    let d = settle(tx(r#"{"buyer":"k:41","quote":{"price":1}}"#), tx("{}")).await;
    assert!(!only_hits(&d), "{d:?}");
    // Near miss: a number in another form (1.0 against the node's 1).
    let d = settle(tx(r#"{"buyer":"k:40","quote":{"price":1.0}}"#), tx("{}")).await;
    assert!(!only_hits(&d), "{d:?}");
    // Near miss: the oracle sends another value than "{}".
    let d = settle(
        tx(r#"{"buyer":"k:40","quote":{"price":1}}"#),
        tx(r#"{"buyer":"k:40"}"#),
    )
    .await;
    assert!(!only_hits(&d), "{d:?}");
}

/// The continuation `payload.data` rule when the node cannot answer (review finding 5): a
/// failed `/poll`, a block whose header the node does not hold, and a payload the node does
/// not serve. Ours equal to what the node would have said is not enough without the read:
/// the difference stays reported.
#[tokio::test]
async fn cont_payload_data_stays_when_the_node_read_fails() {
    use crate::graphql_window::CONT_PAYLOAD_DATA_PATH;
    use kdx_types::hash::b64url_encode;
    let data = json!({"buyer": "k:40", "quote": {"price": 1}});
    let cmd = |rk: &str, payload: Value| {
        let c = json!({"payload": payload, "meta": {"chainId": "0"}}).to_string();
        let w = json!({"hash": rk, "sigs": [], "cmd": c}).to_string();
        json!([b64url_encode(w.as_bytes()), b64url_encode(b"{}")])
    };
    let cont =
        json!({"cont": {"pactId": "p", "step": 1, "rollback": false, "data": data, "proof": null}});
    // (poll fails, header held, payload served)
    for (poll_fail, header, payload) in [
        (true, true, true),
        (false, false, true),
        (false, true, false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut node = NodeMock {
            poll_fail,
            ..NodeMock::default()
        };
        if payload {
            node.payloads.insert(
                "PP".into(),
                json!({"transactions": [cmd("c3", cont.clone())]}),
            );
        }
        if header {
            node.headers.insert(
                (0, 50),
                vec![json!({"hash": "BP", "height": 50, "payloadHash": "PP"})],
            );
        }
        let (k, v) = h7_poll("c3", "BP", 50, json!([]));
        node.polls.insert(k, v);
        let ctx = gql_ctx(node, dir.path()).await;
        let tx = |data: &str| crate::graphql::Answer {
            body: json!({"data": {"transaction": {"hash": "c3",
                "cmd": {"meta": {"chainId": "0"}, "payload": {"data": data}}}}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let vars = serde_json::Map::new();
        let mut a = tx(r#"{"buyer":"k:40","quote":{"price":1}}"#);
        let mut b = tx("{}");
        let (d, _) = ctx
            .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
            .await;
        let case = format!("poll_fail {poll_fail} header {header} payload {payload}");
        assert!(
            !d.iter().any(|e| e.path == CONT_PAYLOAD_DATA_PATH),
            "{case}: {d:?}"
        );
        assert!(d.iter().any(|e| !e.path.starts_with("/~")), "{case}: {d:?}");
    }
}

/// A payload member the node serves as an explicit null is absent, in the class switch too:
/// an exec whose `cont` is null is an exec (`exec.data`, explained against any oracle value),
/// not a continuation (which only the oracle's `"{}"` explains); and a continuation whose
/// `exec` is null is read from its `cont`.
#[tokio::test]
async fn payload_data_class_follows_the_non_null_member() {
    use crate::graphql_window::{CONT_PAYLOAD_DATA_PATH, EXEC_PAYLOAD_DATA_PATH};
    use kdx_types::hash::b64url_encode;
    let data = json!({"buyer": "k:40"});
    let exec = json!({"exec": {"code": "(+ 1 2)", "data": data}, "cont": null});
    let cont = json!({"exec": null,
        "cont": {"pactId": "p", "step": 1, "rollback": false, "data": data, "proof": null}});
    let ours_data = r#"{"buyer":"k:40"}"#;
    // (node payload, oracle's data, the hit path expected, or None: the difference stays)
    let cases = [
        (
            "exec, cont null, oracle {}",
            &exec,
            "{}",
            Some(EXEC_PAYLOAD_DATA_PATH),
        ),
        (
            "exec, cont null, other oracle value",
            &exec,
            r#"{"x":1}"#,
            Some(EXEC_PAYLOAD_DATA_PATH),
        ),
        (
            "cont, exec null, oracle {}",
            &cont,
            "{}",
            Some(CONT_PAYLOAD_DATA_PATH),
        ),
        (
            "cont, exec null, other oracle value",
            &cont,
            r#"{"x":1}"#,
            None,
        ),
    ];
    for (case, payload, oracle, hit) in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut node = NodeMock::default();
        let c = json!({"payload": payload, "meta": {"chainId": "0"}}).to_string();
        let w = json!({"hash": "c3", "sigs": [], "cmd": c}).to_string();
        node.payloads.insert(
            "PP".into(),
            json!({"transactions": [json!([b64url_encode(w.as_bytes()), b64url_encode(b"{}")])]}),
        );
        node.headers.insert(
            (0, 50),
            vec![json!({"hash": "BP", "height": 50, "payloadHash": "PP"})],
        );
        let (k, v) = h7_poll("c3", "BP", 50, json!([]));
        node.polls.insert(k, v);
        let ctx = gql_ctx(node, dir.path()).await;
        let tx = |data: &str| crate::graphql::Answer {
            body: json!({"data": {"transaction": {"hash": "c3",
                "cmd": {"meta": {"chainId": "0"}, "payload": {"data": data}}}}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        };
        let vars = serde_json::Map::new();
        let (mut a, mut b) = (tx(ours_data), tx(oracle));
        let (d, _) = ctx
            .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
            .await;
        let hits: Vec<&str> = d
            .iter()
            .filter(|e| e.path.starts_with("/~"))
            .map(|e| e.path.as_str())
            .collect();
        match hit {
            Some(p) => {
                assert_eq!(hits, vec![p], "{case}: {d:?}");
                assert!(d.iter().all(|e| e.path.starts_with("/~")), "{case}: {d:?}");
            }
            None => {
                assert!(hits.is_empty(), "{case}: {d:?}");
                assert!(d.iter().any(|e| !e.path.starts_with("/~")), "{case}: {d:?}");
            }
        }
    }
}

/// One compare of `path` against a mock ours (`kda_indexer_compat`) and a mock stock
/// (`chainweb_data`) answering the given status and body: the record's class.
async fn rest_compare_class(
    path: &'static str,
    (sa, a_body): (u16, &'static str),
    (sb, b_body): (u16, &'static str),
) -> String {
    let dir = tempfile::tempdir().unwrap();
    let side = |status: u16, body: &'static str| {
        Router::new().fallback(move || async move {
            (
                axum::http::StatusCode::from_u16(status).unwrap(),
                [("content-type", "application/json")],
                body,
            )
        })
    };
    let (nu, au, bu) = (
        node_server(NodeMock::default()).await,
        serve(side(sa, a_body)).await,
        serve(side(sb, b_body)).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{bu}"
kind = "chainweb_data"
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    compare(&ctx, path).await.0
}

/// `/txs/account/{account}` with ours' `next` cursor (seen live 2026-12-01: chainweb-data
/// answers 500, it cannot read our cursor; ours 200 with rows): `oracle-fault`, never
/// `match`, and only there. Ours failing, a stock status other than 5xx, or a request
/// without our cursor stays a normal compare.
#[tokio::test]
async fn account_oracle_fault_only_on_our_cursor_and_ours_answering_well() {
    let ours_rows = r#"[{"amount":"20.0","blockHash":"rW7X","chain":2,"height":7453371,"idx":0,"requestKey":"3efs","token":"coin"}]"#;
    let run = rest_compare_class;
    let ours_cursor = "/txs/account/w:EY2C:keys-any?limit=100&next=AQBxursCABAAAACtbtcs";
    assert!(super::has_our_cursor(ours_cursor));
    assert_eq!(
        run(ours_cursor, (200, ours_rows), (500, "Something went wrong")).await,
        "oracle-fault"
    );
    assert_eq!(
        run(ours_cursor, (200, "[]"), (502, "")).await,
        "oracle-fault"
    );
    // Near misses: ours answers no list, ours a 4xx, stock a 4xx, stock 200 with other rows,
    // no cursor, a cursor that is not ours (stock's own format).
    assert_ne!(
        run(ours_cursor, (200, "not json"), (500, "x")).await,
        "oracle-fault"
    );
    assert_eq!(
        run(ours_cursor, (400, "invalid cursor"), (500, "x")).await,
        "diff"
    );
    // Stock 400 without data (chainweb-data's "Invalid next token") is the same oracle fault;
    // a 400 that carries data, and every other 4xx, is a normal compare: whatever the
    // allowlist says of it, it is not this class.
    assert_eq!(
        run(ours_cursor, (200, ours_rows), (400, "Invalid next token")).await,
        "oracle-fault"
    );
    let c = run(ours_cursor, (200, ours_rows), (400, r#"{"error":"x"}"#)).await;
    assert!(c != "oracle-fault" && c != "match", "{c}");
    // The 400 must name the cursor: "Invalid next token" as a substring, any case. A 400 for
    // any other reason (a limit ours may wrongly accept) stays a compare.
    for body in ["error: INVALID NEXT TOKEN.", "invalid Next Token: abc"] {
        assert_eq!(
            run(ours_cursor, (200, ours_rows), (400, body)).await,
            "oracle-fault",
            "{body}"
        );
    }
    for body in [
        "Invalid limit",
        "Bad Request",
        "",
        "invalid next",
        "next token",
    ] {
        let c = run(ours_cursor, (200, ours_rows), (400, body)).await;
        assert!(c != "oracle-fault" && c != "match", "{body:?}: {c}");
    }
    for sb in [401, 403, 404, 409, 422, 429, 499] {
        let c = run(ours_cursor, (200, ours_rows), (sb, "x")).await;
        assert!(c != "oracle-fault" && c != "match", "{sb}: {c}");
    }
    let c = run(ours_cursor, (200, ours_rows), (200, "[]")).await;
    assert!(c != "oracle-fault" && c != "match", "{c}");
    let no_cursor = "/txs/account/w:EY2C:keys-any?limit=100";
    let c = run(no_cursor, (200, ours_rows), (500, "x")).await;
    assert!(c != "oracle-fault" && c != "match", "{c}");
    let stock_cursor = "/txs/account/w:EY2C:keys-any?limit=100&next=NzQ1MzM3MSwzZWZzLDA";
    assert!(!super::has_our_cursor(stock_cursor));
    let c = run(stock_cursor, (200, ours_rows), (500, "x")).await;
    assert!(c != "oracle-fault" && c != "match", "{c}");
}

/// `/txs/events` and `/txs/search` with ours' `next` cursor (seen live 2026-12-03:
/// chainweb-data answers `500 Something went wrong` in under 1 ms, ours a 200 list): the same
/// `oracle-fault` gate as `/txs/account`. Ours failing, a stock 5xx that carries data, or a
/// request without our cursor stays a normal compare, never `oracle-fault` and never `match`.
#[tokio::test]
async fn events_and_search_oracle_fault_only_on_our_cursor_and_ours_answering_well() {
    let ours_rows = r#"[{"blockHash":"rW7X","chain":2,"height":7453371,"idx":0,"requestKey":"3efs","name":"TRANSFER"}]"#;
    let stock_rows = r#"[{"blockHash":"zzzz","chain":2,"height":7453371,"idx":0,"requestKey":"other","name":"TRANSFER"}]"#;
    for base in [
        "/txs/events?search=x&limit=100",
        "/txs/search?search=x&limit=100",
    ] {
        let with = |cursor: &str| format!("{base}&next={cursor}");
        let ours_cursor: &'static str = Box::leak(with("AQBxhbICAAEAAAPLvuva").into_boxed_str());
        assert!(super::has_our_cursor(ours_cursor));
        assert_eq!(
            rest_compare_class(ours_cursor, (200, ours_rows), (500, "Something went wrong")).await,
            "oracle-fault",
            "{base}"
        );
        assert_eq!(
            rest_compare_class(ours_cursor, (200, "[]"), (502, "")).await,
            "oracle-fault",
            "{base}"
        );
        // Ours failing too: ours' own error (`a-error`), not the oracle's fault.
        assert_eq!(
            rest_compare_class(
                ours_cursor,
                (500, "Something went wrong"),
                (500, "Something went wrong")
            )
            .await,
            "a-error",
            "{base}"
        );
        assert_eq!(
            rest_compare_class(ours_cursor, (400, "invalid cursor"), (500, "x")).await,
            "diff",
            "{base}"
        );
        // Ours answers no list.
        let c = rest_compare_class(ours_cursor, (200, "not json"), (500, "x")).await;
        assert_ne!(c, "oracle-fault", "{base}");
        // Stock 400 "Invalid next token" (seen live 2026-12-03 on all three hosts): the same
        // oracle fault, only with ours' cursor, ours a 2xx list and stock's 400 without data.
        assert_eq!(
            rest_compare_class(ours_cursor, (200, ours_rows), (400, "Invalid next token")).await,
            "oracle-fault",
            "{base}"
        );
        let c =
            rest_compare_class(ours_cursor, (200, "not json"), (400, "Invalid next token")).await;
        assert_ne!(c, "oracle-fault", "{base}");
        // Only a 400 that names the cursor (substring, any case); any other 400 is compared.
        assert_eq!(
            rest_compare_class(
                ours_cursor,
                (200, ours_rows),
                (400, "oops: invalid NEXT token")
            )
            .await,
            "oracle-fault",
            "{base}"
        );
        for body in ["Invalid limit", "Bad Request", ""] {
            let c = rest_compare_class(ours_cursor, (200, ours_rows), (400, body)).await;
            assert!(c != "oracle-fault" && c != "match", "{base} {body:?}: {c}");
        }
        // Ours rejecting the cursor too: a normal compare of two 400s, never this class.
        let c = rest_compare_class(ours_cursor, (400, "bad"), (400, "Invalid next token")).await;
        assert_ne!(c, "oracle-fault", "{base}");
        let c = rest_compare_class(ours_cursor, (200, ours_rows), (400, stock_rows)).await;
        assert!(c != "oracle-fault" && c != "match", "{base}: {c}");
        let c = rest_compare_class(
            Box::leak(base.to_string().into_boxed_str()),
            (200, ours_rows),
            (400, "Invalid next token"),
        )
        .await;
        assert!(c != "oracle-fault" && c != "match", "{base}: {c}");
        // Never another 4xx.
        for sb in [401, 403, 404, 422, 429] {
            let c =
                rest_compare_class(ours_cursor, (200, ours_rows), (sb, "Invalid next token")).await;
            assert!(c != "oracle-fault" && c != "match", "{base} {sb}: {c}");
        }
        // A 5xx that carries data is compared as usual: never an oracle fault, never equal.
        let c = rest_compare_class(ours_cursor, (200, ours_rows), (500, stock_rows)).await;
        assert!(c != "oracle-fault" && c != "match", "{base}: {c}");
        // Without our cursor, or with stock's own format: a normal diff.
        let c = rest_compare_class(
            Box::leak(base.to_string().into_boxed_str()),
            (200, ours_rows),
            (500, "Something went wrong"),
        )
        .await;
        assert!(c != "oracle-fault" && c != "match", "{base}: {c}");
        let stock_cursor: &'static str = Box::leak(with("NzQ1MzM3MSwzZWZzLDA").into_boxed_str());
        assert!(!super::has_our_cursor(stock_cursor));
        let c = rest_compare_class(stock_cursor, (200, ours_rows), (500, "x")).await;
        assert!(c != "oracle-fault" && c != "match", "{base}: {c}");
    }
    // `/txs/recent` takes no `next`: the gate does not apply there.
    let c = rest_compare_class(
        "/txs/recent?next=AQBxhbICAAEAAAPLvuva",
        (200, ours_rows),
        (500, "Something went wrong"),
    )
    .await;
    assert!(c != "oracle-fault" && c != "match", "recent: {c}");
}

/// The oracle's server fault (seen live 2026-12-01: `blocksFromHeight` with an `after`
/// cursor, stock 500): `oracle-fault` (the hourly check's stock-unavailable, never equal)
/// only where the oracle gave no data and ours answered well, a 2xx with every root in a
/// `data` object and no `errors`. Ours with errors, without data, with `{"data":{}}` or a
/// null root, or a 4xx is a diff. A partial oracle answer (data beside an
/// `INTERNAL_SERVER_ERROR`, or a 5xx with data) is compared as usual, so ours' wrong rows
/// stay an unexplained diff. The same gate holds where the oracle did not answer at all
/// (`b-error`: here a 502 HTML page).
#[tokio::test]
async fn oracle_fault_only_where_ours_answered_well() {
    use crate::graphql::ORACLE_FAULT_OURS_UNCHECKED_PATH;
    use axum::http::StatusCode;
    let dir = tempfile::tempdir().unwrap();
    // `accountName` is `<ours mode>|<stock mode>`.
    let mode = |req: &Value, i: usize| -> String {
        let n = req["variables"]["accountName"].as_str().unwrap_or("");
        n.split('|').nth(i).unwrap_or("").to_string()
    };
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            let rows = json!({"data": {"transfers": {
                "totalCount": 1,
                "pageInfo": {"hasNextPage": false, "endCursor": null},
                "edges": [{"cursor": "c1", "node": {"requestKey": "k1"}}]}}});
            match mode(&req, 0).as_str() {
                "errors" => {
                    Json(json!({"errors": [{"message": "x"}], "data": null})).into_response()
                }
                "partial" => {
                    let mut v = rows;
                    v["errors"] = json!([{"message": "COUNT_TIMEOUT"}]);
                    Json(v).into_response()
                }
                "no-data" => Json(json!({})).into_response(),
                "empty-data" => Json(json!({"data": {}})).into_response(),
                "null-root" => Json(json!({"data": {"transfers": null}})).into_response(),
                "bad-input" => (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"errors": [{"message": "x"}]})),
                )
                    .into_response(),
                _ => Json(rows).into_response(),
            }
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            let isr = json!([{"message": "boom", "path": ["transfers", "edges", 0, "node", "x"],
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]);
            let other = json!({"transfers": {
                "totalCount": 1,
                "pageInfo": {"hasNextPage": false, "endCursor": null},
                "edges": [{"cursor": "c1", "node": {"requestKey": "OTHER"}}]}});
            match mode(&req, 1).as_str() {
                "isr" => Json(json!({"data": null, "errors": isr})).into_response(),
                "isr-null-root" => {
                    Json(json!({"data": {"transfers": null}, "errors": isr})).into_response()
                }
                // The reviewer's probe: a partial answer, rows beside an ISR.
                "isr-partial" => Json(json!({"data": other, "errors": isr})).into_response(),
                "500-data" => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"data": other, "errors": [{"message": "Unexpected error."}]})),
                )
                    .into_response(),
                "html502" => (
                    StatusCode::BAD_GATEWAY,
                    [("content-type", "text/html")],
                    "<html>502 Bad Gateway</html>",
                )
                    .into_response(),
                _ => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"errors": [{"message": "Unexpected error."}]})),
                )
                    .into_response(),
            }
        }),
    );
    let au = format!("{}graphql", serve(ours).await);
    let bu = format!("{}graphql", serve(stock).await);
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let op = h7_op("transfers");
    // (ours|stock, the class, the one diff path where the class is `diff` and it is pinned)
    let unchecked = Some(ORACLE_FAULT_OURS_UNCHECKED_PATH);
    for (modes, want, path) in [
        ("well|500", "oracle-fault", None),
        ("well|isr", "oracle-fault", None),
        ("well|isr-null-root", "oracle-fault", None),
        ("errors|500", "diff", unchecked),
        ("partial|500", "diff", unchecked),
        ("no-data|500", "diff", unchecked),
        ("empty-data|500", "diff", unchecked),
        ("null-root|500", "diff", unchecked),
        ("empty-data|isr", "diff", unchecked),
        // Ours' 4xx stops at its own first-page fault before the oracle is read.
        ("bad-input|500", "diff", Some("/~graphql-first-page-fault")),
        // Near misses: the oracle gave data, so ours' wrong rows are compared and reported.
        ("well|isr-partial", "diff", None),
        ("well|500-data", "diff", None),
        // The oracle did not answer: `b-error` only where ours answered well.
        ("well|html502", "b-error", None),
        ("errors|html502", "diff", unchecked),
        ("empty-data|html502", "diff", unchecked),
    ] {
        let vars = h7_vars(&[("accountName", json!(modes)), ("first", json!(1))]);
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, want, "{modes}: {o:?}");
        let rec = o.record.unwrap();
        match path {
            Some(p) => {
                assert_eq!(rec.diff.len(), 1, "{modes}: {rec:?}");
                assert_eq!(rec.diff[0].path, p, "{modes}");
            }
            None if want == "diff" => {
                assert!(
                    rec.diff.iter().any(|d| d.path.contains("requestKey")),
                    "{modes}: {rec:?}"
                );
            }
            None => {}
        }
    }
}

/// A multi-root document (one root under an alias): the oracle failing one root and answering
/// the other is compared (ours' wrong rows under the other root stay a diff); every root null
/// is `oracle-fault`; ours leaving out a root (by response key) against that fault is the
/// unchecked diff.
#[tokio::test]
async fn oracle_fault_multi_root_needs_every_root_null() {
    use crate::graphql::ORACLE_FAULT_OURS_UNCHECKED_PATH;
    let dir = tempfile::tempdir().unwrap();
    let conn = |rk: &str| {
        json!({"totalCount": 1, "pageInfo": {"hasNextPage": false, "endCursor": null},
            "edges": [{"cursor": "c1", "node": {"requestKey": rk}}]})
    };
    let mode = |req: &Value, i: usize| -> String {
        let n = req["variables"]["accountName"].as_str().unwrap_or("");
        n.split('|').nth(i).unwrap_or("").to_string()
    };
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            match mode(&req, 0).as_str() {
                "missing-root" => Json(json!({"data": {"transfers": conn("k1")}})),
                _ => Json(json!({"data": {"transfers": conn("k1"), "other": conn("k2")}})),
            }
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            let isr = json!([{"message": "boom", "path": ["transfers"],
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]);
            match mode(&req, 1).as_str() {
                "one-fails" => Json(json!({"data": {"transfers": null, "other": conn("OTHER")},
                    "errors": isr})),
                _ => Json(json!({"data": {"transfers": null, "other": null}, "errors": isr})),
            }
        }),
    );
    let au = format!("{}graphql", serve(ours).await);
    let bu = format!("{}graphql", serve(stock).await);
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let sel = "totalCount pageInfo { hasNextPage endCursor } edges { cursor node { requestKey } }";
    let q = format!(
        "query QM($accountName: String, $first: Int) {{ transfers(accountName: $accountName, \
         first: $first) {{ {sel} }} other: transfers(accountName: $accountName, first: $first) \
         {{ {sel} }} }}"
    );
    let op = crate::graphql::parse_op("QM", &q, false).unwrap();
    for (modes, want) in [
        ("well|all-null", "oracle-fault"),
        ("well|one-fails", "diff"),
        ("missing-root|all-null", "diff"),
    ] {
        let vars = h7_vars(&[("accountName", json!(modes)), ("first", json!(1))]);
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, want, "{modes}: {o:?}");
        if modes == "missing-root|all-null" {
            let rec = o.record.unwrap();
            assert_eq!(rec.diff.len(), 1, "{modes}: {rec:?}");
            assert_eq!(
                rec.diff[0].path, ORACLE_FAULT_OURS_UNCHECKED_PATH,
                "{modes}"
            );
        }
    }
}

/// The `pactQuery` lane: the oracle not answering (a 502 that is not JSON) is `b-error` (the
/// hourly check's stock-unavailable) only where ours answered well; ours answering errors, no
/// data or a null root is the unchecked diff, as in the oracle lane.
#[tokio::test]
async fn pact_b_error_only_where_ours_answered_well() {
    use crate::graphql::ORACLE_FAULT_OURS_UNCHECKED_PATH;
    use axum::http::StatusCode;
    let dir = tempfile::tempdir().unwrap();
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            match req["variables"]["q"][0]["code"].as_str().unwrap_or("") {
                "errors" => {
                    Json(json!({"errors": [{"message": "x"}], "data": null})).into_response()
                }
                "null-root" => Json(json!({"data": {"pactQuery": null}})).into_response(),
                "limited" => Json(json!({"data": {"pactQuery": null}, "errors": [{
                    "message": "[ERROR][RAW_QUERY][RATE_LIMIT] Too many Pact queries",
                    "extensions": {"code": "INTERNAL_SERVER_ERROR", "limit": "pact_rate"}}]}))
                .into_response(),
                "no-data" => Json(json!({})).into_response(),
                "bad-input" => (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"errors": [{"message": "x"}]})),
                )
                    .into_response(),
                _ => Json(json!({"data": {"pactQuery": [{"chainId": "0", "result": "3"}]}}))
                    .into_response(),
            }
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(|| async {
            (
                StatusCode::BAD_GATEWAY,
                [("content-type", "text/html")],
                "<html>502 Bad Gateway</html>",
            )
                .into_response()
        }),
    );
    let au = format!("{}graphql", serve(ours).await);
    let bu = format!("{}graphql", serve(stock).await);
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let op = crate::graphql::parse_op(
        "P",
        "query P($q: [PactQuery!]!) { pactQuery(pactQuery: $q) { chainId result } }",
        false,
    )
    .unwrap();
    for (mode, want) in [
        ("(+ 1 2)", "b-error"),
        ("errors", "diff"),
        ("null-root", "diff"),
        ("no-data", "diff"),
        // Ours' per-client Pact throttle, still on after the retries: not compared.
        ("limited", crate::graphql::A_THROTTLED),
        // Ours' 4xx is ours' own error before the oracle is read.
        ("bad-input", "a-error"),
    ] {
        let vars = h7_vars(&[("q", json!([{"code": mode, "chainId": "0"}]))]);
        let o = ctx
            .gql_pact(&ctx.targets["a"], &ctx.targets["b"], &op, &vars)
            .await;
        assert_eq!(o.class, want, "{mode}: {o:?}");
        if want == "diff" {
            let rec = o.record.unwrap();
            assert_eq!(rec.diff.len(), 1, "{mode}: {rec:?}");
            assert_eq!(rec.diff[0].path, ORACLE_FAULT_OURS_UNCHECKED_PATH, "{mode}");
        }
    }
}

/// The oracle lane (`gql_vs_oracle`): ours still throttled after the retries is
/// `a-throttled`, judged before the oracle is read (the oracle is never asked), and ours was
/// asked once plus once per retry.
#[tokio::test]
async fn oracle_lane_ours_throttled_is_a_throttled() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let (na, nb) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (ca, cb) = (na.clone(), nb.clone());
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(_): Json<Value>| {
            ca.fetch_add(1, Ordering::Relaxed);
            async move {
                Json(json!({"data": {"transfers": null}, "errors": [{
                    "message": "[ERROR][RAW_QUERY][RATE_LIMIT] Too many Pact queries",
                    "extensions": {"code": "INTERNAL_SERVER_ERROR", "limit": "pact_busy"}}]}))
            }
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(move |Json(_): Json<Value>| {
            cb.fetch_add(1, Ordering::Relaxed);
            async move { Json(json!({"data": {"transfers": {"edges": []}}})) }
        }),
    );
    let au = format!("{}graphql", serve(ours).await);
    let bu = format!("{}graphql", serve(stock).await);
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let op = crate::graphql::parse_op(
        "T",
        "query T($accountName: String!) { transfers(accountName: $accountName) \
         { edges { node { amount } } } }",
        false,
    )
    .unwrap();
    let vars = h7_vars(&[("accountName", json!("k:abc"))]);
    let o = ctx
        .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
        .await;
    assert_eq!(o.class, crate::graphql::A_THROTTLED, "{o:?}");
    assert_eq!(na.load(Ordering::Relaxed), 4, "one try and three retries");
    assert_eq!(nb.load(Ordering::Relaxed), 0, "the oracle is not read");
}

/// The throttle back-off's jitter: within [base, 1.5 base], the same for the same request
/// (reproducible), and spread across requests so throttled workers do not retry in lockstep.
#[test]
fn throttle_pause_jitter_is_bounded_and_reproducible() {
    use crate::graphql::throttle_pause;
    let op = crate::graphql::parse_op("P", "query P($n: Int) { a(n: $n) }", false).unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for n in 0..50 {
        let vars = h7_vars(&[("n", json!(n))]);
        let p = throttle_pause(2_000, "a", &op, &vars, 0);
        assert!((2_000..=3_000).contains(&p), "{p}");
        assert_eq!(p, throttle_pause(2_000, "a", &op, &vars, 0));
        seen.insert(p);
    }
    assert!(seen.len() > 10, "jitter spreads requests: {seen:?}");
}

/// The document of the hourly coinbase count FAIL: one chain, one height, `isCoinbase: true`.
const COINBASE_ONE_DOC: &str = "query QC($chainId: String, $minHeight: Int, $maxHeight: Int, \
    $first: Int, $accountName: String) { transactions(chainId: $chainId, isCoinbase: true, \
    minHeight: $minHeight, maxHeight: $maxHeight, first: $first, accountName: $accountName) { \
    totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash } } } }";

/// One `oracle_coinbase_count_one` compare through the rules (stored, so the oracle is not
/// read): ours counts `na` and the oracle `nb` over the same 25 rows of block BLKCB, except
/// that the oracle's last row is `last_b`.
async fn coinbase_one_run(
    ctx: &Ctx,
    doc: &str,
    vars: &serde_json::Map<String, Value>,
    (na, nb): (u64, u64),
    last_b: &str,
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let op = crate::graphql::parse_op("QC", doc, false).unwrap();
    let rows: Vec<String> = (0..25).map(|i| format!("t{i:03}")).collect();
    let page = |n: u64, last: &str| {
        let mut edges: Vec<Value> = rows.iter().map(|k| d3_row("BLKCB", k)).collect();
        edges[24] = d3_row("BLKCB", last);
        crate::graphql::Answer {
            body: json!({"data": {"transactions": {"totalCount": n,
                "pageInfo": {"hasNextPage": true, "endCursor": "e"}, "edges": edges}}}),
            status: 200,
            raw: String::new(),
            ms: vec![0],
        }
    };
    let (mut a, mut b) = (page(na, "t024"), page(nb, last_b));
    ctx.gql_rules(
        &ctx.targets["a"],
        crate::graphql::H6::Stored(&[]),
        &op,
        vars,
        &mut a,
        &mut b,
        7_000_000,
    )
    .await
}

/// Kind `oracle_coinbase_count_one` (the hourly FAIL at chain 0 heights 5431964, 5718679, …:
/// the oracle 1, ours the node's payload transactions + 1 coinbase). Explained only when the
/// request pins one chain and one height, the oracle counts 1 and ours equals the node's
/// canonical block + 1; ours off by one, a node count without the coinbase, a height range,
/// an oracle count other than 1, another filter, a failed node read, a spent read budget
/// and an unconfigured rule stay the count diff; a row difference stays reported beside the
/// hit.
#[tokio::test]
async fn oracle_coinbase_count_one_only_against_the_nodes_block() {
    use crate::graphql_norm::COINBASE_COUNT_ONE_PATH;
    const H: u64 = 5_431_964;
    let count = "/data/transactions/totalCount";
    let rule = r#"[{ field = "transactions.totalCount", rule = "oracle_coinbase_count_one" }]"#;
    let mk = |branch_fail: bool, rules: &'static str| async move {
        let dir = tempfile::tempdir().unwrap();
        let mut node = NodeMock {
            tip: 7_000_000,
            branch_fail,
            ..NodeMock::default()
        };
        let rks: Vec<String> = (0..30).map(|i| format!("t{i:03}")).collect();
        d3_block(&mut node, "BLKCB", H, &rks);
        let au = ours_fn_server(|_: &Value| json!({"data": null})).await;
        let ctx = known_class_ctx(
            node,
            dir.path(),
            "kda_indexer_graphql",
            au.trim_end_matches('/'),
            r#"[["a", "b"]]"#,
            rules,
        )
        .await;
        (dir, ctx)
    };
    let vars = |lo: u64, hi: u64| {
        h7_vars(&[
            ("chainId", json!("0")),
            ("minHeight", json!(lo)),
            ("maxHeight", json!(hi)),
            ("first", json!(25)),
        ])
    };
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let (_dir, ctx) = mk(false, rule).await;
    // Explained: ours 31 = the node's 30 transactions + 1 coinbase, the oracle 1.
    let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars(H, H), (31, 1), "t024").await;
    assert!(has(&d, COINBASE_COUNT_ONE_PATH) && !has(&d, count), "{d:?}");
    assert!(only_hits(&d) && note.is_none(), "{d:?} {note:?}");
    let hit = d
        .iter()
        .find(|e| e.path == COINBASE_COUNT_ONE_PATH)
        .unwrap();
    assert_eq!(hit.a.as_ref().unwrap()["nodeTxs"], json!(30));
    assert_eq!(hit.a.as_ref().unwrap()["block"], json!("BLKCB"));
    // The hit is allowlisted and the record is not a diff.
    let req = Ctx::gql_request(
        &crate::graphql::parse_op("QC", COINBASE_ONE_DOC, false).unwrap(),
        &vars(H, H),
    );
    let c = ctx
        .allow
        .classify_known(&crate::normalize::RouteKind::Other, &req, &[], &d);
    assert_eq!(c.class(&d).0, "allowlisted", "{d:?}");
    // A row difference stays reported beside the hit.
    let (d, _) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars(H, H), (31, 1), "t999").await;
    assert!(has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    assert!(!only_hits(&d), "the row difference is reported: {d:?}");
    // Near misses: the count diff stays.
    for (what, v, n, want_note) in [
        ("ours off by one", vars(H, H), (32, 1), true),
        ("ours without the coinbase", vars(H, H), (30, 1), true),
        ("ours one short", vars(H, H), (29, 1), true),
        ("a height range", vars(H, H + 1), (31, 1), false),
        ("the oracle counts 2", vars(H, H), (31, 2), false),
        ("the oracle counts 0", vars(H, H), (31, 0), false),
    ] {
        let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &v, n, "t024").await;
        assert!(
            has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH),
            "{what}: {d:?}"
        );
        assert_eq!(
            note.as_deref()
                .is_some_and(|n| n.contains("oracle coinbase count 1 not settled")),
            want_note,
            "{what}: {note:?}"
        );
    }
    // Another filter, or `isCoinbase` not true: not one block's coinbase list.
    let mut acct = vars(H, H);
    acct.insert("accountName".into(), json!("k:abc"));
    let (d, _) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &acct, (31, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    let no_cb = COINBASE_ONE_DOC.replace("isCoinbase: true", "isCoinbase: false");
    let (d, _) = coinbase_one_run(&ctx, &no_cb, &vars(H, H), (31, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    // A spent run budget: no read, the diff stays.
    ctx.gql
        .node_budget
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars(H, H), (31, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    assert!(note.unwrap_or_default().contains("node read cap"), "budget");
    // A failed node read.
    let (_dir2, ctx) = mk(true, rule).await;
    let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars(H, H), (31, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    assert!(
        note.unwrap_or_default().contains("not settled"),
        "node failure"
    );
    // Without the rule configured.
    let (_dir3, ctx) = mk(false, "[]").await;
    let (d, _) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars(H, H), (31, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
}

/// The count rule reads the node's CANONICAL block at the height. The node also holds an
/// orphan at (chain 0, H), listed before the canonical header, with 10 transactions; the
/// canonical block `BLKCB` has 30. Ours 31 is explained, naming `BLKCB`; ours 11 (the
/// orphan's count + 1) stays the count diff, with the "not settled" note.
#[tokio::test]
async fn oracle_coinbase_count_one_uses_the_canonical_block_not_an_orphan() {
    use crate::graphql_norm::COINBASE_COUNT_ONE_PATH;
    const H: u64 = 5_431_964;
    let count = "/data/transactions/totalCount";
    let rule = r#"[{ field = "transactions.totalCount", rule = "oracle_coinbase_count_one" }]"#;
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    // The orphan first: a read of "the first header at the height" would take it.
    let orphan_rks: Vec<String> = (0..10).map(|i| format!("o{i:03}")).collect();
    d3_block(&mut node, "BLKOR", H, &orphan_rks);
    let orphan_hdr = node.headers.remove(&(0, H)).unwrap();
    let canon_rks: Vec<String> = (0..30).map(|i| format!("t{i:03}")).collect();
    d3_block(&mut node, "BLKCB", H, &canon_rks);
    let mut both = orphan_hdr;
    both.extend(node.headers.remove(&(0, H)).unwrap());
    node.headers.insert((0, H), both);
    node.canon.insert((0, H), "BLKCB".into());
    let au = ours_fn_server(|_: &Value| json!({"data": null})).await;
    let ctx = known_class_ctx(
        node,
        dir.path(),
        "kda_indexer_graphql",
        au.trim_end_matches('/'),
        r#"[["a", "b"]]"#,
        rule,
    )
    .await;
    let vars = h7_vars(&[
        ("chainId", json!("0")),
        ("minHeight", json!(H)),
        ("maxHeight", json!(H)),
        ("first", json!(25)),
    ]);
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    // The canonical count + 1 is the hit, on the canonical block.
    let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars, (31, 1), "t024").await;
    assert!(has(&d, COINBASE_COUNT_ONE_PATH) && !has(&d, count), "{d:?}");
    assert!(note.is_none(), "{note:?}");
    let hit = d
        .iter()
        .find(|e| e.path == COINBASE_COUNT_ONE_PATH)
        .unwrap();
    assert_eq!(hit.a.as_ref().unwrap()["block"], json!("BLKCB"));
    assert_eq!(hit.a.as_ref().unwrap()["nodeTxs"], json!(30));
    // The orphan's count + 1 does not explain the difference.
    let (d, note) = coinbase_one_run(&ctx, COINBASE_ONE_DOC, &vars, (11, 1), "t024").await;
    assert!(has(&d, count) && !has(&d, COINBASE_COUNT_ONE_PATH), "{d:?}");
    assert!(
        note.unwrap_or_default()
            .contains("oracle coinbase count 1 not settled"),
        "orphan count"
    );
}

/// The `isCoinbase: true` single-block list with page offsets as cursors.
const CB_DOC: &str = "query QCB($chainId: String, $minHeight: Int, $maxHeight: Int, \
    $first: Int, $after: String) { transactions(chainId: $chainId, isCoinbase: true, \
    minHeight: $minHeight, maxHeight: $maxHeight, first: $first, after: $after) { \
    totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash \
    result { height block { hash chainId } } } } } }";
const CB_H: u64 = 4_000_100;

/// A synthetic coinbase key in the node's form (base64 over a 43-character hash).
fn cb_key() -> String {
    kdx_types::hash::b64url_encode("Z".repeat(43).as_bytes())
}

/// The node's canonical block `BLKCB` at (chain 0, [`CB_H`]): `n` user transactions
/// `t000`.., each polled in the block, and the coinbase key [`cb_key`].
fn cb_node(n: usize, branch_fail: bool) -> NodeMock {
    let mut node = NodeMock {
        tip: 7_000_000,
        branch_fail,
        ..NodeMock::default()
    };
    let rks: Vec<String> = (0..n).map(|i| format!("t{i:03}")).collect();
    d3_block(&mut node, "BLKCB", CB_H, &rks);
    let cb = json!({"reqKey": cb_key()}).to_string();
    node.payloads.get_mut("PBLKCB").unwrap()["coinbase"] =
        json!(kdx_types::hash::b64url_encode(cb.as_bytes()));
    for rk in &rks {
        let (k, v) = h7_poll(rk, "BLKCB", CB_H, json!([]));
        node.polls.insert(k, v);
    }
    node
}

/// A row of `CB_DOC` in block `BLKCB` at (chain 0, [`CB_H`]).
fn cb_row(rk: &str) -> Value {
    let mut e = d3_row("BLKCB", rk);
    e["node"]["result"] = json!({"height": CB_H, "block": {"hash": "BLKCB", "chainId": 0}});
    e
}

/// Ours answering `CB_DOC` from `rows` (request keys), the cursor being the offset.
fn cb_ours(rows: Vec<String>, total: u64) -> impl Fn(&Value) -> Value + Clone + Send + Sync {
    move |req: &Value| {
        let v = &req["variables"];
        let n = v["first"].as_u64().unwrap_or(25) as usize;
        let off: usize = v["after"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let page: Vec<Value> = rows.iter().skip(off).take(n).map(|k| cb_row(k)).collect();
        let end = off + page.len();
        json!({"data": {"transactions": {"totalCount": total,
            "pageInfo": {"hasNextPage": end < rows.len(), "endCursor": end.to_string()},
            "edges": page}}})
    }
}

/// One compare of the live shape: ours' first page of `ours` (25 rows of its list, counting
/// `total`) against the oracle's 25 rows `oracle`, counting 1.
async fn cb_run(
    ctx: &Ctx,
    vars: &serde_json::Map<String, Value>,
    ours: &[String],
    total: u64,
    oracle: &[String],
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let op = crate::graphql::parse_op("QCB", CB_DOC, false).unwrap();
    let page = |rows: &[String], n: u64| crate::graphql::Answer {
        body: json!({"data": {"transactions": {"totalCount": n,
            "pageInfo": {"hasNextPage": true, "endCursor": "25"},
            "edges": rows.iter().take(25).map(|k| cb_row(k)).collect::<Vec<_>>()}}}),
        status: 200,
        raw: String::new(),
        ms: vec![0],
    };
    let (mut a, mut b) = (page(ours, total), page(oracle, 1));
    ctx.gql_rules(
        &ctx.targets["a"],
        crate::graphql::H6::Stored(&[]),
        &op,
        vars,
        &mut a,
        &mut b,
        7_000_000,
    )
    .await
}

/// `transactions(chainId, isCoinbase: true, minHeight = maxHeight, first: 25)` (seen live
/// 2026-12-01, 12-04, 12-06): both list the block's whole list, the oracle counts 1 and the
/// two 25-row pages show other user transactions (same-height order differs). Explained only
/// when ours counts the node's canonical block + 1, ours' complete list is that block, and
/// every row of both pages is in it and every oracle row in ours' list; rows on both pages
/// still compare. Ours off by one, an oracle row ours lacks, a failed node read, a spent read
/// budget and a height range stay diffs.
#[tokio::test]
async fn iscoinbase_block_order_only_against_the_nodes_block() {
    use crate::graphql_window::{COINBASE_BLOCK_ORDER_PATH, ROW_PATH};
    let rule = r#"[{ field = "transactions.totalCount", rule = "oracle_coinbase_count_one" }]"#;
    let mk = |node: NodeMock, list: Vec<String>, total: u64| async move {
        let dir = tempfile::tempdir().unwrap();
        let au = ours_fn_server(cb_ours(list, total)).await;
        let ctx = known_class_ctx(
            node,
            dir.path(),
            "kda_indexer_graphql",
            au.trim_end_matches('/'),
            r#"[["a", "b"]]"#,
            rule,
        )
        .await;
        (dir, ctx)
    };
    let vars = |lo: u64, hi: u64| {
        h7_vars(&[
            ("chainId", json!("0")),
            ("minHeight", json!(lo)),
            ("maxHeight", json!(hi)),
            ("first", json!(25)),
        ])
    };
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let tx = |i: usize| format!("t{i:03}");
    // Ours: the coinbase, then t000..t029; the oracle: the coinbase, then t029 down to t006.
    let list: Vec<String> = std::iter::once(cb_key()).chain((0..30).map(tx)).collect();
    let oracle: Vec<String> = std::iter::once(cb_key())
        .chain((6..30).rev().map(tx))
        .collect();
    let (_d1, ctx) = mk(cb_node(30, false), list.clone(), 31).await;
    let (d, note) = cb_run(&ctx, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(has(&d, COINBASE_BLOCK_ORDER_PATH), "{d:?} {note:?}");
    assert!(only_hits(&d) && note.is_none(), "{d:?} {note:?}");
    let hit = d
        .iter()
        .find(|e| e.path == COINBASE_BLOCK_ORDER_PATH)
        .unwrap();
    assert_eq!(hit.a.as_ref().unwrap()["nodeTxs"], json!(30));
    assert_eq!(hit.a.as_ref().unwrap()["block"], json!("BLKCB"));
    assert_eq!(hit.b.as_ref().unwrap()["settled"], json!(6));
    let req = Ctx::gql_request(
        &crate::graphql::parse_op("QCB", CB_DOC, false).unwrap(),
        &vars(CB_H, CB_H),
    );
    let c = ctx
        .allow
        .classify_known(&crate::normalize::RouteKind::Other, &req, &[], &d);
    assert_eq!(c.class(&d).0, "allowlisted", "{d:?}");
    // A height range: not one block, the rows stay a diff.
    let (d, _) = cb_run(&ctx, &vars(CB_H, CB_H + 1), &list, 31, &oracle).await;
    assert!(
        has(&d, ROW_PATH) && !has(&d, COINBASE_BLOCK_ORDER_PATH),
        "{d:?}"
    );
    // Another chain than the block's: the node holds no block there.
    let mut other = vars(CB_H, CB_H);
    other.insert("chainId".into(), json!("1"));
    let (d, _) = cb_run(&ctx, &other, &list, 31, &oracle).await;
    assert!(
        !has(&d, COINBASE_BLOCK_ORDER_PATH) && !only_hits(&d),
        "{d:?}"
    );
    // Ours counts one more than the block + 1 (its pages and list too).
    let (_d2, ctx2) = mk(cb_node(30, false), list.clone(), 32).await;
    let (d, note) = cb_run(&ctx2, &vars(CB_H, CB_H), &list, 32, &oracle).await;
    assert!(
        has(&d, ROW_PATH) && !has(&d, COINBASE_BLOCK_ORDER_PATH),
        "{d:?}"
    );
    assert!(
        note.unwrap_or_default()
            .contains("isCoinbase single-block check not explained"),
        "count"
    );
    // The node's block holds one more transaction than ours lists.
    let (_d3, ctx3) = mk(cb_node(31, false), list.clone(), 31).await;
    let (d, note) = cb_run(&ctx3, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(
        has(&d, ROW_PATH) && !has(&d, COINBASE_BLOCK_ORDER_PATH),
        "{d:?}"
    );
    assert!(
        note.unwrap_or_default()
            .contains("isCoinbase single-block check not explained"),
        "block count"
    );
    // An oracle row ours' list lacks (ours' later pages skip t029).
    let short: Vec<String> = list[..30].to_vec();
    let (_d4, ctx4) = mk(cb_node(30, false), short, 31).await;
    let (d, _) = cb_run(&ctx4, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(
        !has(&d, COINBASE_BLOCK_ORDER_PATH) && !only_hits(&d),
        "{d:?}"
    );
    // Ours' complete list is the block plus a foreign row off both pages, the count still 31.
    let mut longer_list = list.clone();
    longer_list.push("x999".into());
    let (_d4b, ctx4b) = mk(cb_node(30, false), longer_list, 31).await;
    let (d, _) = cb_run(&ctx4b, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(
        !has(&d, COINBASE_BLOCK_ORDER_PATH) && !only_hits(&d),
        "{d:?}"
    );
    // A failed node read.
    let (_d5, ctx5) = mk(cb_node(30, true), list.clone(), 31).await;
    let (d, note) = cb_run(&ctx5, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(
        !has(&d, COINBASE_BLOCK_ORDER_PATH) && !only_hits(&d),
        "{d:?}"
    );
    assert!(note.is_some(), "node failure");
    // A spent run budget.
    let (_d6, ctx6) = mk(cb_node(30, false), list.clone(), 31).await;
    ctx6.gql
        .node_budget
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let (d, note) = cb_run(&ctx6, &vars(CB_H, CB_H), &list, 31, &oracle).await;
    assert!(
        !has(&d, COINBASE_BLOCK_ORDER_PATH) && !only_hits(&d),
        "{d:?}"
    );
    assert!(note.unwrap_or_default().contains("node read cap"), "budget");
}

/// [`crate::graphql_window::coinbase_block_check`] on prepared pages: the live shape holds;
/// ours' count off by one, a row of ours or of the oracle's outside the node's block, an oracle
/// row ours' complete list lacks, a capped or duplicated list, or a row on another height each
/// refuse.
#[test]
fn coinbase_block_check_refuses_each_unproven_part() {
    use crate::graphql_window::{coinbase_block_check, prepare_in, Longer};
    let tx = |i: usize| format!("t{i:03}");
    let node: Vec<String> = (0..30).map(tx).collect();
    let cb = cb_key();
    let hd = json!({"hash": "BLKCB", "height": CB_H, "chainId": 0, "payloadHash": "PBLKCB"});
    let conn = |rows: &[String]| {
        json!({"pageInfo": {"hasNextPage": true},
            "edges": rows.iter().map(|k| cb_row(k)).collect::<Vec<_>>()})
    };
    let list: Vec<String> = std::iter::once(cb.clone()).chain(node.clone()).collect();
    let longer = |rows: &[String], capped: bool| Longer {
        rows: rows
            .iter()
            .map(|k| (k.clone(), cb_row(k)["node"].clone()))
            .collect(),
        capped,
    };
    let oracle: Vec<String> = std::iter::once(cb.clone())
        .chain((6..30).rev().map(tx))
        .collect();
    let check = |ours: &[String], b: &[String], total: u64, l: &Longer| {
        let p = prepare_in(&conn(&ours[..25]), &conn(b), "transactions").unwrap();
        coinbase_block_check(&p, Some(total), l, (0, CB_H), &hd, &node, &cb)
    };
    let full = longer(&list, false);
    let ev = check(&list, &oracle, 31, &full).unwrap();
    assert_eq!(ev["nodeTxs"], json!(30));
    // Ours counts one more.
    assert!(check(&list, &oracle, 32, &full)
        .unwrap_err()
        .contains("ours counts 32"));
    // No totalCount selected.
    let p = prepare_in(&conn(&list[..25]), &conn(&oracle), "transactions").unwrap();
    assert!(coinbase_block_check(&p, None, &full, (0, CB_H), &hd, &node, &cb).is_err());
    // A row of ours' page outside the node's block.
    let mut stray = list.clone();
    stray[3] = "x999".into();
    let e = check(&stray, &oracle, 31, &full).unwrap_err();
    assert!(e.contains("a row of ours not in the node's block"), "{e}");
    // A row of the oracle's page outside the node's block.
    let mut ob = oracle.clone();
    ob[5] = "x999".into();
    let e = check(&list, &ob, 31, &full).unwrap_err();
    assert!(
        e.contains("a row of the oracle's not in the node's block"),
        "{e}"
    );
    // An oracle row ours' complete list lacks (the list is then also one short).
    let e = check(&list, &oracle, 31, &longer(&list[..30], false)).unwrap_err();
    assert!(e.contains("ours' list holds 30 rows"), "{e}");
    // A list that lists a row twice in place of another.
    let mut twice = list.clone();
    twice[30] = twice[29].clone();
    let e = check(&list, &oracle, 31, &longer(&twice, false)).unwrap_err();
    assert!(e.contains("twice"), "{e}");
    // A complete list longer than the block: the whole block plus one foreign row that is not
    // on either page, the count still the block + 1.
    let mut extra = list.clone();
    extra.push("x999".into());
    let e = check(&list, &oracle, 31, &longer(&extra, false)).unwrap_err();
    assert!(
        e.contains("ours lists x999, not in the node's block"),
        "{e}"
    );
    // A capped list.
    let e = check(&list, &oracle, 31, &longer(&list, true)).unwrap_err();
    assert!(e.contains("not read to its end"), "{e}");
    // A list over the row bound.
    let mut big = longer(&list, false);
    let filler = big.rows[1].clone();
    big.rows
        .resize(crate::graphql_window::COINBASE_BLOCK_ROWS + 1, filler);
    let e = check(&list, &oracle, 31, &big).unwrap_err();
    assert!(e.contains("more than"), "{e}");
    // A row on another height.
    let mut cb_other = conn(&oracle);
    cb_other["edges"][4]["node"]["result"]["height"] = json!(CB_H + 1);
    let p = prepare_in(&conn(&list[..25]), &cb_other, "transactions").unwrap();
    let e = coinbase_block_check(&p, Some(31), &full, (0, CB_H), &hd, &node, &cb).unwrap_err();
    assert!(e.contains("off the node's block"), "{e}");
}

/// Only [`crate::graphql_window::COINBASE_INSIDE`] rejections are settled: a row of ours
/// rejected for another reason stays rejected.
#[test]
fn settle_coinbase_inside_settles_only_its_own_rejection() {
    use crate::graphql_window::{prepare_in, settle_coinbase_inside, Decision, Rejection};
    let conn = |rows: &[&str]| {
        json!({"pageInfo": {"hasNextPage": true},
            "edges": rows.iter().map(|k| cb_row(k)).collect::<Vec<_>>()})
    };
    let p = prepare_in(&conn(&["t000", "t001"]), &conn(&["t002"]), "transactions").unwrap();
    let mut d = Decision::default();
    let row = |i: usize| Some(p.a[i].edge.clone());
    d.rejected.push((
        row(0),
        None,
        crate::graphql_window::COINBASE_INSIDE.into(),
        Rejection::Unchecked,
    ));
    d.rejected.push((
        row(1),
        None,
        "an ours-only row whose hash is not the node's".into(),
        Rejection::Refuted,
    ));
    let va = vec![None, None];
    assert_eq!(settle_coinbase_inside(&mut d, &p, &va), 1);
    assert_eq!(d.rejected.len(), 1);
    assert_eq!(d.rejected[0].0, row(1));
    assert_eq!(d.ours.len(), 1);
    assert_eq!(d.ours[0]["why"], json!("coinbase-block-order"));
}

/// The request shapes `coinbase_one_block` reads: variables or literals (an alias is read
/// here, though the rule's field only names the response key `transactions`); a
/// variable left to its default, another root field or a non-numeric chain refuse.
#[test]
fn coinbase_one_block_reads_one_chain_and_one_height() {
    use crate::graphql_window::coinbase_one_block;
    let v = h7_vars(&[("c", json!("3")), ("h", json!(77))]);
    let q = "query($c: String, $h: Int) { t: transactions(chainId: $c, minHeight: $h, \
             maxHeight: $h, isCoinbase: true, first: 25) { totalCount } }";
    assert_eq!(coinbase_one_block(q, "t", &v), Ok((3, 77)));
    let lit = "{ transactions(chainId: \"0\", minHeight: 5, maxHeight: 5, isCoinbase: true) \
               { totalCount } }";
    assert_eq!(coinbase_one_block(lit, "transactions", &v), Ok((0, 5)));
    for (q, why) in [
        (
            "query($d: String = \"1\") { transactions(chainId: $d, minHeight: 5, maxHeight: 5, \
             isCoinbase: true) { totalCount } }",
            "a default",
        ),
        (
            "{ transfers(chainId: \"0\", minHeight: 5, maxHeight: 5) { totalCount } }",
            "another root",
        ),
        (
            "{ transactions(chainId: \"x\", minHeight: 5, maxHeight: 5, isCoinbase: true) \
             { totalCount } }",
            "a chain that is no number",
        ),
        (
            "{ transactions(minHeight: 5, maxHeight: 5, isCoinbase: true) { totalCount } }",
            "no chain",
        ),
        (
            "{ transactions(chainId: \"0\", minHeight: 5, isCoinbase: true) { totalCount } }",
            "no maxHeight",
        ),
        (
            "{ transactions(chainId: \"0\", minHeight: 5, maxHeight: 5, isCoinbase: true, \
             minimumDepth: 3) { totalCount } }",
            "another filter",
        ),
    ] {
        let key = if q.contains("transfers(") {
            "transfers"
        } else {
            "transactions"
        };
        assert!(coinbase_one_block(q, key, &v).is_err(), "{why}");
    }
}

/// A malformed hash argument both sides refuse (`block(hash:)` given an account name): ours'
/// `BAD_USER_INPUT` against the oracle's `INTERNAL_SERVER_ERROR` "Block not found", both with
/// null data, is the allowlisted hit `/~graphql-malformed-input`. A hash-shaped argument, ours
/// answering data for the malformed key, or ours failing with another code stays the unchecked
/// diff (never `oracle-fault`).
#[tokio::test]
async fn malformed_hash_argument_both_refuse_is_allowlisted_only_when_ours_refuses() {
    use crate::graphql::{MALFORMED_INPUT_PATH, ORACLE_FAULT_OURS_UNCHECKED_PATH};
    let dir = tempfile::tempdir().unwrap();
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| async move {
            let err = |code: &str| {
                json!({"data": {"block": null}, "errors": [{"message": "hash is not a hash",
                    "path": ["block"], "extensions": {"code": code}}]})
            };
            Json(match req["variables"]["mode"].as_str().unwrap_or("") {
                "data" => json!({"data": {"block": {"height": 1}}}),
                "mixed" => json!({"data": {"block": {"height": 1}, "lastBlockHeight": 5}}),
                "ise" => err("INTERNAL_SERVER_ERROR"),
                _ => err("BAD_USER_INPUT"),
            })
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(|| async {
            Json(json!({"data": {"block": null}, "errors": [{"message":
                "[ERROR][GRAPHQL][DB][DATA_MISSING] Block not found.", "path": ["block"],
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]}))
        }),
    );
    let au = format!("{}graphql", serve(ours).await);
    let bu = format!("{}graphql", serve(stock).await);
    let ctx = gql_ctx_ab(NodeMock::default(), dir.path(), &au, &bu).await;
    let op = crate::graphql::parse_op(
        "QB",
        "query QB($hash: String!, $mode: String) { block(hash: $hash) { height } }",
        false,
    )
    .unwrap();
    let account = "k:22fbc926aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let hash_shaped = "QCOhs8aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    assert_eq!(hash_shaped.len(), 43);
    for (hash, mode, want, path) in [
        (account, "refuse", "allowlisted", MALFORMED_INPUT_PATH),
        (
            hash_shaped,
            "refuse",
            "diff",
            ORACLE_FAULT_OURS_UNCHECKED_PATH,
        ),
        (account, "data", "diff", ORACLE_FAULT_OURS_UNCHECKED_PATH),
        (account, "ise", "diff", ORACLE_FAULT_OURS_UNCHECKED_PATH),
    ] {
        let vars = h7_vars(&[("hash", json!(hash)), ("mode", json!(mode))]);
        let o = ctx
            .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
            .await;
        assert_eq!(o.class, want, "{hash} {mode}: {o:?}");
        let rec = o.record.unwrap();
        assert_eq!(rec.diff.len(), 1, "{mode}: {rec:?}");
        assert_eq!(rec.diff[0].path, path, "{hash} {mode}");
    }
    // A mixed operation (a malformed-hash root beside another root): ours answering data for
    // the malformed root is unchecked, not the oracle's fault; with a well-formed hash the
    // oracle fault stands as before.
    let mixed = crate::graphql::parse_op(
        "QM",
        "query QM($hash: String!, $mode: String) { block(hash: $hash) { height } lastBlockHeight }",
        false,
    )
    .unwrap();
    for (hash, want) in [
        (account, ORACLE_FAULT_OURS_UNCHECKED_PATH),
        (hash_shaped, ""),
    ] {
        let vars = h7_vars(&[("hash", json!(hash)), ("mode", json!("mixed"))]);
        let o = ctx
            .gql_vs_oracle(
                &ctx.targets["a"],
                &ctx.targets["b"],
                &mixed,
                &vars,
                7_000_000,
            )
            .await;
        if want.is_empty() {
            assert_eq!(o.class, "oracle-fault", "{hash}: {o:?}");
        } else {
            assert_eq!(o.class, "diff", "{hash}: {o:?}");
            let rec = o.record.unwrap();
            assert_eq!(rec.diff.len(), 1, "{rec:?}");
            assert_eq!(rec.diff[0].path, want);
        }
    }
}

/// A well-formed block hash both sides found nothing for: ours `block: null` with no error,
/// the oracle `INTERNAL_SERVER_ERROR` "Block not found" with null data. The allowlisted hit
/// `/~graphql-unknown-block-hash` only when the node is at or above ours' tip on every chain,
/// its header-by-hash route answers its own cut header (the positive control), and that route
/// answers 404 on all 20 chains (21 header reads). The node holding the hash on one chain, a
/// node behind ours (M1), a route that 404s everything (M1), a failed node read, the compare's
/// node read cap, ours answering null with an error, or a second argument stays the unchecked
/// diff.
#[tokio::test]
async fn unknown_block_hash_is_allowlisted_only_when_no_chain_holds_it() {
    use crate::graphql::UNKNOWN_BLOCK_HASH_PATH;
    let (au, bu, ours_tip) = unknown_hash_sides().await;
    let op = unknown_hash_op();
    // A synthetic 43-character base64url hash.
    let hash = "Zq3_unknownBlockHashForTheCompareTests-0000";
    assert_eq!(hash.len(), 43);
    let vars = |mode: &str| h7_vars(&[("hash", json!(hash)), ("mode", json!(mode))]);
    let run = |node: NodeMock, op: crate::graphql::GqlOp, mode: &'static str, cap: usize| {
        let (au, bu) = (au.clone(), bu.clone());
        let vars = vars(mode);
        async move {
            let dir = tempfile::tempdir().unwrap();
            let ctx = gql_ctx_ab(node, dir.path(), &au, &bu).await;
            ctx.gql
                .compare_reads
                .store(cap, std::sync::atomic::Ordering::Relaxed);
            ctx.gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
                .await
        }
    };
    let cap = crate::graphql_window::NODE_READS;
    assert_eq!(ours_tip.load(std::sync::atomic::Ordering::Relaxed), 100);

    // Explained: the node at ours' tip, its route answers its cut header, no chain holds the
    // hash; the control and every one of the 20 chains read once.
    let node = tip_node(100);
    let o = run(node.clone(), op.clone(), "null", cap).await;
    assert_eq!(o.class, "allowlisted", "{o:?}");
    assert_eq!(
        o.allowlist_ids,
        vec!["graphql-unknown-block-hash".to_string()]
    );
    let rec = o.record.unwrap();
    assert_eq!(rec.diff.len(), 1, "{rec:?}");
    assert_eq!(rec.diff[0].path, UNKNOWN_BLOCK_HASH_PATH);
    assert_eq!(header_reads(&node), 21);

    // Ours wrong: the node holds the block on chain 1 (ours' null is a missing block).
    let mut node = tip_node(100);
    node.headers.insert(
        (1, 4_000_000),
        vec![json!({"hash": hash, "height": 4_000_000, "chainId": 1})],
    );
    let note = unknown_unchecked(run(node.clone(), op.clone(), "null", cap).await, "held");
    assert!(note.contains("holds the block on chain 1"), "{note}");
    assert_eq!(header_reads(&node), 3);

    // M1: the node is behind ours (resyncing or stalled at 99, ours at 100). Ours' null may be
    // a block the node has not reached: refused before any header read.
    let node = tip_node(99);
    let note = unknown_unchecked(run(node.clone(), op.clone(), "null", cap).await, "behind");
    assert!(
        note.contains("the node is behind: its lowest chain is at height 99, ours' tip at 100"),
        "{note}"
    );
    assert_eq!(header_reads(&node), 0);

    // M1: the route answers 404 to everything (a wrong network segment or a proxy): the
    // positive control fails, no chain is read.
    let node = NodeMock {
        header_by_hash_all_404: true,
        ..tip_node(100)
    };
    let note = unknown_unchecked(run(node.clone(), op.clone(), "null", cap).await, "route");
    assert!(
        note.contains("positive control: the node's header-by-hash route answers 404"),
        "{note}"
    );
    assert_eq!(header_reads(&node), 1);

    // A failed node read (HTTP 500 on chain 0, the control's chain too) refuses.
    let node = NodeMock {
        header_by_hash_fail: Some(0),
        ..tip_node(100)
    };
    let note = unknown_unchecked(
        run(node.clone(), op.clone(), "null", cap).await,
        "read error",
    );
    assert!(note.contains("header read failed: HTTP 500"), "{note}");

    // The compare's node read cap stops the reads before every chain is read (the cut, the
    // control, chain 0).
    let node = tip_node(100);
    let note = unknown_unchecked(run(node.clone(), op.clone(), "null", 3).await, "cap");
    assert!(note.contains("node reads per compare is reached"), "{note}");
    assert_eq!(header_reads(&node), 2);

    // Ours answering null with an error is not this class; the node is not asked.
    let node = tip_node(100);
    unknown_unchecked(
        run(node.clone(), op.clone(), "error", cap).await,
        "ours error",
    );
    assert_eq!(header_reads(&node), 0);

    // A second argument on the root is not this class either.
    let two = crate::graphql::parse_op(
        "QB2",
        "query QB2($hash: String!, $mode: String) { block(hash: $hash, x: $mode) { height } }",
        false,
    )
    .unwrap();
    let node = tip_node(100);
    unknown_unchecked(run(node.clone(), two, "null", cap).await, "two arguments");
    assert_eq!(header_reads(&node), 0);
}

/// L2: one run makes at most `unknown_hash_checks` node checks, and reuses a hash's proof
/// while ours' tip has not passed the node floor it was proven at. Ours' tip moving past it
/// is checked again (and refused here: the node is behind), so a reused proof never hides a
/// block ours gained since. A new hash past the cap is refused with no node read.
#[tokio::test]
async fn unknown_block_hash_checks_are_capped_and_reused_per_run() {
    use crate::graphql::{ORACLE_FAULT_OURS_UNCHECKED_PATH as UNCHECKED, UNKNOWN_BLOCK_HASH_PATH};
    let (au, bu, ours_tip) = unknown_hash_sides().await;
    let op = unknown_hash_op();
    let node = tip_node(100);
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_ctx_ab(node.clone(), dir.path(), &au, &bu).await;
    ctx.gql
        .unknown_hash_checks
        .store(2, std::sync::atomic::Ordering::Relaxed);
    let h1 = "Zq3_unknownBlockHashForTheCompareTests-0001";
    let h2 = "Zq3_unknownBlockHashForTheCompareTests-0002";
    let go = |h: &'static str| {
        let ctx = &ctx;
        let op = op.clone();
        async move {
            let vars = h7_vars(&[("hash", json!(h)), ("mode", json!("null"))]);
            let o = ctx
                .gql_vs_oracle(&ctx.targets["a"], &ctx.targets["b"], &op, &vars, 7_000_000)
                .await;
            let rec = o.record.clone().unwrap();
            (rec.diff[0].path.clone(), rec.note.unwrap_or_default())
        }
    };
    // Cut reads by the checks (the context may read the cut on its own first).
    let base = node.cut_reads.load(std::sync::atomic::Ordering::Relaxed);
    let cuts = || node.cut_reads.load(std::sync::atomic::Ordering::Relaxed) - base;

    let (p, note) = go(h1).await;
    assert_eq!(p, UNKNOWN_BLOCK_HASH_PATH, "{note}");
    assert_eq!((header_reads(&node), cuts()), (21, 1));

    // The same hash again, ours' tip unchanged: reused, no node read.
    let (p, note) = go(h1).await;
    assert_eq!(p, UNKNOWN_BLOCK_HASH_PATH, "{note}");
    assert!(note.contains("proven earlier in this run"), "{note}");
    assert_eq!((header_reads(&node), cuts()), (21, 1));

    // Ours' tip moves past the proof's node floor: not reused; the cut is read again and the
    // node (still at 100) is behind ours: refused.
    ours_tip.store(101, std::sync::atomic::Ordering::Relaxed);
    let (p, note) = go(h1).await;
    assert_eq!(p, UNCHECKED, "{note}");
    assert!(note.contains("the node is behind"), "{note}");
    assert_eq!((header_reads(&node), cuts()), (21, 2));

    // Two checks spent: a new hash is refused on the cap with no node read.
    ours_tip.store(100, std::sync::atomic::Ordering::Relaxed);
    let (p, note) = go(h2).await;
    assert_eq!(p, UNCHECKED, "{note}");
    assert!(
        note.contains("the run's cap of 10 unknown-hash node checks is reached"),
        "{note}"
    );
    assert_eq!((header_reads(&node), cuts()), (21, 2));
}

/// The node of the unknown-hash tests: every chain's cut at `tip`.
fn tip_node(tip: u64) -> NodeMock {
    NodeMock {
        tip,
        ..NodeMock::default()
    }
}

fn header_reads(node: &NodeMock) -> usize {
    node.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("header-by-hash "))
        .count()
}

fn unknown_hash_op() -> crate::graphql::GqlOp {
    crate::graphql::parse_op(
        "QB",
        "query QB($hash: String!, $mode: String) { block(hash: $hash) { height } }",
        false,
    )
    .unwrap()
}

fn unknown_unchecked(o: crate::run::Outcome, why: &str) -> String {
    assert_eq!(o.class, "diff", "{why}: {o:?}");
    let rec = o.record.unwrap();
    assert_eq!(rec.diff.len(), 1, "{why}: {rec:?}");
    assert_eq!(
        rec.diff[0].path,
        crate::graphql::ORACLE_FAULT_OURS_UNCHECKED_PATH,
        "{why}"
    );
    rec.note.unwrap_or_default()
}

/// Ours (`block: null`, or with an error for `mode: "error"`; `lastBlockHeight` the returned
/// tip, 100 to start) and stock ("Block not found", null data): their GraphQL URLs.
async fn unknown_hash_sides() -> (String, String, Arc<std::sync::atomic::AtomicU64>) {
    let tip = Arc::new(std::sync::atomic::AtomicU64::new(100));
    let t = tip.clone();
    let ours = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let t = t.clone();
            async move {
                if req["query"]
                    .as_str()
                    .unwrap_or("")
                    .contains("lastBlockHeight")
                {
                    let h = t.load(std::sync::atomic::Ordering::Relaxed);
                    return Json(json!({"data": {"lastBlockHeight": h.to_string()}}));
                }
                Json(match req["variables"]["mode"].as_str().unwrap_or("") {
                    "error" => json!({"data": {"block": null}, "errors": [{"message": "x",
                        "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]}),
                    _ => json!({"data": {"block": null}}),
                })
            }
        }),
    );
    let stock = Router::new().route(
        "/graphql",
        post(|| async {
            Json(json!({"data": {"block": null}, "errors": [{"message":
                "[ERROR][GRAPHQL][DB][DATA_MISSING] Block not found.", "path": ["block"],
                "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]}))
        }),
    );
    (
        format!("{}graphql", serve(ours).await),
        format!("{}graphql", serve(stock).await),
        tip,
    )
}

/// An all-history `transactions` count with optional filters (each a variable, so a request
/// sets only the ones it names).
const MISSING_BLOCKS_DOC: &str = "query QM($chainId: String, $minHeight: Int, \
    $maxHeight: Int, $accountName: String, $first: Int) { transactions(chainId: $chainId, \
    minHeight: $minHeight, maxHeight: $maxHeight, accountName: $accountName, first: $first) \
    { totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash } } } }";

/// One `oracle_missing_blocks` compare through the rules (stored, so stock is not read): ours
/// counts `na` and stock `nb` over the same 25 rows.
async fn missing_blocks_run(
    ctx: &Ctx,
    doc: &str,
    vars: &serde_json::Map<String, Value>,
    (na, nb): (u64, u64),
) -> (Vec<crate::report::DiffEntry>, Option<String>) {
    let op = crate::graphql::parse_op("QM", doc, false).unwrap();
    let page = |n: u64| crate::graphql::Answer {
        body: json!({"data": {"transactions": {"totalCount": n,
            "pageInfo": {"hasNextPage": true, "endCursor": "e"},
            "edges": (0..25).map(|i| d3_row("BLKMB", &format!("t{i:03}"))).collect::<Vec<_>>()}}}),
        status: 200,
        raw: String::new(),
        ms: vec![0],
    };
    let (mut a, mut b) = (page(na), page(nb));
    ctx.gql_rules(
        &ctx.targets["a"],
        crate::graphql::H6::Stored(&[]),
        &op,
        vars,
        &mut a,
        &mut b,
        7_000_000,
    )
    .await
}

/// A fresh context for `oracle_missing_blocks`, with `rules` as `field_rules` (and any
/// extra `[graphql]` lines after it).
async fn missing_blocks_ctx(rules: &str) -> (tempfile::TempDir, Ctx) {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let au = ours_fn_server(|_: &Value| json!({"data": null})).await;
    let ctx = known_class_ctx(
        node,
        dir.path(),
        "kda_indexer_graphql",
        au.trim_end_matches('/'),
        r#"[["a", "b"]]"#,
        rules,
    )
    .await;
    (dir, ctx)
}

const MISSING_BLOCKS_RULE: &str =
    r#"[{ field = "transactions.totalCount", rule = "oracle_missing_blocks" }]"#;

/// Kind `oracle_missing_blocks` (2026-12-04 audit: stock lacks whole canonical blocks, ours
/// +3,795 over all history): an excess inside the band around the measured pin (pin less 5
/// to pin plus the margin) is the allowlisted hit.
#[tokio::test]
async fn oracle_missing_blocks_excess_within_the_band_is_allowlisted() {
    use crate::graphql_norm::MISSING_BLOCKS_PATH;
    const OURS: u64 = 230_571_921;
    let count = "/data/transactions/totalCount";
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let all = h7_vars(&[("first", json!(25))]);
    let (_dir, ctx) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    // Stock's count rises from one compare to the next, as it does live.
    for excess in [3_845, 3_795, 3_790] {
        let (d, note) =
            missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &all, (OURS, OURS - excess)).await;
        assert!(
            has(&d, MISSING_BLOCKS_PATH) && !has(&d, count),
            "{excess}: {d:?}"
        );
        assert!(only_hits(&d) && note.is_none(), "{excess}: {d:?} {note:?}");
        let req = Ctx::gql_request(
            &crate::graphql::parse_op("QM", MISSING_BLOCKS_DOC, false).unwrap(),
            &all,
        );
        let c = ctx
            .allow
            .classify_known(&crate::normalize::RouteKind::Other, &req, &[], &d);
        assert_eq!(c.class(&d).0, "allowlisted", "{d:?}");
    }
    // One chain alone, inside its own band (margin 10): chain 0 pin 2,894, chain 7 pin 1.
    for (c, excess) in [("0", 2_904), ("0", 2_889), ("19", 605), ("7", 11), ("7", 1)] {
        let v = h7_vars(&[("chainId", json!(c)), ("first", json!(25))]);
        let (d, _) =
            missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &v, (9_000, 9_000 - excess)).await;
        assert!(
            has(&d, MISSING_BLOCKS_PATH) && only_hits(&d),
            "{c} {excess}: {d:?}"
        );
    }
    // A configured pin and margin replace the defaults: band 5..=10 (a fresh run each).
    for (nb, hit) in [(90, true), (95, true), (89, false), (96, false)] {
        let (_dir3, ctx3) = missing_blocks_ctx(&format!(
            "{MISSING_BLOCKS_RULE}\nstock_missing_blocks_pin = 10\nstock_missing_blocks_margin = 0"
        ))
        .await;
        let (d, _) = missing_blocks_run(&ctx3, MISSING_BLOCKS_DOC, &all, (100, nb)).await;
        assert_eq!(has(&d, MISSING_BLOCKS_PATH), hit, "{nb}: {d:?}");
        assert_eq!(has(&d, count), !hit, "{nb}: {d:?}");
    }
}

/// Outside the band around the pin the count diff stays, with why in the note: above it
/// (all chains, or one chain's pin plus 10), below it (ours lost more than 5: excess 1 over
/// all chains is ours missing almost the whole gap), a chain pinned at 0, a chain with no pin.
#[tokio::test]
async fn oracle_missing_blocks_excess_outside_the_band_is_a_diff() {
    use crate::graphql_norm::MISSING_BLOCKS_PATH;
    const OURS: u64 = 230_571_921;
    let count = "/data/transactions/totalCount";
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let chain = |c: &str| h7_vars(&[("chainId", json!(c)), ("first", json!(25))]);
    for (what, v, n, why) in [
        (
            "all chains, above",
            h7_vars(&[]),
            (OURS, OURS - 3_846),
            "above the band",
        ),
        (
            "all chains, far",
            h7_vars(&[]),
            (OURS, OURS - 50_000),
            "above the band",
        ),
        (
            "all chains, 1",
            h7_vars(&[]),
            (OURS, OURS - 1),
            "below the band",
        ),
        (
            "all chains, lost 6",
            h7_vars(&[]),
            (OURS, OURS - 3_789),
            "below the band",
        ),
        (
            "chain 0, above",
            chain("0"),
            (9_000, 9_000 - 2_905),
            "above the band",
        ),
        (
            "chain 0, lost 6",
            chain("0"),
            (9_000, 9_000 - 2_888),
            "below the band",
        ),
        (
            "chain 19, above",
            chain("19"),
            (9_000, 9_000 - 621),
            "above the band",
        ),
        (
            "chain 19, lost 6",
            chain("19"),
            (9_000, 9_000 - 604),
            "below the band",
        ),
        (
            "chain 2, lost 6",
            chain("2"),
            (9_000, 9_000 - 134),
            "below the band",
        ),
        (
            "chain 1, 1",
            chain("1"),
            (9_000, 9_000 - 1),
            "below the band",
        ),
        (
            "chain 5, above",
            chain("5"),
            (9_000, 9_000 - 16),
            "above the band",
        ),
    ] {
        // A fresh run each, so stock's last-seen count plays no part.
        let (_dir, ctx) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
        let (d, note) = missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &v, n).await;
        assert!(
            has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
            "{what}: {d:?}"
        );
        assert!(
            note.as_deref()
                .is_some_and(|n| n.contains("stock missing blocks not settled") && n.contains(why)),
            "{what}: {note:?}"
        );
    }
    // Configured chain pins: chain 5 pinned at 0 (any excess is a diff), chain 7 not pinned.
    let rules = format!(
        "{MISSING_BLOCKS_RULE}\nstock_missing_blocks_pin_by_chain = {{ \"0\" = 2894, \"5\" = 0 }}"
    );
    for (what, c, excess, why) in [
        ("chain 5 at 0, 1", "5", 1, "pinned at 0"),
        ("chain 5 at 0, 5", "5", 5, "pinned at 0"),
        ("chain 7, no pin", "7", 1, "no pin for chain 7"),
    ] {
        let (_dir, ctx) = missing_blocks_ctx(&rules).await;
        let (d, note) =
            missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &chain(c), (9_000, 9_000 - excess)).await;
        assert!(
            has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
            "{what}: {d:?}"
        );
        assert!(
            note.as_deref().is_some_and(|n| n.contains(why)),
            "{what}: {note:?}"
        );
    }
}

/// Ours below stock is a diff, whatever the size; and stock's count going back below the one
/// it answered earlier this run is a diff even within the ceiling.
#[tokio::test]
async fn oracle_missing_blocks_ours_below_stock_is_a_diff() {
    use crate::graphql_norm::MISSING_BLOCKS_PATH;
    const OURS: u64 = 230_571_558;
    let count = "/data/transactions/totalCount";
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let (_dir, ctx) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    let all = h7_vars(&[]);
    for below in [1, 100, 3_795] {
        let (d, note) =
            missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &all, (OURS, OURS + below)).await;
        assert!(
            has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
            "{below}: {d:?}"
        );
        assert!(
            note.unwrap_or_default().contains("not above stock"),
            "{below}"
        );
    }
    // Stock went back: the highest stock count seen so far is OURS + 3,795.
    let (d, note) = missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &all, (OURS, OURS - 3_795)).await;
    assert!(has(&d, count) && !has(&d, MISSING_BLOCKS_PATH), "{d:?}");
    assert!(
        note.unwrap_or_default().contains("answered earlier"),
        "went back"
    );
    // A fresh run starts with no stock count seen.
    let (_dir2, ctx) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    let (d, _) = missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &all, (OURS, OURS - 3_795)).await;
    assert!(has(&d, MISSING_BLOCKS_PATH), "{d:?}");
}

/// A filtered count is no all-history count: `chainId` with heights, an account, a height
/// alone, an aliased root, or the rule not configured leave the count diff, with no note.
#[tokio::test]
async fn oracle_missing_blocks_filtered_query_is_not_covered() {
    use crate::graphql_norm::MISSING_BLOCKS_PATH;
    const OURS: u64 = 9_000;
    let count = "/data/transactions/totalCount";
    let has = |d: &[crate::report::DiffEntry], p: &str| d.iter().any(|e| e.path == p);
    let (_dir, ctx) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    for (what, v) in [
        (
            "chainId and heights",
            h7_vars(&[
                ("chainId", json!("0")),
                ("minHeight", json!(6_227_288)),
                ("maxHeight", json!(6_227_328)),
            ]),
        ),
        (
            "chainId and minHeight",
            h7_vars(&[("chainId", json!("0")), ("minHeight", json!(1))]),
        ),
        (
            "maxHeight alone",
            h7_vars(&[("maxHeight", json!(6_227_328))]),
        ),
        ("account", h7_vars(&[("accountName", json!("k:abc"))])),
        (
            "account on a chain",
            h7_vars(&[("chainId", json!("0")), ("accountName", json!("k:abc"))]),
        ),
    ] {
        // In the band for the scope the request would have without its filters.
        let excess = if v.contains_key("chainId") {
            2_894
        } else {
            3_795
        };
        let (d, note) =
            missing_blocks_run(&ctx, MISSING_BLOCKS_DOC, &v, (OURS, OURS - excess)).await;
        assert!(
            has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
            "{what}: {d:?}"
        );
        assert!(note.is_none(), "{what}: {note:?}");
    }
    // A literal filter.
    let lit = MISSING_BLOCKS_DOC.replace("first: $first)", "first: $first, isCoinbase: false)");
    let (d, _) = missing_blocks_run(&ctx, &lit, &h7_vars(&[]), (OURS, OURS - 3_795)).await;
    assert!(has(&d, count) && !has(&d, MISSING_BLOCKS_PATH), "{d:?}");
    // An aliased root that is not `transactions`: the response key is, the field is not.
    let alias = MISSING_BLOCKS_DOC.replace("{ transactions(", "{ transactions: transfers(");
    assert_ne!(alias, MISSING_BLOCKS_DOC);
    let (_dir3, ctx3) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    let (d, note) = missing_blocks_run(&ctx3, &alias, &h7_vars(&[]), (OURS, OURS - 3_795)).await;
    assert!(
        has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
        "alias: {d:?}"
    );
    assert!(note.is_none(), "alias: {note:?}");
    // A variable left unset with a non-null default (`$minHeight: Int = 1`): a filtered count.
    let dflt = MISSING_BLOCKS_DOC.replace("$minHeight: Int,", "$minHeight: Int = 1,");
    assert_ne!(dflt, MISSING_BLOCKS_DOC);
    let (_dir4, ctx4) = missing_blocks_ctx(MISSING_BLOCKS_RULE).await;
    let (d, note) = missing_blocks_run(&ctx4, &dflt, &h7_vars(&[]), (OURS, OURS - 3_795)).await;
    assert!(
        has(&d, count) && !has(&d, MISSING_BLOCKS_PATH),
        "default: {d:?}"
    );
    assert!(note.is_none(), "default: {note:?}");
    // Without the rule configured, an all-history count stays the diff.
    let (_dir2, ctx) = missing_blocks_ctx("[]").await;
    let (d, _) = missing_blocks_run(
        &ctx,
        MISSING_BLOCKS_DOC,
        &h7_vars(&[]),
        (OURS, OURS - 3_795),
    )
    .await;
    assert!(has(&d, count) && !has(&d, MISSING_BLOCKS_PATH), "{d:?}");
}

/// Ours' `next` cursor replayed to chainweb-data `/txs/events`, answered 500 with exactly
/// "Invalid next token" (seen hourly on 2026-12-04): `cursor-unreadable` (not compared, not
/// stock-unavailable). Any other 500 text, a 400 with that text, or no cursor of ours keeps
/// the earlier classes.
#[tokio::test]
async fn events_cursor_unreadable_only_on_exact_500_text_with_our_cursor() {
    let ours_rows = r#"[{"blockHash":"rW7X","chain":2,"height":7453371,"idx":0,"requestKey":"3efs","name":"TRANSFER","module":"coin","params":[],"moduleHash":"m"}]"#;
    let run = rest_compare_class;
    let cur = "/txs/events?search=coin&limit=100&next=AQBxursCABAAAACtbtcs";
    assert!(super::has_our_cursor(cur));
    assert_eq!(
        run(cur, (200, ours_rows), (500, "Invalid next token")).await,
        super::CURSOR_UNREADABLE
    );
    assert_eq!(
        run(cur, (200, ours_rows), (500, "\"Invalid next token\"\n")).await,
        super::CURSOR_UNREADABLE
    );
    // Not the exact text, or not a 500: still the stock fault.
    for (sb, body) in [
        (500, "Something went wrong"),
        (500, "Invalid next token: abc"),
        (400, "Invalid next token"),
        (502, "Invalid next token"),
    ] {
        assert_eq!(
            run(cur, (200, ours_rows), (sb, body)).await,
            "oracle-fault",
            "{sb} {body}"
        );
    }
    // No cursor of ours: a normal compare.
    let c = run(
        "/txs/events?search=coin&limit=100",
        (200, ours_rows),
        (500, "Invalid next token"),
    )
    .await;
    assert!(c != super::CURSOR_UNREADABLE && c != "oracle-fault", "{c}");
}

/// Ours' search gate refusing the replayed search (exact status and body, `kdx-api`
/// `search.rs`) is `a-search-busy` on a search route, on the stock and the replica pair: not
/// `a-error`, not a diff. A 503 or 500 with another body, a gate text under another status, or
/// the gate's text on `/txs/events` without `search=` stays `a-error` (5xx) or a compare.
#[tokio::test]
async fn ours_search_gate_refusal_is_search_busy_not_an_error() {
    const GLOBAL: &str = "too many searches in flight: retry shortly";
    const CLIENT: &str =
        "this client already runs searches and has others waiting: retry when they are done";
    const WAIT: &str = "request deadline exceeded while waiting for this client's earlier searches";
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    let search = "/txs/search?search=discord&limit=250";
    let events = "/txs/events?search=coin.TRANSFER&limit=10";
    for (b_kind, refuse, path, class) in [
        ("chainweb_data", (503, GLOBAL), search, "a-search-busy"),
        ("kda_indexer_compat", (503, GLOBAL), search, "a-search-busy"),
        ("chainweb_data", (429, CLIENT), search, "a-search-busy"),
        ("chainweb_data", (504, WAIT), search, "a-search-busy"),
        ("chainweb_data", (503, GLOBAL), events, "a-search-busy"),
        ("kda_indexer_compat", (504, WAIT), events, "a-search-busy"),
        // Not the gate: any other 5xx of ours stays ours' error.
        ("chainweb_data", (503, "busy"), search, "a-error"),
        (
            "kda_indexer_compat",
            (500, "Something went wrong"),
            search,
            "a-error",
        ),
        ("chainweb_data", (500, GLOBAL), search, "a-error"),
        // Not a search: /txs/events without `search=` does not take the gate.
        (
            "chainweb_data",
            (503, GLOBAL),
            "/txs/events?param=x&limit=10",
            "a-error",
        ),
    ] {
        let ours = SideMock {
            refuse: Some(refuse),
            ..SideMock::default()
        };
        let (ctx, _) =
            setup_with(node.clone(), ours, SideMock::default(), dir.path(), b_kind).await;
        let (got, _, _) = compare(&ctx, path).await;
        assert_eq!(got, class, "{b_kind} {refuse:?} {path}");
    }
}

/// [`crate::run::is_search_gate_refusal`] by route: the compat search routes and the native
/// search routes only.
#[test]
fn search_gate_refusal_routes() {
    use crate::diff::Paged;
    use crate::run::is_search_gate_refusal;
    use crate::target::HttpCapture;
    let paged = |status: u16, body: &'static str| Paged {
        pages: vec![HttpCapture {
            status,
            headers: Default::default(),
            body: bytes::Bytes::from_static(body.as_bytes()),
            ms: 1,
        }],
        items: Value::Null,
        truncated: false,
        boundary_dups: 0,
    };
    let busy = paged(503, "too many searches in flight: retry shortly");
    let req = |p: &str| Request::new(p.to_string(), Origin::Seed, None);
    for (p, want) in [
        ("/txs/search?search=x", true),
        ("/txs/events?search=x&limit=5", true),
        ("/txs/events?limit=5", false),
        ("/api/v1/search/code?q=x", true),
        ("/api/v1/search/events?q=x", true),
        ("/txs/account/k:abc", false),
        ("/txs/recent", false),
    ] {
        assert_eq!(is_search_gate_refusal(&req(p), &busy), want, "{p}");
    }
    assert!(!is_search_gate_refusal(
        &req("/txs/search?search=x"),
        &paged(503, "busy")
    ));
    assert!(!is_search_gate_refusal(
        &req("/txs/search?search=x"),
        &paged(502, "too many searches in flight: retry shortly")
    ));
}
