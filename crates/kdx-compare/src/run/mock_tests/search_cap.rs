//! Ours' refusal of a `/txs/search` answer over its response cap (`run/search_cap.rs`): the
//! allowlisted hit `search-response-cap-refusal` only when the same rows, read in small pages,
//! really are over the cap and a replica peer refuses alike.

use super::fullrow::NodeTx;
use super::*;
use crate::run::search_cap::{RUN_PAGES, SEARCH_CAP_PATH};
use crate::run::Outcome;

const REFUSAL: &str = "response larger than 8 MB: narrow the query";
const BUSY: &str = "too many searches in flight: retry shortly";
const PATH: &str = "/txs/search?limit=1000&offset=0&search=coin.transfer&minheight=1";
const H: u64 = 7_006_546;

/// One host: a request for more than `serves` rows is refused with `refusal`; a smaller one
/// gets its page of `rows` (cut short at `page` rows), or `page_refusal`.
#[derive(Clone)]
struct Host {
    rows: Arc<Vec<Value>>,
    serves: usize,
    page: usize,
    refusal: (u16, &'static str),
    page_refusal: Option<(u16, &'static str)>,
}

fn host(rows: Vec<Value>) -> Host {
    Host {
        rows: Arc::new(rows),
        serves: 25,
        page: 250,
        refusal: (503, REFUSAL),
        page_refusal: None,
    }
}

/// `n` distinct rows matching [`PATH`], each with about `kb` KB of code.
fn rows(n: usize, kb: usize) -> Vec<Value> {
    let code = format!("(coin.transfer) {}", "x".repeat(kb << 10));
    (0..n)
        .map(|i| {
            let mut r = row(&format!("k{i}"), 2, 1000 - i as u64, "b");
            r["code"] = json!(code);
            r
        })
        .collect()
}

async fn serve_host(h: Host) -> String {
    let app = Router::new().fallback(move |Query(q): Query<HashMap<String, String>>| async move {
        let text = |(code, body): (u16, &'static str)| {
            (axum::http::StatusCode::from_u16(code).unwrap(), body).into_response()
        };
        let int = |k: &str| q.get(k).and_then(|v| v.parse::<usize>().ok());
        let limit = int("limit").unwrap_or(10).min(250);
        if limit > h.serves {
            return text(h.refusal);
        }
        if let Some(r) = h.page_refusal {
            return text(r);
        }
        let from = int("next").or(int("offset")).unwrap_or(0).min(h.rows.len());
        let to = (from + limit.min(h.page)).min(h.rows.len());
        let mut r = Json(&h.rows[from..to]).into_response();
        if to < h.rows.len() {
            r.headers_mut()
                .insert("chainweb-next", to.to_string().parse().unwrap());
        }
        r
    });
    serve(app).await.trim_end_matches('/').to_string()
}

/// `path` replayed on `["a", pair]`: `a` is ours, `b` a target of kind `b_kind`.
async fn run(node: NodeMock, a: Host, b: Host, pair: &str, b_kind: &str, path: &str) -> Outcome {
    let (ctx, _dir) = ctx(node, a, b, pair, b_kind).await;
    replay(&ctx, path).await
}

async fn replay(ctx: &Ctx, path: &str) -> Outcome {
    let req = Request::new(path.into(), Origin::Replay, None);
    let mut o = ctx.process_tagged(&req).await;
    assert_eq!(o.len(), 1);
    o.remove(0).1
}

/// One run's state on `["a", pair]`, as [`run`].
async fn ctx(
    node: NodeMock,
    a: Host,
    b: Host,
    pair: &str,
    b_kind: &str,
) -> (Ctx, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let (nu, au, bu) = (
        node_server(node).await,
        serve_host(a).await,
        serve_host(b).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "{pair}"]]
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
    (Ctx::new(cfg).await.unwrap(), dir)
}

async fn peer(a: Host, b: Host, path: &str) -> Outcome {
    run(NodeMock::default(), a, b, "b", "kda_indexer_compat", path).await
}

fn note(o: &Outcome) -> String {
    o.record
        .as_ref()
        .and_then(|r| r.note.clone())
        .unwrap_or_default()
}

fn assert_accepted(o: &Outcome) {
    assert_eq!(o.class, "allowlisted", "{}", note(o));
    assert_eq!(o.allowlist_ids, ["search-response-cap-refusal"]);
    let r = o.record.as_ref().expect("the hit is on record");
    let paths: Vec<&str> = r.diff.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(paths, [SEARCH_CAP_PATH]);
}

/// 60 rows of 150 KB: over the cap only once the third page is read.
#[tokio::test]
async fn a_refusal_of_rows_over_the_cap_is_accepted_on_the_replica_pair() {
    let h = host(rows(60, 150));
    assert_accepted(&peer(h.clone(), h, PATH).await);
}

/// A search whose rows fit the cap, or that asks too few rows to be read in smaller pages, is
/// ours refusing a small answer, though both hosts (one build) refuse it alike.
#[tokio::test]
async fn a_refusal_of_a_small_answer_fails() {
    let small = host(rows(60, 1));
    let o = peer(small.clone(), small, PATH).await;
    assert_eq!(o.class, "a-error", "{}", note(&o));
    // 60 rows of 150 KB, but the request asks for 30 of them: 4.5 MB.
    let big = host(rows(60, 150));
    let o = peer(
        big.clone(),
        big,
        "/txs/search?search=coin.transfer&limit=30",
    )
    .await;
    assert_eq!(o.class, "a-error", "{}", note(&o));
    // Ten rows (the default limit) or 25: no smaller page to read them in.
    let none = Host {
        serves: 0,
        ..host(rows(60, 150))
    };
    for path in [
        "/txs/search?search=coin.transfer",
        "/txs/search?search=coin.transfer&limit=25",
    ] {
        let o = peer(none.clone(), none.clone(), path).await;
        assert_eq!(o.class, "a-error", "{path}: {}", note(&o));
    }
}

/// Pages that repeat a row, or list one the query does not select, prove no size.
#[tokio::test]
async fn pages_with_wrong_rows_prove_nothing() {
    let mut twice = rows(60, 150);
    twice[1] = twice[0].clone();
    let mut other = rows(60, 150);
    other[1]["code"] = json!("y".repeat(150 << 10));
    let mut low = rows(60, 150);
    low[1]["height"] = json!(0);
    for (why, r) in [("repeated", twice), ("no term", other), ("height", low)] {
        let h = host(r);
        let o = peer(h.clone(), h, PATH).await;
        assert_eq!(o.class, "a-error", "{why}: {}", note(&o));
    }
}

/// The peer serving the search, or failing in another way, contradicts the refusal.
#[tokio::test]
async fn a_peer_that_does_not_refuse_alike_fails() {
    let ours = host(rows(60, 150));
    // Served whole (over the harness's body cap too), and served small.
    let serves = Host {
        serves: 250,
        ..ours.clone()
    };
    let serves_less = Host {
        serves: 250,
        ..host(rows(3, 1))
    };
    let fails = Host {
        refusal: (503, "node busy"),
        ..ours.clone()
    };
    for b in [serves, serves_less, fails] {
        let o = peer(ours.clone(), b, PATH).await;
        assert_eq!(o.class, "a-error", "{}", note(&o));
    }
}

/// A peer that did not answer the search (its gate, a dead connection) confirms nothing: the
/// peer's error where ours' refusal is proven, still ours' error where it is not.
#[tokio::test]
async fn a_peer_that_did_not_answer_confirms_nothing() {
    for (kb, class) in [(150, "b-error"), (1, "a-error")] {
        let ours = host(rows(60, kb));
        let busy = Host {
            refusal: (503, BUSY),
            ..ours.clone()
        };
        let o = peer(ours, busy, PATH).await;
        assert_eq!(o.class, class, "{}", note(&o));
    }
}

/// Another status, text or route, and a stock pair, stay ours' error.
#[tokio::test]
async fn any_other_server_error_stays_a_error() {
    let ok = host(rows(60, 150));
    for refusal in [
        (500, REFUSAL),
        (504, REFUSAL),
        (503, "response larger than 8 MB: narrow the query."),
        (503, "response larger than 1 MB: narrow the query"),
        (503, "response larger than 8 MB: use a smaller limit"),
        (503, ""),
    ] {
        let h = Host {
            refusal,
            ..ok.clone()
        };
        let o = peer(h.clone(), h, PATH).await;
        assert_eq!(o.class, "a-error", "{refusal:?}: {}", note(&o));
    }
    for path in [
        "/txs/events?name=coin.TRANSFER&limit=250",
        "/txs/recent?limit=250",
    ] {
        let o = peer(ok.clone(), ok.clone(), path).await;
        assert_eq!(o.class, "a-error", "{path}: {}", note(&o));
    }
    let node = NodeMock::default();
    let o = run(node, ok.clone(), ok.clone(), "b", "chainweb_data", PATH).await;
    assert_eq!(o.class, "a-error", "{}", note(&o));
    // A page that fails proves nothing.
    let h = Host {
        page_refusal: Some((503, "node busy")),
        ..ok
    };
    let o = peer(h.clone(), h, PATH).await;
    assert_eq!(o.class, "a-error", "{}", note(&o));
}

/// The search gate refusing a page is its own designed answer: not compared, not accepted.
#[tokio::test]
async fn a_page_the_search_gate_refuses_is_search_busy() {
    let h = Host {
        page_refusal: Some((503, BUSY)),
        ..host(rows(60, 150))
    };
    let o = peer(h.clone(), h, PATH).await;
    assert_eq!(o.class, "a-search-busy", "{}", note(&o));
}

/// The node pair has no second host: the size proof stands alone, and the pages' rows go
/// through the node's row checks. The refused answer holds two txs of 4.4 MB, `edit` changing
/// ours' rows; one row per page, as both are over the harness's own body cap.
async fn node_pair(edit: impl FnOnce(&mut Vec<Value>)) -> Outcome {
    let (ctx, _dir) = node_ctx(edit, |_| {}).await;
    replay(&ctx, PATH).await
}

/// [`node_pair`]'s run, `fail` changing the node.
async fn node_ctx(
    edit: impl FnOnce(&mut Vec<Value>),
    fail: impl FnOnce(&mut NodeMock),
) -> (Ctx, tempfile::TempDir) {
    let code = format!("(coin.transfer) {}", "x".repeat(4400 << 10));
    let txs = [NodeTx::exec(0, H, &code), NodeTx::exec(0, H - 1, &code)];
    let mut node = canon_node(&[0], H - 5..H + 5);
    for t in &txs {
        t.install(&mut node);
    }
    fail(&mut node);
    let mut rows: Vec<Value> = txs.iter().map(NodeTx::search_row).collect();
    edit(&mut rows);
    let h = Host {
        page: 1,
        ..host(rows)
    };
    ctx(node, h.clone(), h, "node", "kda_indexer_compat").await
}

#[tokio::test]
async fn the_node_pair_accepts_a_refusal_of_rows_the_node_holds() {
    assert_accepted(&node_pair(|_| {}).await);
}

/// Rows inflated over the cap are a difference, not a refusal to accept.
#[tokio::test]
async fn the_node_pair_reports_rows_the_node_does_not_hold() {
    let o = node_pair(|rows| {
        let code = rows[0]["code"].as_str().unwrap().to_string();
        rows[0]["code"] = json!(code + "x");
    })
    .await;
    assert_eq!(o.class, "node-diff", "{}", note(&o));
}

#[tokio::test]
async fn the_node_pair_fails_a_refusal_of_a_small_answer() {
    let h = host(rows(3, 1));
    let node = NodeMock::default();
    let o = run(node, h.clone(), h, "node", "kda_indexer_compat", PATH).await;
    assert_eq!(o.class, "a-error", "{}", note(&o));
}

/// A node that did not answer proves nothing: its own outcome, never the accepted refusal
/// (with the peer down, the node pair is the only judge).
#[tokio::test]
async fn an_unreachable_node_does_not_accept_a_refusal() {
    type Fail = fn(&mut NodeMock);
    let fails: [Fail; 2] = [|n| n.poll_fail = true, |n| n.branch_fail_at = Some(H - 1)];
    for fail in fails {
        let (ctx, _dir) = node_ctx(|_| {}, fail).await;
        let o = replay(&ctx, PATH).await;
        assert_eq!(o.class, "node-unreachable", "{}", note(&o));
        assert!(o.allowlist_ids.is_empty());
    }
}

/// The run's node read budget spent before every sampled row was proven, the first one
/// included or not.
#[tokio::test]
async fn a_spent_node_budget_does_not_accept_a_refusal() {
    for reads in [0, 4] {
        let (ctx, _dir) = node_ctx(|_| {}, |_| {}).await;
        ctx.rows_budget
            .store(reads, std::sync::atomic::Ordering::Relaxed);
        let o = replay(&ctx, PATH).await;
        assert_eq!(o.class, "node-unprovable", "{reads} reads: {}", note(&o));
        assert!(o.allowlist_ids.is_empty());
    }
}

/// One sampled row the node cannot prove leaves the proof incomplete, though the other row is
/// proven (a plain row check would call that `match`).
#[tokio::test]
async fn an_unprovable_row_does_not_accept_a_refusal() {
    let o = node_pair(|rows| rows[1]["initialCode"] = json!("(x)")).await;
    assert_eq!(o.class, "node-unprovable", "{}", note(&o));
    assert!(o.allowlist_ids.is_empty());
}

/// The proofs of one run read a fixed number of pages; past it a refusal stays ours' error.
#[tokio::test]
async fn the_proofs_of_one_run_are_capped() {
    let h = host(rows(60, 150));
    let (ctx, _dir) = ctx(NodeMock::default(), h.clone(), h, "b", "kda_indexer_compat").await;
    use std::sync::atomic::Ordering::Relaxed;
    assert_eq!(ctx.search_cap_pages.load(Relaxed), RUN_PAGES);
    // One proof reads three pages: two whole proofs fit, the third stops after one page.
    ctx.search_cap_pages.store(7, Relaxed);
    for _ in 0..2 {
        assert_accepted(&replay(&ctx, PATH).await);
    }
    for _ in 0..2 {
        let o = replay(&ctx, PATH).await;
        assert_eq!(o.class, "a-error", "{}", note(&o));
        assert!(
            note(&o).contains("cap of 200 pages per run"),
            "{}",
            note(&o)
        );
    }
}
