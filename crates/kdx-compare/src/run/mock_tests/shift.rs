//! The `/txs/events` offset-page window shift against chainweb-data (`offset_shift`), end to
//! end: the DISPATCH-ID shape settles as `cwd-offset-shift`; an ours-only row the node does
//! not confirm, ours repeating a row, or a deeper offset than the GET budget stays a diff. An
//! ours-only row chainweb-data has no copy of passes only with the node's module hash and the
//! header's creationTime.

use super::*;

const H: u64 = 7_000_000;
/// Every block's header `creationTime` (microseconds): 2024-01-01T00:00:00.5Z.
const CT_US: u64 = 1_704_067_200_500_000;

/// A `/txs/events` row of `m.DISPATCH-ID` at `H + dh`, chain 0.
fn ev(rk: &str, dh: u64, block: &str) -> Value {
    json!({"requestKey": rk, "idx": 0, "chain": 0, "height": H + dh, "blockHash": block,
        "name": "m.DISPATCH-ID", "params": [rk], "blockTime": "2024-01-01T00:00:00.5Z",
        "moduleHash": "mh"})
}

/// Ours: `rows` sliced by the request's `offset` and `limit`.
async fn ours_server(rows: Vec<Value>) -> String {
    let app = Router::new().route(
        "/txs/events",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let rows = rows.clone();
            async move {
                let n = |k: &str| q.get(k).and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
                let (o, l) = (n("offset"), n("limit"));
                Json(Value::Array(rows.into_iter().skip(o).take(l).collect()))
            }
        }),
    );
    serve(app).await
}

/// chainweb-data: one answer per (offset, limit), each query its own order; every query is
/// logged.
async fn stock_server(
    pages: HashMap<(usize, usize), Vec<Value>>,
    log: Arc<Mutex<Vec<String>>>,
) -> String {
    let app = Router::new().route(
        "/txs/events",
        get(move |Query(q): Query<HashMap<String, String>>| {
            let (pages, log) = (pages.clone(), log.clone());
            async move {
                let n = |k: &str| q.get(k).and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
                let (o, l) = (n("offset"), n("limit"));
                log.lock().unwrap().push(format!("{o}/{l}"));
                Json(Value::Array(
                    pages.get(&(o, l)).cloned().unwrap_or_default(),
                ))
            }
        }),
    );
    serve(app).await
}

/// The node: c's canonical block at +9 is B9, i/h's at +7 is B7 (every header at
/// [`CT_US`]), and `/poll` holds `polled` (module hash `mh`).
fn node(polled: &[&str]) -> NodeMock {
    let mut n = NodeMock {
        tip: H + 100_000,
        ..NodeMock::default()
    };
    for (dh, b) in [(10, "B10"), (9, "B9"), (8, "B8"), (7, "B7"), (6, "B6")] {
        n.canon.insert((0, H + dh), b.into());
        n.headers.insert(
            (0, H + dh),
            vec![json!({"height": H + dh, "hash": b, "chainId": 0, "creationTime": CT_US})],
        );
    }
    for rk in polled {
        let r = ev(rk, 7, "B7");
        n.polls.insert(
            rk.to_string(),
            (
                0,
                json!({"reqKey": rk, "metaData": {"blockHash": "B7", "blockHeight": H + 7},
                    "events": [{"name": "DISPATCH-ID", "module": {"name": "m", "namespace": null},
                        "moduleHash": "mh", "params": r["params"]}]}),
            ),
        );
    }
    n
}

/// One compare of `path` (limit 4): ours lists `ours`, chainweb-data the DISPATCH-ID shape
/// (an orphan copy of c before the page, so its page starts one row later). The class, the
/// allowlist ids hit, the diff paths of a record and chainweb-data's queries.
async fn run(
    ours: Vec<Value>,
    polled: &[&str],
    path: &str,
) -> (String, Vec<String>, Vec<String>, Vec<String>) {
    run_on(ours, polled, path, stock_pages()).await
}

/// chainweb-data's answers in the DISPATCH-ID shape, by (offset, limit).
fn stock_pages() -> HashMap<(usize, usize), Vec<Value>> {
    HashMap::from([
        (
            (0, 4),
            vec![
                ev("a", 10, "B10"),
                ev("b", 10, "B10"),
                ev("c", 9, "X9"),
                ev("c", 9, "B9"),
            ],
        ),
        (
            (4, 4),
            vec![
                ev("e", 8, "B8"),
                ev("g", 8, "B8"),
                ev("f", 8, "B8"),
                ev("i", 7, "B7"),
            ],
        ),
        ((8, 4), vec![ev("h", 7, "B7"), ev("j", 6, "B6")]),
    ])
}

/// [`run`] against chainweb-data answering `stock`.
async fn run_on(
    ours: Vec<Value>,
    polled: &[&str],
    path: &str,
    stock: HashMap<(usize, usize), Vec<Value>>,
) -> (String, Vec<String>, Vec<String>, Vec<String>) {
    run_node(ours, node(polled), path, stock).await
}

/// [`run_on`] against the node `n`.
async fn run_node(
    ours: Vec<Value>,
    n: NodeMock,
    path: &str,
    stock: HashMap<(usize, usize), Vec<Value>>,
) -> (String, Vec<String>, Vec<String>, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let nu = node_server(n).await;
    let au = ours_server(ours).await;
    let bu = stock_server(stock, log.clone()).await;
    let ctx = urls_pair_setup(&nu, &au, &bu, dir.path(), "chainweb_data", 0).await;
    ctx.tips.set_a_tip(H + 100_000);
    let o = v1_compare(&ctx, path).await;
    let ids = o.allowlist_ids.clone();
    let paths = o
        .record
        .as_ref()
        .map(|r| r.diff.iter().map(|e| e.path.clone()).collect())
        .unwrap_or_default();
    let queries = log.lock().unwrap().clone();
    (o.class, ids, paths, queries)
}

fn ours_rows() -> Vec<Value> {
    vec![
        ev("b", 10, "B10"),
        ev("a", 10, "B10"),
        ev("c", 9, "B9"),
        ev("g", 8, "B8"),
        ev("f", 8, "B8"),
        ev("e", 8, "B8"),
        ev("i", 7, "B7"),
        ev("h", 7, "B7"),
        ev("j", 6, "B6"),
    ]
}

const PATH: &str = "/txs/events?name=DISPATCH-ID&limit=4&offset=4";

#[tokio::test]
async fn shift_the_dispatch_id_shape_is_allowlisted_with_two_extra_stock_gets() {
    let (class, ids, paths, queries) = run(ours_rows(), &["h"], PATH).await;
    assert_eq!(class, "allowlisted", "{paths:?} {queries:?} {ids:?}");
    assert!(ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
    // The page itself, then the page before it and the page after it.
    assert_eq!(queries, vec!["4/4", "0/4", "8/4"]);
}

#[tokio::test]
async fn shift_an_ours_only_row_the_node_does_not_confirm_stays_a_diff() {
    // h is not on the node's /poll (ours lists a row the node does not have).
    let (class, ids, paths, _) = run(ours_rows(), &[], PATH).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
}

#[tokio::test]
async fn shift_ours_repeating_a_row_stays_a_diff() {
    // Ours lists e again on its next page.
    let mut rows = ours_rows();
    rows.insert(8, ev("e", 8, "B8"));
    let (class, _, paths, _) = run(rows, &["h"], PATH).await;
    assert_eq!(class, "diff", "{paths:?}");
}

#[tokio::test]
async fn shift_an_offset_past_the_budget_is_not_fetched() {
    // offset 16 with limit 4: four pages before it plus the next one is past 4 GETs, so the
    // differing page (ours one row, chainweb-data none) stays a diff with no extra GET.
    let mut rows = ours_rows();
    for dh in (2..=5).rev() {
        rows.push(ev(&format!("z{dh}b"), dh, &format!("B{dh}")));
        rows.push(ev(&format!("z{dh}a"), dh, &format!("B{dh}")));
    }
    let (class, _, _, queries) = run(
        rows,
        &["h"],
        "/txs/events?name=DISPATCH-ID&limit=4&offset=16",
    )
    .await;
    assert_eq!(class, "diff");
    assert_eq!(queries, vec!["16/4"]);
}

/// chainweb-data never lists h (its next page is j alone), so ours' h has no chainweb-data
/// copy: the node alone settles it, module hash and block time included.
fn stock_without_h() -> HashMap<(usize, usize), Vec<Value>> {
    let mut stock = stock_pages();
    stock.insert((8, 4), vec![ev("j", 6, "B6")]);
    stock
}

/// Ours' rows with h's `field` set to `value`.
fn ours_with_h(field: &str, value: Value) -> Vec<Value> {
    let mut rows = ours_rows();
    rows[7][field] = value;
    rows
}

#[tokio::test]
async fn shift_an_ours_only_row_without_a_stock_copy_passes_on_the_node() {
    let (class, ids, paths, _) = run_on(ours_rows(), &["h"], PATH, stock_without_h()).await;
    assert_eq!(class, "allowlisted", "{paths:?} {ids:?}");
    assert!(ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
}

#[tokio::test]
async fn shift_an_ours_only_row_with_a_wrong_block_time_stays_a_diff() {
    // The header says .5 s; ours drops the fraction (the differ alone would call that equal
    // at the coarser precision), or is a second off.
    for t in ["2024-01-01T00:00:00Z", "2024-01-01T00:00:01.5Z"] {
        let rows = ours_with_h("blockTime", json!(t));
        let (class, ids, paths, _) = run_on(rows, &["h"], PATH, stock_without_h()).await;
        assert_eq!(class, "diff", "{t}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
    }
}

#[tokio::test]
async fn shift_an_ours_only_row_with_a_wrong_module_hash_stays_a_diff() {
    for mh in [json!("other"), Value::Null] {
        let rows = ours_with_h("moduleHash", mh.clone());
        let (class, ids, paths, _) = run_on(rows, &["h"], PATH, stock_without_h()).await;
        assert_eq!(class, "diff", "{mh}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
    }
}

/// The node with h's `/poll` event field `field` set to `value`.
fn node_with_h(field: &str, value: Value) -> NodeMock {
    let mut n = node(&["h"]);
    n.polls.get_mut("h").unwrap().1["events"][0][field] = value;
    n
}

/// A JSON number from its text, kept exactly (`arbitrary_precision`; `json!` of a float
/// literal would go through f64).
fn num(t: &str) -> Value {
    serde_json::from_str(t).unwrap()
}

/// Pairs equal as f64 and different as exact decimals (ours first).
const F64_PAIRS: [(&str, &str); 2] = [
    ("1234567.123456789012", "1234567.123456789011"),
    ("9007199254740993", "9007199254740992"),
];

#[tokio::test]
async fn shift_an_ours_row_unlike_stocks_copy_stays_a_diff() {
    // h is on chainweb-data's next page; ours' copy names another module hash, and so does
    // the node, so the node check passes and only the copy check refuses.
    let rows = ours_with_h("moduleHash", json!("other"));
    let n = node_with_h("moduleHash", json!("other"));
    let (class, ids, paths, _) = run_node(rows, n, PATH, stock_pages()).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
    // Control: the same node with ours' h equal to chainweb-data's copy settles.
    let n = node_with_h("moduleHash", json!("mh"));
    let (class, _, paths, _) = run_node(ours_rows(), n, PATH, stock_pages()).await;
    assert_eq!(class, "allowlisted", "{paths:?}");
}

#[tokio::test]
async fn shift_an_ours_row_whose_copy_differs_past_f64_precision_stays_a_diff() {
    // The node holds ours' exact params, so only the copy check (chainweb-data's h) differs.
    for (ours, stock) in F64_PAIRS {
        let params = json!(["h", num(ours)]);
        let rows = ours_with_h("params", params.clone());
        let n = node_with_h("params", params.clone());
        let mut pages = stock_pages();
        pages.get_mut(&(8, 4)).unwrap()[0]["params"] = json!(["h", num(stock)]);
        let (class, ids, paths, _) = run_node(rows, n, PATH, pages).await;
        assert_eq!(class, "diff", "{ours} vs {stock}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
        // Control: chainweb-data's copy with ours' exact value settles.
        let mut pages = stock_pages();
        pages.get_mut(&(8, 4)).unwrap()[0]["params"] = params.clone();
        let rows = ours_with_h("params", params.clone());
        let n = node_with_h("params", params);
        let (class, _, paths, _) = run_node(rows, n, PATH, pages).await;
        assert_eq!(class, "allowlisted", "{ours}: {paths:?}");
    }
}

#[tokio::test]
async fn shift_an_ours_only_row_whose_node_params_differ_past_f64_precision_stays_a_diff() {
    // h has no chainweb-data copy: the node's params alone settle it.
    for (ours, node_v) in F64_PAIRS {
        let rows = ours_with_h("params", json!(["h", num(ours)]));
        let n = node_with_h("params", json!(["h", num(node_v)]));
        let (class, ids, paths, _) = run_node(rows, n, PATH, stock_without_h()).await;
        assert_eq!(class, "diff", "{ours} vs {node_v}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
        // Control: the node with ours' exact value settles.
        let rows = ours_with_h("params", json!(["h", num(ours)]));
        let n = node_with_h("params", json!(["h", num(ours)]));
        let (class, _, paths, _) = run_node(rows, n, PATH, stock_without_h()).await;
        assert_eq!(class, "allowlisted", "{ours}: {paths:?}");
    }
}

#[tokio::test]
async fn shift_an_ours_only_row_whose_poll_read_fails_stays_a_diff() {
    let mut n = node(&["h"]);
    n.poll_fail = true;
    let (class, ids, paths, _) = run_node(ours_rows(), n, PATH, stock_without_h()).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
}

#[tokio::test]
async fn shift_an_ours_only_row_whose_header_read_fails_or_is_missing_stays_a_diff() {
    // h's height (+7): the header read answers 500, or the node holds no header there. The
    // orphan check at +9 still reads its header.
    let mut failing = node(&["h"]);
    failing.branch_fail_at = Some(H + 7);
    let mut missing = node(&["h"]);
    missing.canon.remove(&(0, H + 7));
    missing.headers.remove(&(0, H + 7));
    for (what, n) in [("500", failing), ("missing", missing)] {
        let (class, ids, paths, _) = run_node(ours_rows(), n, PATH, stock_without_h()).await;
        assert_eq!(class, "diff", "{what}: {paths:?}");
        assert!(
            !ids.contains(&"cwd-offset-shift".to_string()),
            "{what}: {ids:?}"
        );
    }
}
