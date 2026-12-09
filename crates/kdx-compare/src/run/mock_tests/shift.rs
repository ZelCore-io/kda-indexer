//! The `/txs/events` offset-page window shift against chainweb-data (`offset_shift`), end to
//! end: the DISPATCH-ID shape settles as `cwd-offset-shift`; an ours-only row the node does
//! not confirm, ours repeating a row, or a deeper offset than the GET budget stays a diff. An
//! ours-only row chainweb-data has no copy of passes only with the node's module hash and the
//! header's creationTime. The node's params must equal ours strictly (exact decimals, strings
//! byte for byte). Also `cwd-events-missing-node` (the `gap_` tests): a row ours lists at a
//! height chainweb-data skips passes only on the same node checks.

use super::*;

const H: u64 = 7_000_000;
/// Every block's header `creationTime` (microseconds): 2024-01-01T00:00:00.5Z.
const CT_US: u64 = 1_704_067_200_500_000;

/// The request key of tag `t` (one letter): a 32-byte hash (a payload read decodes it) whose
/// first character is `t`, so the keys sort as their tags do.
fn rkey(t: &str) -> String {
    format!("{t}{}", &fullrow::key(t)[1..])
}

/// A `/txs/events` row of `m.DISPATCH-ID` at `H + dh`, chain 0.
fn ev(rk: &str, dh: u64, block: &str) -> Value {
    json!({"requestKey": rkey(rk), "idx": 0, "chain": 0, "height": H + dh, "blockHash": fullrow::key(block),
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
        n.canon.insert((0, H + dh), fullrow::key(b));
        n.headers.insert(
            (0, H + dh),
            vec![json!({"height": H + dh, "hash": fullrow::key(b), "chainId": 0, "creationTime": CT_US})],
        );
    }
    for rk in polled {
        let r = ev(rk, 7, "B7");
        n.polls.insert(
            rkey(rk),
            (
                0,
                json!({"reqKey": rkey(rk), "metaData": {"blockHash": fullrow::key("B7"), "blockHeight": H + 7},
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
    let mut n = n;
    fullrow::commit_polls(&mut n, &HashMap::new(), json!([]));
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
    n.polls.get_mut(&rkey("h")).unwrap().1["events"][0][field] = value;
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

/// String param pairs the differ matches (an ISO time at the coarser fraction) or that are
/// equal only as numbers, ours first: strict equality refuses both.
const LOOSE_STRING_PAIRS: [(&str, &str); 2] = [
    ("2024-01-01T00:00:00Z", "2024-01-01T00:00:00.999999Z"),
    ("1.0", "1.00"),
];

#[tokio::test]
async fn shift_an_ours_only_row_whose_node_string_params_differ_stays_a_diff() {
    // h has no chainweb-data copy: the node's params alone settle it (N3 of the PR 106
    // review: `…00Z` against `…00.999999Z` was allowlisted).
    for (ours, node_v) in LOOSE_STRING_PAIRS {
        let rows = ours_with_h("params", json!(["h", ours]));
        let n = node_with_h("params", json!(["h", node_v]));
        let (class, ids, paths, _) = run_node(rows, n, PATH, stock_without_h()).await;
        assert_eq!(class, "diff", "{ours} vs {node_v}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
        // Control: the node with ours' exact text settles.
        let rows = ours_with_h("params", json!(["h", ours]));
        let n = node_with_h("params", json!(["h", ours]));
        let (class, _, paths, _) = run_node(rows, n, PATH, stock_without_h()).await;
        assert_eq!(class, "allowlisted", "{ours}: {paths:?}");
    }
}

#[tokio::test]
async fn shift_an_ours_row_whose_copy_differs_in_a_string_param_stays_a_diff() {
    // The node holds ours' exact params, so only the copy check (chainweb-data's h) differs.
    for (ours, stock) in LOOSE_STRING_PAIRS {
        let params = json!(["h", ours]);
        let rows = ours_with_h("params", params.clone());
        let n = node_with_h("params", params.clone());
        let mut pages = stock_pages();
        pages.get_mut(&(8, 4)).unwrap()[0]["params"] = json!(["h", stock]);
        let (class, ids, paths, _) = run_node(rows, n, PATH, pages).await;
        assert_eq!(class, "diff", "{ours} vs {stock}: {paths:?}");
        assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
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

// `cwd-events-missing-node`: chainweb-data lacks a height (+7) that ours lists between two
// heights both list, so ours' h is a gap row that the node alone settles (P1 of the PR 106
// review: the check compared through f64 with `contains`, and bound neither the event's idx,
// moduleHash, blockTime nor the height).

const GAP_PATH: &str = "/txs/events?name=DISPATCH-ID&limit=4";
const GAP_ID: &str = "cwd-events-missing-node";

/// chainweb-data answers a at +10 and j at +6 (no row at +7).
fn gap_stock() -> HashMap<(usize, usize), Vec<Value>> {
    HashMap::from([((0, 4), vec![ev("a", 10, "B10"), ev("j", 6, "B6")])])
}

/// Ours: a, h (the gap row, edited by `edit`), j.
fn gap_ours(edit: impl FnOnce(&mut Value)) -> Vec<Value> {
    let mut h = ev("h", 7, "B7");
    edit(&mut h);
    vec![ev("a", 10, "B10"), h, ev("j", 6, "B6")]
}

/// One gap compare: the class and whether the gap class was hit.
async fn gap_run(ours: Vec<Value>, n: NodeMock) -> (String, bool, Vec<String>) {
    let (class, ids, paths, _) = run_node(ours, n, GAP_PATH, gap_stock()).await;
    let hit = ids.contains(&GAP_ID.to_string());
    (class, hit, paths)
}

async fn assert_gap_refused(ours: Vec<Value>, n: NodeMock, what: &str) {
    let (class, hit, paths) = gap_run(ours, n).await;
    assert_eq!(class, "diff", "{what}: {paths:?}");
    assert!(!hit, "{what}");
}

async fn assert_gap_settled(ours: Vec<Value>, n: NodeMock, what: &str) {
    let (class, hit, paths) = gap_run(ours, n).await;
    assert_eq!(class, "allowlisted", "{what}: {paths:?}");
    assert!(hit, "{what}");
}

#[tokio::test]
async fn gap_a_row_the_node_confirms_in_full_is_allowlisted() {
    assert_gap_settled(gap_ours(|_| {}), node(&["h"]), "control").await;
}

#[tokio::test]
async fn gap_params_differing_past_f64_precision_stay_a_diff() {
    for (ours, node_v) in F64_PAIRS {
        let rows = gap_ours(|h| h["params"] = json!(["h", num(ours)]));
        let n = node_with_h("params", json!(["h", num(node_v)]));
        assert_gap_refused(rows, n, &format!("{ours} vs {node_v}")).await;
        let rows = gap_ours(|h| h["params"] = json!(["h", num(ours)]));
        let n = node_with_h("params", json!(["h", num(ours)]));
        assert_gap_settled(rows, n, &format!("{ours} control")).await;
    }
}

#[tokio::test]
async fn gap_string_params_must_match_byte_for_byte() {
    // An ISO time cut to the coarser fraction (the differ would match it), and a decimal
    // string with other trailing zeros (equal as numbers, not as text).
    for (ours, node_v) in [
        ("2024-01-01T00:00:00Z", "2024-01-01T00:00:00.999999Z"),
        ("1.0", "1.00"),
    ] {
        let rows = gap_ours(|h| h["params"] = json!(["h", ours]));
        let n = node_with_h("params", json!(["h", node_v]));
        assert_gap_refused(rows, n, &format!("{ours} vs {node_v}")).await;
        let rows = gap_ours(|h| h["params"] = json!(["h", node_v]));
        let n = node_with_h("params", json!(["h", node_v]));
        assert_gap_settled(rows, n, &format!("{node_v} control")).await;
    }
}

#[tokio::test]
async fn gap_a_row_at_another_idx_stays_a_diff() {
    // The tx has h's event at idx 0 and another at idx 1; ours lists h's name and params at
    // idx 1 (any event of the tx used to pass).
    let mut n = node(&["h"]);
    let evs = &mut n.polls.get_mut(&rkey("h")).unwrap().1["events"];
    let mut other = evs[0].clone();
    other["name"] = json!("OTHER");
    evs.as_array_mut().unwrap().push(other);
    assert_gap_refused(gap_ours(|h| h["idx"] = json!(1)), n, "idx 1").await;
}

#[tokio::test]
async fn gap_a_wrong_module_hash_stays_a_diff() {
    for mh in [json!("other"), Value::Null] {
        let rows = gap_ours(|h| h["moduleHash"] = mh.clone());
        assert_gap_refused(rows, node(&["h"]), &format!("{mh}")).await;
    }
}

#[tokio::test]
async fn gap_a_wrong_block_time_stays_a_diff() {
    // The header says .5 s: ours drops the fraction, or is a second off.
    for t in ["2024-01-01T00:00:00Z", "2024-01-01T00:00:01.5Z"] {
        let rows = gap_ours(|h| h["blockTime"] = json!(t));
        assert_gap_refused(rows, node(&["h"]), t).await;
    }
}

#[tokio::test]
async fn gap_a_wrong_height_stays_a_diff() {
    // Ours puts h's block at +8; /poll has it at +7.
    let rows = gap_ours(|h| h["height"] = json!(H + 8));
    assert_gap_refused(rows, node(&["h"]), "height +8").await;
}

#[tokio::test]
async fn gap_a_block_that_is_not_canonical_stays_a_diff() {
    // /poll names X7 at +7, as ours does, but the node's canonical header there is B7.
    let mut n = node(&["h"]);
    n.polls.get_mut(&rkey("h")).unwrap().1["metaData"]["blockHash"] = json!("X7");
    assert_gap_refused(gap_ours(|h| h["blockHash"] = json!("X7")), n, "X7").await;
}

#[tokio::test]
async fn gap_a_failed_node_read_stays_a_diff() {
    let mut poll = node(&["h"]);
    poll.poll_fail = true;
    let mut header = node(&["h"]);
    header.branch_fail_at = Some(H + 7);
    for (what, n) in [("poll", poll), ("header", header)] {
        assert_gap_refused(gap_ours(|_| {}), n, what).await;
    }
}

#[tokio::test]
async fn gap_a_coinbase_row_stays_a_diff() {
    // No request key to poll: the canonical block alone says nothing of its params.
    let rows = gap_ours(|h| h["requestKey"] = json!("<coinbase>"));
    assert_gap_refused(rows, node(&["h"]), "coinbase").await;
}

#[tokio::test]
async fn gap_ours_listing_a_row_twice_stays_a_diff() {
    // Ours lists h twice at its (request key, block, idx), once right and once with another
    // amount: the right copy must not vouch for the wrong one.
    let mut rows = gap_ours(|_| {});
    let mut wrong = rows[1].clone();
    wrong["params"] = json!(["h", 2]);
    rows.insert(2, wrong);
    assert_gap_refused(rows, node(&["h"]), "h twice").await;
}

/// The node reorged since the run's cut was read: h's block B7 was canonical on that cut and
/// is an orphan now. The ours-only row is checked on a cut read fresh, so it stays a diff.
#[tokio::test]
async fn shift_an_ours_only_row_in_a_block_reorged_since_the_runs_cut_stays_a_diff() {
    let mut n = node(&["h"]);
    n.reorg.insert((0, H + 7), "B7-new".into());
    let (class, ids, paths, _) = run_node(ours_rows(), n, PATH, stock_without_h()).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert!(!ids.contains(&"cwd-offset-shift".to_string()), "{ids:?}");
}

/// A gap row the node confirms as a true event but the query does not select (ours lists
/// the tx's `m.OTHER` event on a `name=DISPATCH-ID` page), or one carrying a field the node
/// proof does not cover, stays a diff. RED (allowlisted) with `event_row_fits_query`
/// reverted.
#[tokio::test]
async fn gap_a_row_the_query_does_not_select_stays_a_diff() {
    let rows = gap_ours(|h| h["name"] = json!("m.OTHER"));
    let n = node_with_h("name", json!("OTHER"));
    assert_gap_refused(rows, n, "another event name").await;
    let rows = gap_ours(|h| h["memo"] = json!("x"));
    assert_gap_refused(rows, node(&["h"]), "an extra field").await;
}

/// The re-review's M3 (PR #111 round 2), with its values: on the gap fixture, a `search`,
/// `param` or `blockhash` filter the row does not meet was read as matching (`_ => true`),
/// so the node-true row `h` (`m.DISPATCH-ID`, params `["h"]`) left as
/// cwd-events-missing-node. The rule refuses each now, as any parameter the filter does
/// not know: a diff (`event-search-window` is narrowed to stock-only rows below a declared
/// `X-Search-Truncated` cut, so a `search=` page's remaining difference stays a plain diff).
/// A term the row provably holds still settles, and `blockhash` selects any row (the route
/// does not read it). RED (the gap rule hit) with the default arm
/// back to `true`.
#[tokio::test]
async fn gap_unread_filters_refuse_the_row() {
    // The rule's visible hit: the path, not the id, tells whether the rule took the row.
    let fired = |paths: &[String]| paths.iter().any(|p| p == "/~cwd-events-missing-node");
    for q in [
        "search=zzzz",
        "param=zzzz",
        "unknown=1",
        "name=DISPATCH_ID",
        "param=h%25",
        "search=DISPATCH-ID+",
    ] {
        let path = format!("/txs/events?name=DISPATCH-ID&{q}&limit=4");
        let (class, ids, paths, _) =
            run_node(gap_ours(|_| {}), node(&["h"]), &path, gap_stock()).await;
        assert!(!fired(&paths), "{q}: {ids:?} {paths:?}");
        assert_eq!(class, "diff", "{q}: {ids:?} {paths:?}");
    }
    // `blockhash` (like `chain` and `requestkey`) is not read by the route: any value selects.
    let b7 = format!("blockhash={}", fullrow::key("B7"));
    for q in ["search=DISPATCH", "param=h", b7.as_str(), "blockhash=OTHER"] {
        let path = format!("/txs/events?name=DISPATCH-ID&{q}&limit=4");
        let (class, ids, paths, _) =
            run_node(gap_ours(|_| {}), node(&["h"]), &path, gap_stock()).await;
        assert_eq!(class, "allowlisted", "{q}: {ids:?} {paths:?}");
        assert!(fired(&paths), "{q}: {ids:?} {paths:?}");
    }
}

/// A module reference as a param: `/poll` re-renders it with its `refSpec` sorted, while the
/// block payload output keeps the order the node committed (seen live on a SWAP event).
fn modref(spec: [&str; 2]) -> Value {
    json!({"refSpec": [{"name": spec[0], "namespace": null}, {"name": spec[1], "namespace": null}],
        "refName": {"name": "tok", "namespace": "ns"}})
}

/// The node with h's event param a module reference: `/poll` gives `poll_spec`, the block
/// payload output `payload_spec`.
fn node_with_modref(poll_spec: [&str; 2], payload_spec: [&str; 2]) -> NodeMock {
    let mut n = node(&["h"]);
    let k = rkey("h");
    let mut committed = n.polls[&k].1["events"].clone();
    committed[0]["params"] = json!(["h", modref(payload_spec)]);
    n.polls.get_mut(&k).unwrap().1["events"][0]["params"] = json!(["h", modref(poll_spec)]);
    fullrow::commit_polls(&mut n, &HashMap::from([(k, committed)]), json!([]));
    n
}

/// Ours equal to the block payload output, `/poll` sorting the modref's `refSpec`: the row is
/// the node's (this referee compares the `refSpec` as a set, as the compare normalizes ours'
/// row). A param that is not the payload output's stays a diff, also where it is `/poll`'s:
/// RED (settled) with the event proven on `/poll` again.
#[tokio::test]
async fn gap_events_are_proven_on_the_payload_output_not_poll() {
    let committed = ["fungible-xchain-v1", "fungible-v2"];
    let sorted = ["fungible-v2", "fungible-xchain-v1"];
    let ours = |spec: [&str; 2]| gap_ours(|h| h["params"] = json!(["h", modref(spec)]));
    assert_gap_settled(
        ours(committed),
        node_with_modref(sorted, committed),
        "ours = payload, /poll sorted",
    )
    .await;
    let other = ["fungible-xchain-v1", "fungible-v3"];
    assert_gap_refused(
        ours(other),
        node_with_modref(other, committed),
        "ours = /poll, not the payload",
    )
    .await;
    assert_gap_refused(
        ours(other),
        node_with_modref(committed, committed),
        "a real diff",
    )
    .await;
}
