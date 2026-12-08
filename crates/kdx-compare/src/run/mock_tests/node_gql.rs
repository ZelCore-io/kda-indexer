//! Node checks of replayed GraphQL requests (`graphql_node.rs`): ours (mocked) on the
//! `["a", "node"]` pair against a mocked node. Per operation: a match, a mismatch, a field
//! or part the node cannot prove, the node down, and a tip race.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::replica_gql::{side_gql, Side};
use super::*;
use crate::graphql_node::{NODE_DIFF, NODE_SKEW, NODE_UNPROVABLE, NODE_UNREACHABLE};
use crate::run::Outcome;
use serde_json::Map;

/// A node that answers `/info` and its cut while the harness starts, then goes down: every
/// later request is a 503 (the flag set after [`Ctx::new`]).
async fn node_down(down: Arc<std::sync::atomic::AtomicBool>) -> String {
    let app = Router::new()
        .route(
            "/info",
            get(|| async {
                let g =
                    |r: std::ops::Range<u8>| -> Vec<Value> { r.map(|c| json!([c, []])).collect() };
                Json(
                    json!({"nodeVersion": "mainnet01", "nodePackageVersion": "2.30",
                    "nodeGraphHistory": [[852054, g(0..20)], [0, g(0..10)]]}),
                )
            }),
        )
        .fallback(move |uri: Uri| async move {
            if down.load(Ordering::Relaxed) || !uri.path().ends_with("/cut") {
                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let hashes: serde_json::Map<String, Value> = (0..20u8)
                .map(|c| {
                    (
                        c.to_string(),
                        json!({"height": 200, "hash": format!("cut-{c}")}),
                    )
                })
                .collect();
            Json(json!({"hashes": hashes, "height": 4000, "weight": "w"})).into_response()
        });
    serve(app).await
}

async fn ctx_on(nu: String, a: Side, dir: &std::path::Path) -> Ctx {
    let au = side_gql(a).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "node"]]
follow_depth = 0
allowlist = {allow:?}
out_dir = {dir:?}
[node]
url = "{nu}"
timeout_ms = 3000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// One replay of `doc` with `vars` through the node pair: its one outcome.
async fn case(node: Option<NodeMock>, a: Side, doc: &str, vars: Value) -> Outcome {
    case_timed(node, a, doc, vars).await.0
}

/// [`case`], with the time the replay itself took (the servers' and `Ctx`'s setup left out).
async fn case_timed(
    node: Option<NodeMock>,
    a: Side,
    doc: &str,
    vars: Value,
) -> (Outcome, std::time::Duration) {
    let dir = tempfile::tempdir().unwrap();
    let down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let nu = match node {
        Some(n) => node_server(n).await,
        None => node_down(down.clone()).await,
    };
    let ctx = ctx_on(nu, a, dir.path()).await;
    down.store(true, Ordering::Relaxed);
    let vars = vars.as_object().cloned().unwrap_or_default();
    let t = std::time::Instant::now();
    let (skip, mut out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    let took = t.elapsed();
    assert_eq!(skip, None);
    assert_eq!(out.len(), 1);
    (out.remove(0), took)
}

fn note(o: &Outcome) -> String {
    o.record
        .as_ref()
        .and_then(|r| r.note.clone())
        .unwrap_or_default()
}

/// Ours: `first` on the first request, `then` on every later one.
fn ours(first: Value, then: Value) -> Side {
    let n = Arc::new(AtomicUsize::new(0));
    Side::new(&[0], move |_| {
        Some(if n.fetch_add(1, Ordering::Relaxed) == 0 {
            first.clone()
        } else {
            then.clone()
        })
    })
}

fn same(v: Value) -> Side {
    ours(v.clone(), v)
}

const CT: &str = "2024-01-01T10:01:00Z";

/// The node at `tip` with `keys` (request key, height) canonical in `B<height>` on chain 0,
/// each backed by its command in its block's payload.
fn tx_node(tip: u64, keys: &[(&str, u64)]) -> NodeMock {
    let mut node = NodeMock {
        tip,
        ..NodeMock::default()
    };
    for (rk, h) in keys {
        let (k, v) = h7_poll(rk, &format!("B{h}"), *h, json!([]));
        node.polls.insert(k, v);
    }
    h7_back_cmds(&mut node, CT, &[]);
    node
}

// ---------------------------------------------------------------------------------------------
// transaction(requestKey)

const TX_DOC: &str = "query Q($requestKey: String!) { transaction(requestKey: $requestKey) \
    { id hash cmd { meta { chainId creationTime } } \
    result { ... on TransactionResult { height block { hash chainId } } } } }";

fn tx_answer(rk: &str, h: u64, block: &str) -> Value {
    json!({"data": {"transaction": h7_tx(rk, h, block, CT)["node"]}})
}

fn rk(k: &str) -> Value {
    json!({ "requestKey": k })
}

#[tokio::test]
async fn t6a_tx_match() {
    let node = tx_node(200, &[("r100", 100)]);
    let o = case(
        Some(node),
        same(tx_answer("r100", 100, "B100")),
        TX_DOC,
        rk("r100"),
    )
    .await;
    assert_eq!(o.class, "match", "{}", note(&o));
    // Ours null and the node holds no such tx either.
    let node = tx_node(200, &[("r100", 100)]);
    let null = json!({"data": {"transaction": null}});
    let o = case(Some(node), same(null), TX_DOC, rk("zzz")).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_tx_mismatch() {
    // Ours places r100 in B100; the node in Q100.
    let mut node = tx_node(200, &[]);
    let (k, v) = h7_poll("r100", "Q100", 100, json!([]));
    node.polls.insert(k, v);
    let o = case(
        Some(node),
        same(tx_answer("r100", 100, "B100")),
        TX_DOC,
        rk("r100"),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // Ours null while the node holds the tx deep below the tip.
    let node = tx_node(200, &[("r100", 100)]);
    let null = json!({"data": {"transaction": null}});
    let o = case(Some(node), same(null), TX_DOC, rk("r100")).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("the node holds r100"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_tx_unprovable_field() {
    let node = tx_node(200, &[("r100", 100)]);
    let mut a = tx_answer("r100", 100, "B100");
    a["data"]["transaction"]["result"]["logs"] = json!("L");
    let o = case(Some(node), same(a), TX_DOC, rk("r100")).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("logs"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_tx_node_down() {
    let o = case(
        None,
        same(tx_answer("r100", 100, "B100")),
        TX_DOC,
        rk("r100"),
    )
    .await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_tx_tip_race() {
    // The node mined r100 two blocks under its tip; ours had not, then has.
    let node = tx_node(102, &[("r100", 100)]);
    let a = ours(
        json!({"data": {"transaction": null}}),
        tx_answer("r100", 100, "B100"),
    );
    let o = case(Some(node), a, TX_DOC, rk("r100")).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
    // Still null on the second check: a difference.
    let node = tx_node(102, &[("r100", 100)]);
    let null = json!({"data": {"transaction": null}});
    let o = case(Some(node), same(null), TX_DOC, rk("r100")).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

// ---------------------------------------------------------------------------------------------
// transactions(blockHash)

const BT_DOC: &str = "query Q($blockHash: String!) { transactions(blockHash: $blockHash) \
    { totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash \
    cmd { meta { chainId creationTime } } \
    result { ... on TransactionResult { height block { hash chainId } } } } } } }";

fn bt_answer(rows: &[&str], more: bool, total: usize) -> Value {
    let edges: Vec<Value> = rows.iter().map(|k| h7_tx(k, 100, "B100", CT)).collect();
    json!({"data": {"transactions": {"totalCount": total,
        "pageInfo": {"hasNextPage": more, "endCursor": "c"}, "edges": edges}}})
}

fn bh() -> Value {
    json!({"blockHash": "B100"})
}

#[tokio::test]
async fn t6a_block_txs_match() {
    let node = tx_node(200, &[("r100", 100), ("s100", 100)]);
    let o = case(
        Some(node),
        same(bt_answer(&["r100", "s100"], false, 2)),
        BT_DOC,
        bh(),
    )
    .await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_block_txs_mismatch() {
    let node = tx_node(200, &[("r100", 100), ("s100", 100)]);
    let o = case(
        Some(node),
        same(bt_answer(&["r100"], false, 1)),
        BT_DOC,
        bh(),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("s100"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_block_txs_unprovable() {
    // A cut page: the list's completeness is not node-checkable.
    let node = tx_node(200, &[("r100", 100), ("s100", 100)]);
    let o = case(
        Some(node),
        same(bt_answer(&["r100"], true, 2)),
        BT_DOC,
        bh(),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A count that is not the rows listed: its convention is not node-checkable.
    let node = tx_node(200, &[("r100", 100), ("s100", 100)]);
    let o = case(
        Some(node),
        same(bt_answer(&["r100", "s100"], false, 3)),
        BT_DOC,
        bh(),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_block_txs_node_down() {
    let o = case(None, same(bt_answer(&["r100"], false, 1)), BT_DOC, bh()).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_block_txs_tip_race() {
    let node = tx_node(102, &[("r100", 100), ("s100", 100)]);
    let a = ours(
        bt_answer(&["r100"], false, 1),
        bt_answer(&["r100", "s100"], false, 2),
    );
    let o = case(Some(node), a, BT_DOC, bh()).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
}

// ---------------------------------------------------------------------------------------------
// blocksFromHeight

const BL_DOC: &str = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!]) \
    { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds) \
    { pageInfo { hasNextPage } edges { node { hash height chainId } } } }";

fn bl_node(tip: u64) -> NodeMock {
    let mut node = NodeMock {
        tip,
        ..NodeMock::default()
    };
    for h in 100..=101 {
        node.canon.insert((0, h), format!("H{h}"));
    }
    node
}

fn bl_answer(rows: &[(&str, u64)]) -> Value {
    let edges: Vec<Value> = rows
        .iter()
        .map(|(b, h)| json!({"node": {"hash": b, "height": h, "chainId": "0"}}))
        .collect();
    json!({"data": {"blocksFromHeight": {"pageInfo": {"hasNextPage": false}, "edges": edges}}})
}

fn range(end: Option<u64>) -> Value {
    json!({"startHeight": 100, "endHeight": end, "chainIds": ["0"]})
}

#[tokio::test]
async fn t6a_blocks_match() {
    let a = same(bl_answer(&[("H100", 100), ("H101", 101)]));
    let o = case(Some(bl_node(200)), a, BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_mismatch() {
    // An orphan in place of the canonical block.
    let a = same(bl_answer(&[("H100", 100), ("X101", 101)]));
    let o = case(Some(bl_node(200)), a, BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A canonical block of the range missing.
    let a = same(bl_answer(&[("H100", 100)]));
    let o = case(Some(bl_node(200)), a, BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("lacks 1"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_unprovable() {
    // No endHeight: the range reaches ours' tip.
    let a = same(bl_answer(&[("H100", 100), ("H101", 101)]));
    let o = case(Some(bl_node(200)), a, BL_DOC, range(None)).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A cut page: the range's completeness is not node-checkable.
    let mut v = bl_answer(&[("H100", 100)]);
    v["data"]["blocksFromHeight"]["pageInfo"]["hasNextPage"] = json!(true);
    let o = case(Some(bl_node(200)), same(v), BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A field the header does not hold.
    let mut v = bl_answer(&[("H100", 100)]);
    v["data"]["blocksFromHeight"]["edges"][0]["node"]["minerAccount"] = json!({"x": 1});
    let o = case(Some(bl_node(200)), same(v), BL_DOC, range(Some(100))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

/// The explorers' range crawl selects no `pageInfo`: `{ edges { node { chainId height } } }`.
const BL_DOC_NO_PAGE: &str = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!]) \
    { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds) \
    { edges { node { chainId height } } } }";

fn bl_answer_no_page(heights: &[u64]) -> Value {
    let edges: Vec<Value> = heights
        .iter()
        .map(|h| json!({"node": {"chainId": "0", "height": h}}))
        .collect();
    json!({"data": {"blocksFromHeight": {"edges": edges}}})
}

#[tokio::test]
async fn t6a_blocks_no_page_info_every_pair_listed_is_complete() {
    // Every (chain, height) pair of the range listed, each proven: the page holds the whole
    // range, `hasNextPage` or not.
    let a = same(bl_answer_no_page(&[100, 101]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, "match", "{}", note(&o));
    // A pair the node holds no canonical header for is not proven.
    let a = same(bl_answer_no_page(&[100, 101]));
    let mut node = bl_node(200);
    node.canon.remove(&(0, 101));
    let o = case(Some(node), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A pair listed twice is still a difference.
    let a = same(bl_answer_no_page(&[100, 100]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_no_page_info_with_a_missing_pair_is_unprovable() {
    // A pair missing may be on a next page ours was not asked about: never a difference, and
    // never equal.
    let a = same(bl_answer_no_page(&[100]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(
        note(&o).contains("lists 1 of the range's 2"),
        "{}",
        note(&o)
    );
    // Nothing listed: the same.
    let a = same(bl_answer_no_page(&[]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // Near the node's tip the range is still unprovable, every pair listed or not.
    let a = same(bl_answer_no_page(&[100, 101]));
    let o = case(Some(bl_node(102)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_no_page_info_out_of_order_is_a_difference() {
    // Bare rows keep the order rule of full rows: ascending height.
    let a = same(bl_answer_no_page(&[101, 100]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("ascending height order"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_no_page_info_bad_rows_are_differences() {
    // A row on a chain not asked.
    let mut a = bl_answer_no_page(&[100, 101]);
    a["data"]["blocksFromHeight"]["edges"][1]["node"]["chainId"] = json!("1");
    let o = case(
        Some(bl_node(200)),
        same(a),
        BL_DOC_NO_PAGE,
        range(Some(101)),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A row above the range.
    let a = same(bl_answer_no_page(&[100, 101, 102]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A pair listed twice after the whole range.
    let a = same(bl_answer_no_page(&[100, 101, 101]));
    let o = case(Some(bl_node(200)), a, BL_DOC_NO_PAGE, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_bare_rows_with_a_next_page_are_unprovable() {
    let doc = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!]) \
        { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds) \
        { pageInfo { hasNextPage } edges { node { chainId height } } } }";
    let mut a = bl_answer_no_page(&[100, 101]);
    a["data"]["blocksFromHeight"]["pageInfo"] = json!({"hasNextPage": true});
    let o = case(Some(bl_node(200)), same(a), doc, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("`hasNextPage` true"), "{}", note(&o));
}

/// The crawl with a page size.
const BL_DOC_FIRST: &str = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!], \
    $first: Int) { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, \
    chainIds: $chainIds, first: $first) { edges { node { chainId height } } } }";

#[tokio::test]
async fn t6a_blocks_more_rows_than_the_page_is_a_difference() {
    let mut vars = range(Some(101));
    vars["first"] = json!(1);
    // Both pairs on a page of 1: more than ours serves.
    let a = same(bl_answer_no_page(&[100, 101]));
    let o = case(Some(bl_node(200)), a, BL_DOC_FIRST, vars.clone()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("2 rows on a page of 1"), "{}", note(&o));
    // The correct page of 1: the range is longer than the page, unprovable.
    let a = same(bl_answer_no_page(&[100]));
    let o = case(Some(bl_node(200)), a, BL_DOC_FIRST, vars.clone()).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // The same with `hasNextPage: false` and full rows.
    let doc = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!], $first: Int) \
        { blocksFromHeight(startHeight: $startHeight, endHeight: $endHeight, chainIds: $chainIds, \
        first: $first) { pageInfo { hasNextPage } edges { node { hash height chainId } } } }";
    let a = same(bl_answer(&[("H100", 100), ("H101", 101)]));
    let o = case(Some(bl_node(200)), a, doc, vars).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_more_rows_than_the_default_page_is_a_difference() {
    let mut node = bl_node(200);
    for h in 100..=130 {
        node.canon.insert((0, h), format!("H{h}"));
    }
    let heights: Vec<u64> = (100..=121).collect();
    // 22 pairs without `first`: the default page is 20.
    let a = same(bl_answer_no_page(&heights));
    let o = case(Some(node.clone()), a, BL_DOC_NO_PAGE, range(Some(121))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("22 rows on a page of 20"), "{}", note(&o));
    // The correct default page: 20 of the 22, unprovable.
    let a = same(bl_answer_no_page(&heights[..20]));
    let o = case(Some(node.clone()), a, BL_DOC_NO_PAGE, range(Some(121))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // 20 pairs in a range of 20: the whole range, a match.
    let a = same(bl_answer_no_page(&heights[..20]));
    let o = case(Some(node), a, BL_DOC_NO_PAGE, range(Some(119))).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_node_down() {
    let a = same(bl_answer(&[("H100", 100)]));
    let o = case(None, a, BL_DOC, range(Some(100))).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_tip_race() {
    // A reorg at the node's tip: ours first lists the block the node dropped, then its block.
    let mut node = bl_node(102);
    node.canon.insert((0, 101), "H101".into());
    let a = ours(
        bl_answer(&[("H100", 100), ("X101", 101)]),
        bl_answer(&[("H100", 100), ("H101", 101)]),
    );
    // The range reaches the tip, so the second check proves its rows but not its
    // completeness: never equal, and the first difference is not hidden either.
    let o = case(Some(node), a, BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // Ours keeps listing the dropped block: a difference.
    let a = same(bl_answer(&[("H100", 100), ("X101", 101)]));
    let o = case(Some(bl_node(102)), a, BL_DOC, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

// ---------------------------------------------------------------------------------------------
// lastBlockHeight

const LBH_DOC: &str = "query { lastBlockHeight }";

fn lbh(h: Value) -> Value {
    json!({"data": {"lastBlockHeight": h}})
}

fn tip_node(tip: u64) -> NodeMock {
    NodeMock {
        tip,
        ..NodeMock::default()
    }
}

#[tokio::test]
async fn t6a_last_height_match() {
    let o = case(
        Some(tip_node(200)),
        same(lbh(json!(195))),
        LBH_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_last_height_mismatch() {
    let o = case(
        Some(tip_node(200)),
        same(lbh(json!(150))),
        LBH_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // More than 3 above the node's highest chain, on both checks: a difference.
    let o = case(
        Some(tip_node(200)),
        same(lbh(json!(204))),
        LBH_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_last_height_ours_a_little_ahead() {
    // M2: ours ingesting from another node may stand up to 3 blocks above the checker's node.
    for h in [201, 203] {
        let o = case(Some(tip_node(200)), same(lbh(json!(h))), LBH_DOC, json!({})).await;
        assert_eq!(o.class, "match", "{h}: {}", note(&o));
    }
    // 4 above at first, within the margin when checked again after the wait: timing.
    let a = ours(lbh(json!(204)), lbh(json!(202)));
    let (o, took) = case_timed(Some(tip_node(200)), a, LBH_DOC, json!({})).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
    // L5: the second check waits (10 s in a run, injected shorter under test).
    assert!(
        took >= crate::graphql_node::LAST_HEIGHT_RECHECK,
        "the recheck took {took:?}, less than the wait"
    );
}

#[tokio::test]
async fn t6a_last_height_unprovable() {
    let o = case(
        Some(tip_node(200)),
        same(lbh(json!("x"))),
        LBH_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_last_height_node_down() {
    let o = case(None, same(lbh(json!(195))), LBH_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_last_height_tip_race() {
    let a = ours(lbh(json!(150)), lbh(json!(199)));
    let o = case(Some(tip_node(200)), a, LBH_DOC, json!({})).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
}

// ---------------------------------------------------------------------------------------------
// pactQuery

const PQ_DOC: &str = "query Q($q: [PactQuery!]!) { pactQuery(pactQuery: $q) \
    { chainId code status result error } }";

fn pq_node() -> NodeMock {
    let mut node = tip_node(200);
    node.local_by_module.insert((0, "coin".into()), json!(12));
    node
}

fn pq_vars(code: &str) -> Value {
    json!({"q": [{"code": code, "chainId": "0"}]})
}

fn pq(code: &str, status: &str, result: Option<&str>, error: Option<&str>) -> Value {
    json!({"data": {"pactQuery": [{"chainId": "0", "code": code, "status": status,
        "result": result, "error": error}]}})
}

const PREC: &str = "(coin.precision)";

#[tokio::test]
async fn t6a_pact_match() {
    let a = same(pq(PREC, "success", Some("12"), None));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, "match", "{}", note(&o));
    // A Pact failure, the node's message.
    let code = "(free.x.y)";
    let a = same(pq(code, "error", None, Some("with-read: row not found")));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(code)).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_pact_mismatch() {
    let a = same(pq(PREC, "success", Some("13"), None));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    let a = same(pq(PREC, "error", None, Some("boom")));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_pact_unprovable() {
    let code = "(at 'block-time (chain-data))";
    let a = same(pq(code, "success", Some("\"t\""), None));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(code)).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_pact_node_down() {
    let a = same(pq(PREC, "success", Some("12"), None));
    let o = case(None, a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_pact_tip_race() {
    let a = ours(
        pq(PREC, "success", Some("13"), None),
        pq(PREC, "success", Some("12"), None),
    );
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
}

/// Ours' answer to a Pact query its per-client rate bucket refused (docs/graphql.md).
fn pq_limited(limit: &str) -> Value {
    json!({"data": {"pactQuery": null}, "errors": [{
        "message": "[ERROR][RAW_QUERY][RATE_LIMIT] Too many Pact queries from this client, retry later",
        "path": ["pactQuery"],
        "extensions": {"code": "INTERNAL_SERVER_ERROR", "limit": limit},
        "code": "INTERNAL_SERVER_ERROR"}]})
}

/// Ours answers `first` for the first `n` requests, then `then`; `calls` counts them.
fn ours_after(n: usize, first: Value, then: Value, calls: Arc<AtomicUsize>) -> Side {
    Side::new(&[0], move |_| {
        Some(if calls.fetch_add(1, Ordering::Relaxed) < n {
            first.clone()
        } else {
            then.clone()
        })
    })
}

/// A replay that drained ours' Pact rate bucket: retried with back-off, and compared once
/// ours answers.
#[tokio::test]
async fn t6a_pact_throttled_then_answered() {
    let calls = Arc::new(AtomicUsize::new(0));
    let a = ours_after(
        2,
        pq_limited("pact_rate"),
        pq(PREC, "success", Some("12"), None),
        calls.clone(),
    );
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, "match", "{}", note(&o));
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

/// Still throttled after every retry: `a-throttled` (not compared), never `a-error`.
#[tokio::test]
async fn t6a_pact_throttled_throughout() {
    for limit in ["pact_rate", "pact_busy"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let a = ours_after(usize::MAX, pq_limited(limit), json!({}), calls.clone());
        let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
        assert_eq!(
            o.class,
            crate::graphql::A_THROTTLED,
            "{limit}: {}",
            note(&o)
        );
        assert_eq!(
            calls.load(Ordering::Relaxed),
            4,
            "{limit}: one try and three retries"
        );
    }
}

/// Any other error stays ours' fault: a fixed cap (`pact_items`), an error with no
/// `extensions.limit`, or a throttle error next to another error. None is retried.
#[tokio::test]
async fn t6a_pact_other_errors_stay_a_error() {
    let mut mixed = pq_limited("pact_rate");
    mixed["errors"]
        .as_array_mut()
        .unwrap()
        .push(json!({"message": "boom", "extensions": {"code": "INTERNAL_SERVER_ERROR"}}));
    let no_limit = json!({"data": {"pactQuery": null}, "errors": [{"message": "boom",
        "extensions": {"code": "INTERNAL_SERVER_ERROR"}}]});
    for (what, body) in [
        ("cap", pq_limited("pact_items")),
        ("no-limit", no_limit),
        ("mixed", mixed),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let a = ours_after(usize::MAX, body, json!({}), calls.clone());
        let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
        assert_eq!(o.class, "a-error", "{what}: {}", note(&o));
        assert_eq!(calls.load(Ordering::Relaxed), 1, "{what}: not retried");
    }
}

// ---------------------------------------------------------------------------------------------
// Shapes the node does not check

#[tokio::test]
async fn t6a_other_shapes_get_no_node_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = ctx_on(
        node_server(tip_node(200)).await,
        same(json!({"data": {}})),
        dir.path(),
    )
    .await;
    let doc = "query Q($accountName: String!) { transfers(accountName: $accountName) \
        { edges { node { amount } } } }";
    let mut vars = serde_json::Map::new();
    vars.insert("accountName".into(), json!("k:a"));
    let (skip, out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    assert_eq!(skip, Some("no-pair"));
    assert!(out.is_empty());
    let (skip, out) = crate::graphql::replay_one(
        &ctx,
        "{ graphConfiguration { minimumBlockDepth } }",
        None,
        Map::new(),
    )
    .await;
    assert_eq!(skip, Some("tip-only"));
    assert!(out.is_empty());
}

// ---------------------------------------------------------------------------------------------
// Review round 1

/// `blocksFromHeight` variables over `start..=end` with `chainIds` as given (any count).
fn bl_vars(chains: &[&str], start: u64, end: u64) -> Value {
    json!({"startHeight": start, "endHeight": end, "chainIds": chains})
}

fn bl_empty() -> Value {
    json!({"data": {"blocksFromHeight": {"pageInfo": {"hasNextPage": false}, "edges": []}}})
}

#[tokio::test]
async fn t6a_blocks_huge_range_repeated_chains_is_bounded() {
    // H1: a wide range on a chain repeated 100 times, ours (correctly) empty: unprovable
    // before any header read, never a list of millions of missing pairs.
    let node = bl_node(900_000);
    let calls = node.calls.clone();
    let vars = bl_vars(&["0"; 100], 0, 852_053);
    let t = std::time::Instant::now();
    let o = case(Some(node), same(bl_empty()), BL_DOC, vars).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(
        note(&o).contains("852054 (chain, height) pairs"),
        "{}",
        note(&o)
    );
    assert!(t.elapsed() < std::time::Duration::from_secs(10));
    let calls = calls.lock().unwrap();
    assert!(!calls.iter().any(|c| c.contains("header")), "{calls:?}");
}

#[tokio::test]
async fn t6a_blocks_repeated_chains_and_unproven_gaps() {
    // H1 (the review's probe): `["0","0","0"]` over 0..99 where the node holds no header, ours
    // empty. The chain counts once, and a gap the node's header does not prove is no
    // difference.
    let vars = bl_vars(&["0", "0", "0"], 0, 99);
    let o = case(Some(bl_node(200)), same(bl_empty()), BL_DOC, vars).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("lacks 100 "), "{}", note(&o));
    // Repeated chains around a gap the node proves: one missing block, counted once.
    let a = same(bl_answer(&[("H100", 100)]));
    let o = case(
        Some(bl_node(200)),
        a,
        BL_DOC,
        bl_vars(&["0", "0"], 100, 101),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("lacks 1 "), "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_chain_below_the_graph_change() {
    // H1: chain 10 joins at 852054. Below it ours rightly lists nothing; the node may even
    // answer headers there (a fixture that would prove the gap), still not compared.
    let mut node = bl_node(200);
    node.canon.insert((10, 100), "T100".into());
    node.canon.insert((10, 101), "T101".into());
    let o = case(
        Some(node),
        same(bl_empty()),
        BL_DOC,
        bl_vars(&["10"], 100, 101),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("chain graph"), "{}", note(&o));
    // An empty chain list: unprovable, never "outside the range".
    let o = case(
        Some(bl_node(200)),
        same(bl_answer(&[("H100", 100)])),
        BL_DOC,
        bl_vars(&[], 100, 100),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

const BL_PAGED: &str = "query Q($startHeight: Int!, $endHeight: Int, $chainIds: [String!], \
    $after: String, $last: Int) { blocksFromHeight(startHeight: $startHeight, endHeight: \
    $endHeight, chainIds: $chainIds, after: $after, last: $last) \
    { pageInfo { hasNextPage } edges { node { hash height chainId } } } }";

#[tokio::test]
async fn t6a_blocks_last_page_is_not_a_diff() {
    // H2: a correct last page (`after` or `last`) with no next page lists part of the range.
    for extra in [json!({"after": "c1"}), json!({"last": 1})] {
        let mut v = range(Some(101));
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let a = same(bl_answer(&[("H101", 101)]));
        let o = case(Some(bl_node(200)), a, BL_PAGED, v.clone()).await;
        assert_eq!(o.class, NODE_UNPROVABLE, "{extra}: {}", note(&o));
        // Its rows are still proven: a wrong one is a difference.
        let a = same(bl_answer(&[("X101", 101)]));
        let o = case(Some(bl_node(200)), a, BL_PAGED, v).await;
        assert_eq!(o.class, NODE_DIFF, "{extra}: {}", note(&o));
    }
    // A null cursor is a first page: completeness still checked.
    let mut v = range(Some(101));
    v["after"] = Value::Null;
    let a = same(bl_answer(&[("H101", 101)]));
    let o = case(Some(bl_node(200)), a, BL_PAGED, v).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

const BT_PAGED: &str = "query Q($blockHash: String!, $after: String) { transactions(blockHash: \
    $blockHash, after: $after) { totalCount pageInfo { hasNextPage endCursor } edges { cursor \
    node { id hash cmd { meta { chainId creationTime } } \
    result { ... on TransactionResult { height block { hash chainId } } } } } } }";

#[tokio::test]
async fn t6a_block_txs_last_page_is_not_a_diff() {
    // H2: the last page of a block after a cursor lists only its rows.
    let node = tx_node(200, &[("r100", 100), ("s100", 100)]);
    let v = json!({"blockHash": "B100", "after": "c1"});
    let o = case(
        Some(node),
        same(bt_answer(&["s100"], false, 1)),
        BT_PAGED,
        v,
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_block_txs_orphan_block_is_unprovable() {
    // L1: ours serves the rows of a block the node holds off its canonical branch. The rows
    // are not refuted as orphans by block: canonicity is checked first.
    let mut node = tx_node(200, &[("r100", 100)]);
    node.canon.insert((0, 100), "C100".into());
    let o = case(
        Some(node),
        same(bt_answer(&["r100"], false, 1)),
        BT_DOC,
        bh(),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("not canonical"), "{}", note(&o));
}

#[tokio::test]
async fn t6a_pact_ours_server_errors_are_unprovable() {
    // M1: ours' own size limit or node failure is no Pact error to compare.
    for e in ["[ERROR][RAW_QUERY][LIMIT] input is over 65536 bytes", "{}"] {
        let a = same(pq(PREC, "error", None, Some(e)));
        let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
        assert_eq!(o.class, NODE_UNPROVABLE, "{e}: {}", note(&o));
    }
    // A Pact error that differs from the node's is still a difference.
    let a = same(pq(PREC, "error", None, Some("ERROR: boom")));
    let o = case(Some(pq_node()), a, PQ_DOC, pq_vars(PREC)).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

// Review round 2

/// `blocksFromHeight` with a defaulted variable: `$<def>` declared, `<arg>: $<name>` passed.
fn bl_defaulted(def: &str, arg: &str) -> String {
    format!(
        "query Q($startHeight: Int!, $endHeight: Int, {def}) {{ blocksFromHeight(startHeight: \
         $startHeight, endHeight: $endHeight, {arg}) {{ pageInfo {{ hasNextPage }} edges {{ \
         node {{ hash height chainId }} }} }} }}"
    )
}

#[tokio::test]
async fn t6a_blocks_defaulted_last_is_a_page() {
    // M4: `$last: Int = 1` not sent: ours applies the default and lists the last block only.
    let doc = bl_defaulted(
        r#"$chainIds: [String!], $last: Int = 1"#,
        "chainIds: $chainIds, last: $last",
    );
    let a = same(bl_answer(&[("H101", 101)]));
    let o = case(Some(bl_node(200)), a, &doc, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_defaulted_after_is_a_page() {
    // M4 (the review's probe): `$after: String = "c1"` not sent.
    let doc = bl_defaulted(
        r#"$chainIds: [String!], $after: String = "c1""#,
        "chainIds: $chainIds, after: $after",
    );
    let a = same(bl_answer(&[("H101", 101)]));
    let o = case(Some(bl_node(200)), a, &doc, range(Some(101))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // Its rows are still proven.
    let a = same(bl_answer(&[("X101", 101)]));
    let o = case(Some(bl_node(200)), a, &doc, range(Some(101))).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_defaulted_chain_ids() {
    // M4 (the review's probe): `$chainIds: [String!] = ["0"]` not sent. The node holds the
    // other chains' blocks too, so reading every chain would be a false difference.
    let mut node = bl_node(200);
    for c in 1..=9u8 {
        for h in 100..=101 {
            node.canon.insert((c, h), format!("C{c}-{h}"));
        }
    }
    let doc = bl_defaulted(r#"$chainIds: [String!] = ["0"]"#, "chainIds: $chainIds");
    let a = same(bl_answer(&[("H100", 100), ("H101", 101)]));
    let vars = json!({"startHeight": 100, "endHeight": 101});
    let o = case(Some(node), a, &doc, vars).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6a_blocks_sent_variable_overrides_its_default() {
    // M4: a sent variable wins over its default, `null` included: `after: null` is a first
    // page, so ours lacking a block of the range is a difference.
    let doc = bl_defaulted(
        r#"$chainIds: [String!], $after: String = "c1""#,
        "chainIds: $chainIds, after: $after",
    );
    let mut v = range(Some(101));
    v["after"] = Value::Null;
    let a = same(bl_answer(&[("H101", 101)]));
    let o = case(Some(bl_node(200)), a, &doc, v).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A sent chain list wins over the default: chain 1 asked, ours lists chain 0's block.
    let doc = bl_defaulted(r#"$chainIds: [String!] = ["0"]"#, "chainIds: $chainIds");
    let mut node = bl_node(200);
    node.canon.insert((1, 100), "C1-100".into());
    let a = same(bl_answer(&[("H100", 100)]));
    let vars = json!({"startHeight": 100, "endHeight": 100, "chainIds": ["1"]});
    let o = case(Some(node), a, &doc, vars).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(
        note(&o).contains("outside the query's chain"),
        "{}",
        note(&o)
    );
}

#[tokio::test]
async fn t6a_blocks_gap_proof_stops_after_the_samples() {
    // L6: 31 canonical blocks missing from ours; the proof stops after 10 proven gaps.
    let mut node = bl_node(200);
    for h in 100..=130 {
        node.canon.insert((0, h), format!("H{h}"));
    }
    let calls = node.calls.clone();
    let o = case(
        Some(node),
        same(bl_empty()),
        BL_DOC,
        bl_vars(&["0"], 100, 130),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("lacks 10 "), "{}", note(&o));
    assert!(note(&o).contains("21 more not read"), "{}", note(&o));
    let reads = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.contains("header"))
        .count();
    assert!(reads <= 20, "{reads} header reads");
}

// ---------------------------------------------------------------------------------------------
// events in one block

const EV_DOC: &str = "query Q($qualifiedEventName: String!, $blockHash: String) \
    { events(qualifiedEventName: $qualifiedEventName, blockHash: $blockHash) \
    { totalCount pageInfo { hasNextPage } edges { node { requestKey orderIndex name \
    qualifiedName parameters moduleHash chainId block { hash height } } } } }";

const EVH_DOC: &str = "query Q($qualifiedEventName: String!, $chainId: String, \
    $minHeight: Int, $maxHeight: Int, $first: Int) { events(qualifiedEventName: \
    $qualifiedEventName, chainId: $chainId, minHeight: $minHeight, maxHeight: $maxHeight, \
    first: $first) { pageInfo { hasNextPage } edges { node { requestKey orderIndex name \
    qualifiedName parameters moduleHash chainId block { hash height } } } } }";

fn xfer(from: &str, to: &str, amt: f64) -> Value {
    json!({"name": "TRANSFER", "module": {"name": "coin"}, "params": [from, to, amt],
        "moduleHash": "MH"})
}

/// The node at `tip`: block `B100` on chain 0, canonical, its transactions `e1` (a coin
/// TRANSFER, then another module's event) and `e2` (a coin TRANSFER); the coinbase holds
/// `cb` events. Each output is in the block's payload.
fn ev_node(tip: u64, cb: Value) -> NodeMock {
    let evs = [
        (
            E1,
            json!([xfer("s", "r", 1.5), {"name": "OTHER", "module": {"name": "m"},
            "params": [], "moduleHash": "MM"}]),
        ),
        (E2, json!([xfer("a", "b", 2.0)])),
    ];
    let mut node = NodeMock {
        tip,
        ..NodeMock::default()
    };
    for (rk, e) in &evs {
        let (k, v) = h7_poll(rk, BK, 100, e.clone());
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": BK, "height": 100, "chainId": 0})],
    );
    // The block's payload, its outputs bound to the header's payloadHash.
    fullrow::commit_polls(&mut node, &HashMap::new(), cb);
    node
}

/// The events' request keys and block: 32-byte hashes, as the node's payload read decodes them.
const E1: &str = "e1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const E2: &str = "e2AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BK: &str = "B100AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn ev_row(rk: &str, idx: u64, params: &str) -> Value {
    json!({"node": {"requestKey": rk, "orderIndex": idx, "name": "TRANSFER",
        "qualifiedName": "coin.TRANSFER", "parameters": params, "moduleHash": "MH",
        "chainId": "0", "block": {"hash": BK, "height": 100}}})
}

fn ev_answer(rows: &[(&str, &str)], more: bool) -> Value {
    let edges: Vec<Value> = rows.iter().map(|(rk, p)| ev_row(rk, 0, p)).collect();
    json!({"data": {"events": {"totalCount": edges.len(),
        "pageInfo": {"hasNextPage": more}, "edges": edges}}})
}

const P1: &str = r#"["s","r",1.5]"#;
const P2: &str = r#"["a","b",2.0]"#;

fn ev_vars() -> Value {
    json!({"qualifiedEventName": "coin.TRANSFER", "blockHash": BK})
}

fn evh_vars(first: Option<u64>) -> Value {
    json!({"qualifiedEventName": "coin.TRANSFER", "chainId": "0", "minHeight": 100,
        "maxHeight": 100, "first": first})
}

#[tokio::test]
async fn t6c_events_match() {
    let a = same(ev_answer(&[(E1, P1), (E2, P2)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, "match", "{}", note(&o));
    // One height on one chain: the same block, canonical at that height.
    let a = same(ev_answer(&[(E1, P1), (E2, P2)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EVH_DOC, evh_vars(None)).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6c_events_mismatch() {
    // An event of the block missing from ours.
    let a = same(ev_answer(&[(E1, P1)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(
        note(&o).contains("1 coin.TRANSFER event(s)"),
        "{}",
        note(&o)
    );
    // Ours' parameters are not the node's event's.
    let a = same(ev_answer(&[(E1, r#"["s","r",9.5]"#), (E2, P2)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // The node's event at ours' index is another module's.
    let mut v = ev_answer(&[(E1, P1), (E2, P2)], false);
    v["data"]["events"]["edges"][0]["node"]["orderIndex"] = json!(1);
    let o = case(Some(ev_node(200, json!([]))), same(v), EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A row that selects only its place: the node's event there is another module's.
    let doc = "query Q($qualifiedEventName: String!, $blockHash: String) \
        { events(qualifiedEventName: $qualifiedEventName, blockHash: $blockHash) \
        { edges { node { id chainId } } } }";
    let row = |rk: &str, i: u64| {
        let id = format!("Event:[\"{BK}\",\"{i}\",\"{rk}\"]");
        json!({"node": {"id": crate::graphql::base64_std(id.as_bytes()), "chainId": "0"}})
    };
    let v = json!({"data": {"events": {"edges": [row(E1, 1), row(E2, 0)]}}});
    let o = case(Some(ev_node(200, json!([]))), same(v), doc, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("at their index"), "{}", note(&o));
    // Ours' module hash is not the node's.
    let mut v = ev_answer(&[(E1, P1), (E2, P2)], false);
    v["data"]["events"]["edges"][1]["node"]["moduleHash"] = json!("XX");
    let o = case(Some(ev_node(200, json!([]))), same(v), EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // The coinbase's TRANSFER missing from ours (at one height too).
    let cb = json!([xfer("", "miner", 1.0)]);
    let a = same(ev_answer(&[(E1, P1), (E2, P2)], false));
    let o = case(Some(ev_node(200, cb.clone())), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    let a = same(ev_answer(&[(E1, P1), (E2, P2)], false));
    let o = case(Some(ev_node(200, cb)), a, EVH_DOC, evh_vars(None)).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // The same event listed twice, without its index.
    let mut v = ev_answer(&[(E1, P1), (E1, P1), (E2, P2)], false);
    for e in v["data"]["events"]["edges"].as_array_mut().unwrap() {
        e["node"].as_object_mut().unwrap().remove("orderIndex");
    }
    let o = case(Some(ev_node(200, json!([]))), same(v), EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // The same event listed twice.
    let a = same(ev_answer(&[(E1, P1), (E1, P1), (E2, P2)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6c_events_unprovable() {
    // A root field the node does not decide.
    let mut v = ev_answer(&[(E1, P1), (E2, P2)], false);
    v["data"]["events"]["pageInfo"]["hasPreviousPage"] = json!(false);
    let o = case(Some(ev_node(200, json!([]))), same(v), EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("hasPreviousPage"), "{}", note(&o));
    // A count that is not the rows listed.
    let mut v = ev_answer(&[(E1, P1), (E2, P2)], false);
    v["data"]["events"]["totalCount"] = json!(3);
    let o = case(Some(ev_node(200, json!([]))), same(v), EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A block off the node's canonical branch: its events are not node-checkable.
    let mut node = ev_node(200, json!([]));
    node.canon.insert((0, 100), "Q100".into());
    node.headers
        .entry((0, 100))
        .or_default()
        .push(json!({"hash": "Q100", "height": 100, "chainId": 0, "payloadHash": "PQ"}));
    let a = same(ev_answer(&[], false));
    let o = case(Some(node), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("not canonical"), "{}", note(&o));
    // An empty chain id, and an argument the harness does not check.
    let o = case(
        Some(ev_node(200, json!([]))),
        same(ev_answer(&[], false)),
        EVH_DOC,
        json!({"qualifiedEventName": "coin.TRANSFER", "chainId": "x", "minHeight": 100,
            "maxHeight": 100}),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6c_events_node_down() {
    let a = same(ev_answer(&[(E1, P1), (E2, P2)], false));
    let o = case(None, a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6c_events_tip_race() {
    // The block two under the node's tip: ours lacked e2, then lists it.
    let a = ours(
        ev_answer(&[(E1, P1)], false),
        ev_answer(&[(E1, P1), (E2, P2)], false),
    );
    let o = case(Some(ev_node(102, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
    // Still lacking it on the second check: a difference.
    let a = same(ev_answer(&[(E1, P1)], false));
    let o = case(Some(ev_node(102, json!([]))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6c_events_paging() {
    // `first`: the rows are proven, the list's completeness is not claimed.
    let a = same(ev_answer(&[(E1, P1)], false));
    let o = case(Some(ev_node(200, json!([]))), a, EVH_DOC, evh_vars(Some(1))).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A `first` from the variable's default, as ours runs it.
    let doc = EVH_DOC.replace("$first: Int)", "$first: Int = 1)");
    let mut vars = evh_vars(None);
    vars.as_object_mut().unwrap().remove("first");
    let a = same(ev_answer(&[(E1, P1)], false));
    let o = case(Some(ev_node(200, json!([]))), a, &doc, vars).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // `after`: the same, and a wrong row on that page is still a difference.
    let doc = "query Q($qualifiedEventName: String!, $blockHash: String, $after: String) \
        { events(qualifiedEventName: $qualifiedEventName, blockHash: $blockHash, after: $after) \
        { pageInfo { hasNextPage } edges { node { requestKey orderIndex name qualifiedName \
        parameters chainId block { hash height } } } } }";
    let mut vars = ev_vars();
    vars["after"] = json!("c");
    let a = same(ev_answer(&[(E2, P2)], false));
    let o = case(Some(ev_node(200, json!([]))), a, doc, vars.clone()).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    let a = same(ev_answer(&[(E2, P1)], false));
    let o = case(Some(ev_node(200, json!([]))), a, doc, vars).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

// ---------------------------------------------------------------------------------------------
// networkInfo

const NI_DOC: &str = "query { networkInfo { networkId nodeChains numberOfChains \
    countersOfEachChain { chainId blocksCount } } }";

/// Ours' `networkInfo` for a node at `tip` (chains 10-19 from height 100), chain 0's count
/// `lag` blocks behind.
fn ni_answer(tip: u64, lag: u64) -> Value {
    let counters: Vec<Value> = (0..20u64)
        .map(|c| {
            let n = tip + 1 - if c < 10 { 0 } else { 100 };
            json!({"chainId": c.to_string(), "blocksCount": if c == 0 { n - lag } else { n }})
        })
        .collect();
    let ids: Vec<String> = (0..20u8).rev().map(|c| c.to_string()).collect();
    json!({"data": {"networkInfo": {"networkId": "mainnet01", "nodeChains": ids,
        "numberOfChains": 20, "countersOfEachChain": counters}}})
}

fn ni_node() -> NodeMock {
    NodeMock {
        tip: 200,
        ..NodeMock::default()
    }
}

#[tokio::test]
async fn t6c_net_info_match() {
    let o = case(Some(ni_node()), same(ni_answer(200, 0)), NI_DOC, json!({})).await;
    assert_eq!(o.class, "match", "{}", note(&o));
    // Within the tolerance: ours a block ahead, or a few behind.
    let o = case(Some(ni_node()), same(ni_answer(200, 5)), NI_DOC, json!({})).await;
    assert_eq!(o.class, "match", "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_mismatch() {
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["networkId"] = json!("testnet04");
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("networkId"), "{}", note(&o));
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["nodeChains"]
        .as_array_mut()
        .unwrap()
        .pop();
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["numberOfChains"] = json!(19);
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // A chain missing from the counters, still missing when checked again.
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["countersOfEachChain"]
        .as_array_mut()
        .unwrap()
        .pop();
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    // Ours far ahead of the node's chain 3.
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["countersOfEachChain"][3]["blocksCount"] = json!(250);
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_unprovable() {
    // A field the node does not hold: unprovable, never equal.
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["transactionCount"] = json!(5);
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("transactionCount"), "{}", note(&o));
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["countersOfEachChain"][0]["totalGasUsedInKda"] = json!("1.0");
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // Ours' own error (the node's /info not read yet): no answer to prove.
    let err = json!({"data": null, "errors": [{"message": "networkId: not read",
        "extensions": {"code": "NOT_AVAILABLE"}}]});
    let o = case(Some(ni_node()), same(err), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    // A refutation wins over a field left open.
    let mut v = ni_answer(200, 0);
    v["data"]["networkInfo"]["transactionCount"] = json!(5);
    v["data"]["networkInfo"]["networkId"] = json!("testnet04");
    let o = case(Some(ni_node()), same(v), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

/// An error answer of ours to `networkInfo`: `codes` (`None`: no code), HTTP `status`.
fn ni_err(codes: &[Option<&str>], status: u16, data: Value) -> Value {
    let errors: Vec<Value> = codes
        .iter()
        .map(|c| match c {
            Some(c) => json!({"message": "failed", "extensions": {"code": c}}),
            None => json!({"message": "failed"}),
        })
        .collect();
    json!({"__status": status, "data": data, "errors": errors})
}

#[tokio::test]
async fn t6c_net_info_own_error_codes() {
    // Only HTTP 200 with every code NOT_AVAILABLE or TIMEOUT is ours' own "not ready".
    for c in ["NOT_AVAILABLE", "TIMEOUT"] {
        let o = case(
            Some(ni_node()),
            same(ni_err(&[Some(c)], 200, Value::Null)),
            NI_DOC,
            json!({}),
        )
        .await;
        assert_eq!(o.class, NODE_UNPROVABLE, "{c}: {}", note(&o));
    }
    // Anything else is a fault of ours.
    let faults: [(&[Option<&str>], u16); 6] = [
        (&[Some("INTERNAL")], 200),
        (&[Some("INTERNAL_SERVER_ERROR")], 200),
        (&[Some("BAD_USER_INPUT")], 200),
        (&[None], 200),
        (&[Some("NOT_AVAILABLE"), Some("INTERNAL")], 200),
        (&[Some("NOT_AVAILABLE")], 503),
    ];
    for (codes, status) in faults {
        let o = case(
            Some(ni_node()),
            same(ni_err(codes, status, Value::Null)),
            NI_DOC,
            json!({}),
        )
        .await;
        assert_eq!(o.class, "a-error", "{codes:?} HTTP {status}: {}", note(&o));
    }
    // A 4xx is ours' first-page fault: `diff`, as in every node lane, never unprovable.
    let a = same(ni_err(&[Some("NOT_AVAILABLE")], 400, Value::Null));
    let o = case(Some(ni_node()), a, NI_DOC, json!({})).await;
    assert_eq!(o.class, "diff", "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_own_error_partial() {
    // NOT_AVAILABLE nulls `transactionCount` only: the other fields are still proven.
    let partial = |network: &str| {
        let mut v = ni_answer(200, 0);
        v["data"]["networkInfo"]["networkId"] = json!(network);
        v["data"]["networkInfo"]["transactionCount"] = Value::Null;
        let mut e = ni_err(&[Some("NOT_AVAILABLE")], 200, v["data"].clone());
        e["errors"][0]["path"] = json!(["networkInfo", "transactionCount"]);
        e
    };
    let o = case(
        Some(ni_node()),
        same(partial("testnet04")),
        NI_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("networkId"), "{}", note(&o));
    // Every provable field right: the nulled field is open.
    let o = case(
        Some(ni_node()),
        same(partial("mainnet01")),
        NI_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
    assert!(note(&o).contains("transactionCount"), "{}", note(&o));
    // A field the error's path names is open even when ours did not null it.
    let mut e = partial("mainnet01");
    e["errors"][0]["path"] = json!(["networkInfo", "networkId"]);
    e["data"]["networkInfo"]["networkId"] = json!("testnet04");
    e["data"]["networkInfo"]
        .as_object_mut()
        .unwrap()
        .remove("transactionCount");
    let o = case(Some(ni_node()), same(e), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_own_error_nested() {
    // A nested own error (one chain's `transactionCount` not ready) opens only that leaf:
    // chain 0's `blocksCount` 50 behind is still a difference.
    let nested = |lag: u64| {
        let mut v = ni_answer(200, lag);
        v["data"]["networkInfo"]["countersOfEachChain"][0]["transactionCount"] = Value::Null;
        let mut e = ni_err(&[Some("NOT_AVAILABLE")], 200, v["data"].clone());
        e["errors"][0]["path"] =
            json!(["networkInfo", "countersOfEachChain", 0, "transactionCount"]);
        e
    };
    let o = case(Some(ni_node()), same(nested(50)), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
    assert!(note(&o).contains("blocksCount"), "{}", note(&o));
    let o = case(Some(ni_node()), same(nested(0)), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNPROVABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_node_down() {
    let o = case(None, same(ni_answer(200, 0)), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_UNREACHABLE, "{}", note(&o));
}

#[tokio::test]
async fn t6c_net_info_tip_race() {
    // Ours 30 blocks behind on chain 0, then caught up: timing.
    let a = ours(ni_answer(200, 30), ni_answer(200, 0));
    let o = case(Some(ni_node()), a, NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_SKEW, "{}", note(&o));
    // Still behind when checked again: a difference.
    let o = case(Some(ni_node()), same(ni_answer(200, 30)), NI_DOC, json!({})).await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
}

/// A module reference as an event param: `/poll` sorts its `refSpec`, the block payload output
/// keeps the order the node committed.
fn ev_modref(spec: [&str; 2]) -> Value {
    json!({"refSpec": [{"name": spec[0], "namespace": null}, {"name": spec[1], "namespace": null}],
        "refName": {"name": "tok", "namespace": "ns"}})
}

const MR_COMMITTED: [&str; 2] = ["fungible-xchain-v1", "fungible-v2"];
const MR_SORTED: [&str; 2] = ["fungible-v2", "fungible-xchain-v1"];

/// [`ev_node`] with `e1`'s TRANSFER carrying a modref: `/poll` in `MR_SORTED` order, the
/// payload output in `MR_COMMITTED` order. `payload`: `Ok` serves the payload, `Err(false)`
/// none, `Err(true)` one whose outputs the header does not commit to.
fn ev_node_modref(payload: Result<(), bool>) -> NodeMock {
    let ev = |spec| {
        json!([{"name": "TRANSFER", "module": {"name": "coin"},
            "params": ["s", "r", ev_modref(spec)], "moduleHash": "MH"}])
    };
    let mut node = NodeMock {
        tip: 200,
        ..NodeMock::default()
    };
    for (rk, e) in [(E1, ev(MR_SORTED)), (E2, json!([xfer("a", "b", 2.0)]))] {
        let (k, v) = h7_poll(rk, BK, 100, e);
        node.polls.insert(k, v);
    }
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": BK, "height": 100, "chainId": 0})],
    );
    fullrow::commit_polls(
        &mut node,
        &HashMap::from([(E1.to_string(), ev(MR_COMMITTED))]),
        json!([]),
    );
    match payload {
        Ok(()) => {}
        Err(false) => node.payloads.clear(),
        Err(true) => {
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
    }
    node
}

/// PR #124 M1 (`nc_event_at_index`): an `events(blockHash)` row is proven on the block
/// payload output's event, never on `/poll`'s re-rendering. Ours equal to the payload, `/poll`
/// sorting the `refSpec`: a match (RED, node-diff, with the event read from `/poll`). Ours in
/// `/poll`'s order: a node-diff (RED, match, likewise). No payload (`node-unreachable`) or one
/// the header does not commit to (`node-unprovable`): never a match.
#[tokio::test]
async fn events_rows_are_proven_on_the_payload_output_not_poll() {
    let p = |spec| serde_json::to_string(&json!(["s", "r", ev_modref(spec)])).unwrap();
    let (pc, ps) = (p(MR_COMMITTED), p(MR_SORTED));
    let a = same(ev_answer(&[(E1, &pc), (E2, P2)], false));
    let o = case(Some(ev_node_modref(Ok(()))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, "match", "ours = payload: {}", note(&o));
    let a = same(ev_answer(&[(E1, &ps), (E2, P2)], false));
    let o = case(Some(ev_node_modref(Ok(()))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "ours = /poll: {}", note(&o));
    let other = p(["fungible-v2", "other"]);
    let a = same(ev_answer(&[(E1, &other), (E2, P2)], false));
    let o = case(Some(ev_node_modref(Ok(()))), a, EV_DOC, ev_vars()).await;
    assert_eq!(o.class, NODE_DIFF, "a real diff: {}", note(&o));
    for params in [&pc, &ps] {
        let a = same(ev_answer(&[(E1, params), (E2, P2)], false));
        let o = case(Some(ev_node_modref(Err(false))), a, EV_DOC, ev_vars()).await;
        assert_eq!(o.class, NODE_UNREACHABLE, "no payload: {}", note(&o));
        let a = same(ev_answer(&[(E1, params), (E2, P2)], false));
        let o = case(Some(ev_node_modref(Err(true))), a, EV_DOC, ev_vars()).await;
        assert_eq!(
            o.class,
            NODE_UNPROVABLE,
            "uncommitted payload: {}",
            note(&o)
        );
    }
}
