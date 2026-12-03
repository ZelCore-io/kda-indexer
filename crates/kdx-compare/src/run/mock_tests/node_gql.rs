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
    let dir = tempfile::tempdir().unwrap();
    let down = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let nu = match node {
        Some(n) => node_server(n).await,
        None => node_down(down.clone()).await,
    };
    let ctx = ctx_on(nu, a, dir.path()).await;
    down.store(true, Ordering::Relaxed);
    let vars = vars.as_object().cloned().unwrap_or_default();
    let (skip, mut out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    assert_eq!(skip, None);
    assert_eq!(out.len(), 1);
    out.remove(0)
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
    let o = case(
        Some(tip_node(200)),
        same(lbh(json!(201))),
        LBH_DOC,
        json!({}),
    )
    .await;
    assert_eq!(o.class, NODE_DIFF, "{}", note(&o));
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
    let (skip, out) =
        crate::graphql::replay_one(&ctx, "{ networkInfo { networkHost } }", None, Map::new()).await;
    assert_eq!(skip, Some("tip-only"));
    assert!(out.is_empty());
}
