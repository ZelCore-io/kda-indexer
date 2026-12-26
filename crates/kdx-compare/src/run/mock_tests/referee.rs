//! The node referee of replica differences (`run/replica_referee.rs`): ours and a peer of our
//! build answer one request differently, and the node names the wrong host, or cannot.

use super::fullrow::NodeTx;
use super::replica_gql::{side_gql, Side};
use super::*;
use crate::run::replica_referee::{
    HOST_DIVERGENCE_A, HOST_DIVERGENCE_PEER, NODE_UNDECIDED, PEER_LAGGING,
};
use crate::run::Outcome;

// ---------------------------------------------------------------------------------------------
// GraphQL

/// Ours and the peer (both mocked GraphQL sides) on `node`.
async fn gql_pair(node: NodeMock, a: Side, b: Side, dir: &std::path::Path) -> Ctx {
    let nu = node_server(node).await;
    let (au, bu) = (side_gql(a).await, side_gql(b).await);
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "peer"]]
follow_depth = 0
allowlist = {allow:?}
out_dir = {dir:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.peer]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

const TXS_DOC: &str = "query Q($accountName: String!) { transactions(accountName: $accountName) \
    { edges { cursor node { id hash cmd { meta { chainId creationTime } } \
    result { ... on TransactionResult { height block { hash chainId } } } } } \
    pageInfo { hasNextPage } } }";

const CT: &str = "2024-01-01T10:01:00Z";

/// The node at `tip`: r100..r105 canonical in `B<h>`; z104 in `Q104` (a row listing it in
/// `B104` is not the node's). Each key's command is backed by the node's payload.
fn rows_node(tip: u64) -> NodeMock {
    let mut node = NodeMock {
        tip,
        ..NodeMock::default()
    };
    let ev = json!([{"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
        "params": ["k:abc", "r", 1.5]}]);
    for (rk, h) in [("r100", 100), ("r103", 103), ("r104", 104), ("r105", 105)] {
        let (k, v) = h7_poll(rk, &format!("B{h}"), h, ev.clone());
        node.polls.insert(k, v);
    }
    let (k, v) = h7_poll("z104", "Q104", 104, ev);
    node.polls.insert(k, v);
    h7_back_cmds(&mut node, CT, &[]);
    node
}

/// A side at `tip` listing these (request key, height) rows, each in `B<h>`.
fn txs_side(tip: u64, rows: &'static [(&'static str, u64)]) -> Side {
    Side::new(&[tip], move |_| {
        let edges: Vec<Value> = rows
            .iter()
            .map(|(rk, h)| h7_tx(rk, *h, &format!("B{h}"), CT))
            .collect();
        Some(json!({"data": {"transactions": {"edges": edges,
            "pageInfo": {"hasNextPage": true}}}}))
    })
}

async fn gql_case(node: NodeMock, a: Side, b: Side, doc: &str) -> crate::run::Outcome {
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_pair(node, a, b, dir.path()).await;
    let mut vars = serde_json::Map::new();
    vars.insert("accountName".into(), json!("k:abc"));
    let (skip, mut out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    assert_eq!(skip, None);
    assert_eq!(out.len(), 1);
    out.remove(0)
}

fn note(o: &crate::run::Outcome) -> String {
    o.record
        .as_ref()
        .and_then(|r| r.note.clone())
        .unwrap_or_default()
}

const GOOD: &[(&str, u64)] = &[("r105", 105), ("r104", 104), ("r103", 103)];
/// z104 in `B104`: the node places it in `Q104`.
const BAD: &[(&str, u64)] = &[("r105", 105), ("z104", 104), ("r103", 103)];

/// The peer lists a row the node places in another block, ours the node's row: the node
/// proves ours' rows and refutes the peer's: `host-divergence:peer` (unexplained).
#[tokio::test]
async fn t3_gql_the_node_names_the_peer() {
    let o = gql_case(
        rows_node(200),
        txs_side(200, GOOD),
        txs_side(200, BAD),
        TXS_DOC,
    )
    .await;
    assert_eq!(o.class, HOST_DIVERGENCE_PEER, "{}", note(&o));
    assert!(o.allowlist_ids.is_empty());
    let r = o.record.as_ref().expect("record");
    assert_eq!(r.class, HOST_DIVERGENCE_PEER);
    assert!(
        note(&o).contains("referee: ours matches the node"),
        "{}",
        note(&o)
    );
}

/// The same with the sides swapped: `host-divergence:a`.
#[tokio::test]
async fn t3_gql_the_node_names_ours() {
    let o = gql_case(
        rows_node(200),
        txs_side(200, BAD),
        txs_side(200, GOOD),
        TXS_DOC,
    )
    .await;
    assert_eq!(o.class, HOST_DIVERGENCE_A, "{}", note(&o));
}

/// The peer lacks a row ours lists and the node proves (otherwise the same rows): the peer.
#[tokio::test]
async fn t3_gql_a_side_missing_a_proven_row_is_named() {
    const SHORT: &[(&str, u64)] = &[("r105", 105), ("r103", 103)];
    let o = gql_case(
        rows_node(200),
        txs_side(200, GOOD),
        txs_side(200, SHORT),
        TXS_DOC,
    )
    .await;
    assert_eq!(o.class, HOST_DIVERGENCE_PEER, "{}", note(&o));
}

/// The node cannot decide: both sides' own rows are canonical (a window question), the node's
/// `/poll` fails, or the hosts lag the node: `node-undecided`, never a host.
#[tokio::test]
async fn t3_gql_the_node_cannot_decide() {
    const OTHER: &[(&str, u64)] = &[("r105", 105), ("r103", 103), ("r100", 100)];
    let o = gql_case(
        rows_node(200),
        txs_side(200, GOOD),
        txs_side(200, OTHER),
        TXS_DOC,
    )
    .await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    let mut node = rows_node(200);
    node.poll_fail = true;
    let o = gql_case(node, txs_side(200, GOOD), txs_side(200, BAD), TXS_DOC).await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    // Both hosts 100 blocks behind the node: never decided on a lagging host.
    let o = gql_case(
        rows_node(300),
        txs_side(200, GOOD),
        txs_side(200, BAD),
        TXS_DOC,
    )
    .await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    assert!(note(&o).contains("lags the node"), "{}", note(&o));
}

const SIGS_DOC: &str = "query Q($accountName: String!) { transactions(accountName: \
    $accountName) { edges { cursor node { id hash sigs { sig } cmd { meta { chainId \
    creationTime } } result { ... on TransactionResult { height block { hash chainId } } } } } \
    pageInfo { hasNextPage } } }";

/// A row selecting a field the harness cannot check against the node (`sigs`, `result.logs`)
/// is a typed `Rejection::Unchecked` in `decide`, not a refutation: with ours' rows proven,
/// the peer's otherwise canonical rows carrying it leave the node undecided. A host is never
/// named on a field the node did not check.
#[tokio::test]
async fn t3_gql_an_unchecked_field_is_not_a_refutation() {
    for (field, value) in [("sigs", json!([{"sig": "s"}])), ("logs", json!("L"))] {
        let peer = Side::new(&[200], move |_| {
            let mut edges: Vec<Value> = GOOD
                .iter()
                .map(|(rk, h)| h7_tx(rk, *h, &format!("B{h}"), CT))
                .collect();
            if field == "sigs" {
                edges[1]["node"]["sigs"] = value.clone();
            } else {
                edges[1]["node"]["result"]["logs"] = value.clone();
            }
            Some(json!({"data": {"transactions": {"edges": edges,
                "pageInfo": {"hasNextPage": true}}}}))
        });
        let o = gql_case(rows_node(200), txs_side(200, GOOD), peer, SIGS_DOC).await;
        assert_eq!(o.class, NODE_UNDECIDED, "{field}: {}", note(&o));
        assert!(
            note(&o).contains("unchecked field"),
            "{field}: {}",
            note(&o)
        );
    }
}

const BALANCE_DOC: &str = "query Q($accountName: String!) { fungibleAccount(accountName: \
    $accountName) { totalBalance } }";

fn balance(b: &'static str) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    move |_| Some(json!({"data": {"fungibleAccount": {"totalBalance": b}}}))
}

/// A balance-bearing operation while the peer lags the node by more than the lag tolerance:
/// not compared (`peer-lagging`), the peer is not asked for the answer. Within the tolerance
/// it is compared (and again, for a balance), and one the node cannot prove is
/// `node-undecided`.
#[tokio::test]
async fn t3_gql_a_lagging_peer_is_gated_for_balances() {
    let node = || NodeMock {
        tip: 1_000,
        ..NodeMock::default()
    };
    let (a, b) = (
        Side::new(&[1_000], balance("1.5")),
        Side::new(&[900], balance("1.4")),
    );
    let o = gql_case(node(), a.clone(), b.clone(), BALANCE_DOC).await;
    assert_eq!(o.class, PEER_LAGGING, "{}", note(&o));
    assert!(note(&o).contains("lags the node"), "{}", note(&o));
    assert_eq!((a.requests(), b.requests()), (0, 0));
    let (a, b) = (
        Side::new(&[990], balance("1.5")),
        Side::new(&[990], balance("1.4")),
    );
    let o = gql_case(node(), a.clone(), b.clone(), BALANCE_DOC).await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    let asked = 1 + crate::graphql_replica::BALANCE_RECHECKS;
    assert_eq!((a.requests(), b.requests()), (asked, asked));
}

// ---------------------------------------------------------------------------------------------
// REST

/// A compat side: `/txs/recent` shows one row at `tip`, `/txs/tx` answers `tx` (`None`: 404).
async fn compat_side(tip: u64, tx: Option<Value>) -> String {
    let app = Router::new().fallback(move |uri: Uri| {
        let tx = tx.clone();
        async move {
            if uri.path() == "/txs/recent" {
                return Json(json!([{"height": tip, "chain": 0}])).into_response();
            }
            match tx {
                Some(v) => Json(v).into_response(),
                None => (axum::http::StatusCode::NOT_FOUND, "Tx not found").into_response(),
            }
        }
    });
    serve(app).await
}

/// One `/txs/tx` replay of the replica pair (ours `a`, peer `b`) on a node serving `t`.
async fn rest_case(t: &NodeTx, node_tip: u64, a: Option<Value>, b: Option<Value>) -> Outcome {
    rest_case_on(t, node_tip, true, a, b).await
}

/// [`rest_case`]; `holds`: the node serves `t` (else it does not know the key).
async fn rest_case_on(
    t: &NodeTx,
    node_tip: u64,
    holds: bool,
    a: Option<Value>,
    b: Option<Value>,
) -> Outcome {
    let mut o = rest_cases(t, node_tip, holds, a, b, None, 1).await;
    o.remove(0)
}

/// [`rest_case_on`] `times` over on one run whose REST referee cap is `cap` (`None`: the
/// default).
async fn rest_cases(
    t: &NodeTx,
    node_tip: u64,
    holds: bool,
    a: Option<Value>,
    b: Option<Value>,
    cap: Option<usize>,
    times: usize,
) -> Vec<Outcome> {
    let dir = tempfile::tempdir().unwrap();
    let mut node = canon_node(&[0], t.height - 10..t.height + 10);
    node.tip = node_tip;
    if holds {
        t.install(&mut node);
    }
    let nu = node_server(node).await;
    let host_tip = t.height + 5;
    let (au, bu) = (
        compat_side(host_tip, a).await,
        compat_side(host_tip, b).await,
    );
    let ctx = urls_pair_setup(&nu, &au, &bu, dir.path(), "kda_indexer_compat", 0).await;
    if let Some(n) = cap {
        ctx.rest_referee_checks
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }
    ctx.refresh_tips().await.unwrap();
    let path = format!("/txs/tx?requestkey={}", t.rk);
    let req = Request::new(path.clone(), Origin::Replay, crate::run::poll_oracle(&path));
    let mut out = Vec::new();
    for _ in 0..times {
        let mut o = ctx.process(&req).await;
        assert_eq!(o.len(), 1);
        out.push(o.remove(0));
    }
    out
}

/// The REST referee's run cap: past it a difference the node would settle stays
/// `node-undecided` (unexplained); the cap is taken before the referee's first read.
#[tokio::test]
async fn t3_rest_the_run_cap_leaves_differences_undecided() {
    assert_eq!(crate::run::replica_referee::REST_REFEREE_RUN_CHECKS, 200);
    let t = rest_tx();
    let top = t.height + 5;
    let bad = || Some(with(&t, "gas", json!(6)));
    let o = rest_cases(&t, top, true, Some(t.v1_row()), bad(), Some(1), 3).await;
    assert_eq!(o[0].class, HOST_DIVERGENCE_PEER, "{}", note(&o[0]));
    for x in &o[1..] {
        assert_eq!(x.class, NODE_UNDECIDED, "{}", note(x));
        assert_eq!(x.record.as_ref().unwrap().class, NODE_UNDECIDED);
        assert!(note(x).contains("run cap"), "{}", note(x));
    }
    let o = rest_cases(&t, top, true, Some(t.v1_row()), bad(), Some(0), 1).await;
    assert_eq!(o[0].class, NODE_UNDECIDED, "{}", note(&o[0]));
}

fn rest_tx() -> NodeTx {
    NodeTx::exec(0, 7_006_546, "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)")
}

/// The node's row with one field changed.
fn with(t: &NodeTx, k: &str, v: Value) -> Value {
    let mut r = t.v1_row();
    r[k] = v;
    r
}

/// The peer serves a wrong `gas`, ours the node's row: `host-divergence:peer`; swapped,
/// `host-divergence:a`.
#[tokio::test]
async fn t3_rest_the_node_names_the_wrong_host() {
    let t = rest_tx();
    let top = t.height + 5;
    let o = rest_case(&t, top, Some(t.v1_row()), Some(with(&t, "gas", json!(6)))).await;
    assert_eq!(o.class, HOST_DIVERGENCE_PEER, "{}", note(&o));
    assert_eq!(o.record.as_ref().unwrap().class, HOST_DIVERGENCE_PEER);
    let o = rest_case(&t, top, Some(with(&t, "gas", json!(6))), Some(t.v1_row())).await;
    assert_eq!(o.class, HOST_DIVERGENCE_A, "{}", note(&o));
    // Ours lacks the tx the node holds and the peer serves exactly: ours.
    let o = rest_case(&t, top, None, Some(t.v1_row())).await;
    assert_eq!(o.class, HOST_DIVERGENCE_A, "{}", note(&o));
}

/// The node cannot decide: the sides differ in a field the node does not hold, the hosts lag
/// the node, or a side's absence (the node shows it on one chain only).
#[tokio::test]
async fn t3_rest_the_node_cannot_decide() {
    let t = rest_tx();
    let top = t.height + 5;
    let o = rest_case(
        &t,
        top,
        Some(t.v1_row()),
        Some(with(&t, "metadata", json!({"x": 1}))),
    )
    .await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    assert!(note(&o).contains("does not hold"), "{}", note(&o));
    let o = rest_case(
        &t,
        top + 100,
        Some(t.v1_row()),
        Some(with(&t, "gas", json!(6))),
    )
    .await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    assert!(note(&o).contains("lags the node"), "{}", note(&o));
    // A key the node does not hold: ours' row is refuted, but the peer's 404 is an absence
    // the node shows on one chain only, so neither is proven.
    let o = rest_case_on(&t, top, false, Some(t.v1_row()), None).await;
    assert_eq!(o.class, NODE_UNDECIDED, "{}", note(&o));
    // The node holds the key: the peer's 404 is refuted, ours' row proven.
    let o = rest_case(&t, top, Some(t.v1_row()), None).await;
    assert_eq!(o.class, HOST_DIVERGENCE_PEER, "{}", note(&o));
}
