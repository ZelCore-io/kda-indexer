//! Balance differences inside the old f64 tolerance (`graphql-r57-float` once accepted them
//! unchecked) are settled exactly on the node (`graphql-balance-node-exact`). Each negative
//! case is RED with its guard reverted.

use super::*;
use crate::graphql_norm::{f64_eq, num_f64, BALANCE_NODE_PATH, BALANCE_UNCHECKED_PATH};

const ACCOUNT: &str = "k:5a1e";

/// A JSON number keeping its text exactly (`arbitrary_precision`).
fn num(t: &str) -> Value {
    serde_json::from_str(t).unwrap()
}

/// Ours: `lastBlockHeight` at `tip`; each balance read (`fungibleChainAccount` or
/// `fungibleAccount`) answers the next of `again` (the last one repeats). Every query is
/// logged.
async fn ours(tip: u64, again: &[&str], log: Arc<Mutex<Vec<String>>>) -> String {
    let again: Vec<String> = again.iter().map(|s| s.to_string()).collect();
    let next = Arc::new(Mutex::new(0usize));
    ours_fn_server(move |req: &Value| {
        let q = req["query"].as_str().unwrap_or_default().to_string();
        log.lock().unwrap().push(q.clone());
        if q.contains("lastBlockHeight") {
            return json!({"data": {"lastBlockHeight": tip}});
        }
        let mut k = next.lock().unwrap();
        let v = num(&again[(*k).min(again.len() - 1)]);
        *k += 1;
        if q.contains("totalBalance") {
            json!({"data": {"fungibleAccount": {"totalBalance": v}}})
        } else {
            json!({"data": {"fungibleChainAccount": {"balance": v}}})
        }
    })
    .await
}

fn chain_answer(balance: &str) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body: json!({"data": {"fungibleChainAccount": {"chainId": "3", "accountName": ACCOUNT,
            "balance": num(balance)}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    }
}

fn total_answer(total: &str) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body: json!({"data": {"fungibleAccount": {"accountName": ACCOUNT, "fungibleName": "coin",
            "totalBalance": num(total)}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    }
}

fn node_with(rows: &[(u8, &str)]) -> NodeMock {
    let mut node = NodeMock {
        tip: 100,
        ..NodeMock::default()
    };
    for (c, b) in rows {
        node.local.insert(
            (*c, ACCOUNT.into()),
            json!({"balance": num(b), "guard": {"keys": ["5a1e"], "pred": "keys-all"}}),
        );
    }
    node
}

/// The diff of one oracle pair through the settle path; `prep` adjusts the context first.
async fn settle(
    node: NodeMock,
    ours_url: &str,
    mut a: crate::graphql::Answer,
    mut b: crate::graphql::Answer,
    prep: impl FnOnce(&Ctx),
) -> Vec<crate::report::DiffEntry> {
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_ctx_at(node, dir.path(), ours_url).await;
    prep(&ctx);
    let vars = h7_vars(&[("accountName", json!(ACCOUNT))]);
    let (d, _) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    d
}

/// The single entry left at `path`, and its `why`.
fn refused(d: &[crate::report::DiffEntry], path: &str) -> String {
    assert!(
        d.iter()
            .all(|e| e.path != BALANCE_NODE_PATH && e.path != BALANCE_UNCHECKED_PATH),
        "{d:?}"
    );
    let e = d
        .iter()
        .find(|e| e.path == path)
        .unwrap_or_else(|| panic!("{d:?}"));
    e.b.as_ref().unwrap()["why"].as_str().unwrap().to_string()
}

fn accepted(d: &[crate::report::DiffEntry]) -> Value {
    assert_eq!(d.len(), 1, "{d:?}");
    assert_eq!(d[0].path, BALANCE_NODE_PATH, "{d:?}");
    d[0].a.clone().unwrap()
}

const P: &str = "/data/fungibleChainAccount/balance";
const T: &str = "/data/fungibleAccount/totalBalance";

/// Ours exact (the node's decimal rounded once), stock's float a few ulps off: accepted, with
/// the evidence. Ours' tip, then the node, then ours again, in that order.
#[tokio::test]
async fn balance_ours_exact_stock_float_rounded_is_accepted() {
    let (node_b, stock) = ("250.123456789012", "250.12345678901206");
    let (x, y) = (
        num_f64(&num(node_b)).unwrap(),
        num_f64(&num(stock)).unwrap(),
    );
    assert!(x != y && f64_eq(x, y), "inside the old tolerance only");
    let log = Arc::new(Mutex::new(Vec::new()));
    let url = ours(100, &[node_b], log.clone()).await;
    let node = node_with(&[(3, node_b)]);
    let calls = node.calls.clone();
    let d = settle(
        node,
        &url,
        chain_answer(node_b),
        chain_answer(stock),
        |_| {},
    )
    .await;
    let ev = accepted(&d);
    assert_eq!(ev["account"], ACCOUNT);
    assert_eq!(ev["module"], "coin");
    assert_eq!(ev["chains"], json!([3]));
    assert_eq!(ev["node"], node_b);
    assert_eq!(ev["ours_tip"], 100);
    let log = log.lock().unwrap().clone();
    assert_eq!(log.len(), 2, "{log:?}");
    assert!(log[0].contains("lastBlockHeight") && log[1].contains("fungibleChainAccount"));
    let calls = calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        [format!("local 3 (coin.details (read-msg \"a\")) {ACCOUNT}")]
    );
}

/// Ours off by 1e-12 on a 250 KDA balance, stock the node's value: inside the old 1e-14
/// tolerance (once an accepted `graphql-r57-float` hit), now refused.
/// RED with the `explain` change reverted (the tolerance hit returns).
#[tokio::test]
async fn balance_ours_off_by_one_unit_is_refused() {
    let (node_b, ours_b) = ("250.123456789012", "250.123456789013");
    let (x, y) = (
        num_f64(&num(ours_b)).unwrap(),
        num_f64(&num(node_b)).unwrap(),
    );
    assert!(x != y && f64_eq(x, y), "inside the old tolerance");
    let url = ours(100, &[ours_b], Arc::default()).await;
    let d = settle(
        node_with(&[(3, node_b)]),
        &url,
        chain_answer(ours_b),
        chain_answer(node_b),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("rounded once"), "{why}");
    assert_eq!(d.len(), 1, "{d:?}");
}

/// The totalBalance sum: ours the exact sum of the node's chains (stock's float sum off) is
/// accepted after 20 reads; ours 1e-12 over the sum is refused.
#[tokio::test]
async fn total_balance_is_the_nodes_exact_sum() {
    let rows = [(0u8, "600.000000000001"), (5, "400.123456789012")];
    let sum = "1000.123456789013";
    let stock = "1000.1234567890129";
    assert!(f64_eq(
        num_f64(&num(sum)).unwrap(),
        num_f64(&num(stock)).unwrap()
    ));
    let url = ours(100, &[sum], Arc::default()).await;
    let node = node_with(&rows);
    let calls = node.calls.clone();
    let d = settle(node, &url, total_answer(sum), total_answer(stock), |_| {}).await;
    let ev = accepted(&d);
    assert_eq!(ev["chains"].as_array().unwrap().len(), 20);
    assert_eq!(calls.lock().unwrap().len(), 20);
    // Ours 1e-12 over the node's sum, stock its float: refused.
    let off = "1000.123456789014";
    let url = ours(100, &[off], Arc::default()).await;
    let d = settle(
        node_with(&rows),
        &url,
        total_answer(off),
        total_answer(stock),
        |_| {},
    )
    .await;
    let why = refused(&d, T);
    assert!(why.contains("exact sum"), "{why}");
}

/// A failed node read refuses. On totalBalance a chain whose read failed is not a chain
/// without a row: ours equal to the other chains' sum still refuses.
/// RED with a failed read taken as "no row".
#[tokio::test]
async fn a_failed_node_read_refuses() {
    let mut node = node_with(&[(3, "250.123456789012")]);
    node.local_error
        .insert(3, "Cannot resolve coin.details".into());
    let url = ours(100, &["250.123456789012"], Arc::default()).await;
    let d = settle(
        node,
        &url,
        chain_answer("250.123456789012"),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("node read failed"), "{why}");
    // totalBalance: chain 7 fails; ours is the sum of the chains that answered.
    let mut node = node_with(&[(0, "600.000000000001"), (5, "400.123456789012")]);
    node.local_error
        .insert(7, "Cannot resolve coin.details".into());
    let sum = "1000.123456789013";
    let url = ours(100, &[sum], Arc::default()).await;
    let d = settle(
        node,
        &url,
        total_answer(sum),
        total_answer("1000.1234567890129"),
        |_| {},
    )
    .await;
    let why = refused(&d, T);
    assert!(why.contains("chain 7: the node read failed"), "{why}");
}

/// The node behind ours (its read at height 100, ours' tip 101) refuses, before any
/// comparison. RED with the freshness check reverted.
#[tokio::test]
async fn a_node_behind_ours_refuses() {
    let b = "250.123456789012";
    let url = ours(101, &[b], Arc::default()).await;
    let d = settle(
        node_with(&[(3, b)]),
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("the node is behind"), "{why}");
}

/// The balance moved between the reads: ours answered the node's value, then ours' read after
/// the node read gives another. Refused. RED with the re-read reverted.
#[tokio::test]
async fn a_balance_that_moved_between_the_reads_refuses() {
    let b = "250.123456789012";
    let url = ours(100, &["251.5"], Arc::default()).await;
    let d = settle(
        node_with(&[(3, b)]),
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("ours moved between the reads"), "{why}");
}

/// The run's cap: with no balance reads left, a candidate refuses without a node read.
/// RED with the cap check reverted.
#[tokio::test]
async fn the_runs_balance_read_cap_refuses() {
    let b = "250.123456789012";
    let url = ours(100, &[b], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    let calls = node.calls.clone();
    let d = settle(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |ctx| {
            ctx.gql
                .balance_reads
                .store(0, std::sync::atomic::Ordering::Relaxed);
        },
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("balance node reads is reached"), "{why}");
    assert!(calls.lock().unwrap().is_empty());
}

/// A balance under a root that is not a fungible-account root (an alias) or a row naming no
/// account refuses without a node read.
#[tokio::test]
async fn a_row_the_check_cannot_place_refuses() {
    let b = "250.123456789012";
    let url = ours(100, &[b], Arc::default()).await;
    let mut a = chain_answer(b);
    let mut s = chain_answer("250.12345678901206");
    for x in [&mut a, &mut s] {
        let v = x.body["data"]["fungibleChainAccount"].take();
        x.body["data"] = json!({ "alias": v });
    }
    let d = settle(node_with(&[(3, b)]), &url, a, s, |_| {}).await;
    let why = refused(&d, "/data/alias/balance");
    assert!(why.contains("fungible-account root"), "{why}");
}
