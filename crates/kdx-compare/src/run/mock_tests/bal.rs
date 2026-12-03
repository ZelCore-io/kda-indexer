//! Balance differences inside the old f64 tolerance (`graphql-r57-float` once accepted them
//! unchecked) are settled exactly on the node (`graphql-balance-node-exact`). Each negative
//! case is RED with its guard reverted.

use super::*;
use crate::graphql_balance::BALANCE_NODE_READS;
use crate::graphql_norm::{f64_eq, num_f64, BALANCE_NODE_PATH, BALANCE_UNCHECKED_PATH};
use std::sync::atomic::Ordering;

const ACCOUNT: &str = "k:5a1e";

/// A JSON number keeping its text exactly (`arbitrary_precision`).
fn num(t: &str) -> Value {
    serde_json::from_str(t).unwrap()
}

/// Ours: `lastBlockHeight` at `tip`; each balance read (`fungibleChainAccount` or
/// `fungibleAccount`) answers the next of `again` (the last one repeats). Every query is
/// logged.
async fn ours(tip: u64, again: &[&str], log: Arc<Mutex<Vec<String>>>) -> String {
    ours_at(tip, &[], again, log).await
}

/// [`ours`] whose tip read also lists ours' newest block per chain: `(chain, height)`.
async fn ours_at(
    tip: u64,
    chain_tips: &[(u8, u64)],
    again: &[&str],
    log: Arc<Mutex<Vec<String>>>,
) -> String {
    let chain_tips = chain_tips.to_vec();
    let again: Vec<String> = again.iter().map(|s| s.to_string()).collect();
    let next = Arc::new(Mutex::new(0usize));
    ours_fn_server(move |req: &Value| {
        let q = req["query"].as_str().unwrap_or_default().to_string();
        log.lock().unwrap().push(q.clone());
        if q.contains("lastBlockHeight") {
            let edges: Vec<Value> = chain_tips
                .iter()
                .map(|(c, h)| json!({"node": {"chainId": c.to_string(), "height": h}}))
                .collect();
            return json!({"data": {"lastBlockHeight": tip,
                "blocksFromDepth": {"edges": edges}}});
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

/// The captured `QFungibleChainAccount` and `QFungibleAccount` shapes the answers below
/// answer.
const Q_CHAIN: &str = "query QFungibleChainAccount($accountName: String!, $chainId: String!, \
    $fungibleName: String) { fungibleChainAccount(accountName: $accountName, chainId: $chainId, \
    fungibleName: $fungibleName) { chainId accountName balance } }";
const Q_TOTAL: &str = "query QFungibleAccount($accountName: String!, $fungibleName: String) { \
    fungibleAccount(accountName: $accountName, fungibleName: $fungibleName) { accountName \
    fungibleName totalBalance } }";

/// The operation `query` (parsed as a captured `QFungibleChainAccount`, its document `query`).
fn op_of(query: &str) -> crate::graphql::GqlOp {
    crate::graphql::GqlOp {
        query: query.to_string(),
        ..crate::graphql::parse_op("QFungibleChainAccount", Q_CHAIN, true).unwrap()
    }
}

/// The variables the compare sends: the account, chain 3, `coin`.
fn sent_vars() -> serde_json::Map<String, Value> {
    h7_vars(&[
        ("accountName", json!(ACCOUNT)),
        ("chainId", json!("3")),
        ("fungibleName", json!("coin")),
    ])
}

/// The diff of one oracle pair through the settle path, under [`Q_TOTAL`] or [`Q_CHAIN`] (by
/// the answer's root); `prep` adjusts the context first.
async fn settle(
    node: NodeMock,
    ours_url: &str,
    a: crate::graphql::Answer,
    b: crate::graphql::Answer,
    prep: impl FnOnce(&Ctx),
) -> Vec<crate::report::DiffEntry> {
    settle_left(node, ours_url, a, b, prep).await.0
}

/// [`settle`], with the run's balance reads and node budget left after it.
async fn settle_left(
    node: NodeMock,
    ours_url: &str,
    a: crate::graphql::Answer,
    b: crate::graphql::Answer,
    prep: impl FnOnce(&Ctx),
) -> (Vec<crate::report::DiffEntry>, usize, usize) {
    let q = if a.body["data"].get("fungibleAccount").is_some() {
        Q_TOTAL
    } else {
        Q_CHAIN
    };
    settle_op(node, ours_url, a, b, Some(&op_of(q)), prep).await
}

/// [`settle_left`] under the operation `op` (`None`: no document).
async fn settle_op(
    node: NodeMock,
    ours_url: &str,
    mut a: crate::graphql::Answer,
    mut b: crate::graphql::Answer,
    op: Option<&crate::graphql::GqlOp>,
    prep: impl FnOnce(&Ctx),
) -> (Vec<crate::report::DiffEntry>, usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_ctx_at(node, dir.path(), ours_url).await;
    prep(&ctx);
    let (d, _) = ctx
        .gql_settle_op(
            &ctx.targets["a"],
            op,
            &sent_vars(),
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    (
        d,
        ctx.gql.balance_reads.load(Ordering::Relaxed),
        ctx.gql.node_budget.load(Ordering::Relaxed),
    )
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
    let (calls, cut_reads) = (node.calls.clone(), node.cut_reads.clone());
    let (d, left, _) =
        settle_left(node, &url, total_answer(sum), total_answer(stock), |_| {}).await;
    let ev = accepted(&d);
    assert_eq!(ev["chains"].as_array().unwrap().len(), 20);
    assert_eq!(calls.lock().unwrap().len(), 20);
    // The cut read before the chain reads: 21 reads in all, none given back.
    let uncached = cut_reads.load(Ordering::Relaxed);
    assert_eq!(left, BALANCE_NODE_READS - 21);
    // A cached cut whose lowest chain is at ours' tip: no cut read, the reserved one given
    // back.
    let url = ours(100, &[sum], Arc::default()).await;
    let node = node_with(&rows);
    let cut_reads = node.cut_reads.clone();
    let (d, left, _) = settle_left(node, &url, total_answer(sum), total_answer(stock), |ctx| {
        ctx.gql.unknown_hash_state().cut = Some(crate::graphql_window::NodeFloor {
            floor: 100,
            chain: 0,
            hash: "cut-0".into(),
            height: 100,
        });
    })
    .await;
    accepted(&d);
    assert_eq!(cut_reads.load(Ordering::Relaxed) + 1, uncached);
    assert_eq!(left, BALANCE_NODE_READS - 20);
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

/// The node one block behind ours on the first read and caught up on the read after the wait:
/// accepted, the evidence naming the first refusal, and only when ours is the caught-up read's
/// value exactly. RED with the retry reverted.
#[tokio::test]
async fn a_node_behind_then_caught_up_is_accepted_only_when_exact() {
    let b = "250.123456789012";
    let url = ours(101, &[b], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    *node.local_tips.lock().unwrap() = vec![100, 101];
    let calls = node.calls.clone();
    let d = settle(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let ev = accepted(&d);
    assert!(
        ev["node_behind_first"]
            .as_str()
            .is_some_and(|w| w.contains("the node is behind")),
        "{ev}"
    );
    let locals = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("local"))
        .count();
    assert_eq!(locals, 2);
    // Caught up, but the node's value is not ours': refused.
    let url = ours(101, &["250.123456789013"], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    *node.local_tips.lock().unwrap() = vec![100, 101];
    let d = settle(
        node,
        &url,
        chain_answer("250.123456789013"),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("ours is not the node's balance"), "{why}");
    // totalBalance: a chain behind on the first pass, every chain caught up on the second.
    let rows = [(0u8, "600.000000000001"), (5, "400.123456789012")];
    let sum = "1000.123456789013";
    let url = ours(101, &[sum], Arc::default()).await;
    let mut node = node_with(&rows);
    node.cut_heights = (0..20).map(|c| (c, 101)).collect();
    *node.local_tips.lock().unwrap() = vec![100, 101];
    let d = settle(
        node,
        &url,
        total_answer(sum),
        total_answer("1000.1234567890129"),
        |_| {},
    )
    .await;
    accepted(&d);
}

/// The node behind ours on both reads: refused, after exactly one more read. RED with the
/// second freshness check reverted.
#[tokio::test]
async fn a_node_behind_on_both_reads_refuses() {
    let b = "250.123456789012";
    let url = ours(102, &[b], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    *node.local_tips.lock().unwrap() = vec![99, 100];
    let calls = node.calls.clone();
    let d = settle(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(
        why.contains("the node is behind") && why.contains("read again"),
        "{why}"
    );
    let locals = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("local"))
        .count();
    assert_eq!(locals, 2);
}

/// The read again takes from the same caps: with the run's balance reads spent by the first
/// read, the node behind refuses without a second read. RED with the retry reading outside
/// the reservation.
#[tokio::test]
async fn the_retry_respects_the_read_budget() {
    let b = "250.123456789012";
    let url = ours(101, &[b], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    *node.local_tips.lock().unwrap() = vec![100, 101];
    let calls = node.calls.clone();
    let (d, left, _) = settle_left(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |ctx| ctx.gql.balance_reads.store(1, Ordering::Relaxed),
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("no reads left to read it again"), "{why}");
    assert_eq!(left, 0);
    let locals = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("local"))
        .count();
    assert_eq!(locals, 1);
    // The compare's cap too: one node read per compare.
    let url = ours(101, &[b], Arc::default()).await;
    let node = node_with(&[(3, b)]);
    *node.local_tips.lock().unwrap() = vec![100, 101];
    let d = settle(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        |ctx| ctx.gql.compare_reads.store(1, Ordering::Relaxed),
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("node reads per compare is reached"), "{why}");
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
    let log = Arc::new(Mutex::new(Vec::new()));
    let url = ours(100, &[b], log.clone()).await;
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
    // Ours is not read either: the reads are reserved before ours' tip read.
    // RED with the reservation after the tip read.
    assert!(log.lock().unwrap().is_empty(), "{:?}", log.lock().unwrap());
}

/// M1: totalBalance where a chain has no row and the node's cut, read before the chain
/// reads, has that chain behind ours' tip. Ours equals the node's partial sum (ours lost a
/// row on that chain the node has not reached yet): refused, never 0 for that chain.
/// RED with "no row adds 0" taken without the height check.
#[tokio::test]
async fn total_balance_no_row_on_a_chain_behind_ours_refuses() {
    let rows = [(0u8, "600.000000000001"), (5, "400.123456789012")];
    let sum = "1000.123456789013";
    let url = ours(100, &[sum], Arc::default()).await;
    let mut node = node_with(&rows);
    node.cut_heights.insert(7, 99);
    let d = settle(
        node,
        &url,
        total_answer(sum),
        total_answer("1000.1234567890129"),
        |_| {},
    )
    .await;
    let why = refused(&d, T);
    assert!(
        why.contains("chain 7 has no coin row") && why.contains("was 99, below ours' 100 there"),
        "{why}"
    );
}

/// L3: totalBalance with a chain's row read below ours' tip refuses, every chain with no row
/// being at or above it on the cut. RED with the freshness check on the totalBalance rows
/// reverted.
#[tokio::test]
async fn total_balance_a_row_read_behind_ours_refuses() {
    let rows = [(0u8, "600.000000000001"), (5, "400.123456789012")];
    let sum = "1000.123456789013";
    let url = ours(101, &[sum], Arc::default()).await;
    let mut node = node_with(&rows);
    // The node's rows read at 100; its cut at 101 on every chain.
    node.cut_heights = (0..20).map(|c| (c, 101)).collect();
    let d = settle(
        node,
        &url,
        total_answer(sum),
        total_answer("1000.1234567890129"),
        |_| {},
    )
    .await;
    let why = refused(&d, T);
    assert!(
        why.contains("the node is behind: chain 0 read at height 100, ours at 101 there"),
        "{why}"
    );
}

/// L1: a refusal at the compare's cap takes nothing from the run's balance cap or node
/// budget, and reads neither ours nor the node. RED with the compare's cap checked after the
/// run's reads are taken.
#[tokio::test]
async fn a_compare_cap_refusal_keeps_the_runs_reads() {
    let b = "250.123456789012";
    let log = Arc::new(Mutex::new(Vec::new()));
    let url = ours(100, &[b], log.clone()).await;
    let node = node_with(&[(3, b)]);
    let calls = node.calls.clone();
    let budget = Arc::new(Mutex::new(0usize));
    let bud = budget.clone();
    let (d, left, budget_after) = settle_left(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        move |ctx| {
            ctx.gql.compare_reads.store(0, Ordering::Relaxed);
            *bud.lock().unwrap() = ctx.gql.node_budget.load(Ordering::Relaxed);
        },
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("node reads per compare is reached"), "{why}");
    assert_eq!(left, BALANCE_NODE_READS);
    assert_eq!(budget_after, *budget.lock().unwrap());
    assert!(calls.lock().unwrap().is_empty());
    assert!(log.lock().unwrap().is_empty());
}

/// L1: a totalBalance with fewer run reads left than it needs (20 chains and a cut) refuses
/// before any read, and keeps them. RED with the reads taken one at a time.
#[tokio::test]
async fn a_total_balance_short_of_reads_refuses_before_reading() {
    let rows = [(0u8, "600.000000000001"), (5, "400.123456789012")];
    let sum = "1000.123456789013";
    let log = Arc::new(Mutex::new(Vec::new()));
    let url = ours(100, &[sum], log.clone()).await;
    let node = node_with(&rows);
    let calls = node.calls.clone();
    let (d, left, _) = settle_left(
        node,
        &url,
        total_answer(sum),
        total_answer("1000.1234567890129"),
        |ctx| ctx.gql.balance_reads.store(20, Ordering::Relaxed),
    )
    .await;
    let why = refused(&d, T);
    assert!(why.contains("fewer than the 21 needed"), "{why}");
    assert_eq!(left, 20);
    assert!(calls.lock().unwrap().is_empty());
    assert!(log.lock().unwrap().is_empty());
}

/// L2: the module is the document's own argument, a literal here, not the `fungibleName`
/// variable the compare also sent (nor `coin`). The node has ours' value in `coin` and no
/// `n_x.tok` row: refused. RED with the module taken from the variable.
#[tokio::test]
async fn the_module_is_the_documents_literal_argument() {
    let b = "250.123456789012";
    let url = ours(100, &[b], Arc::default()).await;
    let mut node = node_with(&[(3, b)]);
    node.local_by_module
        .insert((3, "n_x.tok".into()), Value::Null);
    let op = op_of(
        "query Q($accountName: String!, $chainId: String!) { fungibleChainAccount(\
         accountName: $accountName, chainId: $chainId, fungibleName: \"n_x.tok\") { chainId \
         accountName balance } }",
    );
    let (d, _, _) = settle_op(
        node,
        &url,
        chain_answer(b),
        chain_answer("250.12345678901206"),
        Some(&op),
        |_| {},
    )
    .await;
    let why = refused(&d, P);
    assert!(why.contains("the node has no n_x.tok row"), "{why}");
}

/// L2: a leaf alias (`balance: totalBalance`, the account's sum at a key named `balance`)
/// is not a chain balance: refused, though the node's chain-3 row (the `chainId` variable
/// sent) equals it. RED with the leaf's own name not checked.
#[tokio::test]
async fn a_leaf_alias_refuses() {
    let b = "250.123456789012";
    let url = ours(100, &[b], Arc::default()).await;
    let op = op_of(
        "query Q($accountName: String!, $fungibleName: String) { fungibleAccount(\
         accountName: $accountName, fungibleName: $fungibleName) { balance: totalBalance } }",
    );
    let ans = |v: &str| crate::graphql::Answer {
        body: json!({"data": {"fungibleAccount": {"balance": num(v)}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let (d, _, _) = settle_op(
        node_with(&[(3, b)]),
        &url,
        ans(b),
        ans("250.12345678901206"),
        Some(&op),
        |_| {},
    )
    .await;
    let why = refused(&d, "/data/fungibleAccount/balance");
    assert!(why.contains("not a balance of"), "{why}");
}

/// L2: an aliased root is placed by its field name and its own arguments (accepted when the
/// node shows ours exact); without the document nothing is placed (refused).
#[tokio::test]
async fn a_row_is_placed_from_the_document_only() {
    let b = "250.123456789012";
    let stock = "250.12345678901206";
    let url = ours(100, &[b], Arc::default()).await;
    let op = op_of(
        "query Q($accountName: String!) { alias: fungibleChainAccount(accountName: \
         $accountName, chainId: \"3\") { balance } }",
    );
    let ans = |v: &str| crate::graphql::Answer {
        body: json!({"data": {"alias": {"balance": num(v)}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let (d, _, _) = settle_op(
        node_with(&[(3, b)]),
        &url,
        ans(b),
        ans(stock),
        Some(&op),
        |_| {},
    )
    .await;
    let ev = accepted(&d);
    assert_eq!(ev["account"], ACCOUNT);
    assert_eq!(ev["module"], "coin");
    assert_eq!(ev["chains"], json!([3]));
    let (d, _, _) = settle_op(node_with(&[(3, b)]), &url, ans(b), ans(stock), None, |_| {}).await;
    let why = refused(&d, "/data/alias/balance");
    assert!(why.contains("document is not known"), "{why}");
}

/// Ours' tip (101) is another chain's: ours' chain 3 sits at 100, one height lower on the
/// braid, as the node's read there. The node is not behind on chain 3: accepted. RED (refused,
/// "the node is behind") with the read compared with ours' highest chain again.
#[tokio::test]
async fn a_chain_lower_on_the_braid_is_not_behind() {
    let (node_b, stock) = ("250.123456789012", "250.12345678901206");
    let url = ours_at(101, &[(3, 100), (4, 101)], &[node_b], Arc::default()).await;
    let d = settle(
        node_with(&[(3, node_b)]),
        &url,
        chain_answer(node_b),
        chain_answer(stock),
        |_| {},
    )
    .await;
    let ev = accepted(&d);
    assert_eq!(ev["ours_tip"], 101);
}

/// Ours at 101 on chain 3 itself, the node's read there at 100: the node is really behind,
/// refused on both reads; a chain ours' tip read does not list takes ours' highest tip.
#[tokio::test]
async fn a_node_behind_ours_on_that_chain_still_refuses() {
    let b = "250.123456789012";
    for tips in [vec![(3u8, 101u64)], vec![(4, 100)]] {
        let url = ours_at(101, &tips, &[b], Arc::default()).await;
        let d = settle(
            node_with(&[(3, b)]),
            &url,
            chain_answer(b),
            chain_answer("250.12345678901206"),
            |_| {},
        )
        .await;
        let why = refused(&d, P);
        assert!(why.contains("the node is behind"), "{tips:?}: {why}");
    }
}
