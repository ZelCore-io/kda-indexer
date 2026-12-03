//! The node pair's row checks of ours' REST lists (`run/node_rows.rs`, T6b): per-row
//! soundness on `/txs/account`, `/txs/events`, `/v1/txs` and `/txs/search`, and the
//! `/txs/recent` window's completeness, against a node serving whole txs ([`NodeTx`]).

use super::fullrow::{NodeTx, ACCT};
use super::*;
use crate::run::node_rows::{sample_rows, NODE_ROWS_PER_ITEM};
use crate::run::Outcome;

const H: u64 = 7_006_546;
const TX_TIME: &str = "2026-12-03T09:00:00.123456Z";
const CODE: &str = "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)";

/// Ours answers `body` on every path.
async fn ours(body: Value) -> String {
    let app = Router::new().fallback(move || {
        let b = body.clone();
        async move { Json(b) }
    });
    serve(app).await.trim_end_matches('/').to_string()
}

/// One compare of `path` on the pair `["a", "node"]`, ours answering `body`: the outcome
/// and its `replay-batch` line.
async fn check(node: NodeMock, path: &str, body: Value, budget: Option<usize>) -> (Outcome, Value) {
    let dir = tempfile::tempdir().unwrap();
    let (nu, au) = (node_server(node).await, ours(body).await);
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "node"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 20000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    if let Some(b) = budget {
        ctx.gql
            .node_budget
            .store(b, std::sync::atomic::Ordering::Relaxed);
    }
    let req = Request::new(path.into(), Origin::Replay, super::super::poll_oracle(path));
    let mut o = ctx.process_tagged(&req).await;
    assert_eq!(o.len(), 1, "one node pair outcome for {path}");
    let line = super::super::batch_line("i", None, &o);
    (o.remove(0).1, line)
}

fn node_with(txs: &[&NodeTx]) -> NodeMock {
    let mut node = super::canon_node(&[0], H - 50..H + 50);
    for t in txs {
        t.install(&mut node);
    }
    node
}

fn account_row(t: &NodeTx) -> Value {
    json!({"requestKey": t.rk, "chain": t.chain, "idx": 0, "blockHash": t.block,
        "height": t.height, "blockTime": TX_TIME, "token": "coin", "fromAccount": ACCT,
        "toAccount": "k:z", "amount": 1.5, "crossChainAccount": null, "crossChainId": null})
}

fn event_row(t: &NodeTx) -> Value {
    json!({"requestKey": t.rk, "chain": t.chain, "idx": 0, "blockHash": t.block,
        "height": t.height, "blockTime": TX_TIME, "name": "coin.TRANSFER",
        "params": [ACCT, "k:z", 1.5], "moduleHash": "mh"})
}

fn rows(line: &Value) -> Value {
    line["outcomes"][0]["rows"].clone()
}

const ACCOUNT: &str = "/txs/account/k:5fd26d23?token=coin";

#[tokio::test]
async fn account_rows_are_proven_on_the_node() {
    let t = NodeTx::exec(0, H, CODE);
    let (o, line) = check(node_with(&[&t]), ACCOUNT, json!([account_row(&t)]), None).await;
    assert_eq!(o.class, "match");
    let st = rows(&line);
    assert_eq!(
        (st["listed"].as_u64(), st["checked"].as_u64()),
        (Some(1), Some(1))
    );
    assert!(
        line["outcomes"][0].get("record").is_none(),
        "a match prints no record"
    );

    // Each wrong fact is a mismatch: the amount, the block, an account the query did not ask.
    for (k, v) in [
        ("amount", json!(2.5)),
        ("blockHash", json!("other")),
        ("toAccount", json!("k:y")),
        ("blockTime", json!("2026-12-03T09:00:01Z")),
    ] {
        let mut r = account_row(&t);
        r[k] = v.clone();
        let (o, line) = check(node_with(&[&t]), ACCOUNT, json!([r]), None).await;
        assert_eq!(o.class, "node-row-diff", "{k}={v}");
        assert_eq!(rows(&line)["mismatched"], json!(1));
        assert!(line["outcomes"][0]["record"]["diff"][0]["path"]
            .as_str()
            .is_some_and(|p| p.ends_with("~node-row")));
    }
    // Neither side names the queried account.
    let mut r = account_row(&t);
    r["fromAccount"] = json!("k:other");
    r["toAccount"] = json!("k:z");
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([r]), None).await;
    assert_eq!(o.class, "node-row-diff");
    // A row the node proves whole, but of another account than the one asked.
    let (o, _) = check(
        node_with(&[&t]),
        "/txs/account/k:other?token=coin",
        json!([account_row(&t)]),
        None,
    )
    .await;
    assert_eq!(o.class, "node-row-diff");
    // A tx the node does not know at all.
    let (o, _) = check(node_with(&[]), ACCOUNT, json!([account_row(&t)]), None).await;
    assert_eq!(o.class, "node-row-diff");
}

#[tokio::test]
async fn unprovable_rows_are_never_equal() {
    let t = NodeTx::exec(0, H, CODE);
    // A coinbase row only: nothing compared.
    let mut cb = account_row(&t);
    cb["requestKey"] = json!("<coinbase>");
    let (o, line) = check(node_with(&[&t]), ACCOUNT, json!([cb]), None).await;
    assert_eq!(o.class, "node-unchecked");
    assert_eq!(rows(&line)["unchecked"], json!(1));
    // A field the proof does not cover: unchecked, not a match...
    let mut r = account_row(&t);
    r["extra"] = json!(1);
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([r.clone()]), None).await;
    assert_eq!(o.class, "node-unchecked");
    // ...but still in the wrong block is a mismatch.
    r["blockHash"] = json!("other");
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([r]), None).await;
    assert_eq!(o.class, "node-row-diff");
    // Empty answer: nothing compared.
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([]), None).await;
    assert_eq!(o.class, "node-unchecked");
}

#[tokio::test]
async fn node_unreachable_or_budget_spent_is_not_compared() {
    let t = NodeTx::exec(0, H, CODE);
    let mut node = node_with(&[&t]);
    node.poll_fail = true;
    let (o, line) = check(node, ACCOUNT, json!([account_row(&t)]), None).await;
    assert_eq!(o.class, "node-unavailable");
    assert_eq!(rows(&line)["unavailable"], json!(1));
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([account_row(&t)]), Some(0)).await;
    assert_eq!(o.class, "node-unavailable");
    // A mismatch found before the budget ran out still wins.
    let t2 = NodeTx::exec(1, H, CODE);
    let mut bad = account_row(&t);
    bad["amount"] = json!(9);
    let (o, _) = check(
        node_with(&[&t, &t2]),
        ACCOUNT,
        json!([bad, account_row(&t2)]),
        Some(1),
    )
    .await;
    assert_eq!(o.class, "node-row-diff");
}

#[tokio::test]
async fn event_rows_match_name_params_and_module_hash() {
    let t = NodeTx::exec(0, H, CODE);
    let path = "/txs/events?search=coin.TRANSFER";
    let (o, _) = check(node_with(&[&t]), path, json!([event_row(&t)]), None).await;
    assert_eq!(o.class, "match");
    for (k, v) in [
        ("params", json!([ACCT, "k:z", 2.5])),
        ("name", json!("coin.TRANSFERX")),
        ("moduleHash", json!("other")),
        ("idx", json!(1)),
        ("height", json!(H + 1)),
    ] {
        let mut r = event_row(&t);
        r[k] = v.clone();
        let (o, _) = check(node_with(&[&t]), path, json!([r]), None).await;
        assert_eq!(o.class, "node-row-diff", "{k}={v}");
    }
}

#[tokio::test]
async fn v1txs_rows_are_checked_whole_on_the_node_pair() {
    let t = NodeTx::exec(0, H, CODE);
    let path = "/v1/txs/k:5fd26d23/coin/10";
    let (o, line) = check(node_with(&[&t]), path, json!([t.v1_row()]), None).await;
    assert_eq!(o.class, "match", "{line}");
    for (k, v) in [
        ("gas", json!(6)),
        ("logs", json!("L2")),
        ("sender", json!("k:x")),
    ] {
        let mut r = t.v1_row();
        r[k] = v.clone();
        let (o, _) = check(node_with(&[&t]), path, json!([r]), None).await;
        assert_eq!(o.class, "node-row-diff", "{k}={v}");
    }
    // A continuation's history is not provable: unchecked, unless its block is wrong.
    let c = NodeTx::cont(0, H);
    let (o, _) = check(node_with(&[&c]), path, json!([c.v1_row()]), None).await;
    assert_eq!(o.class, "node-unchecked");
    let mut r = c.v1_row();
    r["height"] = json!(H - 1);
    let (o, _) = check(node_with(&[&c]), path, json!([r]), None).await;
    assert_eq!(o.class, "node-row-diff");
}

#[tokio::test]
async fn search_rows_hold_the_term_and_the_node_facts() {
    let t = NodeTx::exec(0, H, CODE);
    let (o, line) = check(
        node_with(&[&t]),
        "/txs/search?search=coin.transfer",
        json!([t.search_row()]),
        None,
    )
    .await;
    assert_eq!(o.class, "match");
    assert_eq!(rows(&line)["selection_unchecked"], json!(0));
    // The proven code does not hold the term; the row is below minheight.
    for path in [
        "/txs/search?search=free.swap",
        "/txs/search?search=coin.transfer&minheight=7006547",
    ] {
        let (o, _) = check(node_with(&[&t]), path, json!([t.search_row()]), None).await;
        assert_eq!(o.class, "node-row-diff", "{path}");
    }
    let mut r = t.search_row();
    r["result"] = json!("TxFailed");
    let (o, _) = check(
        node_with(&[&t]),
        "/txs/search?search=coin",
        json!([r]),
        None,
    )
    .await;
    assert_eq!(o.class, "node-row-diff");
    // A selection this check cannot read: the row is still checked, the selection is not.
    let (o, line) = check(
        node_with(&[&t]),
        "/txs/search?pactid=x",
        json!([t.search_row()]),
        None,
    )
    .await;
    assert_eq!(o.class, "match");
    assert_eq!(rows(&line)["selection_unchecked"], json!(1));
}

fn recent_row(t: &NodeTx) -> Value {
    let mut r = t.search_row();
    r.as_object_mut().unwrap().remove("blockTime");
    r
}

/// Every chain's block at `H + 1` holds one tx, chain 0's block at `H` another.
fn recent_node(cut: Option<u64>) -> (NodeMock, Vec<NodeTx>) {
    let mut txs = vec![NodeTx::exec(0, H, CODE)];
    txs.extend((0..20).map(|c| NodeTx::exec(c, H + 1, CODE)));
    let mut node = node_with(&txs.iter().collect::<Vec<_>>());
    if let Some(top) = cut {
        node.cut_heights = (0..20).map(|c| (c, top)).collect();
    }
    (node, txs)
}

#[tokio::test]
async fn recent_window_is_complete_on_the_node() {
    let (node, txs) = recent_node(None);
    let all: Vec<Value> = txs.iter().rev().map(recent_row).collect();
    let (o, line) = check(node, "/txs/recent", json!(all), None).await;
    assert_eq!(o.class, "match", "{line}");
    assert_eq!(rows(&line)["window"], json!("checked"));
    assert_eq!(rows(&line)["window_blocks"], json!(20));

    // Ours lacks chain 5's tx at H + 1: a gap, though every listed row is sound.
    let (node, txs) = recent_node(None);
    let some: Vec<Value> = txs
        .iter()
        .rev()
        .filter(|t| !(t.chain == 5 && t.height == H + 1))
        .map(recent_row)
        .collect();
    let (o, line) = check(node, "/txs/recent", json!(some), None).await;
    assert_eq!(o.class, "node-row-diff");
    assert_eq!(rows(&line)["window_missing"], json!(1));
    assert_eq!(rows(&line)["mismatched"], json!(0));

    // Within the tip margin the window is not checked; the rows still are.
    let (node, txs) = recent_node(Some(H + 2));
    let some: Vec<Value> = txs
        .iter()
        .rev()
        .filter(|t| !(t.chain == 5 && t.height == H + 1))
        .map(recent_row)
        .collect();
    let (o, line) = check(node, "/txs/recent", json!(some), None).await;
    assert_eq!(o.class, "match");
    assert_eq!(rows(&line)["window"], json!("tip"));
}

#[test]
fn rows_are_sampled_evenly_and_deterministically() {
    assert_eq!(sample_rows(3, NODE_ROWS_PER_ITEM), vec![0, 1, 2]);
    let s = sample_rows(100, NODE_ROWS_PER_ITEM);
    assert_eq!(s.len(), NODE_ROWS_PER_ITEM);
    assert_eq!((s[0], s[24]), (0, 96));
    assert!(s.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(s, sample_rows(100, NODE_ROWS_PER_ITEM));
}

#[tokio::test]
async fn long_answers_check_a_sample() {
    let t = NodeTx::exec(0, H, CODE);
    let many: Vec<Value> = (0..60).map(|_| account_row(&t)).collect();
    let (o, line) = check(node_with(&[&t]), ACCOUNT, json!(many), None).await;
    assert_eq!(o.class, "match");
    let st = rows(&line);
    assert_eq!(
        (st["listed"].as_u64(), st["sampled"].as_u64()),
        (Some(60), Some(25))
    );
    assert_eq!(st["checked"], json!(25));
}
