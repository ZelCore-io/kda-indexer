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
    check_with(node, path, body, budget, "").await
}

/// [`check`] with `extra` top-level config keys.
async fn check_with(
    node: NodeMock,
    path: &str,
    body: Value,
    budget: Option<usize>,
    extra: &str,
) -> (Outcome, Value) {
    check_kind(node, path, body, budget, extra, "kda_indexer_compat").await
}

/// [`check_with`] with A of target kind `kind`.
async fn check_kind(
    node: NodeMock,
    path: &str,
    body: Value,
    budget: Option<usize>,
    extra: &str,
    kind: &str,
) -> (Outcome, Value) {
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
{extra}
[node]
url = "{nu}"
timeout_ms = 20000
[targets.a]
url = "{au}"
kind = "{kind}"
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    if let Some(b) = budget {
        ctx.rows_budget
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
/// An item cap the whole `/txs/recent` window fits in.
const BIG: &str = "node_rows_item_reads = 500";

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
        assert_eq!(o.class, "node-diff", "{k}={v}");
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
    assert_eq!(o.class, "node-diff");
    // A row the node proves whole, but of another account than the one asked.
    let (o, _) = check(
        node_with(&[&t]),
        "/txs/account/k:other?token=coin",
        json!([account_row(&t)]),
        None,
    )
    .await;
    assert_eq!(o.class, "node-diff");
    // A tx the node does not know at all.
    let (o, _) = check(node_with(&[]), ACCOUNT, json!([account_row(&t)]), None).await;
    assert_eq!(o.class, "node-diff");
}

/// A genesis tx repeats its request key on several chains: each row is judged on its own
/// chain's `/poll`, never on another chain's entry for the key (seen live 2026-12-25 on
/// `/txs/search` at heights 0 and 852054). A row in a wrong block, the key's block on another
/// chain included, is still a mismatch.
#[tokio::test]
async fn a_key_repeated_across_chains_is_judged_on_its_own_chain() {
    let (t0, t1) = (NodeTx::exec(0, H, CODE), NodeTx::exec(1, H, CODE));
    let mut twin = t1.poll();
    twin["reqKey"] = json!(t0.rk);
    let node = || {
        let mut n = node_with(&[]);
        n.polls_on.insert((0, t0.rk.clone()), t0.poll());
        n.polls_on.insert((1, t0.rk.clone()), twin.clone());
        n
    };
    let on1 = |block: &str| {
        let mut r = account_row(&t1);
        r["requestKey"] = json!(t0.rk);
        r["blockHash"] = json!(block);
        r
    };
    let good = json!([account_row(&t0), on1(&t1.block)]);
    let (o, line) = check(node(), ACCOUNT, good.clone(), None).await;
    assert_eq!(o.class, "match", "{line}");
    assert_eq!(rows(&line)["checked"], json!(2));

    // Chain 1's row in chain 0's block, chain 0's row in chain 1's, or an unknown block.
    let mut swapped0 = account_row(&t0);
    swapped0["blockHash"] = json!(t1.block);
    for bad in [
        json!([account_row(&t0), on1(&t0.block)]),
        json!([swapped0, on1(&t1.block)]),
        json!([account_row(&t0), on1("other")]),
    ] {
        let (o, line) = check(node(), ACCOUNT, bad, None).await;
        assert_eq!(o.class, "node-diff", "{line}");
        assert_eq!(rows(&line)["mismatched"], json!(1));
    }
    // The key unknown on chain 1: chain 0's entry does not stand in for it.
    let mut n = node();
    n.polls_on.remove(&(1, t0.rk.clone()));
    let (o, _) = check(n, ACCOUNT, good.clone(), None).await;
    assert_eq!(o.class, "node-diff");
    // A failed read on chain 1 leaves only chain 1's row unread.
    let mut n = node();
    n.poll_fail_on = Some(1);
    let (o, line) = check(n, ACCOUNT, good, None).await;
    assert_eq!(o.class, "node-unreachable");
    assert_eq!(
        (
            rows(&line)["checked"].clone(),
            rows(&line)["unavailable"].clone()
        ),
        (json!(1), json!(1))
    );
}

#[tokio::test]
async fn unprovable_rows_are_never_equal() {
    let t = NodeTx::exec(0, H, CODE);
    // A coinbase row only: nothing compared.
    let mut cb = account_row(&t);
    cb["requestKey"] = json!("<coinbase>");
    let (o, line) = check(node_with(&[&t]), ACCOUNT, json!([cb]), None).await;
    assert_eq!(o.class, "node-unprovable");
    assert_eq!(rows(&line)["unchecked"], json!(1));
    // Empty answer: nothing compared.
    let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([]), None).await;
    assert_eq!(o.class, "node-unprovable");
}

#[tokio::test]
async fn node_unreachable_or_budget_spent_is_not_compared() {
    let t = NodeTx::exec(0, H, CODE);
    let mut node = node_with(&[&t]);
    node.poll_fail = true;
    let (o, line) = check(node, ACCOUNT, json!([account_row(&t)]), None).await;
    assert_eq!(o.class, "node-unreachable");
    assert_eq!(rows(&line)["unavailable"], json!(1));
    // The run's budget spent: not compared either, and counted apart from failed reads.
    let (o, line) = check(node_with(&[&t]), ACCOUNT, json!([account_row(&t)]), Some(0)).await;
    assert_eq!(o.class, "node-unprovable");
    assert_eq!(
        (
            rows(&line)["budget"].as_u64(),
            rows(&line)["unavailable"].as_u64()
        ),
        (Some(1), Some(0))
    );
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
    assert_eq!(o.class, "node-diff");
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
        assert_eq!(o.class, "node-diff", "{k}={v}");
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
        assert_eq!(o.class, "node-diff", "{k}={v}");
    }
    // A continuation's history is not provable: unchecked, unless its block is wrong.
    let c = NodeTx::cont(0, H);
    let (o, _) = check(node_with(&[&c]), path, json!([c.v1_row()]), None).await;
    assert_eq!(o.class, "node-unprovable");
    let mut r = c.v1_row();
    r["height"] = json!(H - 1);
    let (o, _) = check(node_with(&[&c]), path, json!([r]), None).await;
    assert_eq!(o.class, "node-diff");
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
        assert_eq!(o.class, "node-diff", "{path}");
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
    assert_eq!(o.class, "node-diff");
    // A selection this check cannot read (an unknown parameter, `chain`, which stock's
    // search does not read): the row is proven, its selection is not, so nothing is checked.
    for path in [
        "/txs/search?pactid=x",
        "/txs/search?search=coin.transfer&chain=7",
    ] {
        let (o, line) = check(node_with(&[&t]), path, json!([t.search_row()]), None).await;
        assert_eq!(o.class, "node-unprovable", "{path}");
        let st = rows(&line);
        assert_eq!(
            (st["checked"].as_u64(), st["unchecked"].as_u64()),
            (Some(0), Some(1)),
            "{path}"
        );
        assert_eq!(st["selection_unchecked"], json!(1), "{path}");
    }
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
    // At the default item cap the window does not fit after the rows: skipped, visibly.
    let (o, line) = check(node, "/txs/recent", json!(all.clone()), None).await;
    assert_eq!(o.class, "match", "{line}");
    assert_eq!(rows(&line)["window"], json!("cap"));
    let (node, _) = recent_node(None);
    let (o, line) = check_with(node, "/txs/recent", json!(all), None, BIG).await;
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
    let (o, line) = check_with(node, "/txs/recent", json!(some), None, BIG).await;
    assert_eq!(o.class, "node-diff");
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
    let (o, line) = check_with(node, "/txs/recent", json!(some), None, BIG).await;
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

/// H1: a row the node proves true but the query provably does not select is a mismatch,
/// never a match. Each case was a `match` (checked 1, selection unchecked 1) before.
#[tokio::test]
async fn rows_the_query_does_not_select_are_mismatches() {
    let t = NodeTx::exec(0, H, CODE);
    let below = format!("/txs/account/k:5fd26d23?token=coin&minheight={}", H + 1);
    for path in [
        "/txs/account/k:5fd26d23?token=coin&chain=7",
        below.as_str(),
        "/txs/account/k:5fd26d23?token=free.other",
        "/txs/account/k:5fd26d23?token=coin&maxheight=7006545",
    ] {
        let (o, line) = check(node_with(&[&t]), path, json!([account_row(&t)]), None).await;
        assert_eq!(o.class, "node-diff", "{path}: {line}");
        assert_eq!(rows(&line)["mismatched"], json!(1), "{path}");
    }
    // The token defaults to coin.
    let mut r = account_row(&t);
    r["token"] = json!("free.other");
    let (o, _) = check(
        node_with(&[&t]),
        "/txs/account/k:5fd26d23",
        json!([r]),
        None,
    )
    .await;
    assert_eq!(o.class, "node-diff");
    for path in [
        "/txs/events?name=WITHDRAW",
        "/txs/events?modulename=free.other",
        "/txs/events?name=TRANSFER&minheight=7006547",
    ] {
        let (o, line) = check(node_with(&[&t]), path, json!([event_row(&t)]), None).await;
        assert_eq!(o.class, "node-diff", "{path}: {line}");
        assert_eq!(rows(&line)["mismatched"], json!(1), "{path}");
    }
    // Selected: a match.
    for path in [
        "/txs/account/k:5fd26d23?token=coin&chain=0",
        "/txs/events?chain=0&name=TRANSFER&modulename=coin",
        // `/txs/events` ignores `chain`, `requestkey` and `blockhash`: they select every row.
        "/txs/events?chain=7&name=TRANSFER",
        "/txs/events?requestkey=other",
        "/txs/events?blockhash=other&name=TRANSFER",
    ] {
        let body = if path.starts_with("/txs/events") {
            json!([event_row(&t)])
        } else {
            json!([account_row(&t)])
        };
        let (o, line) = check(node_with(&[&t]), path, body, None).await;
        assert_eq!(o.class, "match", "{path}: {line}");
    }
}

/// H1: a filter this check cannot read leaves the row unproven (not compared), never a
/// match and never a mismatch.
#[tokio::test]
async fn rows_whose_selection_cannot_be_told_are_not_compared() {
    let t = NodeTx::exec(0, H, CODE);
    for (path, ev) in [
        ("/txs/events?param=nothere", true),
        ("/txs/events?name=TRANS%25FER", true),
        ("/txs/events?name=coin+TRANSFER", true),
        ("/txs/events?unknown=1", true),
        ("/txs/events?chain=0&chain=7", true),
        ("/txs/account/k:5fd26d23?token=coin&unknown=1", false),
    ] {
        let body = if ev {
            json!([event_row(&t)])
        } else {
            json!([account_row(&t)])
        };
        let (o, line) = check(node_with(&[&t]), path, body, None).await;
        assert_eq!(o.class, "node-unprovable", "{path}: {line}");
        let st = rows(&line);
        assert_eq!(
            (st["checked"].as_u64(), st["selection_unchecked"].as_u64()),
            (Some(0), Some(1)),
            "{path}"
        );
    }
}

/// M2: an account or event row that breaks ours' contract is a mismatch, as search and
/// recent rows already are.
#[tokio::test]
async fn rows_breaking_ours_contract_are_mismatches() {
    let t = NodeTx::exec(0, H, CODE);
    let path = "/txs/events?name=TRANSFER";
    for (k, v) in [
        ("blockHash", Value::Null),
        ("idx", Value::Null),
        ("extra", json!(1)),
    ] {
        let mut r = account_row(&t);
        r[k] = v.clone();
        let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([r]), None).await;
        assert_eq!(o.class, "node-diff", "account {k}={v}");
        let mut r = event_row(&t);
        r[k] = v.clone();
        let (o, _) = check(node_with(&[&t]), path, json!([r]), None).await;
        assert_eq!(o.class, "node-diff", "event {k}={v}");
    }
    for k in ["idx", "blockHash", "height", "chain"] {
        let mut r = account_row(&t);
        r.as_object_mut().unwrap().remove(k);
        let (o, _) = check(node_with(&[&t]), ACCOUNT, json!([r]), None).await;
        assert_eq!(o.class, "node-diff", "account without {k}");
    }
    // An event row without moduleHash (the referee's shared rule needs it on both sides).
    let mut r = event_row(&t);
    r.as_object_mut().unwrap().remove("moduleHash");
    let (o, _) = check(node_with(&[&t]), path, json!([r]), None).await;
    assert_eq!(o.class, "node-diff");
}

/// M1: the item cap is configurable, rows are sampled to fit it, and the run's budget comes
/// from the config (3,000 by default).
#[tokio::test]
async fn item_cap_and_run_budget_come_from_the_config() {
    let t = NodeTx::exec(0, H, CODE);
    let many: Vec<Value> = (0..30).map(|_| t.search_row()).collect();
    let (o, line) = check(
        node_with(&[&t]),
        "/txs/search?search=coin.transfer",
        json!(many),
        None,
    )
    .await;
    assert_eq!(o.class, "match", "{line}");
    // 60 reads, 3 a row at most, one of slack: 19 rows.
    assert_eq!(rows(&line)["sampled"], json!(19));
    let (o, line) = check_with(
        node_with(&[&t]),
        "/txs/search?search=coin.transfer",
        json!([t.search_row()]),
        None,
        "node_rows_item_reads = 2",
    )
    .await;
    assert_eq!(o.class, "node-unprovable", "{line}");
    assert_eq!(rows(&line)["sampled"], json!(0));
    let (o, line) = check_with(
        node_with(&[&t]),
        ACCOUNT,
        json!([account_row(&t)]),
        None,
        "node_rows_reads_per_hour = 0",
    )
    .await;
    assert_eq!(o.class, "node-unprovable", "{line}");
    assert_eq!(rows(&line)["budget"], json!(1));
    let cfg: CompareConfig =
        toml::from_str("network = \"mainnet01\"\n[node]\nurl = \"http://127.0.0.1:1\"\n").unwrap();
    assert_eq!(
        (cfg.node_rows_reads_per_hour, cfg.node_rows_item_reads),
        (3_000, 60)
    );
}

/// L2: ours not answering 2xx is not compared, and its status is in the stats.
#[tokio::test]
async fn ours_not_2xx_is_counted() {
    let t = NodeTx::exec(0, H, CODE);
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node_with(&[&t])).await;
    let app = Router::new().fallback(|| async { (axum::http::StatusCode::BAD_REQUEST, "no") });
    let au = serve(app).await.trim_end_matches('/').to_string();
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
    let req = Request::new(
        ACCOUNT.into(),
        Origin::Replay,
        super::super::poll_oracle(ACCOUNT),
    );
    let o = ctx.process_tagged(&req).await;
    let line = super::super::batch_line("i", None, &o);
    let node: Vec<&Value> = line["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x.get("rows").is_some())
        .collect();
    let n = node
        .first()
        .unwrap_or_else(|| panic!("no node rows outcome: {line}"));
    assert_eq!(n["class"], json!("node-unprovable"), "{line}");
    assert_eq!(n["rows"]["ours_status"], json!(400), "{line}");
}

/// The live run refills the REST rows budget each period, and only it: the GraphQL
/// `node_budget` stays unbounded (N1).
#[tokio::test]
async fn the_live_run_refills_the_rows_budget() {
    let t = NodeTx::exec(0, H, CODE);
    let nu = node_server(node_with(&[&t])).await;
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path();
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        "network = \"mainnet01\"\nallowlist = {allow:?}\nout_dir = {out:?}\nnode_rows_reads_per_hour = 7\n[node]\nurl = \"{nu}\"\n"
    ))
    .unwrap();
    let ctx = std::sync::Arc::new(Ctx::new(cfg).await.unwrap());
    let ord = std::sync::atomic::Ordering::Relaxed;
    assert_eq!(ctx.rows_budget.load(ord), 7);
    assert_eq!(ctx.gql.node_budget.load(ord), usize::MAX);
    ctx.rows_budget.store(0, ord);
    ctx.search_cap_pages.store(0, ord);
    let h = tokio::spawn(crate::run::refill_rows_budget(
        ctx.clone(),
        std::time::Duration::from_millis(50),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    h.abort();
    assert_eq!(ctx.rows_budget.load(ord), 7);
    assert_eq!(
        ctx.search_cap_pages.load(ord),
        crate::run::search_cap::RUN_PAGES
    );
    assert_eq!(ctx.gql.node_budget.load(ord), usize::MAX);
}

/// N1: a spent REST rows budget leaves the GraphQL window referee as it was before the row
/// checks: its reads draw on the unbounded `node_budget` (the per-compare cap only), so a
/// window difference it explains stays explained.
#[tokio::test]
async fn the_window_referee_is_unaffected_by_a_spent_rows_budget() {
    use crate::graphql_window::{Reads, SINGLE_BLOCK_PATH};
    let ord = std::sync::atomic::Ordering::Relaxed;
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
    assert_eq!(ctx.gql.node_budget.load(ord), usize::MAX, "no run-wide cap");
    // The row checks spent their budget: a row read is refused, a referee read is not.
    ctx.rows_budget.store(0, ord);
    let mut rows_st = Reads::default();
    rows_st.rows = true;
    let w = ctx.h7_take(&mut rows_st).unwrap_err();
    assert!(crate::run::node_rows::is_budget(&w), "{w}");
    let vars = h7_vars(&[("blockHash", json!("BLK612")), ("first", json!(200))]);
    let ours: Vec<String> = rks[..200].to_vec();
    let oracle: Vec<String> = rks[33..].iter().rev().cloned().collect();
    let (d, note, ..) = d3_n_run(&ctx, &vars, &ours, &oracle).await;
    assert!(
        d.iter().any(|e| e.path == SINGLE_BLOCK_PATH),
        "{d:?} {note:?}"
    );
    assert!(only_hits(&d) && note.is_none(), "{d:?} {note:?}");
    assert_eq!(ctx.rows_budget.load(ord), 0, "the referee took no row read");
}

/// L-b: a 5xx from ours on a node rows route is ours' error (`a-error`, an ours-error FAIL in
/// the hourly check), never a not-compared node rows class.
#[tokio::test]
async fn ours_5xx_on_the_node_pair_is_an_ours_error() {
    let t = NodeTx::exec(0, H, CODE);
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node_with(&[&t])).await;
    let app =
        Router::new().fallback(|| async { (axum::http::StatusCode::SERVICE_UNAVAILABLE, "down") });
    let au = serve(app).await.trim_end_matches('/').to_string();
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
    let req = Request::new(
        ACCOUNT.into(),
        Origin::Replay,
        super::super::poll_oracle(ACCOUNT),
    );
    let o = ctx.process_tagged(&req).await;
    let line = super::super::batch_line("i", None, &o);
    let outs = line["outcomes"].as_array().unwrap();
    assert_eq!(outs.len(), 1, "{line}");
    assert_eq!(outs[0]["class"], json!("a-error"), "{line}");
    assert!(outs[0].get("rows").is_none(), "no row check ran: {line}");
}

/// L-c: an item with some rows checked and the rest refused by the budget is not compared
/// (`node-unprovable`), never `match`.
#[tokio::test]
async fn rows_checked_and_rows_refused_by_the_budget_is_not_a_match() {
    let (t0, t1) = (NodeTx::exec(0, H, CODE), NodeTx::exec(1, H, CODE));
    // One /poll read per chain: chain 0's read is the last one the budget allows.
    let (o, line) = check(
        node_with(&[&t0, &t1]),
        ACCOUNT,
        json!([account_row(&t0), account_row(&t1)]),
        Some(1),
    )
    .await;
    let st = rows(&line);
    assert_eq!(
        (st["checked"].as_u64(), st["budget"].as_u64()),
        (Some(1), Some(1)),
        "{line}"
    );
    assert_eq!(o.class, "node-unprovable", "{line}");
}

// ---------------------------------------------------------------------------------------------
// The compat/node pair of `/txs/tx`: result and events from the bound payload output (PR #124
// fix round 1, M2/M3/L1)

fn tx_path(t: &NodeTx) -> String {
    format!("/txs/tx?requestkey={}", t.rk)
}

/// The payload output of `t`'s one tx edited by `f`, every hash kept: the header no longer
/// commits to it.
fn tamper_output(t: &mut NodeTx, f: impl FnOnce(&mut Value)) {
    use kdx_types::hash::{b64url_decode, b64url_encode};
    let p = t.payload_mut();
    let enc = p["transactions"][0][1].as_str().unwrap().to_string();
    let mut out: Value = serde_json::from_slice(&b64url_decode(&enc).unwrap()).unwrap();
    f(&mut out);
    p["transactions"][0][1] = json!(b64url_encode(out.to_string().as_bytes()));
}

/// The failure an older tx committed, and `/poll`'s cut-down rendering of it.
fn full_failure() -> Value {
    json!({"status": "failure", "error": {"message": "boom", "type": "TxFailure",
        "callStack": ["(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)"], "info": "coin:12:4"}})
}

fn cut_failure() -> Value {
    json!({"status": "failure", "error": {"message": "boom", "type": "TxFailure",
        "callStack": [], "info": "<toplevel>:0"}})
}

/// An older failed tx: its payload output holds the full failure, its `/poll` entry the cut
/// one. Ours' row is the payload's.
fn older_failed() -> (NodeTx, NodeMock, Value) {
    let t = NodeTx::exec_with(0, H, CODE, |o| {
        o["result"] = full_failure();
        o["txId"] = Value::Null;
    });
    let mut node = node_with(&[&t]);
    node.polls.get_mut(&t.rk).unwrap().1["result"] = cut_failure();
    let mut row = t.v1_row();
    row["success"] = json!(false);
    row["result"] = full_failure()["error"].clone();
    row["txid"] = Value::Null;
    (t, node, row)
}

/// A guard result as the payload commits it, and `/poll`'s rendering without `refInfo`.
fn full_guard() -> Value {
    json!({"status": "success", "data": {"fun": "ns.m.g", "args": [{"refName":
        {"name": "tok", "namespace": "ns"}, "refInfo": {"refSpec": ["fungible-v2"]}}]}})
}

fn cut_guard() -> Value {
    json!({"status": "success", "data": {"fun": "ns.m.g", "args": [{"refName":
        {"name": "tok", "namespace": "ns"}}]}})
}

/// M2: on the compat/node pair the result is the Merkle-bound payload output's, never
/// `/poll`'s cut-down rendering of an older tx. Ours equal to the payload: a match (RED with
/// `from_poll` taking `result` from `/poll`: a diff for the guard, the visible
/// `failed-tx-callstack`/`failed-tx-error-info` hits for the failure). Ours equal to `/poll`'s
/// cut-down guard: a diff. Ours equal to the cut-down failure: a diff with no allowlist id
/// (N1: those entries are `not_on_bound_node`; RED, allowlisted, without the flag).
#[tokio::test]
async fn tx_pair_result_is_the_payload_outputs_not_polls() {
    let t = NodeTx::exec(0, H, CODE);
    let (o, _) = check(node_with(&[&t]), &tx_path(&t), t.v1_row(), None).await;
    assert_eq!(o.class, "match", "control: {:?}", o.record);
    let (t, node, row) = older_failed();
    let (o, _) = check(node, &tx_path(&t), row.clone(), None).await;
    assert_eq!(o.class, "match", "ours = payload failure: {:?}", o.record);
    let (t, node, mut row) = older_failed();
    row["result"] = cut_failure()["error"].clone();
    let (o, _) = check(node, &tx_path(&t), row, None).await;
    assert_eq!(o.class, "diff", "ours = /poll's cut-down failure");
    assert!(o.allowlist_ids.is_empty(), "{:?}", o.allowlist_ids);
    let guard = || {
        let t = NodeTx::exec_with(0, H, CODE, |o| o["result"] = full_guard());
        let mut node = node_with(&[&t]);
        node.polls.get_mut(&t.rk).unwrap().1["result"] = cut_guard();
        (t, node)
    };
    let (t, node) = guard();
    let mut row = t.v1_row();
    row["result"] = full_guard()["data"].clone();
    let (o, _) = check(node, &tx_path(&t), row.clone(), None).await;
    assert_eq!(o.class, "match", "ours = payload guard: {:?}", o.record);
    let (_, node) = guard();
    row["result"] = cut_guard()["data"].clone();
    let (o, _) = check(node, &tx_path(&t), row, None).await;
    assert_eq!(o.class, "diff", "ours = /poll's cut-down guard");
}

/// M2 + L1: a payload output the header does not commit to is not read; the result is then
/// `/poll`'s, and a result difference it alone can make is `node-unprovable` (never a match,
/// never a diff). The tampered output equal to ours: RED (match) with `payload_tx` back to
/// `decode_checked` alone. A difference outside the result, or in the status, stays a diff.
#[tokio::test]
async fn tx_pair_unbound_payload_leaves_poll_result_differences_unprovable() {
    let (_, _, row) = older_failed();
    let built = |t: &NodeTx| {
        let mut node = node_with(&[t]);
        node.polls.get_mut(&t.rk).unwrap().1["result"] = cut_failure();
        node
    };
    // The committed output is the cut one here, so the tampered (full) output differs.
    let mut t2 = NodeTx::exec_with(0, H, CODE, |o| {
        o["result"] = cut_failure();
        o["txId"] = Value::Null;
    });
    tamper_output(&mut t2, |o| o["result"] = full_failure());
    let (o, _) = check(built(&t2), &tx_path(&t2), row.clone(), None).await;
    assert_eq!(o.class, "node-unprovable", "{:?}", o.record);
    let paths: Vec<String> = o
        .record
        .as_ref()
        .unwrap()
        .diff
        .iter()
        .map(|e| e.path.clone())
        .collect();
    assert!(paths.iter().all(|p| p.starts_with("/result/")), "{paths:?}");
    // A wrong gas besides: a diff.
    let mut bad = row.clone();
    bad["gas"] = json!(6);
    let (o, _) = check(built(&t2), &tx_path(&t2), bad, None).await;
    assert_eq!(o.class, "diff");
    // Ours says success where the node says failure: a diff.
    let mut bad = t2.v1_row();
    bad["txid"] = Value::Null;
    let (o, _) = check(built(&t2), &tx_path(&t2), bad, None).await;
    assert_eq!(o.class, "diff");
}

/// A module reference as an event param: `/poll` sorts its `refSpec`.
fn modref(spec: [&str; 2]) -> Value {
    json!({"refSpec": [{"name": spec[0], "namespace": null}, {"name": spec[1], "namespace": null}],
        "refName": {"name": "tok", "namespace": "ns"}})
}

const COMMITTED: [&str; 2] = ["fungible-xchain-v1", "fungible-v2"];
const SORTED: [&str; 2] = ["fungible-v2", "fungible-xchain-v1"];

/// A tx whose TRANSFER carries a modref committed in `COMMITTED` order; `/poll` serves it
/// in `SORTED` order.
fn modref_tx() -> (NodeTx, NodeMock) {
    let t = NodeTx::exec_with(0, H, CODE, |o| {
        o["events"][0]["params"] = json!([ACCT, "k:z", modref(COMMITTED)]);
    });
    let mut node = node_with(&[&t]);
    node.polls.get_mut(&t.rk).unwrap().1["events"][0]["params"] =
        json!([ACCT, "k:z", modref(SORTED)]);
    (t, node)
}

fn modref_row(t: &NodeTx, spec: [&str; 2]) -> Value {
    let mut row = t.v1_row();
    row["events"] = json!([{"name": "coin.TRANSFER", "params": [ACCT, "k:z", modref(spec)]}]);
    row
}

/// M2 (the `from_poll` events source) and M3 (the exact compare): ours' events equal to the
/// payload's, `/poll` sorting the `refSpec`: a match (RED, diff, with `from_poll` taking the
/// events from `/poll`). Ours serving the `refSpec` in another order than the payload's, on
/// `/txs/tx` and on `/txs/txs`: a diff (RED, match, with the pair comparing the `refSpec` as
/// a set). Another interface: a diff.
#[tokio::test]
async fn tx_pair_compares_events_exactly_against_the_payload() {
    let (t, node) = modref_tx();
    let (o, _) = check(node, &tx_path(&t), modref_row(&t, COMMITTED), None).await;
    assert_eq!(o.class, "match", "ours = payload: {:?}", o.record);
    let (t, node) = modref_tx();
    let (o, _) = check(node, &tx_path(&t), modref_row(&t, SORTED), None).await;
    assert_eq!(o.class, "diff", "ours = /poll's order");
    let txs = format!("/txs/txs?requestkey={}", t.rk);
    let (_, node) = modref_tx();
    let (o, _) = check(node, &txs, json!([modref_row(&t, COMMITTED)]), None).await;
    assert_eq!(o.class, "match", "/txs/txs ours = payload: {:?}", o.record);
    let (_, node) = modref_tx();
    let (o, _) = check(node, &txs, json!([modref_row(&t, SORTED)]), None).await;
    assert_eq!(o.class, "diff", "/txs/txs ours = /poll's order");
    let (_, node) = modref_tx();
    let (o, _) = check(
        node,
        &tx_path(&t),
        modref_row(&t, ["fungible-v2", "other"]),
        None,
    )
    .await;
    assert_eq!(o.class, "diff", "another interface");
}

/// M3 without a bound payload: the events are `/poll`'s, whose `refSpec` order is not the
/// node's: an order-only difference is `node-unprovable`, never a match.
#[tokio::test]
async fn tx_pair_refspec_order_on_poll_alone_is_unprovable() {
    let (mut t, _) = modref_tx();
    tamper_output(&mut t, |o| o["logs"] = json!("L2"));
    let mut node = node_with(&[&t]);
    node.polls.get_mut(&t.rk).unwrap().1["events"][0]["params"] =
        json!([ACCT, "k:z", modref(SORTED)]);
    let (o, _) = check(node, &tx_path(&t), modref_row(&t, COMMITTED), None).await;
    assert_eq!(o.class, "node-unprovable", "{:?}", o.record);
}

/// N2: without a bound payload only the differences `/poll`'s cut-down rendering makes on its
/// own (`callStack`, `info`, a missing `refInfo`) are `node-unprovable`; another difference
/// under `/result` (a data value) stays a diff (RED, node-unprovable, with every `/result/`
/// difference moved).
#[tokio::test]
async fn tx_pair_unbound_payload_keeps_other_result_differences_as_diffs() {
    // The header commits to the guard as `/poll` renders it; the tampered output is not read.
    let unbound = || {
        let mut t = NodeTx::exec_with(0, H, CODE, |o| o["result"] = cut_guard());
        tamper_output(&mut t, |o| o["result"] = full_guard());
        let node = node_with(&[&t]);
        (t, node)
    };
    let (t, node) = unbound();
    let mut row = t.v1_row();
    row["result"] = full_guard()["data"].clone();
    let (o, _) = check(node, &tx_path(&t), row.clone(), None).await;
    assert_eq!(
        o.class, "node-unprovable",
        "missing refInfo: {:?}",
        o.record
    );
    let (_, node) = unbound();
    let mut bad = row.clone();
    bad["result"]["fun"] = json!("ns.m.other");
    let (o, _) = check(node, &tx_path(&t), bad, None).await;
    assert_eq!(o.class, "diff", "a data value: {:?}", o.record);
}

/// A defpact continuation whose yield holds a module reference in `spec` order.
fn cont_value(spec: [&str; 2]) -> Value {
    json!({"pactId": "P", "step": 0, "stepCount": 2, "executed": null, "stepHasRollback": false,
        "continuation": {"def": "ns.m.p", "args": [modref(spec)]},
        "yield": {"data": {"r": modref(spec)}, "provenance": null, "source": "0"}})
}

/// A tx whose payload output commits the continuation in `COMMITTED` order; `/poll` serves
/// it in `SORTED` order.
fn cont_tx() -> (NodeTx, NodeMock) {
    let t = NodeTx::exec_with(0, H, CODE, |o| o["continuation"] = cont_value(COMMITTED));
    let mut node = node_with(&[&t]);
    node.polls.get_mut(&t.rk).unwrap().1["continuation"] = cont_value(SORTED);
    (t, node)
}

/// N3: on the compat/node pair the continuation is the bound payload output's and compared
/// exactly. Ours equal to the payload, `/poll` sorting the `refSpec`: a match (RED, diff,
/// with `from_poll` taking the continuation from `/poll`). Ours in another `refSpec` order
/// than the payload's: a diff (RED, match, without `/continuation` in the exact re-check).
#[tokio::test]
async fn tx_pair_compares_the_continuation_exactly_against_the_payload() {
    let (t, node) = cont_tx();
    let mut row = t.v1_row();
    row["continuation"] = cont_value(COMMITTED);
    let (o, _) = check(node, &tx_path(&t), row.clone(), None).await;
    assert_eq!(o.class, "match", "ours = payload: {:?}", o.record);
    let (_, node) = cont_tx();
    row["continuation"] = cont_value(SORTED);
    let (o, _) = check(node, &tx_path(&t), row, None).await;
    assert_eq!(o.class, "diff", "ours = /poll's order: {:?}", o.record);
    let paths: Vec<_> = o
        .record
        .unwrap()
        .diff
        .iter()
        .map(|e| e.path.clone())
        .collect();
    assert_eq!(paths, ["/continuation"]);
    // A stock A (chainweb-data) against the node keeps the set rule: its order is a
    // stock-compat matter.
    let (t, node) = cont_tx();
    let mut row = t.v1_row();
    row["continuation"] = cont_value(SORTED);
    let (o, _) = check_kind(node, &tx_path(&t), row, None, "", "chainweb_data").await;
    assert_eq!(o.class, "match", "stock keeps the set rule: {:?}", o.record);
}

/// The `replay-batch` outcomes of `path` on `pair` when ours (`a`, and the peer `b` when the
/// pair names it) answers every request `status` with `body`.
async fn ours_answering(status: u16, body: &'static str, pair: &str, path: &str) -> Value {
    let t = NodeTx::exec(0, H, CODE);
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node_with(&[&t])).await;
    let code = axum::http::StatusCode::from_u16(status).unwrap();
    let app = Router::new().fallback(move || async move { (code, body) });
    let au = serve(app).await.trim_end_matches('/').to_string();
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
url = "{au}"
kind = "kda_indexer_compat"
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let req = Request::new(path.into(), Origin::Replay, super::super::poll_oracle(path));
    let o = ctx.process_tagged(&req).await;
    let line = super::super::batch_line("i", None, &o);
    let outs = line["outcomes"].as_array().unwrap();
    assert_eq!(outs.len(), 1, "{line}");
    outs[0].clone()
}

/// Ours answers a compat request whose `limit` is a negative integer `500 Something went
/// wrong`, exactly as stock chainweb-data does (its Postgres rejects `LIMIT -1`): expected,
/// allowlisted as `stock-negative-limit-500`, never ours-error. Seen live in the hourly
/// replay (2026-12-17 hour 17Z) on `/txs/account`, `/txs/events` and `/txs/search`.
#[tokio::test]
async fn stock_identical_500_on_a_negative_limit_is_allowlisted() {
    let cases = [
        ("node", "/txs/account/k:5fd26d23?token=coin&limit=-1"),
        ("b", "/txs/account/k:5fd26d23?token=coin&limit=-1"),
        ("b", "/txs/events?search=coin.TRANSFER&limit=-1"),
        ("b", "/txs/search?search=k:5fd26d23&limit=-5&offset=0"),
        ("b", "/txs/search?pactid=abc&limit=-1"),
    ];
    for (pair, path) in cases {
        let o = ours_answering(500, "Something went wrong", pair, path).await;
        assert_eq!(o["class"], json!("allowlisted"), "{pair} {path}: {o}");
        assert_eq!(
            o["allowlist"],
            json!(["stock-negative-limit-500"]),
            "{pair} {path}: {o}"
        );
    }
}

/// Only that exact case is expected: another body, another 5xx, a limit that is not a
/// negative integer, or a route that is not a compat list route stays ours' error.
#[tokio::test]
async fn other_500s_stay_ours_error() {
    let cases = [
        (500, "boom", "/txs/account/k:5fd26d23?token=coin&limit=-1"),
        (
            500,
            "Something went wrong.",
            "/txs/events?search=x&limit=-1",
        ),
        (500, "something went wrong", "/txs/events?search=x&limit=-1"),
        (503, "Something went wrong", "/txs/events?search=x&limit=-1"),
        (502, "Something went wrong", "/txs/events?search=x&limit=-1"),
        (500, "Something went wrong", "/txs/events?search=x&limit=10"),
        (500, "Something went wrong", "/txs/events?search=x&limit=0"),
        (500, "Something went wrong", "/txs/events?search=x&limit=-0"),
        (
            500,
            "Something went wrong",
            "/txs/events?search=x&limit=-1.5",
        ),
        (500, "Something went wrong", "/txs/events?search=x&limit=-x"),
        (500, "Something went wrong", "/txs/events?search=x"),
        (
            500,
            "Something went wrong",
            "/txs/events?search=x&nolimit=-1",
        ),
        (
            500,
            "Something went wrong",
            "/txs/events?search=x&limit=-1&limit=-2",
        ),
        (500, "Something went wrong", "/txs/recent?limit=-1"),
        (
            500,
            "Something went wrong",
            "/txs/txs?requestkey=abc&limit=-1",
        ),
        (500, "Something went wrong", "/stats?limit=-1"),
    ];
    for (status, body, path) in cases {
        let o = ours_answering(status, body, "b", path).await;
        assert_eq!(
            o["class"],
            json!("a-error"),
            "{status} {body:?} {path}: {o}"
        );
        assert!(o["allowlist"].as_array().unwrap().is_empty(), "{path}: {o}");
    }
}
