//! Ours' refusal of a document over stock's complexity limit (HTTP 500, stock's code and
//! message): the allowlisted hit `graphql-stock-complexity-refusal` only when the checker's own
//! cost of the document is above the limit and the other side does not contradict it.

use super::replica_gql::{stock_ctx, Side};
use super::*;
use crate::graphql::{replay_one_tagged, STOCK_COMPLEXITY_PATH};
use crate::run::Outcome;

const ID: &str = "graphql-stock-complexity-refusal";
const MESSAGE: &str = "[ERROR][GRAPHQL][VALID_RANGE] Sorry, too complicated query! Exceeded the maximum allowed complexity.";
const TRANSFERS: &str =
    "query T($blockHash: String, $n: Int) { transfers(blockHash: $blockHash, first: $n) \
    { edges { node { amount } } } }";

const PEER: &str = r#"[["a", "peer"]]"#;
const STOCK: &str = r#"[["a", "stock"]]"#;
const NODE: &str = r#"[["a", "node"]]"#;

fn error(message: &str) -> Value {
    json!({"message": message, "code": "INTERNAL_SERVER_ERROR",
        "extensions": {"limit": "complexity"}})
}

/// Stock's refusal as ours words it.
fn refusal() -> Value {
    json!({"__status": 500, "errors": [error(MESSAGE)]})
}

fn rows() -> Value {
    json!({"data": {"transfers": {"edges": []}}})
}

fn side(v: Value) -> Side {
    Side::new(&[100], move |_| Some(v.clone()))
}

/// A side that answers its tip and 503s everything else, with no JSON body.
fn down() -> Side {
    Side::new(&[100], |_| None)
}

/// `query` replayed on `pairs`; `a` is ours, `b` answers as the peer and as stock.
async fn run(pairs: &str, a: Side, b: Side, query: &str, vars: Value) -> Outcome {
    let dir = tempfile::tempdir().unwrap();
    let ctx = stock_ctx(a, b.clone(), b, pairs, dir.path()).await;
    let vars = vars.as_object().unwrap().clone();
    let (skip, mut out) = replay_one_tagged(&ctx, query, None, vars).await;
    assert_eq!(skip, None);
    assert_eq!(out.len(), 1, "{out:?}");
    out.remove(0).1
}

async fn transfers(pairs: &str, a: Value, b: Value, n: u64) -> Outcome {
    let vars = json!({"blockHash": "A".repeat(43), "n": n});
    run(pairs, side(a), side(b), TRANSFERS, vars).await
}

fn assert_accepted(o: &Outcome) {
    assert_eq!(o.class, "allowlisted", "{o:?}");
    assert_eq!(o.allowlist_ids, [ID]);
    let r = o.record.as_ref().expect("the hit is on record");
    let paths: Vec<&str> = r.diff.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(paths, [STOCK_COMPLEXITY_PATH]);
    assert!(r.note.as_deref().unwrap_or_default().contains("5000"));
}

#[tokio::test]
async fn the_same_refusal_over_the_limit_is_accepted_on_the_replica_pair() {
    assert_accepted(&transfers(PEER, refusal(), refusal(), 5000).await);
}

/// The variables decide: the same document and refusal at `first: 10` (or right at the limit)
/// is ours refusing a cheap query.
#[tokio::test]
async fn a_refusal_of_a_cheap_document_fails_on_every_pair() {
    for pairs in [PEER, STOCK] {
        for n in [10, 4000] {
            let o = transfers(pairs, refusal(), refusal(), n).await;
            assert_eq!(o.class, "a-error", "{pairs} {n}: {o:?}");
        }
    }
}

/// The peer serving the document, refusing it otherwise, or not answering: ours' refusal has no
/// second witness.
#[tokio::test]
async fn a_peer_that_does_not_refuse_alike_fails() {
    let other = json!({"__status": 500, "errors": [error("internal error")]});
    let on_200 = json!({"errors": [error(MESSAGE)]});
    for b in [rows(), other, on_200] {
        let o = transfers(PEER, refusal(), b.clone(), 5000).await;
        assert_eq!(o.class, "a-error", "{b}: {o:?}");
    }
    let vars = json!({"blockHash": "A".repeat(43), "n": 5000});
    let o = run(PEER, side(refusal()), down(), TRANSFERS, vars).await;
    assert_eq!(o.class, "a-error", "{o:?}");
}

/// Anything but exactly the refusal stays ours' error, though the document is over the limit
/// and both sides answer the same.
#[tokio::test]
async fn any_other_server_error_stays_a_error() {
    let coded = |code: Value| json!({"__status": 500, "errors": [{"message": MESSAGE, "extensions": {"code": code}}]});
    for (why, a) in [
        (
            "another message",
            json!({"__status": 500, "errors": [error("internal error")]}),
        ),
        (
            "a longer message",
            json!({"__status": 500, "errors": [error(&format!("{MESSAGE} x"))]}),
        ),
        (
            "a second error",
            json!({"__status": 500, "errors": [error(MESSAGE), error("internal error")]}),
        ),
        (
            "the refusal twice",
            json!({"__status": 500, "errors": [error(MESSAGE), error(MESSAGE)]}),
        ),
        (
            "data beside it",
            json!({"__status": 500, "data": {"transfers": null}, "errors": [error(MESSAGE)]}),
        ),
        (
            "another status",
            json!({"__status": 503, "errors": [error(MESSAGE)]}),
        ),
        ("another code", coded(json!("TIMEOUT"))),
        ("no code", coded(Value::Null)),
        (
            "codes that disagree",
            json!({"__status": 500, "errors": [{"message": MESSAGE,
                "code": "INTERNAL_SERVER_ERROR", "extensions": {"code": "TIMEOUT"}}]}),
        ),
    ] {
        for pairs in [PEER, STOCK] {
            let o = transfers(pairs, a.clone(), a.clone(), 5000).await;
            assert_eq!(o.class, "a-error", "{pairs} {why}: {o:?}");
        }
    }
    // `data: null` is the same refusal.
    let null = json!({"__status": 500, "data": null, "errors": [error(MESSAGE)]});
    assert_accepted(&transfers(PEER, null.clone(), null, 5000).await);
}

/// Aliased roots are priced together: 2,500 rows twice are 5,000.
#[tokio::test]
async fn aliased_roots_add_up() {
    let doc = |n: u32| {
        format!(
            "{{ x: transfers(accountName: \"k:x\", first: {n}) {{ edges {{ node {{ amount }} }} }} \
             y: transfers(accountName: \"k:y\", first: {n}) {{ edges {{ node {{ amount }} }} }} }}"
        )
    };
    let o = run(
        PEER,
        side(refusal()),
        side(refusal()),
        &doc(2500),
        json!({}),
    )
    .await;
    assert_accepted(&o);
    let o = run(
        PEER,
        side(refusal()),
        side(refusal()),
        &doc(2000),
        json!({}),
    )
    .await;
    assert_eq!(o.class, "a-error", "{o:?}");
}

/// The stock pair: stock's own answer decides where it gives one; stock down says nothing, and
/// the cost alone proves the refusal.
#[tokio::test]
async fn the_stock_pair_accepts_unless_stock_contradicts() {
    // Stock's own wording of the code: top level only.
    let stock = json!({"__status": 500,
        "errors": [{"message": MESSAGE, "code": "INTERNAL_SERVER_ERROR"}]});
    assert_accepted(&transfers(STOCK, refusal(), stock, 5000).await);
    let other = json!({"__status": 500, "errors": [error("internal error")]});
    for b in [rows(), other] {
        let o = transfers(STOCK, refusal(), b.clone(), 5000).await;
        assert_eq!(o.class, "a-error", "{b}: {o:?}");
    }
    let vars = json!({"blockHash": "A".repeat(43), "n": 5000});
    let o = run(STOCK, side(refusal()), down(), TRANSFERS, vars.clone()).await;
    assert_accepted(&o);
    let o = run(STOCK, down(), down(), TRANSFERS, vars).await;
    assert_eq!(o.class, "a-error", "ours down: {o:?}");
}

/// The Pact pair takes the same path; only a document with an expensive root beside the Pact
/// one can be over the limit there.
#[tokio::test]
async fn the_pact_pair_follows_the_same_rule() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = stock_ctx(
        side(refusal()),
        side(refusal()),
        side(refusal()),
        STOCK,
        dir.path(),
    )
    .await;
    let q = "query P($n: Int) { pactQuery(pactQuery: [{code: \"1\", chainId: \"0\"}]) { result } \
        transfers(first: $n) { edges { node { amount } } } }";
    let op = crate::graphql::parse_op("P", q, false).unwrap();
    // 1 for `pactQuery` beside the transfers page.
    for (n, want) in [(4000, "allowlisted"), (3999, "a-error")] {
        let vars = json!({ "n": n }).as_object().unwrap().clone();
        let o = ctx
            .gql_pact(&ctx.targets["a"], &ctx.targets["stock"], &op, &vars)
            .await;
        assert_eq!(o.class, want, "{n}: {o:?}");
    }
}

/// The node pair has no second server: the cost alone proves the refusal, and a cheap document
/// refused stays ours' error.
#[tokio::test]
async fn the_node_pair_accepts_by_the_cost_alone() {
    let q =
        "query B($blockHash: String, $n: Int) { transactions(blockHash: $blockHash, first: $n) \
        { edges { node { hash } } } }";
    let hash = "A".repeat(43);
    for (n, ok) in [(5000, true), (10, false)] {
        let o = run(
            NODE,
            side(refusal()),
            down(),
            q,
            json!({"blockHash": hash, "n": n}),
        )
        .await;
        if ok {
            assert_accepted(&o);
        } else {
            assert_eq!(o.class, "a-error", "{o:?}");
        }
    }
}
