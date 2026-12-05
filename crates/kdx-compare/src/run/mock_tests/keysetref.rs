//! A keyset-reference guard behind a `KeysetGuard` fragment (`run/keysetref_guard.rs`,
//! allowlist `graphql-keysetref-guard`). Names and keys are synthetic; the shape is the
//! 2026-12-05 hour 21 live case.

use super::*;
use crate::graphql::H6;
use crate::report::DiffEntry;

const ACCT: &str = "r:n_test.vault";
const KS: &str = "n_test.vault-ks";
const DOC: &str = "query { fungibleAccount(accountName: \"r:n_test.vault\") { chainAccounts { chainId balance guard { ... on KeysetGuard { keys predicate } } } } }";

fn answer(body: Value) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body,
        status: 200,
        raw: String::new(),
        ms: vec![0],
    }
}

fn body(guard: Value, balance: f64) -> Value {
    json!({"data": {"fungibleAccount": {"chainAccounts": [
        {"chainId": "0", "balance": balance, "guard": guard}
    ]}}})
}

fn ours() -> Value {
    body(
        json!({"keys": ["k1", "k2", "k3"], "predicate": "keys-any"}),
        5.0,
    )
}

fn stock() -> Value {
    body(json!({}), 5.0)
}

/// The node: the account's guard on chain 0 references `KS`, whose keys are `keys`.
fn node(keys: Value, pred: &str) -> NodeMock {
    let mut n = NodeMock::default();
    n.local.insert(
        (0, ACCT.into()),
        json!({"balance": 5.0, "guard": {"keysetref": {"ns": "n_test", "ksn": "vault-ks"}}}),
    );
    n.local
        .insert((0, KS.into()), json!({"keys": keys, "pred": pred}));
    n
}

async fn rules(
    node: NodeMock,
    doc: &str,
    a: Value,
    b: Value,
) -> (Vec<DiffEntry>, Vec<String>, Value) {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node).await;
    let au = ours_fn_server(|_| json!({})).await;
    let bu = ours_fn_server(|_| json!({})).await;
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(ops.join("QKS.graphql"), format!("# kdx: oracle\n{doc}\n")).unwrap();
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
        .await
        .unwrap();
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QKS").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let (mut a, mut b) = (answer(a), answer(b));
    let (d, _) = ctx
        .gql_rules(
            ta,
            H6::Live(tb),
            op,
            &serde_json::Map::new(),
            &mut a,
            &mut b,
            u64::MAX,
        )
        .await;
    let (un, _) =
        ctx.allow
            .classify_request(&crate::normalize::RouteKind::Other, "graphql:QKS", &[], &d);
    (d, un.into_iter().map(|e| e.path).collect(), a.body)
}

fn hit(d: &[DiffEntry]) -> bool {
    d.iter()
        .any(|e| e.path == super::super::keysetref_guard::KEYSETREF_GUARD_PATH)
}

/// The live shape: stock's guard `{}` under the fragment, ours' resolved keyset equal to the
/// node's describe-keyset of the reference (keys in another order): explained.
#[tokio::test]
async fn keysetref_live_shape_is_explained_on_the_node() {
    let (d, un, a) = rules(
        node(json!(["k3", "k1", "k2"]), "keys-any"),
        DOC,
        ours(),
        stock(),
    )
    .await;
    assert!(hit(&d), "{d:?}");
    assert!(un.is_empty(), "unexplained: {un:?} in {d:?}");
    assert_eq!(
        a["data"]["fungibleAccount"]["chainAccounts"][0]["guard"],
        json!({})
    );
}

/// Negative: the node's keyset has other keys (or another predicate): ours' guard stays a
/// difference.
#[tokio::test]
async fn keysetref_node_keys_or_pred_differ_stays_a_diff() {
    for (keys, pred) in [
        (json!(["k1", "k2", "k9"]), "keys-any"),
        (json!(["k1", "k2"]), "keys-any"),
        (json!(["k1", "k2", "k3"]), "keys-all"),
    ] {
        let (d, un, _) = rules(node(keys.clone(), pred), DOC, ours(), stock()).await;
        assert!(!hit(&d), "{keys} {pred}: {d:?}");
        assert!(
            un.iter().any(|p| p.contains("/guard")),
            "{keys} {pred}: {un:?}"
        );
    }
}

/// Negative: stock's guard is a `KeysetGuard` (non-empty) with other keys: never touched.
#[tokio::test]
async fn keysetref_stock_keyset_guard_differing_stays_a_diff() {
    let b = body(json!({"keys": ["k1"], "predicate": "keys-any"}), 5.0);
    let (d, un, _) = rules(node(json!(["k1", "k2", "k3"]), "keys-any"), DOC, ours(), b).await;
    assert!(!hit(&d), "{d:?}");
    assert!(un.iter().any(|p| p.contains("/guard/keys")), "{un:?}");
}

/// Negative: the node's guard is an inline keyset (stock would render a `KeysetGuard` too),
/// the account is absent on the node, or ours selects more than keys and predicate.
#[tokio::test]
async fn keysetref_inline_node_guard_absent_account_or_extra_field_stay_diffs() {
    let mut inline = node(json!(["k1", "k2", "k3"]), "keys-any");
    inline.local.insert(
        (0, ACCT.into()),
        json!({"balance": 5.0, "guard": {"keys": ["k1", "k2", "k3"], "pred": "keys-any"}}),
    );
    let (d, un, _) = rules(inline, DOC, ours(), stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    let (d, un, _) = rules(NodeMock::default(), DOC, ours(), stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    let a = body(
        json!({"keys": ["k1", "k2", "k3"], "predicate": "keys-any", "raw": "x"}),
        5.0,
    );
    let (d, un, _) = rules(node(json!(["k1", "k2", "k3"]), "keys-any"), DOC, a, stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
}

/// Another field of the row that differs (the balance) stays a difference beside the hit.
#[tokio::test]
async fn keysetref_other_field_of_the_row_still_compares() {
    let (d, un, _) = rules(
        node(json!(["k1", "k2", "k3"]), "keys-any"),
        DOC,
        ours(),
        body(json!({}), 4.0),
    )
    .await;
    assert!(hit(&d), "{d:?}");
    assert!(un.iter().any(|p| p.ends_with("/balance")), "{un:?}");
    assert!(!un.iter().any(|p| p.contains("/guard")), "{un:?}");
}

/// The request shape: a variable account and a token module are read; an alias or another
/// argument refuses.
#[tokio::test]
async fn keysetref_request_shapes() {
    let alias = "query { x: fungibleAccount(accountName: \"r:n_test.vault\") { chainAccounts { chainId balance guard { ... on KeysetGuard { keys predicate } } } } }";
    let (d, _, _) = rules(
        node(json!(["k1", "k2", "k3"]), "keys-any"),
        alias,
        ours(),
        stock(),
    )
    .await;
    assert!(!hit(&d), "{d:?}");
    let token = "query { fungibleAccount(accountName: \"r:n_test.vault\", fungibleName: \"n_test.tok\") { chainAccounts { chainId balance guard { ... on KeysetGuard { keys predicate } } } } }";
    // The node's details for that module answer "no row": refused.
    let mut n = node(json!(["k1", "k2", "k3"]), "keys-any");
    n.local_by_module
        .insert((0, "n_test.tok".into()), Value::Null);
    let (d, _, _) = rules(n, token, ours(), stock()).await;
    assert!(!hit(&d), "{d:?}");
}
