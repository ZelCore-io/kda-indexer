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
    let (d, un, body, _, _) = rules_with(node, doc, &serde_json::Map::new(), None, a, b).await;
    (d, un, body)
}

/// `rules` with request variables and, when given, the run's node budget; also returns the
/// `/local` reads the node saw and the budget left.
async fn rules_with(
    node: NodeMock,
    doc: &str,
    vars: &serde_json::Map<String, Value>,
    budget: Option<usize>,
    a: Value,
    b: Value,
) -> (Vec<DiffEntry>, Vec<String>, Value, Vec<String>, usize) {
    let dir = tempfile::tempdir().unwrap();
    let calls = node.calls.clone();
    let nu = node_server(node).await;
    let au = ours_fn_server(|_| json!({})).await;
    let bu = ours_fn_server(|_| json!({})).await;
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(ops.join("QKS.graphql"), format!("# kdx: oracle\n{doc}\n")).unwrap();
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
        .await
        .unwrap();
    if let Some(n) = budget {
        ctx.gql
            .node_budget
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QKS").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let (mut a, mut b) = (answer(a), answer(b));
    let (d, _) = ctx
        .gql_rules(ta, H6::Live(tb), op, vars, &mut a, &mut b, u64::MAX)
        .await;
    let (un, _) =
        ctx.allow
            .classify_request(&crate::normalize::RouteKind::Other, "graphql:QKS", &[], &d);
    let reads = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("local "))
        .cloned()
        .collect();
    let left = ctx
        .gql
        .node_budget
        .load(std::sync::atomic::Ordering::Relaxed);
    (
        d,
        un.into_iter().map(|e| e.path).collect(),
        a.body,
        reads,
        left,
    )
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

/// The request shape: an alias refuses, and a token module is read only as the node's
/// `details` for that module answers (a variable account: `keysetref_variable_account_is_read`).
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

fn rows_body(rows: &[(&str, Value)]) -> Value {
    let rows: Vec<Value> = rows
        .iter()
        .map(|(c, g)| json!({"chainId": c, "balance": 5.0, "guard": g}))
        .collect();
    json!({"data": {"fungibleAccount": {"chainAccounts": rows}}})
}

fn ours_guard() -> Value {
    json!({"keys": ["k1", "k2", "k3"], "predicate": "keys-any"})
}

/// The node's account on `chain` references `KS`, whose keys are k1..k3 (chains 0 and 1).
fn node_two_chains() -> NodeMock {
    let mut n = node(json!(["k1", "k2", "k3"]), "keys-any");
    for (k, v) in n.local.clone() {
        n.local.insert((1, k.1), v);
    }
    n
}

/// Rows pair by the `chainId` both sides carry, never by position (review L1): the same
/// chains in another order pair up, another chain at the same position does not, and a row
/// without a chainId, or a chain listed twice, pairs with nothing.
#[test]
fn keysetref_rows_pair_by_chain_id_from_both_sides() {
    use super::super::keysetref_guard::candidate_rows;
    let row = |c: Option<&str>, g: Value| {
        let mut r = json!({"balance": 5.0, "guard": g});
        if let Some(c) = c {
            r["chainId"] = json!(c);
        }
        r
    };
    let (og, sg) = (ours_guard(), json!({}));
    // Another order: matched by chain, indexed in ours'.
    let ra = vec![row(Some("0"), og.clone()), row(Some("1"), og.clone())];
    let rb = vec![row(Some("1"), sg.clone()), row(Some("0"), sg.clone())];
    assert_eq!(candidate_rows(&ra, &rb), vec![(0, 0), (1, 1)]);
    // Stock's `{}` guard is on chain 1 only: ours' row of chain 0 does not take it by position.
    let rb = vec![
        row(Some("1"), sg.clone()),
        row(Some("0"), json!({"keys": ["x"]})),
    ];
    assert_eq!(candidate_rows(&ra, &rb), vec![(1, 1)]);
    // Another chain at the same position: nothing.
    let ra1 = vec![row(Some("0"), og.clone())];
    let rb1 = vec![row(Some("1"), sg.clone())];
    assert!(candidate_rows(&ra1, &rb1).is_empty());
    // A row without a chainId on either side, or a chain listed twice: nothing.
    assert!(candidate_rows(&[row(Some("0"), og.clone())], &[row(None, sg.clone())]).is_empty());
    assert!(candidate_rows(&[row(None, og.clone())], &[row(Some("0"), sg.clone())]).is_empty());
    let dup = vec![row(Some("0"), og.clone()), row(Some("0"), og.clone())];
    let dup_b = vec![row(Some("0"), sg.clone()), row(Some("1"), sg.clone())];
    assert!(candidate_rows(&dup, &dup_b).is_empty());
    assert!(candidate_rows(&dup_b, &dup).is_empty());
}

/// The same rules through the run: another chain's `{}` at the same position stays a
/// difference (no node read), and an alias of `chainId` refuses.
#[tokio::test]
async fn keysetref_other_chain_at_the_same_position_and_chain_id_alias_refuse() {
    let a = rows_body(&[("0", ours_guard())]);
    let b = rows_body(&[("1", json!({}))]);
    let (d, un, _, reads, _) =
        rules_with(node_two_chains(), DOC, &serde_json::Map::new(), None, a, b).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    assert!(reads.is_empty(), "{reads:?}");
    let alias = "query { fungibleAccount(accountName: \"r:n_test.vault\") { chainAccounts { chainId: balance guard { ... on KeysetGuard { keys predicate } } } } }";
    let (d, un, _) = rules(
        node(json!(["k1", "k2", "k3"]), "keys-any"),
        alias,
        ours(),
        stock(),
    )
    .await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
}

/// One row settles while another refuses in the same response: the settled row's guard is
/// blanked and only the other stays a difference.
#[tokio::test]
async fn keysetref_one_row_settles_while_another_refuses() {
    let mut n = node_two_chains();
    // Chain 1's keyset has other keys.
    n.local.insert(
        (1, KS.into()),
        json!({"keys": ["k1", "k9"], "pred": "keys-any"}),
    );
    // Stock lists the rows in ours' order here; chain 0 settles, chain 1 does not.
    let a = rows_body(&[("0", ours_guard()), ("1", ours_guard())]);
    let b = rows_body(&[("0", json!({})), ("1", json!({}))]);
    let (d, un, body) = rules(n, DOC, a, b).await;
    assert!(hit(&d), "{d:?}");
    let g = |i: usize| &body["data"]["fungibleAccount"]["chainAccounts"][i]["guard"];
    assert_eq!(g(0), &json!({}));
    assert_eq!(g(1), &ours_guard());
    assert!(
        un.iter().any(|p| p.contains("chainAccounts/1/guard")),
        "{un:?}"
    );
    assert!(!un.iter().any(|p| p.contains("chainAccounts/0/")), "{un:?}");
}

/// A node `/local` error (not only an absent account) refuses, on the details read and on
/// the describe-keyset read.
#[tokio::test]
async fn keysetref_node_read_error_refuses() {
    let mut n = node(json!(["k1", "k2", "k3"]), "keys-any");
    n.local_error.insert(0, "node unavailable".into());
    let (d, un, _) = rules(n, DOC, ours(), stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    // The keyset itself is absent on the node: the same refusal.
    let mut n = node(json!(["k1", "k2", "k3"]), "keys-any");
    n.local.remove(&(0, KS.into()));
    let (d, un, _) = rules(n, DOC, ours(), stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
}

/// A selection of only `predicate` settles on the predicate alone; a wrong predicate refuses.
#[tokio::test]
async fn keysetref_predicate_only_selection() {
    let doc = "query { fungibleAccount(accountName: \"r:n_test.vault\") { chainAccounts { chainId balance guard { ... on KeysetGuard { predicate } } } } }";
    let a = body(json!({"predicate": "keys-any"}), 5.0);
    let (d, un, _) = rules(node(json!(["k1"]), "keys-any"), doc, a.clone(), stock()).await;
    assert!(hit(&d) && un.is_empty(), "{d:?} {un:?}");
    let (d, un, _) = rules(node(json!(["k1"]), "keys-all"), doc, a, stock()).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
}

/// The account given by a variable is read (a literal is not the only shape).
#[tokio::test]
async fn keysetref_variable_account_is_read() {
    let doc = "query Q($a: String!) { fungibleAccount(accountName: $a) { chainAccounts { chainId balance guard { ... on KeysetGuard { keys predicate } } } } }";
    let mut vars = serde_json::Map::new();
    vars.insert("a".into(), json!(ACCT));
    let (d, un, _, reads, _) = rules_with(
        node(json!(["k1", "k2", "k3"]), "keys-any"),
        doc,
        &vars,
        None,
        ours(),
        stock(),
    )
    .await;
    assert!(hit(&d) && un.is_empty(), "{d:?} {un:?}");
    assert!(reads.iter().any(|r| r.contains(ACCT)), "{reads:?}");
}

/// The rule's node reads come out of the run's node budget (review M1): two a row, the second
/// only when the guard is a keyset reference. A spent budget reads nothing and refuses.
#[tokio::test]
async fn keysetref_reads_are_charged_to_the_node_budget() {
    let no_vars = serde_json::Map::new();
    let run = |budget| {
        rules_with(
            node(json!(["k1", "k2", "k3"]), "keys-any"),
            DOC,
            &no_vars,
            Some(budget),
            ours(),
            stock(),
        )
    };
    // Enough: settles, two reads, budget down by two.
    let (d, _, _, reads, left) = run(5).await;
    assert!(hit(&d), "{d:?}");
    assert_eq!((reads.len(), left), (2, 3), "{reads:?}");
    // Spent: no read, a difference.
    let (d, un, _, reads, left) = run(0).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    assert_eq!((reads.len(), left), (0, 0), "{reads:?}");
    // One left: the details read is made, the keyset read is not, the row stays a difference.
    let (d, un, _, reads, left) = run(1).await;
    assert!(!hit(&d) && !un.is_empty(), "{d:?}");
    assert_eq!((reads.len(), left), (1, 0), "{reads:?}");
    // An inline guard on the node costs the one details read only.
    let mut inline = node(json!(["k1", "k2", "k3"]), "keys-any");
    inline.local.insert(
        (0, ACCT.into()),
        json!({"balance": 5.0, "guard": {"keys": ["k1"], "pred": "keys-any"}}),
    );
    let (d, _, _, reads, left) = rules_with(
        inline,
        DOC,
        &serde_json::Map::new(),
        Some(5),
        ours(),
        stock(),
    )
    .await;
    assert!(!hit(&d), "{d:?}");
    assert_eq!((reads.len(), left), (1, 4), "{reads:?}");
}
