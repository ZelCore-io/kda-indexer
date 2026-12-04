//! `transactions(isCoinbase: true)` page edges in the window referee (hourly 2026-12-04 T10
//! shape: kadscan's one-block `first: 25` page of a block with more txs). Stock lists the
//! user txs plus the coinbase rows, ordered by creationTime; ours in block order. Hashes and
//! keys are synthetic.

use super::*;

/// One chain, one height, `isCoinbase: true` as a literal (kadscan's form).
const CB_DOC: &str = "query QCB($chainId: String, $minHeight: Int, $maxHeight: Int, \
    $first: Int) { transactions(chainId: $chainId, isCoinbase: true, minHeight: $minHeight, \
    maxHeight: $maxHeight, first: $first) { totalCount pageInfo { hasNextPage endCursor } \
    edges { cursor node { id hash cmd { meta { chainId creationTime } } result { \
    ... on TransactionResult { height block { hash chainId } } } } } } }";

const T: &str = "2024-01-01T10:";

/// The node: u1..u4 in B100 at height 100 on chain 0 (u3 in `u3_block`), each command with
/// its creationTime (u3's `u3_node_ct`).
fn cb_node(u3_block: &str, u3_node_ct: &str) -> NodeMock {
    let mut node = NodeMock {
        tip: 7_000_000,
        ..NodeMock::default()
    };
    for (rk, b) in [
        ("u1", "B100"),
        ("u2", "B100"),
        ("u3", u3_block),
        ("u4", "B100"),
    ] {
        let (k, v) = h7_poll(rk, b, 100, json!([]));
        node.polls.insert(k, v);
    }
    let cts = [
        ("u1", format!("{T}05:00Z")),
        ("u2", format!("{T}04:30Z")),
        ("u3", u3_node_ct.to_string()),
        ("u4", format!("{T}04:00Z")),
    ];
    let cts: Vec<(&str, &str)> = cts.iter().map(|(k, t)| (*k, t.as_str())).collect();
    h7_back_cmds(&mut node, &format!("{T}00:00Z"), &cts);
    node
}

/// The referee on ours' page `a` and stock's `b`, both with a next page: the paths no
/// allowlist entry explains, and the referee's note.
async fn cb_run(node: NodeMock, a: &[(&str, &str)], b: &[(&str, &str)]) -> (Vec<String>, String) {
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_ctx(node, dir.path()).await;
    let op = crate::graphql::parse_op("QCB", CB_DOC, false).unwrap();
    let page = |more: bool, rows: &[(&str, &str)]| {
        h7_page(
            "transactions",
            more,
            rows.iter()
                .map(|(rk, ct)| h7_tx(rk, 100, "B100", &format!("{T}{ct}Z")))
                .collect(),
        )
    };
    let (mut pa, mut pb) = (page(true, a), page(true, b));
    let vars = h7_vars(&[
        ("chainId", json!("0")),
        ("minHeight", json!(100)),
        ("maxHeight", json!(100)),
        ("first", json!(3)),
    ]);
    let (d, note) = ctx
        .gql_settle_op(
            &ctx.targets["a"],
            Some(&op),
            &vars,
            &mut pa,
            &mut pb,
            7_000_000,
            false,
        )
        .await;
    (c3_unexplained(&ctx, &d), note.unwrap_or_default())
}

/// B: ours' u3 (10:01) sorts below stock's lowest creationTime on its cut page (10:04), so
/// stock's page edge falls before it; u3 is canonical with the node's command. Settled.
/// RED with `isCoinbase` left unchecked.
#[tokio::test]
async fn ccp_coinbase_row_outside_stocks_page_is_settled() {
    let (un, note) = cb_run(
        cb_node("B100", &format!("{T}01:00Z")),
        &[("u1", "05:00"), ("u4", "04:00"), ("u3", "01:00")],
        &[("u1", "05:00"), ("u4", "04:00")],
    )
    .await;
    assert!(un.is_empty(), "{un:?} {note}");
}

/// B: ours' u2 (10:04:30) sorts inside stock's page (between 10:05 and 10:04), yet stock
/// lacks it: a diff. RED with the inside-page refusal reverted (it would pass as oracle-gap).
#[tokio::test]
async fn ccp_coinbase_row_inside_stocks_page_stays_a_diff() {
    let (un, note) = cb_run(
        cb_node("B100", &format!("{T}01:00Z")),
        &[("u1", "05:00"), ("u2", "04:30"), ("u4", "04:00")],
        &[("u1", "05:00"), ("u4", "04:00")],
    )
    .await;
    assert!(!un.is_empty(), "{note}");
    assert!(
        note.contains("inside the oracle's page under isCoinbase"),
        "{note}"
    );
}

/// B: ours' u3 has the same creationTime (10:04) as stock's last row u4, so stock's
/// tie-break may hold it inside the page: a diff. RED with a non-strict page edge (`<=`).
#[tokio::test]
async fn ccp_coinbase_row_at_stocks_last_time_stays_a_diff() {
    let (un, note) = cb_run(
        cb_node("B100", &format!("{T}04:00Z")),
        &[("u1", "05:00"), ("u4", "04:00"), ("u3", "04:00")],
        &[("u1", "05:00"), ("u4", "04:00")],
    )
    .await;
    assert!(!un.is_empty(), "{note}");
    assert!(
        note.contains("inside the oracle's page under isCoinbase"),
        "{note}"
    );
}

/// B: the ours-only row outside stock's page fails the node proof: the node's /poll puts u3
/// in another block, or its command's creationTime is not ours'. Both diffs.
#[tokio::test]
async fn ccp_coinbase_row_failing_the_node_proof_stays_a_diff() {
    for (node, why) in [
        (cb_node("Q100", &format!("{T}01:00Z")), "block"),
        (cb_node("B100", &format!("{T}00:30Z")), "creationTime"),
    ] {
        let (un, note) = cb_run(
            node,
            &[("u1", "05:00"), ("u4", "04:00"), ("u3", "01:00")],
            &[("u1", "05:00"), ("u4", "04:00")],
        )
        .await;
        assert!(!un.is_empty(), "{why}: {note}");
    }
}
