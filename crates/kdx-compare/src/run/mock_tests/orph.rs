//! Stock rows from orphaned blocks (`run/orphan_blocks.rs`): the `blocksFromHeight` page
//! shift (`graphql-orphan-page-shift`) and the `/txs/recent` block hash
//! (`cwd-recent-orphan-block`). Hashes are synthetic; the shapes are the two 2026-12-03 live
//! cases.

use super::*;
use crate::graphql::H6;
use crate::normalize::RouteKind;
use crate::report::DiffEntry;

const H: u64 = 6_457_665;
/// 2026-12-03T09:00:00.123456Z, the canonical headers' creationTime.
const T_US: u64 = 1_796_288_400_123_456;
/// Ours' GraphQL form of it (milliseconds).
const T_OURS: &str = "2026-12-03T09:00:00.123Z";
/// Ours' REST form of it (microseconds).
const T_REST: &str = "2026-12-03T09:00:00.123456Z";

fn canon_hash(c: u8) -> String {
    format!("C{c}")
}

/// The node's canonical header at (c, H) on the branch, with a creationTime.
fn header(c: u8, hash: &str) -> Value {
    json!({"chainId": c, "height": H, "hash": hash, "creationTime": T_US})
}

/// A node whose canonical block at (c, H) is `C<c>` on every chain, read on the branch only.
fn shift_node() -> NodeMock {
    let mut node = NodeMock {
        tip: H + 100,
        ..NodeMock::default()
    };
    for c in 0..20u8 {
        node.branch.insert((c, H), header(c, &canon_hash(c)));
    }
    node
}

fn blk(c: u8, hash: &str, canonical: bool) -> Value {
    json!({"cursor": format!("cur-{c}-{hash}"), "node": {"chainId": c, "height": H, "hash": hash,
        "canonical": canonical, "creationTime": T_OURS}})
}

fn page(edges: Vec<Value>, next: bool) -> Value {
    json!({"data": {"blocksFromHeight": {"edges": edges,
        "pageInfo": {"hasNextPage": next, "endCursor": "end"}}}})
}

/// Ours: one canonical block per chain, sorted, no next page.
fn ours_page() -> Value {
    page(
        (0..20).map(|c| blk(c, &canon_hash(c), true)).collect(),
        false,
    )
}

/// Case A's stock page: chain 2 twice (an orphan it marks `canonical: false`, then the
/// canonical block), chain 19 on its next page, rows in no order.
fn stock_page() -> Value {
    let mut e: Vec<Value> = (0..19)
        .rev()
        .map(|c| blk(c, &canon_hash(c), true))
        .collect();
    e.insert(7, blk(2, "ORPH2", false));
    page(e, true)
}

const DOC: &str =
    "query QOS($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, endHeight: $e) \
                   { edges { cursor node { chainId height hash canonical creationTime } } \
                   pageInfo { hasNextPage endCursor } } }";

fn answer(body: Value) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body,
        status: 200,
        raw: String::new(),
        ms: vec![0],
    }
}

async fn gql_ctx(
    node: NodeMock,
    doc: &str,
    dir: &std::path::Path,
) -> (Ctx, Arc<Mutex<Vec<String>>>) {
    let calls = node.calls.clone();
    let nu = node_server(node).await;
    let (a, b) = (ours_page(), stock_page());
    let au = ours_fn_server(move |_| a.clone()).await;
    let bu = ours_fn_server(move |_| b.clone()).await;
    let ops = dir.join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(ops.join("QOS.graphql"), format!("# kdx: oracle\n{doc}\n")).unwrap();
    let cfg = c3_cfg(&nu, &au, &bu, dir, &ops, "");
    (Ctx::new(cfg).await.unwrap(), calls)
}

/// The live rules on `a` and `b`; the diff entries and the paths no allowlist entry explains.
async fn shift_rules(ctx: &Ctx, vars: Value, a: Value, b: Value) -> (Vec<DiffEntry>, Vec<String>) {
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QOS").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let vars = vars.as_object().unwrap().clone();
    let (mut a, mut b) = (answer(a), answer(b));
    let (d, _) = ctx
        .gql_rules(ta, H6::Live(tb), op, &vars, &mut a, &mut b, u64::MAX)
        .await;
    let (un, _) =
        ctx.allow
            .classify_request(&crate::normalize::RouteKind::Other, "graphql:QOS", &[], &d);
    (d, un.into_iter().map(|e| e.path).collect())
}

fn hv() -> Value {
    json!({"s": H, "e": H})
}

fn has_hit(d: &[DiffEntry]) -> bool {
    d.iter()
        .any(|e| e.path == super::super::orphan_blocks::ORPHAN_PAGE_SHIFT_PATH)
}

/// Case A: stock's orphan on chain 2 pushes chain 19 to its next page; ours' 20 blocks are
/// the node's canonical set. Explained, and decided on the cut's branch only.
#[tokio::test]
async fn orph_a_page_shift_is_explained_on_the_branch() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, calls) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let (d, un) = shift_rules(&ctx, hv(), ours_page(), stock_page()).await;
    assert!(un.is_empty(), "unexplained: {un:?} in {d:?}");
    let hit = d.iter().find(|e| has_hit(std::slice::from_ref(e))).unwrap();
    assert_eq!(hit.a.as_ref().unwrap()["shifted"], json!([[19, H, "C19"]]));
    assert_eq!(hit.b.as_ref().unwrap()["orphans"], json!([[2, H, "ORPH2"]]));
    let calls = calls.lock().unwrap().clone();
    assert!(calls.iter().any(|c| c.contains("/header/branch")));
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
}

/// A field both sides list still compares: the shift settles the page, and a creationTime
/// stock serves differently on a shared row stays a diff.
#[tokio::test]
async fn orph_a_shared_rows_still_compare() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let mut b = stock_page();
    b["data"]["blocksFromHeight"]["edges"][0]["node"]["creationTime"] =
        json!("2026-12-03T09:00:01.000Z");
    let (d, un) = shift_rules(&ctx, hv(), ours_page(), b).await;
    assert!(has_hit(&d), "{d:?}");
    assert!(
        un.iter().any(|p| p.ends_with("/creationTime")),
        "unexplained: {un:?}"
    );
}

/// Negative: ours lacks the canonical block of chain 19 (19 blocks, one per chain but one).
#[tokio::test]
async fn orph_a_ours_missing_a_canonical_block_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let ours = page(
        (0..19).map(|c| blk(c, &canon_hash(c), true)).collect(),
        false,
    );
    let (d, un) = shift_rules(&ctx, hv(), ours, stock_page()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Negative: ours lists a block on chain 7 that is not the node's canonical one there, and
/// stock lists the same one (both wrong alike, so no stock row on chain 7 is left over).
#[tokio::test]
async fn orph_a_ours_listing_a_non_canonical_block_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let mut ours = ours_page();
    ours["data"]["blocksFromHeight"]["edges"][7] = blk(7, "FORK7", true);
    let mut stock = stock_page();
    for e in stock["data"]["blocksFromHeight"]["edges"]
        .as_array_mut()
        .unwrap()
    {
        if e["node"]["hash"] == json!("C7") {
            *e = blk(7, "FORK7", true);
        }
    }
    let (d, un) = shift_rules(&ctx, hv(), ours, stock).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Negative, the plain-header trap: the node's `GET header?minheight=H&maxheight=H` on chain
/// 19 lists ours' block FORK19 (a fork) beside the canonical C19; only the branch from the
/// cut says C19. A rule reading the plain range would find ours' block "at H" and accept.
#[tokio::test]
async fn orph_a_plain_header_range_trap_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = shift_node();
    for c in 0..20u8 {
        node.headers.insert((c, H), vec![header(c, &canon_hash(c))]);
    }
    node.headers
        .get_mut(&(19, H))
        .unwrap()
        .push(header(19, "FORK19"));
    let (ctx, calls) = gql_ctx(node, DOC, dir.path()).await;
    let mut ours = ours_page();
    ours["data"]["blocksFromHeight"]["edges"][19] = blk(19, "FORK19", true);
    let (d, un) = shift_rules(&ctx, hv(), ours, stock_page()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
    let calls = calls.lock().unwrap().clone();
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
}

/// Negative: stock's row ours lacks is canonical on the node at its own (chain, height):
/// `chainIds: ["0", "1"]`, stock adds a chain-5 block the node has as canonical.
#[tokio::test]
async fn orph_a_stock_extra_row_that_is_canonical_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let doc = "query QOS($s: Int!, $e: Int, $c: [String!]) { blocksFromHeight(startHeight: $s, \
               endHeight: $e, chainIds: $c) { edges { cursor node { chainId height hash \
               canonical creationTime } } pageInfo { hasNextPage endCursor } } }";
    let (ctx, _) = gql_ctx(shift_node(), doc, dir.path()).await;
    let vars = json!({"s": H, "e": H, "c": ["0", "1"]});
    let ours = page(vec![blk(0, "C0", true), blk(1, "C1", true)], false);
    let stock = |extra: &str| {
        page(
            vec![blk(1, "C1", true), blk(5, extra, false), blk(0, "C0", true)],
            false,
        )
    };
    // The control: the same extra row as an orphan is explained.
    let (d, un) = shift_rules(&ctx, vars.clone(), ours.clone(), stock("ORPH5")).await;
    assert!(has_hit(&d) && un.is_empty(), "{un:?} {d:?}");
    let (d, un) = shift_rules(&ctx, vars, ours, stock("C5")).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Negative: a failed node read (the branch answers 500) refuses.
#[tokio::test]
async fn orph_a_node_read_error_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = shift_node();
    node.branch_fail = true;
    let (ctx, _) = gql_ctx(node, DOC, dir.path()).await;
    let (d, un) = shift_rules(&ctx, hv(), ours_page(), stock_page()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// A shifted row selecting a nested list the node's header does not prove (`transactions`)
/// is refused when stock's answer for that one chain is not exactly that block (this stock
/// fake answers every read with its whole page).
#[tokio::test]
async fn orph_a_shifted_row_with_nested_fields_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let doc = "query QOS($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, endHeight: $e) \
               { edges { cursor node { chainId height hash canonical creationTime \
               transactions { totalCount } } } pageInfo { hasNextPage endCursor } } }";
    let (ctx, _) = gql_ctx(shift_node(), doc, dir.path()).await;
    let with_txs = |mut p: Value| {
        for e in p["data"]["blocksFromHeight"]["edges"]
            .as_array_mut()
            .unwrap()
        {
            e["node"]["transactions"] = json!({"totalCount": 3});
        }
        p
    };
    let (d, un) = shift_rules(&ctx, hv(), with_txs(ours_page()), with_txs(stock_page())).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Negative: a shifted row whose creationTime is not the node header's is refused.
#[tokio::test]
async fn orph_a_shifted_row_differing_from_the_header_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let mut ours = ours_page();
    ours["data"]["blocksFromHeight"]["edges"][19]["node"]["creationTime"] =
        json!("2026-12-03T09:00:05.000Z");
    let (d, un) = shift_rules(&ctx, hv(), ours, stock_page()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// The request shape: one height, chainIds or none, no paging but `first`.
#[test]
fn orph_a_request_shape() {
    use super::super::orphan_blocks::shift_request;
    let all = |_| (0..20u8).collect::<Vec<u8>>();
    let vars = |v: Value| v.as_object().unwrap().clone();
    let (h, chains, first) = shift_request(DOC, &vars(hv()), all).unwrap();
    assert_eq!((h, chains.len(), first), (H, 20, None));
    let lit = "query { blocksFromHeight(startHeight: 5, endHeight: 5, chainIds: [\"3\", \"1\"], first: 20) { edges { node { hash } } } }";
    assert_eq!(
        shift_request(lit, &vars(json!({})), all),
        Some((5, vec![1, 3], Some(20)))
    );
    for bad in [
        "query { blocksFromHeight(startHeight: 5, endHeight: 6) { edges { node { hash } } } }",
        "query { blocksFromHeight(startHeight: 5) { edges { node { hash } } } }",
        "query { blocksFromHeight(startHeight: 5, endHeight: 5, after: \"x\") { edges { node { hash } } } }",
        "query { blocksFromHeight(startHeight: 5, endHeight: 5, minimumDepth: 2) { edges { node { hash } } } }",
        "query { blocksFromHeight: blocksFromDepth(minimumDepth: 5) { edges { node { hash } } } }",
    ] {
        assert_eq!(shift_request(bad, &vars(json!({})), all), None, "{bad}");
    }
}

// ---------------------------------------------------------------------------------------------
// B: /txs/recent

const RH: u64 = 7_458_308;

/// A `/txs/recent` row.
fn rrow(rk: &str, block: &str, time: &str) -> Value {
    json!({"requestKey": rk, "chain": 1, "height": RH, "blockHash": block, "blockTime": time,
        "creationTime": "2026-12-03T08:59:30Z", "code": "(coin.transfer)", "continuation": null,
        "initialCode": null, "previousSteps": null, "pactId": null, "result": "TxSucceeded",
        "sender": "s"})
}

/// Ten recent rows; `k0`..`k2` on chain 1 at RH in `block` (with `time`), the rest
/// elsewhere and equal on both sides.
fn recent(block: &str, time: &str) -> Value {
    let mut v: Vec<Value> = (0..3)
        .map(|i| rrow(&format!("k{i}"), block, time))
        .collect();
    for i in 3..10u64 {
        let mut r = rrow(&format!("k{i}"), &format!("B{i}"), T_REST);
        r["height"] = json!(RH - i);
        r["chain"] = json!(3);
        v.push(r);
    }
    Value::Array(v)
}

/// The node: `/poll` puts k0..k2 in `poll_block` at RH on chain 1; the branch's block there
/// is `canon`.
fn recent_node(poll_block: &str, canon: &str) -> NodeMock {
    let mut node = NodeMock {
        tip: RH + 50,
        ..NodeMock::default()
    };
    for i in 0..3 {
        let rk = format!("k{i}");
        node.polls.insert(
            rk.clone(),
            (
                1,
                json!({"reqKey": rk, "metaData": {"blockHash": poll_block, "blockHeight": RH},
                    "result": {"status": "success"}, "continuation": null}),
            ),
        );
    }
    node.branch.insert(
        (1, RH),
        json!({"chainId": 1, "height": RH, "hash": canon, "creationTime": T_US}),
    );
    node
}

async fn recent_compare(
    node: NodeMock,
    ours: Value,
    stock: Value,
) -> (String, Vec<String>, Vec<String>, Vec<String>) {
    let out = tempfile::tempdir().unwrap();
    let a = SideMock {
        recent: ours,
        ..SideMock::default()
    };
    let b = SideMock {
        recent: stock,
        ..SideMock::default()
    };
    let (ctx, calls) = setup(node, a, b, out.path()).await;
    let (class, ids, paths) = compare(&ctx, "/txs/recent").await;
    let calls = calls.lock().unwrap().clone();
    (class, ids, paths, calls)
}

const ID_B: &str = "cwd-recent-orphan-block";

/// Case B: stock's three rows in the orphan WIPHE; ours' block = /poll = the branch's.
/// The blockTime of the orphan differs too and ours' is the canonical header's.
#[tokio::test]
async fn orph_b_recent_orphan_block_is_explained() {
    let (class, ids, paths, calls) = recent_compare(
        recent_node("wK2Dw", "wK2Dw"),
        recent("wK2Dw", T_REST),
        recent("WIPHE", "2026-12-03T09:00:07.5Z"),
    )
    .await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec![ID_B.to_string()]);
    assert!(calls.iter().any(|c| c.contains("/header/branch")));
    assert!(calls.iter().any(|c| c.contains("/poll")));
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
}

/// Another field of the row still compares: the blockHash is settled, `result` stays a diff.
#[tokio::test]
async fn orph_b_other_fields_still_compare() {
    let mut stock = recent("WIPHE", T_REST);
    stock[1]["result"] = json!("TxFailed");
    let (class, _, paths, _) = recent_compare(
        recent_node("wK2Dw", "wK2Dw"),
        recent("wK2Dw", T_REST),
        stock,
    )
    .await;
    assert_eq!(class, "diff");
    assert_eq!(
        paths.iter().filter(|p| p.ends_with("/result")).count(),
        1,
        "{paths:?}"
    );
    assert!(
        !paths.iter().any(|p| p.ends_with("/blockHash")),
        "{paths:?}"
    );
}

/// Negative: ours' blockHash is not the node's /poll block (the branch agrees with ours).
#[tokio::test]
async fn orph_b_ours_differing_from_poll_is_refused() {
    let (class, ids, paths, _) = recent_compare(
        recent_node("OTHER", "wK2Dw"),
        recent("wK2Dw", T_REST),
        recent("WIPHE", T_REST),
    )
    .await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
    assert!(paths.iter().any(|p| p.ends_with("/blockHash")), "{paths:?}");
}

/// Negative: ours' block is not canonical on the branch (stock's is), though /poll names ours.
#[tokio::test]
async fn orph_b_ours_not_canonical_is_refused() {
    let (class, ids, _, _) = recent_compare(
        recent_node("wK2Dw", "WIPHE"),
        recent("wK2Dw", T_REST),
        recent("WIPHE", T_REST),
    )
    .await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
}

/// Negative: ours' blockTime is not the canonical header's creationTime.
#[tokio::test]
async fn orph_b_ours_block_time_wrong_is_refused() {
    let (class, ids, _, _) = recent_compare(
        recent_node("wK2Dw", "wK2Dw"),
        recent("wK2Dw", "2026-12-03T09:00:02.000Z"),
        recent("WIPHE", "2026-12-03T09:00:07.5Z"),
    )
    .await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
}

/// Negative: a node read error (/poll 500, or the branch 500) refuses.
#[tokio::test]
async fn orph_b_node_read_error_is_refused() {
    for poll in [true, false] {
        let mut node = recent_node("wK2Dw", "wK2Dw");
        node.poll_fail = poll;
        node.branch_fail = !poll;
        let (class, ids, _, _) =
            recent_compare(node, recent("wK2Dw", T_REST), recent("WIPHE", T_REST)).await;
        assert_eq!(class, "diff", "poll fail {poll}");
        assert!(ids.is_empty(), "{ids:?}");
    }
}

/// Negative, the plain-header trap: the plain `/header` range at RH lists ours' block (a fork
/// the node stores) and the canonical one; the branch says the canonical one is stock's. A rule
/// that read the plain range would find ours' block at RH and accept.
#[tokio::test]
async fn orph_b_plain_header_range_trap_is_refused() {
    let mut node = recent_node("wK2Dw", "WIPHE");
    node.headers.insert(
        (1, RH),
        vec![
            json!({"chainId": 1, "height": RH, "hash": "wK2Dw", "creationTime": T_US}),
            json!({"chainId": 1, "height": RH, "hash": "WIPHE", "creationTime": T_US}),
        ],
    );
    let (class, ids, _, calls) =
        recent_compare(node, recent("wK2Dw", T_REST), recent("WIPHE", T_REST)).await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
}

/// The run cap: once spent, no node read is started and the rows stay diffs.
#[tokio::test]
async fn orph_b_spent_run_cap_is_refused() {
    let out = tempfile::tempdir().unwrap();
    let a = SideMock {
        recent: recent("wK2Dw", T_REST),
        ..SideMock::default()
    };
    let b = SideMock {
        recent: recent("WIPHE", T_REST),
        ..SideMock::default()
    };
    let (ctx, calls) = setup(recent_node("wK2Dw", "wK2Dw"), a, b, out.path()).await;
    ctx.orph_reads
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let (class, ids, _) = compare(&ctx, "/txs/recent").await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
    assert!(!calls.lock().unwrap().iter().any(|c| c.contains("poll")));
}

/// Review M1: ours keeps the orphan's `blockTime` after moving the tx to the canonical block;
/// stock serves the orphan, so the two `blockTime`s are equal. Ours' is still checked against
/// the canonical header's creationTime, and refused.
#[tokio::test]
async fn orph_b_ours_block_time_equal_to_stocks_but_not_the_headers_is_refused() {
    let orphan_time = "2026-12-03T09:00:07.5Z";
    let (class, ids, paths, _) = recent_compare(
        recent_node("wK2Dw", "wK2Dw"),
        recent("wK2Dw", orphan_time),
        recent("WIPHE", orphan_time),
    )
    .await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
    assert!(paths.iter().any(|p| p.ends_with("/blockHash")), "{paths:?}");
}

/// Review L1: ours keeps the orphan's outcome. Both rows say `TxSucceeded` (stock's is the
/// orphan's execution), but the node's /poll, the canonical execution, says it failed.
#[tokio::test]
async fn orph_b_ours_result_not_the_polls_is_refused() {
    let mut node = recent_node("wK2Dw", "wK2Dw");
    for (_, (_, p)) in node.polls.iter_mut() {
        p["result"] = json!({"status": "failure"});
    }
    let (class, ids, _, _) =
        recent_compare(node, recent("wK2Dw", T_REST), recent("WIPHE", T_REST)).await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
    // And a continuation the node's /poll does not hold.
    let mut ours = recent("wK2Dw", T_REST);
    let mut stock = recent("WIPHE", T_REST);
    for v in [&mut ours, &mut stock] {
        for r in v.as_array_mut().unwrap() {
            r["continuation"] = json!({"pactId": "p", "step": 0});
        }
    }
    let (class, ids, _, _) = recent_compare(recent_node("wK2Dw", "wK2Dw"), ours, stock).await;
    assert_eq!(class, "diff");
    assert!(ids.is_empty(), "{ids:?}");
}

/// Review L3: stock's page lacks two of ours' blocks (18 and 19) but lists only one row ours
/// lacks (the orphan on chain 2): more than the orphan can have pushed out.
#[tokio::test]
async fn orph_a_more_shifted_rows_than_extras_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let mut stock = stock_page();
    stock["data"]["blocksFromHeight"]["edges"]
        .as_array_mut()
        .unwrap()
        .retain(|e| e["node"]["hash"] != json!("C18"));
    let (d, un) = shift_rules(&ctx, hv(), ours_page(), stock).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Review L3: with a shifted row, stock's page says it has no next page.
#[tokio::test]
async fn orph_a_shift_with_stock_saying_no_next_page_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = gql_ctx(shift_node(), DOC, dir.path()).await;
    let mut stock = stock_page();
    stock["data"]["blocksFromHeight"]["pageInfo"]["hasNextPage"] = json!(false);
    let (d, un) = shift_rules(&ctx, hv(), ours_page(), stock).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Review L3: with a shifted row and `first` given, stock's page is not full (20 rows of 21).
#[tokio::test]
async fn orph_a_shift_with_stock_page_not_full_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let doc = "query QOS($s: Int!, $e: Int, $f: Int) { blocksFromHeight(startHeight: $s, \
               endHeight: $e, first: $f) { edges { cursor node { chainId height hash \
               canonical creationTime } } pageInfo { hasNextPage endCursor } } }";
    let (ctx, _) = gql_ctx(shift_node(), doc, dir.path()).await;
    // The control: `first: 20`, stock's 20 rows, explained.
    let vars = |f: u64| json!({"s": H, "e": H, "f": f});
    let (d, un) = shift_rules(&ctx, vars(20), ours_page(), stock_page()).await;
    assert!(has_hit(&d) && un.is_empty(), "{un:?} {d:?}");
    let (d, un) = shift_rules(&ctx, vars(21), ours_page(), stock_page()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Review I1: the cut is read again partway through the proof (stock's extra row is above
/// the compare's first cut), and on the new cut chain 0 has reorged off ours' block. Proofs
/// read on the two cuts are never mixed: the proof restarts on the new cut and refuses.
#[tokio::test]
async fn orph_a_proof_spanning_two_cuts_restarts_and_refuses() {
    let doc = "query QOS($s: Int!, $e: Int, $c: [String!]) { blocksFromHeight(startHeight: $s, \
               endHeight: $e, chainIds: $c) { edges { cursor node { chainId height hash \
               canonical creationTime } } pageInfo { hasNextPage endCursor } } }";
    let vars = json!({"s": H, "e": H, "c": ["0", "1"]});
    let ours = page(vec![blk(0, "C0", true), blk(1, "C1", true)], false);
    let mut extra = blk(5, "ORPH5", false);
    extra["node"]["height"] = json!(H + 1);
    let stock = page(vec![blk(1, "C1", true), extra], true);
    let run = |reorg: Vec<((u8, u64), &'static str)>| {
        let (ours, stock, vars) = (ours.clone(), stock.clone(), vars.clone());
        async move {
            let dir = tempfile::tempdir().unwrap();
            let mut node = shift_node();
            let mut c5 = header(5, "C5B");
            c5["height"] = json!(H + 1);
            node.branch.insert((5, H + 1), c5);
            // The run's cut and the compare's first cut top at H; the third cut read
            // (the re-read) is past it, with the reorg.
            node.pre_reorg_top = Some(H);
            node.reorg_at_cut = 3;
            node.reorg = reorg.into_iter().map(|(k, v)| (k, v.to_string())).collect();
            let (ctx, _) = gql_ctx(node, doc, dir.path()).await;
            shift_rules(&ctx, vars, ours, stock).await
        }
    };
    // The control: no reorg where the proof reads; the restarted proof holds.
    let (d, un) = run(vec![((9, 1), "x")]).await;
    assert!(has_hit(&d) && un.is_empty(), "{un:?} {d:?}");
    let (d, un) = run(vec![((0, H), "Y0")]).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

// ---------------------------------------------------------------------------------------------
// The run's cut gone stale: a reorg since it was read (review pre-existing (a)). Every orphan
// rule proves canonicity on a cut read fresh for the compare.

const RO: u64 = 7_000_000;

/// The node: at startup chain 0's block at RO is `X`; it has since reorged to `Y`.
fn reorg_node() -> NodeMock {
    let mut node = NodeMock {
        tip: RO + 10,
        ..NodeMock::default()
    };
    node.canon.insert((0, RO), "X".into());
    node.reorg.insert((0, RO), "Y".into());
    node
}

fn orow(rk: &str, block: &str) -> Value {
    json!({"requestKey": rk, "blockHash": block, "chain": 0, "height": RO})
}

/// `oracle_orphans` arm 1, scenario 1: ours still serves the tx in the now-orphaned `X`,
/// stock in the new canonical `Y`. The run's cut says `X`; the fresh cut says `Y`, so
/// stock's row is no orphan and ours' row stays.
#[tokio::test]
async fn reorg_oracle_orphans_ours_in_the_orphan_is_refused() {
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(
        reorg_node(),
        SideMock::default(),
        SideMock::default(),
        out.path(),
    )
    .await;
    let (mut va, mut vb) = (json!([orow("t1", "X")]), json!([orow("t1", "Y")]));
    let moved = ctx.oracle_orphans(&mut va, &mut vb).await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!(
        (va, vb),
        (json!([orow("t1", "X")]), json!([orow("t1", "Y")]))
    );
    // The control: ours in `Y`, stock in `X` (the orphan now): stock's copy leaves.
    let (mut va, mut vb) = (json!([orow("t1", "Y")]), json!([orow("t1", "X")]));
    assert_eq!(ctx.oracle_orphans(&mut va, &mut vb).await.len(), 1);
}

/// `oracle_orphans` arm 2, scenario 2: ours never indexed `Y`'s tx; stock lists it in `Y`.
/// The run's cut says `X` is canonical there, so the row looked like an orphan; the fresh cut
/// says `Y`: it stays, and ours' missing row is a diff.
#[tokio::test]
async fn reorg_oracle_orphans_ours_missing_a_canonical_row_is_refused() {
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(
        reorg_node(),
        SideMock::default(),
        SideMock::default(),
        out.path(),
    )
    .await;
    let (mut va, mut vb) = (json!([]), json!([orow("y1", "Y")]));
    let moved = ctx.oracle_orphans(&mut va, &mut vb).await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!(vb, json!([orow("y1", "Y")]));
}

/// The `/txs/search` orphan arm, scenario 2: stock's row in `Y` that ours lacks stays a
/// diff. Scenario 1 (ours in `X`, stock in `Y`) is refused too.
#[tokio::test]
async fn reorg_search_orphan_arm_is_refused() {
    let req = "/txs/search?search=coin.transfer&minheight=6999000&maxheight=7000005&limit=10";
    let t0 = || super::row("t0", 0, RO - 5, "B5");
    for (ours, stock) in [
        (json!([t0()]), json!([super::row("y1", 0, RO, "Y"), t0()])),
        (
            json!([super::row("y1", 0, RO, "X"), t0()]),
            json!([super::row("y1", 0, RO, "Y"), t0()]),
        ),
    ] {
        let out = tempfile::tempdir().unwrap();
        let mut node = reorg_node();
        node.canon.insert((0, RO - 5), "B5".into());
        node.poll.insert("y1".into(), (0, "Y".into()));
        let a = SideMock {
            search: ours,
            ..SideMock::default()
        };
        let b = SideMock {
            search: stock,
            ..SideMock::default()
        };
        let (ctx, _) = setup(node, a, b, out.path()).await;
        let (class, ids, _) = compare(&ctx, req).await;
        assert_eq!(class, "diff", "{ids:?}");
        assert!(ids.is_empty(), "{ids:?}");
    }
}

/// r58 `oracle_orphan_dupes` on `blocksFromHeight`, scenario 1: ours lists the now-orphaned
/// `X`, stock lists `Y` and `X`. The run's cut says `X` is canonical, which would drop
/// stock's `Y`; the fresh cut says `Y`: both stay.
#[tokio::test]
async fn reorg_oracle_orphan_blocks_ours_in_the_orphan_is_refused() {
    use crate::graphql::Answer;
    let dir = tempfile::tempdir().unwrap();
    let ctx = super::known_class_ctx(
        reorg_node(),
        dir.path(),
        "kda_indexer_graphql",
        "http://127.0.0.1:9/graphql",
        r#"[["a", "b"]]"#,
        r#"[{ field = "blocksFromHeight", rule = "oracle_orphan_dupes" }]"#,
    )
    .await;
    let ta = &ctx.targets["a"];
    let none = serde_json::Map::new();
    let ans = |rows: Vec<Value>| Answer {
        body: json!({"data": {"blocksFromHeight": {"edges": rows}}}),
        status: 200,
        raw: String::new(),
        ms: Vec::new(),
    };
    let hb = |hash: &str| json!({"node": {"chainId": "0", "height": RO, "hash": hash}});
    let mut a = ans(vec![hb("X")]);
    let mut b = ans(vec![hb("Y"), hb("X")]);
    assert!(ctx
        .gql_row_rules(ta, &none, &mut a, &mut b)
        .await
        .is_empty());
    assert_eq!(
        b.body["data"]["blocksFromHeight"]["edges"],
        json!([hb("Y"), hb("X")])
    );
}

// ---------------------------------------------------------------------------------------------
// `split_by_node` (review (d)): only a row the node proves off its canonical branch is an
// orphan. A row the node cannot settle (a failed read, a spent cap, a height above the cut)
// stays in the compare, and the record fails.

/// A chainweb-data side answering by path and query: `(status, body)`; anything else 404.
async fn path_side(answers: Vec<(&'static str, u16, Value)>) -> String {
    let app = Router::new().fallback(move |uri: axum::http::Uri| {
        let answers = answers.clone();
        async move {
            let pq = uri.path_and_query().map(|p| p.as_str()).unwrap_or("");
            match answers.iter().find(|(p, _, _)| *p == pq) {
                Some((_, s, b)) => (
                    axum::http::StatusCode::from_u16(*s).unwrap(),
                    [("content-type", "application/json")],
                    b.to_string(),
                ),
                None => (
                    axum::http::StatusCode::NOT_FOUND,
                    [("content-type", "text/plain")],
                    "Tx not found".to_string(),
                ),
            }
        }
    });
    super::serve(app).await
}

/// A compat/chainweb-data pair on `node`, each side answering by path and query.
async fn path_ctx(
    node: NodeMock,
    a: Vec<(&'static str, u16, Value)>,
    b: Vec<(&'static str, u16, Value)>,
    out: &std::path::Path,
) -> Ctx {
    let (nu, au, bu) = (
        node_server(node).await,
        path_side(a).await,
        path_side(b).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{bu}"
kind = "chainweb_data"
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

const TXS_RK: &str = "T1";
const TXS_PATH: &str = "/txs/txs?requestkey=T1";
const TX_PATH: &str = "/txs/tx?requestkey=T1";

fn txrow(block: &str) -> Value {
    json!({"requestKey": TXS_RK, "blockHash": block, "chain": 0, "height": RO, "code": "(x)"})
}

/// The node: `X` canonical at (0, RO), so stock's `Y` there is an orphan when the node can
/// say so.
fn split_node() -> NodeMock {
    let mut node = NodeMock {
        tip: RO + 10,
        ..NodeMock::default()
    };
    node.canon.insert((0, RO), "X".into());
    node
}

/// The ways the node cannot settle stock's `Y`, each set on the node or the context.
enum Undecided {
    ReadFails,
    CapSpent,
    AboveTheCut,
}

async fn split_case(path: &'static str, how: Option<Undecided>) -> (String, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let mut node = split_node();
    match how {
        Some(Undecided::ReadFails) => node.branch_fail = true,
        Some(Undecided::AboveTheCut) => node.branch_top = Some(RO - 1),
        _ => {}
    }
    let both = json!([txrow("X"), txrow("Y")]);
    let (a, b) = if path == TXS_PATH {
        (
            vec![(TXS_PATH, 200, json!([txrow("X")]))],
            vec![(TXS_PATH, 200, both)],
        )
    } else {
        (
            vec![(TX_PATH, 200, txrow("X"))],
            vec![(TXS_PATH, 200, both)],
        )
    };
    let ctx = path_ctx(node, a, b, dir.path()).await;
    if matches!(how, Some(Undecided::CapSpent)) {
        ctx.gql
            .compare_reads
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }
    let req = Request::new(path.to_string(), crate::gen::Origin::Seed, None);
    let mut o = ctx.process(&req).await;
    let o = o.remove(0);
    let paths = o
        .record
        .as_ref()
        .map(|r| r.diff.iter().map(|e| e.path.clone()).collect())
        .unwrap_or_default();
    (o.class, paths)
}

/// `/txs/txs`: stock lists ours' `X` and a `Y` the node cannot settle. `Y` stays a row ours
/// lacks and the record fails; only a `Y` the node shows off its branch goes under
/// `/orphans`. RED with undecided rows put back under `/orphans`.
#[tokio::test]
async fn split_txs_undecided_rows_stay_in_the_compare() {
    let (class, paths) = split_case(TXS_PATH, None).await;
    assert_eq!(class, "allowlisted", "{paths:?}");
    for how in [
        Undecided::ReadFails,
        Undecided::CapSpent,
        Undecided::AboveTheCut,
    ] {
        let (class, paths) = split_case(TXS_PATH, Some(how)).await;
        assert_eq!(class, "diff", "{paths:?}");
        assert!(
            !paths.iter().any(|p| p.starts_with("/orphans")),
            "{paths:?}"
        );
    }
}

/// `/txs/tx` 404 on stock: its `/txs/txs` lists ours' `X` and a `Y` the node cannot settle.
/// The 404 stays a difference. RED with undecided rows counted as orphans.
#[tokio::test]
async fn split_tx_404_undecided_rows_keep_the_difference() {
    let (class, paths) = split_case(TX_PATH, None).await;
    assert_eq!(class, "allowlisted", "{paths:?}");
    for how in [
        Undecided::ReadFails,
        Undecided::CapSpent,
        Undecided::AboveTheCut,
    ] {
        let (class, paths) = split_case(TX_PATH, Some(how)).await;
        assert_ne!(class, "allowlisted", "{paths:?}");
        assert_ne!(class, "ok", "{paths:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Ours' rows whose only stock copy is an orphan (review (b)): proven field by field on the
// node, never on ours' block alone.

/// The orphan's creationTime (stock's copy carries it), one second before the canonical one.
const T_ORPH: &str = "2026-12-03T08:59:59.123456Z";

/// The polled request key and the canonical (`BX`) and orphan (`BY`) blocks: 32-byte hashes,
/// as the node's payload read decodes them.
const T1: &str = "t1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BX: &str = "XAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const BY: &str = "YAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

/// The node: chain 0's canonical block at RO is `X` (creationTime T_US); `/poll` puts `t1` in
/// `X` with `events` (coin TRANSFERs or other events, `/poll` form).
fn pair_node(events: Value) -> NodeMock {
    let mut node = NodeMock {
        tip: RO + 10,
        ..NodeMock::default()
    };
    node.branch.insert(
        (0, RO),
        json!({"chainId": 0, "height": RO, "hash": BX, "creationTime": T_US}),
    );
    node.polls.insert(
        T1.into(),
        (
            0,
            json!({"reqKey": T1, "result": {"status": "success"}, "events": events,
                "metaData": {"blockHash": BX, "blockHeight": RO, "blockTime": T_US}}),
        ),
    );
    fullrow::commit_polls(&mut node, &HashMap::new(), json!([]));
    node
}

fn transfer_ev(from: &str, to: &str, amount: &str) -> Value {
    json!({"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
        "params": [from, to, serde_json::from_str::<Value>(amount).unwrap()], "moduleHash": "mh"})
}

/// A `/txs/account` row of `t1` in `block`.
fn xrow(block: &str, idx: u64, amount: &str, time: &str) -> Value {
    json!({"blockHash": block, "requestKey": T1, "chain": 0, "height": RO, "idx": idx,
        "token": "coin", "fromAccount": "k:a", "toAccount": "k:b", "crossChainAccount": null,
        "crossChainId": null, "amount": serde_json::from_str::<Value>(amount).unwrap(),
        "blockTime": time})
}

/// A `/txs/events` row of `t1` in `block`.
fn evrow(block: &str, idx: u64, params: Value, time: &str) -> Value {
    json!({"name": "coin.TRANSFER", "params": params, "moduleHash": "mh", "chain": 0,
        "height": RO, "blockTime": time, "blockHash": block, "requestKey": T1, "idx": idx})
}

/// `oracle_orphans_rows` on `route`: the stock rows moved, and both sides after.
async fn pair_run(
    node: NodeMock,
    route: RouteKind,
    ours: Value,
    stock: Value,
) -> (Vec<Value>, Value, Value) {
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), out.path()).await;
    let (mut va, mut vb) = (ours, stock);
    let path = match route {
        RouteKind::V1Txs => V1_REQ,
        RouteKind::Account => "/txs/account/k:a?token=coin",
        _ => "",
    };
    let moved = ctx
        .oracle_orphans_rows(&route, path, &mut va, &mut vb)
        .await;
    (moved, va, vb)
}

/// Refused: nothing moves, both sides as they were (the difference fails the record).
async fn assert_refused(node: NodeMock, route: RouteKind, ours: Value, stock: Value) {
    let (moved, va, vb) = pair_run(node, route, ours.clone(), stock.clone()).await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!((va, vb), (ours, stock));
}

/// Ours' transfer in the canonical `X`, stock's only copy in the orphan `Y`: ours' row is
/// proven field by field on the node (block, height, time, the TRANSFER at its idx with the
/// exact amount), then both leave. The hand-audited live shape.
#[tokio::test]
async fn pair_transfer_proven_on_the_node_leaves() {
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    let (moved, va, vb) = pair_run(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.50", T_REST)]),
        json!([xrow(BY, 0, "1.50", T_ORPH)]),
    )
    .await;
    assert_eq!(moved, vec![xrow(BY, 0, "1.50", T_ORPH)]);
    assert_eq!((va, vb), (json!([]), json!([])));
}

/// Ours carried the orphan's amount over to the canonical block, where the tx moved
/// another: stock's orphan copy agrees with ours, the node does not. Refused. RED with the
/// amount check reverted.
#[tokio::test]
async fn pair_transfer_wrong_amount_is_refused() {
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "2.5", T_REST)]),
        json!([xrow(BY, 0, "2.5", T_ORPH)]),
    )
    .await;
    // One unit of 1e-12 off is off.
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.000000000001")]));
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.000000000002", T_REST)]),
        json!([xrow(BY, 0, "1.000000000002", T_ORPH)]),
    )
    .await;
}

/// Ours kept the orphan's blockTime under the canonical block's hash. Refused. RED with the
/// blockTime check reverted.
#[tokio::test]
async fn pair_transfer_wrong_block_time_is_refused() {
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.5", T_ORPH)]),
        json!([xrow(BY, 0, "1.5", T_ORPH)]),
    )
    .await;
}

/// A phantom transfer: the orphan's execution had a second TRANSFER (idx 1), the canonical
/// one has none; ours lists both, as stock's orphan copy does. Refused. RED with the event
/// lookup at idx reverted to any TRANSFER of the tx.
#[tokio::test]
async fn pair_phantom_transfer_is_refused() {
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.5", T_REST), xrow(BX, 1, "1.5", T_REST)]),
        json!([xrow(BY, 0, "1.5", T_ORPH), xrow(BY, 1, "1.5", T_ORPH)]),
    )
    .await;
    // At idx 1 the node holds another event, not a TRANSFER.
    let node = pair_node(json!([
        transfer_ev("k:a", "k:b", "1.5"),
        {"name": "X_YIELD", "module": {"name": "pact", "namespace": null},
            "params": ["k:a", "k:b", 1.5], "moduleHash": "mh"}
    ]));
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.5", T_REST), xrow(BX, 1, "1.5", T_REST)]),
        json!([xrow(BY, 0, "1.5", T_ORPH), xrow(BY, 1, "1.5", T_ORPH)]),
    )
    .await;
}

/// Pairing: ours lacking a row stock's orphan copy has, a field the proof does not cover,
/// another receiver, a failed /poll, a spent read cap. Each refused.
#[tokio::test]
async fn pair_transfer_near_misses_are_refused() {
    let evs = json!([
        transfer_ev("k:a", "k:b", "1.5"),
        transfer_ev("k:a", "k:b", "1.5")
    ]);
    assert_refused(
        pair_node(evs.clone()),
        RouteKind::Account,
        json!([xrow(BX, 0, "1.5", T_REST)]),
        json!([xrow(BY, 0, "1.5", T_ORPH), xrow(BY, 1, "1.5", T_ORPH)]),
    )
    .await;
    let mut extra = xrow(BX, 0, "1.5", T_REST);
    extra["fee"] = json!(1);
    let mut extra_b = xrow(BY, 0, "1.5", T_ORPH);
    extra_b["fee"] = json!(1);
    assert_refused(
        pair_node(evs.clone()),
        RouteKind::Account,
        json!([extra]),
        json!([extra_b]),
    )
    .await;
    let mut other = xrow(BX, 0, "1.5", T_REST);
    other["toAccount"] = json!("k:c");
    let mut other_b = xrow(BY, 0, "1.5", T_ORPH);
    other_b["toAccount"] = json!("k:c");
    assert_refused(
        pair_node(evs.clone()),
        RouteKind::Account,
        json!([other]),
        json!([other_b]),
    )
    .await;
    let mut node = pair_node(evs.clone());
    node.poll_fail = true;
    assert_refused(
        node,
        RouteKind::Account,
        json!([xrow(BX, 0, "1.5", T_REST)]),
        json!([xrow(BY, 0, "1.5", T_ORPH)]),
    )
    .await;
}

/// Event rows: proven by name, params and moduleHash at the idx, then both leave; a wrong
/// param refused. RED with the params check reverted.
#[tokio::test]
async fn pair_event_wrong_param_is_refused() {
    let evs = json!([transfer_ev("k:a", "k:b", "1.5")]);
    let (moved, va, vb) = pair_run(
        pair_node(evs.clone()),
        RouteKind::Events,
        json!([evrow(BX, 0, json!(["k:a", "k:b", 1.5]), T_REST)]),
        json!([evrow(BY, 0, json!(["k:a", "k:b", 1.5]), T_ORPH)]),
    )
    .await;
    assert_eq!(moved.len(), 1);
    assert_eq!((va, vb), (json!([]), json!([])));
    assert_refused(
        pair_node(evs),
        RouteKind::Events,
        json!([evrow(BX, 0, json!(["k:a", "k:z", 1.5]), T_REST)]),
        json!([evrow(BY, 0, json!(["k:a", "k:z", 1.5]), T_ORPH)]),
    )
    .await;
}

/// Coinbase rows have no request key to poll: proven by the canonical block's payload (its
/// coinbase output pays the row's receiver the row's amount exactly) and header (blockTime),
/// else refused with both kept. RED with the coinbase output check reverted.
#[tokio::test]
async fn pair_coinbase_row_needs_the_payload_proof() {
    let cb = |block: &str, to: &str, amount: f64, time: &str| {
        json!({"blockHash": block, "requestKey": "<coinbase>", "chain": 0, "height": RO,
            "idx": 0, "token": "coin", "fromAccount": "", "toAccount": to,
            "crossChainAccount": null, "crossChainId": null, "amount": amount,
            "blockTime": time})
    };
    let node = || {
        let mut node = pair_node(json!([]));
        node.branch.insert(
            (0, RO),
            json!({"chainId": 0, "height": RO, "hash": BX, "creationTime": T_US,
                "payloadHash": "pX"}),
        );
        let out = json!({"result": {"status": "success"}, "events": [{"name": "TRANSFER",
            "module": {"name": "coin", "namespace": null}, "params": ["", "k:b", 0.9]}]});
        node.payloads.insert(
            "pX".into(),
            json!({"coinbase": kdx_types::hash::b64url_encode(out.to_string().as_bytes())}),
        );
        node
    };
    let (moved, va, vb) = pair_run(
        node(),
        RouteKind::Account,
        json!([cb(BX, "k:b", 0.9, T_REST)]),
        json!([cb(BY, "k:b", 0.9, T_ORPH)]),
    )
    .await;
    assert_eq!(moved.len(), 1);
    assert_eq!((va, vb), (json!([]), json!([])));
    // The orphan's reward carried over: another amount.
    assert_refused(
        node(),
        RouteKind::Account,
        json!([cb(BX, "k:b", 1.1, T_REST)]),
        json!([cb(BY, "k:b", 1.1, T_ORPH)]),
    )
    .await;
    // The orphan's miner carried over.
    assert_refused(
        node(),
        RouteKind::Account,
        json!([cb(BX, "k:m", 0.9, T_REST)]),
        json!([cb(BY, "k:m", 0.9, T_ORPH)]),
    )
    .await;
    // The orphan's time.
    assert_refused(
        node(),
        RouteKind::Account,
        json!([cb(BX, "k:b", 0.9, T_ORPH)]),
        json!([cb(BY, "k:b", 0.9, T_ORPH)]),
    )
    .await;
}

/// The `/v1/txs` page the pair tests read (`pair_run`): [`fullrow::ACCT`]'s coin txs.
const V1_REQ: &str = "/v1/txs/k:5fd26d23/coin/10";

/// A tx of [`fullrow::ACCT`] at chain 0 height `RO` with two coin TRANSFERs in its payload
/// output, the node serving it (`/poll`, canonical header, payload); ours' row of it, every
/// field the node's; and stock's copy in the orphan `Y` at its own time, with the orphan's
/// and the canonical execution's events together (seen live) and the orphan's own gas.
fn v1_pair() -> (NodeMock, Value, Value) {
    let u = fullrow::NodeTx::exec_with(0, RO, "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)", |o| {
        o["events"] = json!([
            transfer_ev(fullrow::ACCT, "k:z", "1.5"),
            transfer_ev(fullrow::ACCT, "k:m", "0.25")
        ]);
    });
    let mut node = NodeMock {
        tip: RO + 10,
        ..NodeMock::default()
    };
    u.install(&mut node);
    let mut ours = u.v1_row();
    ours["events"] = crate::oracle::v1txs_events(&u.poll());
    let mut stock = ours.clone();
    stock["blockHash"] = json!(BY);
    stock["blockTime"] = json!(T_ORPH);
    let mut evs = ours["events"].as_array().unwrap().clone();
    evs.extend(evs.clone());
    stock["events"] = Value::Array(evs);
    stock["gas"] = json!(6);
    (node, ours, stock)
}

/// Stock's copy of ours' row `a`: every field `a`'s but stock's block, time and events.
fn copy_of(a: &Value, stock: &Value) -> Value {
    let mut b = a.clone();
    for k in ["blockHash", "blockTime", "events"] {
        b[k] = stock[k].clone();
    }
    b
}

/// `/v1/txs`: ours in the canonical block at its creationTime, proven whole on the node
/// (payload output, `/poll`, signed command), stock's only copy in the orphan `Y`: stock's
/// copy goes under `/orphans`, ours leaves. Stock's other fields are the orphan
/// execution's and are not compared. RED with the `/v1/txs` arm refused again.
#[tokio::test]
async fn pair_v1txs_row_proven_on_the_node_leaves() {
    let (node, ours, stock) = v1_pair();
    let (moved, va, vb) = pair_run(
        node,
        RouteKind::V1Txs,
        json!([ours]),
        json!([stock.clone()]),
    )
    .await;
    assert_eq!(moved, vec![stock]);
    assert_eq!((va, vb), (json!([]), json!([])));
}

/// `/v1/txs` near misses, each refused with both rows kept: ours' events carried over from
/// stock (not the payload's), stock's copy at another height, ours' block not canonical,
/// no canonical header read, no payload, no `/poll` entry. RED with each check reverted.
#[tokio::test]
async fn pair_v1txs_near_misses_are_refused() {
    let (node, ours, stock) = v1_pair();
    let mut carried = ours.clone();
    carried["events"] = stock["events"].clone();
    assert_refused(
        node.clone(),
        RouteKind::V1Txs,
        json!([carried]),
        json!([stock.clone()]),
    )
    .await;
    let mut higher = stock.clone();
    higher["height"] = json!(RO + 1);
    assert_refused(
        node.clone(),
        RouteKind::V1Txs,
        json!([ours.clone()]),
        json!([higher]),
    )
    .await;
    let (mut a, mut b) = (ours.clone(), stock.clone());
    std::mem::swap(&mut a["blockHash"], &mut b["blockHash"]);
    assert_refused(node.clone(), RouteKind::V1Txs, json!([a]), json!([b])).await;
    let mut n = node.clone();
    n.branch_fail = true;
    assert_refused(
        n,
        RouteKind::V1Txs,
        json!([ours.clone()]),
        json!([stock.clone()]),
    )
    .await;
    let mut n = node.clone();
    n.payloads.clear();
    assert_refused(
        n,
        RouteKind::V1Txs,
        json!([ours.clone()]),
        json!([stock.clone()]),
    )
    .await;
    let mut n = node;
    n.polls.clear();
    assert_refused(n, RouteKind::V1Txs, json!([ours]), json!([stock])).await;
}

/// The review's H1 probe: ours and stock's orphan copy agree on an outcome the canonical
/// payload output contradicts (`success: false`, gas 999999, a made-up txid, other result
/// and metadata, where the payload says success with gas 5). Refused, both rows kept; so is
/// each of those fields alone. RED with ours' fields matched against stock's copy again.
#[tokio::test]
async fn pair_v1txs_ours_agreeing_with_the_orphan_not_the_node_is_refused() {
    let (node, ours, stock) = v1_pair();
    let bad = [
        ("success", json!(false)),
        ("result", json!("orphan-result")),
        ("gas", json!(999_999)),
        ("txid", json!(424_242)),
        ("metadata", json!({"x": 1})),
        ("logs", json!("orphan-logs")),
    ];
    let mut a = ours.clone();
    for (k, v) in &bad {
        a[*k] = v.clone();
    }
    let b = copy_of(&a, &stock);
    assert_refused(node.clone(), RouteKind::V1Txs, json!([a]), json!([b])).await;
    for (k, v) in bad {
        let mut a = ours.clone();
        a[k] = v;
        let b = copy_of(&a, &stock);
        assert_refused(node.clone(), RouteKind::V1Txs, json!([a]), json!([b])).await;
    }
}

/// The review's M1 probe: ours' two events in the other order (stock's copy too). Event
/// order is part of the tx output: refused. RED with the events compared as a multiset.
#[tokio::test]
async fn pair_v1txs_swapped_events_are_refused() {
    let (node, ours, stock) = v1_pair();
    let mut a = ours;
    a["events"].as_array_mut().unwrap().reverse();
    let b = copy_of(&a, &stock);
    assert_refused(node, RouteKind::V1Txs, json!([a]), json!([b])).await;
}

/// The review's L1: ours lists no row at the (chain, height) of stock's copy in the orphan
/// `Y`, and the canonical block there holds the tx, touching the page's account. Ours lacks
/// the canonical row: stock's copy stays in the compare (`/v1/txs` and `/txs/account`).
/// With the canonical block not holding the tx, it moves. RED with the canonical payload
/// check of the no-row arm reverted.
#[tokio::test]
async fn orphan_copy_of_a_tx_ours_lacks_stays() {
    let (node, _, stock) = v1_pair();
    let (moved, va, vb) = pair_run(
        node.clone(),
        RouteKind::V1Txs,
        json!([]),
        json!([stock.clone()]),
    )
    .await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!((va, vb), (json!([]), json!([stock.clone()])));
    // /txs/account of the same account: a transfer row of the tx in the orphan.
    let mut x = xrow(BY, 0, "1.5", T_ORPH);
    x["requestKey"] = stock["requestKey"].clone();
    x["fromAccount"] = json!(fullrow::ACCT);
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(
        node.clone(),
        SideMock::default(),
        SideMock::default(),
        out.path(),
    )
    .await;
    let (mut va, mut vb) = (json!([]), json!([x.clone()]));
    let path = "/txs/account/k:5fd26d23?token=coin";
    let moved = ctx
        .oracle_orphans_rows(&RouteKind::Account, path, &mut va, &mut vb)
        .await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!(vb, json!([x]));
    // Another tx of the orphan, not in the canonical block: moved.
    let mut other = stock.clone();
    other["requestKey"] = json!(T1);
    let (moved, _, vb) = pair_run(
        node.clone(),
        RouteKind::V1Txs,
        json!([]),
        json!([other.clone()]),
    )
    .await;
    assert_eq!((moved, vb), (vec![other], json!([])));
    // The canonical payload unreadable: stays.
    let mut n = node;
    n.payloads.clear();
    let (moved, _, _) = pair_run(n, RouteKind::V1Txs, json!([]), json!([stock])).await;
    assert!(moved.is_empty(), "{moved:?}");
}

/// The review's L1 probe, round 2 (`/v1/txs`): ours lists another tx (`t1`) in the canonical
/// block at the (chain, height) of stock's orphan copy, but no row of the copy's tx, which
/// the canonical block holds touching the page's account. Ours lacks that row: stock's copy
/// stays in the compare. With the canonical block not holding the copy's tx, it moves; with
/// the payload unreadable, it stays. RED with the canonical payload check of the `a_at` path
/// reverted.
#[tokio::test]
async fn v1txs_orphan_copy_beside_another_row_of_ours_stays() {
    const T2: &str = "t2AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let (node, ours, stock) = v1_pair();
    let mut other_ours = ours;
    other_ours["requestKey"] = json!(T1);
    let (moved, va, vb) = pair_run(
        node.clone(),
        RouteKind::V1Txs,
        json!([other_ours.clone()]),
        json!([stock.clone()]),
    )
    .await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!(
        (va, vb),
        (json!([other_ours.clone()]), json!([stock.clone()]))
    );
    // A tx of the orphan the canonical block does not hold: moved.
    let mut gone = stock.clone();
    gone["requestKey"] = json!(T2);
    let (moved, _, vb) = pair_run(
        node.clone(),
        RouteKind::V1Txs,
        json!([other_ours.clone()]),
        json!([gone.clone()]),
    )
    .await;
    assert_eq!((moved, vb), (vec![gone], json!([])));
    // The canonical payload unreadable: stays.
    let mut n = node;
    n.payloads.clear();
    let (moved, _, _) = pair_run(n, RouteKind::V1Txs, json!([other_ours]), json!([stock])).await;
    assert!(moved.is_empty(), "{moved:?}");
}

/// The review's L1 probe, round 2 (`/txs/account`): two transfers of the account in one
/// canonical block, ours lists only `t1`'s, stock lists the other tx's in the orphan `Y`.
/// Ours lacks that row: stock's copy stays in the compare. RED with the canonical payload
/// check of the `a_at` path reverted.
#[tokio::test]
async fn account_orphan_copy_beside_another_row_of_ours_stays() {
    let (node, ours, stock) = v1_pair();
    let mut a = xrow(ours["blockHash"].as_str().unwrap(), 1, "0.25", T_REST);
    a["fromAccount"] = json!(fullrow::ACCT);
    let mut x = xrow(BY, 0, "1.5", T_ORPH);
    x["requestKey"] = stock["requestKey"].clone();
    x["fromAccount"] = json!(fullrow::ACCT);
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), out.path()).await;
    let (mut va, mut vb) = (json!([a.clone()]), json!([x.clone()]));
    let path = "/txs/account/k:5fd26d23?token=coin";
    let moved = ctx
        .oracle_orphans_rows(&RouteKind::Account, path, &mut va, &mut vb)
        .await;
    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!((va, vb), (json!([a]), json!([x])));
}

/// `/txs/search`, the oracle-gap arm: ours' row in the canonical block (the node serves the
/// tx in full), stock's orphan copy in `Y` moved out. Ours' `result` must be the node's /poll outcome: a carried-over `TxFailed`
/// (the orphan's) is refused. RED with the result check reverted.
#[tokio::test]
async fn search_gap_wrong_result_is_refused() {
    let req = "/txs/search?search=coin.transfer&minheight=6999000&maxheight=7000005&limit=10";
    let t0 = || super::row("t0", 0, RO - 5, "B5");
    let t1 = super::fullrow::NodeTx::exec(0, RO, "(coin.transfer \"k:a\" \"k:b\" 1.5)");
    let run = |result: &'static str| {
        let t1 = t1.clone();
        async move {
            let out = tempfile::tempdir().unwrap();
            let mut node = NodeMock {
                tip: RO + 10,
                ..NodeMock::default()
            };
            node.canon.insert((0, RO - 5), "B5".into());
            t1.install(&mut node);
            let mut ours = t1.search_row();
            ours["result"] = json!(result);
            let mut stock = t1.search_row();
            stock["blockHash"] = json!(BY);
            stock["result"] = json!(result);
            let a = SideMock {
                search: json!([ours, t0()]),
                recent: super::recent_at(RO + 10),
                ..SideMock::default()
            };
            let b = SideMock {
                search: json!([stock, t0()]),
                recent: super::recent_at(RO + 10),
                ..SideMock::default()
            };
            let (ctx, _) = setup(node, a, b, out.path()).await;
            compare(&ctx, req).await
        }
    };
    let (class, ids, paths) = run("TxSucceeded").await;
    assert_eq!(class, "allowlisted", "{ids:?} {paths:?}");
    let (class, ids, paths) = run("TxFailed").await;
    assert_eq!(class, "diff", "{ids:?} {paths:?}");
}

// ---- After a refused orphan pairing: no other rule takes ours' row out (PR #111 review) ----

const M1_REQ: &str = "/txs/account/k:a?token=coin&chain=0&limit=1";

/// The review's M1, replayed with its own values: ours carried the orphan's amount 2.5 over
/// to the canonical `X`, where the node's TRANSFER moved 1.5. The orphan pairing refuses and
/// puts stock's copy in `Y` back; ours is full and that copy sits at ours' lowest height
/// inside the lag horizon, so `rest_compose` places it as ours-limit-edge. Ours' row must
/// not then pass as cwd-missing-node on its block and an event naming the account: the
/// record fails. RED with `node_confirms`' field proof reverted.
#[tokio::test]
async fn m1_limit_edge_drops_the_orphan_copy_and_a_wrong_amount_fails() {
    let ours = json!([xrow(BX, 0, "2.5", T_REST)]);
    let stock = json!([xrow(BY, 0, "2.5", T_ORPH)]);
    // The rules themselves.
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), out.path()).await;
    let (mut va, mut vb) = (ours.clone(), stock.clone());
    let moved = ctx
        .oracle_orphans_rows(&RouteKind::Account, M1_REQ, &mut va, &mut vb)
        .await;
    assert!(moved.is_empty(), "{moved:?}");
    let req = Request::new(M1_REQ.into(), Origin::Seed, None);
    let r = ctx
        .rest_compose(
            &req,
            false,
            &mut va,
            &mut vb,
            true,
            Some(RO),
            Some(RO - 100),
            &Default::default(),
        )
        .await;
    assert!(r.is_err(), "wrong amount accepted: {r:?}");
    // The stored record in the referee, bounded by ours' tip: it stays unexplained.
    let dir = tempfile::tempdir().unwrap();
    let node = pair_node(json!([transfer_ev("k:a", "k:b", "1.5")]));
    let nu = node_server(node).await;
    // The stored form reads no target: their URLs are the node mock's.
    let cfg = super::e2b::rest_cfg(&nu, &nu, &nu, dir.path(), "chainweb_data");
    let mut rec = super::e2b::rest_record("account", M1_REQ, &ours, &stock);
    rec.a_tip_height = Some(RO + 100);
    rec.a_lowest_height = Some(RO);
    let rep = super::e2_referee(cfg, dir.path(), &[rec]).await;
    assert_eq!(rep.explained, 0, "{rep:?}");
}

/// M1 live: both pages full (limit 2) and stock's page reaching lower, so the node-gap cut
/// drops stock's orphan copy of `u1` at ours' lowest height as its surplus. Ours' `u1` with
/// the node's amount (1.5) is proven on the node and leaves; with the orphan's 2.5 the
/// record is a diff. RED (2.5 allowlisted) with `node_confirms`' field proof reverted.
#[tokio::test]
async fn m1_live_node_gap_cut_drops_the_orphan_copy_and_a_wrong_amount_fails() {
    use super::e2b::{acct_row, reads_server, rest_cfg, rest_node};
    const REQ: &str = "/txs/account/k:5fd26d23?token=coin&chain=9&limit=2";
    for (amount, class) in [("1.5", "allowlisted"), ("2.5", "diff")] {
        let dir = tempfile::tempdir().unwrap();
        let s1 = acct_row("s1", 7_000_106, "2.0");
        let ours = json!([s1, acct_row("u1", 7_000_105, amount)]);
        let mut copy = acct_row("u1", 7_000_105, "2.5");
        copy["blockHash"] = json!("o7000105");
        let stock = json!([s1, copy, acct_row("e1", 7_000_104, "5.0")]);
        let nu = node_server(rest_node()).await;
        let (au, bu) = (
            reads_server(vec![ours]).await,
            reads_server(vec![stock]).await,
        );
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        assert_eq!(o.class, class, "amount {amount}: {o:?}");
        if class == "allowlisted" {
            assert!(
                o.allowlist_ids.contains(&"cwd-missing-node".to_string()),
                "{o:?}"
            );
        }
    }
}

/// A `/v1/txs` row only ours lists whose request key stock lists in a row `rest_compose`
/// drops (its copy in `Y` at ours' lowest height, placed as ours-limit-edge) is refused:
/// which copy is right is not settled there. A row whose key stock does not list at all
/// still passes, proven whole on the node (kdatxs-missing-node). RED with the stock
/// request-key check reverted.
#[tokio::test]
async fn v1txs_only_ours_row_whose_key_stock_lists_in_a_dropped_row_is_refused() {
    use super::fullrow::{NodeTx, ACCT};
    let t1 = NodeTx::exec(0, RO, "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)");
    let mut node = NodeMock {
        tip: RO + 10,
        ..NodeMock::default()
    };
    t1.install(&mut node);
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), out.path()).await;
    let v1 = |rk: &str, block: &str, h: u64| json!({"requestKey": rk, "blockHash": block, "chain": 0, "height": h, "amount": 2.5});
    let req = Request::new(format!("/v1/txs/{ACCT}/coin/1"), Origin::Seed, None);
    for (stock, ok) in [
        (json!([v1("e1", "E", RO - 1)]), true),
        (json!([v1(&t1.rk, "Y", RO)]), false),
    ] {
        let rks = super::super::request_keys(&stock);
        let (mut va, mut vb) = (json!([t1.v1_row()]), stock.clone());
        let r = ctx
            .rest_compose(
                &req,
                true,
                &mut va,
                &mut vb,
                true,
                Some(RO),
                Some(RO - 100),
                &rks,
            )
            .await;
        assert_eq!(r.is_ok(), ok, "{stock}: {r:?}");
    }
}

/// The live node-gap arm: ours lists `u1` twice (not a self-transfer), stock not at all.
/// Each copy would pass the node proof on its own; neither leaves, and the record is a
/// diff. Listed once, it leaves (cwd-missing-node). RED with the duplicate guard reverted.
#[tokio::test]
async fn node_gap_a_row_ours_lists_twice_is_refused() {
    use super::e2b::{acct_row, reads_server, rest_cfg, rest_node};
    const REQ: &str = "/txs/account/k:5fd26d23?token=coin&chain=9&limit=5";
    for (copies, class) in [(1, "allowlisted"), (2, "diff")] {
        let dir = tempfile::tempdir().unwrap();
        let s1 = acct_row("s1", 7_000_106, "2.0");
        let mut ours = vec![s1.clone()];
        for _ in 0..copies {
            ours.push(acct_row("u1", 7_000_105, "1.5"));
        }
        let nu = node_server(rest_node()).await;
        let (au, bu) = (
            reads_server(vec![Value::Array(ours)]).await,
            reads_server(vec![json!([s1])]).await,
        );
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        assert_eq!(o.class, class, "{copies} copies: {o:?}");
    }
}

/// The `/txs/search` oracle-gap arm: ours lists `h1` twice in one block, stock not at all.
/// Each copy would pass the node proof on its own; both stay, and the record is a diff
/// (listed once it is oracle-gap: `search_rows_the_node_confirms_are_oracle_gap`). RED with
/// the duplicate guard reverted.
#[tokio::test]
async fn search_gap_a_row_ours_lists_twice_is_refused() {
    let req = "/txs/search?search=Au4cjML8&minheight=7392000&maxheight=7392500&limit=10";
    let out = tempfile::tempdir().unwrap();
    let mut node = super::canon_node(&[1], 7_392_000..7_392_500);
    node.poll.insert("h1".into(), (1, "c7392368".into()));
    let a = SideMock {
        search: json!([
            super::row("h1", 1, 7_392_368, "c7392368"),
            super::row("h1", 1, 7_392_368, "c7392368"),
            super::row("t0", 1, 7_392_000, "c7392000"),
        ]),
        ..SideMock::default()
    };
    let b = SideMock {
        search: json!([super::row("t0", 1, 7_392_000, "c7392000")]),
        recent: super::recent_at(7_400_400),
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, a, b, out.path()).await;
    let (class, ids, paths) = compare(&ctx, req).await;
    assert_eq!(class, "diff", "{ids:?} {paths:?}");
}

/// A self-transfer (listed twice by contract, as sender and receiver, under one idx) in
/// the orphan pairing: idx pairs one to one, so its two rows pair with no single stock copy
/// and the pairing refuses. Refusing is sound; this pins it.
#[tokio::test]
async fn pair_self_transfer_is_refused() {
    let selfx = |block: &str, time: &str| {
        let mut r = xrow(block, 0, "1.5", time);
        r["toAccount"] = json!("k:a");
        r
    };
    assert_refused(
        pair_node(json!([transfer_ev("k:a", "k:a", "1.5")])),
        RouteKind::Account,
        json!([selfx("X", T_REST), selfx("X", T_REST)]),
        json!([selfx("Y", T_ORPH), selfx("Y", T_ORPH)]),
    )
    .await;
}

/// The live node-gap arm on `/v1/txs`: both pages full (limit 2) and the cut drops
/// kda-txs' copy of `u1` in the orphan `o7000105` as its surplus. Ours' `u1` must not then
/// leave as kdatxs-missing-node: a diff. Ours and the copy both carry a gas the node does
/// not (the orphan pairing proves ours on the node, [`orphan_rows::v1tx_orphan_pair`], and
/// refuses). With no stock copy of `u1` at all, it leaves, proven whole on the node; with a
/// copy in the orphan, of the orphan's own `gasLimit`, ours leaves and the copy goes under
/// `/orphans` (oracle-orphan-rows: stock's fields are the orphan execution's, not compared).
/// RED (allowlisted) with the node-gap arm's stock request-key check reverted, or with ours
/// matched against stock's copy instead of the node.
#[tokio::test]
async fn v1txs_live_node_gap_cut_drops_the_orphan_copy_and_is_refused() {
    use super::e2b::{reads_server, rest_cfg, rest_node};
    const REQ: &str = "/v1/txs/k:5fd26d23/coin/2";
    let v1 = |rk: &str, h: u64, block: &str| {
        json!({"requestKey": rk, "chain": 9, "height": h, "blockHash": block,
            "amount": 2.5, "code": "x", "events": [], "gasLimit": 600})
    };
    let u1 =
        super::fullrow::NodeTx::exec(9, 7_000_105, "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)");
    let s1 = v1("s1", 7_000_106, "c7000106");
    let e1 = v1("e1", 7_000_104, "c7000104");
    // (stock's copy: its gasLimit, ours' and its gas; the class)
    for (copy, class) in [
        (None, "allowlisted"),
        (Some((1000, 999_999)), "diff"),
        (Some((1001, 5)), "allowlisted"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut row = u1.v1_row();
        let mut stock = vec![s1.clone()];
        if let Some((gas_limit, gas)) = copy {
            row["gas"] = json!(gas);
            let mut c = row.clone();
            c["blockHash"] = json!("o7000105");
            c["gasLimit"] = json!(gas_limit);
            stock.push(c);
        }
        let ours = json!([s1, row]);
        stock.push(e1.clone());
        let mut node = rest_node();
        u1.install(&mut node);
        let nu = node_server(node).await;
        let (au, bu) = (
            reads_server(vec![ours]).await,
            reads_server(vec![Value::Array(stock)]).await,
        );
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "kda_txs"))
            .await
            .unwrap();
        let req = Request::new(REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        assert_eq!(o.class, class, "copy {copy:?}: {o:?}");
        if copy == Some((1001, 5)) {
            assert!(
                o.allowlist_ids.contains(&"oracle-orphan-rows".to_string()),
                "{o:?}"
            );
        }
    }
}

/// A chainweb-data mock: `page` on every account page, `tx` on `/txs/tx`.
async fn cwd_gap_server(page: Value, tx: Value) -> String {
    let app = Router::new().fallback(move |uri: Uri| {
        let (page, tx) = (page.clone(), tx.clone());
        async move {
            let p = uri.path();
            if p.starts_with("/txs/account") {
                Json(page)
            } else if p.starts_with("/txs/tx") {
                Json(tx)
            } else {
                Json(json!([]))
            }
        }
    });
    serve(app).await.trim_end_matches('/').to_string()
}

/// M-A: the `cwd-transfers-gap` arm. chainweb-data's `/txs/tx` holds u1 in c7000105 with
/// `coin.TRANSFER x -> account 1.5` (and so does the node). A correct row only ours lists
/// leaves as cwd-transfers-gap. A wrong amount, a phantom second row of the tx (idx 1, no
/// such event on the node) and a row ours lists twice are diffs: chainweb-data's event names
/// only the block and the accounts. RED (allowlisted) with the arm's `node_confirms` (wrong
/// amount, phantom) or its duplicate guard (duplicate) reverted.
#[tokio::test]
async fn transfers_gap_proves_ours_rows_on_the_node() {
    use super::e2b::{acct_row, reads_server, rest_cfg, rest_node};
    const REQ: &str = "/txs/account/k:5fd26d23?token=coin&chain=9&limit=5";
    let s1 = acct_row("s1", 7_000_106, "2.0");
    let u1 = acct_row("u1", 7_000_105, "1.5");
    let mut phantom = acct_row("u1", 7_000_105, "9.9");
    phantom["idx"] = json!(1);
    let mut bad = Vec::new();
    let tx = json!({"requestKey": "u1", "blockHash": "c7000105", "events": [
        {"name": "coin.TRANSFER", "params": ["x", "k:5fd26d23", 1.5]}]});
    for (case, ours, stock, class) in [
        ("control", json!([s1, u1]), json!([s1]), "allowlisted"),
        (
            "wrong amount",
            json!([s1, acct_row("u1", 7_000_105, "2.5")]),
            json!([s1]),
            "diff",
        ),
        ("duplicate", json!([s1, u1, u1]), json!([s1, u1]), "diff"),
        ("phantom", json!([s1, u1, phantom]), json!([s1, u1]), "diff"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(rest_node()).await;
        let (au, bu) = (
            reads_server(vec![ours]).await,
            cwd_gap_server(stock, tx.clone()).await,
        );
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        let ids_ok =
            class != "allowlisted" || o.allowlist_ids == vec!["cwd-transfers-gap".to_string()];
        if o.class != class || !ids_ok {
            bad.push(format!(
                "{case}: want {class}, got {} {:?}",
                o.class, o.allowlist_ids
            ));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// L-A: the node-gap arm takes only rows of the queried account's page. w1's events on the
/// node: `TRANSFER y -> z 3.0` (idx 0), the account's gas `TRANSFER k:5fd26d23 -> miner 0.01`
/// (idx 1) and `free.tok.TRANSFER k:5fd26d23 -> z 1.0` (idx 2). Ours' gas row leaves as
/// cwd-missing-node; the `y -> z` row (true on the node, not the account's) and the
/// `free.tok` row on a `token=coin` page are diffs. RED (allowlisted) with
/// `account_row_is_queried` reverted.
#[tokio::test]
async fn node_gap_takes_only_the_queried_accounts_rows() {
    use super::e2b::{acct_row, reads_server, rest_cfg, rest_node, ACCT_TIME_US};
    const REQ: &str = "/txs/account/k:5fd26d23?token=coin&chain=9&limit=5";
    let w1 = |idx: u64, from: &str, to: &str, amount: &str, token: &str| {
        let mut r = acct_row("w1", 7_000_105, amount);
        r["idx"] = json!(idx);
        r["fromAccount"] = json!(from);
        r["toAccount"] = json!(to);
        r["token"] = json!(token);
        r
    };
    let s1 = acct_row("s1", 7_000_106, "2.0");
    let mut bad = Vec::new();
    for (case, row, class) in [
        (
            "gas",
            w1(1, "k:5fd26d23", "miner", "0.01", "coin"),
            "allowlisted",
        ),
        ("not the account's", w1(0, "y", "z", "3.0", "coin"), "diff"),
        (
            "other token",
            w1(2, "k:5fd26d23", "z", "1.0", "free.tok"),
            "diff",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut node = rest_node();
        node.polls.insert(
            "w1".into(),
            (
                9,
                json!({"reqKey": "w1", "metaData": {"blockHash": "c7000105",
                    "blockHeight": 7_000_105u64, "blockTime": ACCT_TIME_US},
                "events": [
                    {"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
                        "params": ["y", "z", 3.0]},
                    {"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
                        "params": ["k:5fd26d23", "miner", 0.01]},
                    {"name": "TRANSFER", "module": {"name": "tok", "namespace": "free"},
                        "params": ["k:5fd26d23", "z", 1.0]}]}),
            ),
        );
        let nu = node_server(node).await;
        let (au, bu) = (
            reads_server(vec![json!([s1, row])]).await,
            reads_server(vec![json!([s1])]).await,
        );
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        let ids_ok =
            class != "allowlisted" || o.allowlist_ids == vec!["cwd-missing-node".to_string()];
        if o.class != class || !ids_ok {
            bad.push(format!(
                "{case}: want {class}, got {} {:?}",
                o.class, o.allowlist_ids
            ));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// The `kdatxs-gap` arm (kda-txs as stock, chainweb-data as the third target): a `/v1/txs`
/// row only ours lists, whose `/txs/tx` on chainweb-data is in ours' block with an event
/// naming the account, and which the node proves whole, leaves as kdatxs-gap. Listed twice by ours it settles nothing, and
/// the record is a diff. RED (allowlisted) with the arm's duplicate guard reverted.
#[tokio::test]
async fn kdatxs_gap_a_row_ours_lists_twice_is_refused() {
    use super::e2b::{reads_server, V1_REQ};
    let mut bad = Vec::new();
    let r1 = super::fullrow::NodeTx::exec(0, 7_006_546, "(coin.transfer \"k:5fd26d23\" \"z\" 1.5)");
    let tx = json!({"requestKey": r1.rk, "blockHash": r1.block, "events": [
        {"name": "coin.TRANSFER", "params": ["k:5fd26d23", "z", 1.5]}]});
    for (copies, class) in [(1, "allowlisted"), (2, "diff")] {
        let dir = tempfile::tempdir().unwrap();
        let ours = Value::Array(vec![r1.v1_row(); copies]);
        let mut node = super::canon_node(&[0], 7_006_500..7_006_600);
        r1.install(&mut node);
        let nu = node_server(node).await;
        let (au, bu, cu) = (
            reads_server(vec![ours]).await,
            reads_server(vec![json!([])]).await,
            cwd_gap_server(json!([]), tx.clone()).await,
        );
        let allow =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
        let out = dir.path();
        let cfg: crate::config::CompareConfig = toml::from_str(&format!(
            r#"
network = "mainnet01"
rate_rps = 1000.0
follow_depth = 0
pairs = [["a", "b"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 20000
[targets.a]
url = "{au}"
kind = "kda_indexer_compat"
[targets.b]
url = "{bu}"
kind = "kda_txs"
[targets.c]
url = "{cu}"
kind = "chainweb_data"
"#
        ))
        .unwrap();
        let ctx = Ctx::new(cfg).await.unwrap();
        let req = Request::new(V1_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        let ids_ok = class != "allowlisted" || o.allowlist_ids == vec!["kdatxs-gap".to_string()];
        if o.class != class || !ids_ok {
            bad.push(format!(
                "{copies} copies: want {class}, got {} {:?}",
                o.class, o.allowlist_ids
            ));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

// /txs/events and /txs/recent: stock's orphan copies settled on the node (hourly
// 2026-12-04 T10-T12 shapes; hashes synthetic)

const EV_SEARCH: &str = "/txs/events?search=ns.dex.SWAP&limit=100";

/// A `/txs/events` SWAP row of `t1` at `h` in `block`, event idx 3.
fn swaprow(block: &str, h: u64, time: &str) -> Value {
    json!({"name": "ns.dex.SWAP", "params": ["k:a", "k:a", 1.5, "coin", 2.25, "ns.tok"],
        "moduleHash": "mh", "chain": 0, "height": h, "blockTime": time, "blockHash": block,
        "requestKey": T1, "idx": 3})
}

/// Ten SWAP rows: `t1` at RO in `block`, nine others equal on both sides.
fn swaps(block: &str, time: &str) -> Value {
    let mut v = vec![swaprow(block, RO, time)];
    for i in 1..10u64 {
        let mut r = swaprow(&format!("Z{i}"), RO - i, T_REST);
        r["requestKey"] = json!(format!("other{i}"));
        r["chain"] = json!(4);
        v.push(r);
    }
    Value::Array(v)
}

/// The node: `/poll` (and the payload) put `t1` in BX at RO with its four events, SWAP at 3.
fn swap_node() -> NodeMock {
    let ev = |name: &str, params: Value| {
        json!({"name": name, "module": {"name": "dex", "namespace": "ns"}, "params": params,
            "moduleHash": "mh"})
    };
    pair_node(json!([
        transfer_ev("k:a", "k:p", "1.5"),
        transfer_ev("k:p", "k:a", "2.25"),
        ev("UPDATE", json!(["p", 1, 2])),
        ev("SWAP", json!(["k:a", "k:a", 1.5, "coin", 2.25, "ns.tok"])),
    ]))
}

async fn events_compare(
    node: NodeMock,
    ours: Value,
    stock: Value,
) -> (String, Vec<String>, Vec<String>) {
    let out = tempfile::tempdir().unwrap();
    let a = SideMock {
        events: ours,
        ..SideMock::default()
    };
    let b = SideMock {
        events: stock,
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, a, b, out.path()).await;
    compare(&ctx, EV_SEARCH).await
}

/// A, events: stock's row of `t1` is the orphan BY's copy at the same height; ours' BX is the
/// node's /poll block and the canonical header, ours' blockTime its creationTime, the SWAP
/// the payload's event 3. Explained.
#[tokio::test]
async fn ccp_events_orphan_copy_is_explained() {
    let (class, ids, paths) =
        events_compare(swap_node(), swaps(BX, T_REST), swaps(BY, T_ORPH)).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?} {ids:?}");
}

/// A, events: stock lists the canonical copy and an orphan copy one height lower. The orphan
/// copy leaves; the canonical copies compare.
#[tokio::test]
async fn ccp_events_duplicate_orphan_copy_one_height_lower_is_explained() {
    let mut stock = swaps(BX, T_REST);
    stock
        .as_array_mut()
        .unwrap()
        .insert(1, swaprow(BY, RO - 1, T_ORPH));
    let (class, ids, paths) = events_compare(swap_node(), swaps(BX, T_REST), stock).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?} {ids:?}");
}

/// A, events negatives: ours' block not canonical (the branch names the orphan), ours
/// listing the event row twice, and no node (every read 500) all stay diffs.
#[tokio::test]
async fn ccp_events_orphan_copy_negatives_stay_diffs() {
    let mut not_canon = swap_node();
    not_canon.branch.insert(
        (0, RO),
        json!({"chainId": 0, "height": RO, "hash": BY, "creationTime": T_US}),
    );
    let mut twice = swaps(BX, T_REST);
    twice
        .as_array_mut()
        .unwrap()
        .insert(1, swaprow(BX, RO, T_REST));
    let mut down = swap_node();
    down.poll_fail = true;
    down.branch_fail = true;
    for (why, node, ours) in [
        ("not canonical", not_canon, swaps(BX, T_REST)),
        ("ours twice", swap_node(), twice),
        ("no node", down, swaps(BX, T_REST)),
    ] {
        let (class, _, paths) = events_compare(node, ours, swaps(BY, T_ORPH)).await;
        assert_eq!(class, "diff", "{why}: {paths:?}");
    }
}

/// The live T12 shape: ours lists `k0` once in wK2Dw at RH; stock lists it there too and
/// again in the orphan ORPH1 at RH - 1 (the orphan's execution failed).
fn recent_dup_stock() -> Value {
    let mut stock = recent("wK2Dw", T_REST);
    let mut orphan = rrow("k0", "ORPH1", "2026-12-03T08:59:31.5Z");
    orphan["height"] = json!(RH - 1);
    orphan["result"] = json!("TxFailed");
    stock.as_array_mut().unwrap().insert(1, orphan);
    stock
}

/// `recent_node` with the canonical header at (1, RH - 1) `canon_below`.
fn recent_node_below(canon_below: &str) -> NodeMock {
    let mut node = recent_node("wK2Dw", "wK2Dw");
    node.branch.insert(
        (1, RH - 1),
        json!({"chainId": 1, "height": RH - 1, "hash": canon_below, "creationTime": T_US - 30}),
    );
    node
}

/// A, duplicate at h-1: the orphan copy leaves, stock's copy in ours' block compares on
/// every field. RED with the duplicate arm reverted (the extra stock row stays a diff).
#[tokio::test]
async fn ccp_recent_duplicate_orphan_copy_one_height_lower_is_explained() {
    let (class, ids, paths, calls) = recent_compare(
        recent_node_below("PARNT"),
        recent("wK2Dw", T_REST),
        recent_dup_stock(),
    )
    .await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec![ID_B.to_string()]);
    assert!(!calls.iter().any(|c| c.contains("/header?")), "{calls:?}");
}

/// A, a single stock copy one height lower: settled the same way (its height rewritten).
#[tokio::test]
async fn ccp_recent_single_orphan_copy_one_height_lower_is_explained() {
    let mut stock = recent("wK2Dw", T_REST);
    stock[0]["blockHash"] = json!("ORPH1");
    stock[0]["height"] = json!(RH - 1);
    let (class, ids, paths, _) =
        recent_compare(recent_node_below("PARNT"), recent("wK2Dw", T_REST), stock).await;
    assert_eq!(class, "allowlisted", "unexplained: {paths:?}");
    assert_eq!(ids, vec![ID_B.to_string()]);
}

/// A, duplicate negatives, each a diff: ours' block not canonical at RH; stock's other
/// block canonical at its own height; ours listing the tx twice; the canonical-equal copy
/// differing from ours in another field; no node (every read 500).
#[tokio::test]
async fn ccp_recent_duplicate_negatives_stay_diffs() {
    let mut not_canon = recent_node_below("PARNT");
    not_canon.branch.insert(
        (1, RH),
        json!({"chainId": 1, "height": RH, "hash": "OTHER", "creationTime": T_US}),
    );
    let mut twice = recent("wK2Dw", T_REST);
    twice
        .as_array_mut()
        .unwrap()
        .insert(1, rrow("k0", "wK2Dw", T_REST));
    let mut differs = recent_dup_stock();
    differs[0]["sender"] = json!("x");
    let mut down = recent_node_below("PARNT");
    down.poll_fail = true;
    down.branch_fail = true;
    let ours = || recent("wK2Dw", T_REST);
    for (why, node, a, b) in [
        ("ours not canonical", not_canon, ours(), recent_dup_stock()),
        (
            "stock's canonical",
            recent_node_below("ORPH1"),
            ours(),
            recent_dup_stock(),
        ),
        (
            "ours twice",
            recent_node_below("PARNT"),
            twice,
            recent_dup_stock(),
        ),
        ("copy differs", recent_node_below("PARNT"), ours(), differs),
        ("no node", down, ours(), recent_dup_stock()),
    ] {
        let (class, _, paths, _) = recent_compare(node, a, b).await;
        assert_eq!(class, "diff", "{why}: {paths:?}");
    }
}

/// A, a single stock copy at RH - 1 whose block is the canonical header at its own height:
/// not an orphan, so a diff. RED with the `hb != h` canonical check on stock's block reverted.
#[tokio::test]
async fn ccp_recent_single_copy_canonical_at_its_height_stays_a_diff() {
    let mut stock = recent("wK2Dw", T_REST);
    stock[0]["blockHash"] = json!("ORPH1");
    stock[0]["height"] = json!(RH - 1);
    let (class, _, paths, _) =
        recent_compare(recent_node_below("ORPH1"), recent("wK2Dw", T_REST), stock).await;
    assert_eq!(class, "diff", "{paths:?}");
}

/// A, the node's cut moves mid-proof: the compare's first cut tops at `tip` (RH - 1), below
/// ours' height, so the canonical read at RH re-reads the cut (now at RH). The proof spans
/// two cuts and refuses. With the cut fixed above RH the same rows settle. RED with the
/// `cut_rereads` check reverted.
#[tokio::test]
async fn ccp_recent_cut_moved_mid_proof_refuses() {
    for (tip, want) in [(RH + 50, "allowlisted"), (RH - 1, "diff")] {
        let cut = Arc::new(Mutex::new(0u64));
        let mut node = recent_node_below("PARNT");
        node.tip = tip;
        node.moving_cut = Some(cut.clone());
        let mut stock = recent("wK2Dw", T_REST);
        stock[0]["blockHash"] = json!("ORPH1");
        stock[0]["height"] = json!(RH - 1);
        let out = tempfile::tempdir().unwrap();
        let a = SideMock {
            recent: recent("wK2Dw", T_REST),
            ..SideMock::default()
        };
        let b = SideMock {
            recent: stock,
            ..SideMock::default()
        };
        let (ctx, _) = setup(node, a, b, out.path()).await;
        // The run's own cut reads at setup do not count: the compare's first cut is at `tip`.
        *cut.lock().unwrap() = 0;
        let (class, _, paths) = compare(&ctx, "/txs/recent").await;
        assert_eq!(class, want, "tip {tip}: {paths:?}");
    }
}

// --- cwd-recent-orphan-short: stock's /txs/recent short by its orphan duplicate copies ---

const ID_S: &str = "cwd-recent-orphan-short";

/// Ours' ten rows at chain 1, heights RH down to RH-9, each a tx the node serves whole
/// ([`super::fullrow::NodeTx`]: `/poll`, the canonical header and a payload that verifies);
/// stock lists the first eight. Stock's /txs/txs lists k0 and k1 twice: in ours' block and in
/// orphan `X<i>` at the same height. The branch's block at each height is ours' unless
/// `canon_override` names another.
fn short_case(canon_override: &[(u64, &str)]) -> (NodeMock, Value, Value, Value) {
    let mut node = NodeMock {
        tip: RH + 50,
        ..NodeMock::default()
    };
    let mut ours = Vec::new();
    let mut txs = Vec::new();
    for i in 0..10u64 {
        let t = super::fullrow::NodeTx::exec(1, RH - i, &format!("(coin.details \"k{i}\")"));
        t.install(&mut node);
        if let Some((_, c)) = canon_override.iter().find(|(x, _)| *x == i) {
            node.canon.insert((1, t.height), (*c).to_string());
            node.branch.get_mut(&(1, t.height)).unwrap()["hash"] = json!(c);
        }
        txs.push(json!({"requestKey": t.rk, "chain": 1, "height": t.height,
            "blockHash": t.block}));
        if i < 2 {
            txs.push(json!({"requestKey": t.rk, "chain": 1, "height": t.height,
                "blockHash": format!("X{i}")}));
        }
        ours.push(t.search_row());
    }
    let stock = Value::Array(ours[..8].to_vec());
    (node, Value::Array(ours), stock, Value::Array(txs))
}

async fn short_compare(
    node: NodeMock,
    ours: Value,
    stock: Value,
    txs: Value,
) -> (String, Vec<String>) {
    let out = tempfile::tempdir().unwrap();
    let a = SideMock {
        recent: ours,
        ..SideMock::default()
    };
    let b = SideMock {
        recent: stock,
        txs,
        ..SideMock::default()
    };
    let (ctx, _calls) = setup(node, a, b, out.path()).await;
    let (class, ids, _paths) = compare(&ctx, "/txs/recent").await;
    (class, ids)
}

/// The live shape: two orphan duplicates explain two missing rows; ours proven.
#[tokio::test]
async fn orph_s_short_recent_explained_by_orphan_duplicates() {
    let (node, ours, stock, txs) = short_case(&[]);
    let (class, ids) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "allowlisted");
    assert_eq!(ids, vec![ID_S.to_string()]);
}

/// Ours' block of a duplicated key is not the canonical one (a third block is): a diff.
#[tokio::test]
async fn orph_s_ours_not_canonical_is_refused() {
    let (node, ours, stock, txs) = short_case(&[(1, "Z1")]);
    let (class, ids) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "diff", "{ids:?}");
}

/// Stock's other copy is the canonical block: a diff.
#[tokio::test]
async fn orph_s_stock_copy_canonical_is_refused() {
    let (node, ours, stock, txs) = short_case(&[(1, "X1")]);
    let (class, ids) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "diff", "{ids:?}");
}

/// A surplus row of ours not canonical either: a diff.
#[tokio::test]
async fn orph_s_surplus_not_canonical_is_refused() {
    let (node, ours, stock, txs) = short_case(&[(9, "Z9")]);
    let (class, _) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "diff");
}

/// Only one duplicate for a shortfall of two: a diff.
#[tokio::test]
async fn orph_s_shortfall_not_explained_by_duplicates_is_refused() {
    let (node, ours, stock, txs) = short_case(&[]);
    let txs = Value::Array(
        txs.as_array()
            .unwrap()
            .iter()
            .filter(|r| r["blockHash"] != "X1")
            .cloned()
            .collect(),
    );
    let (class, _) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "diff");
}

/// No node to read: a diff.
#[tokio::test]
async fn orph_s_no_node_is_refused() {
    let (mut node, ours, stock, txs) = short_case(&[]);
    node.polls.clear();
    node.branch.clear();
    node.poll_fail = true;
    let (class, _) = short_compare(node, ours, stock, txs).await;
    assert_eq!(class, "diff");
}

/// M1 (round 1): ours' surplus rows go into stock's list, so only the node can catch a wrong
/// field there; a duplicated key's row is checked on the node even where stock's copy agrees.
/// A wrong sender, code or creationTime, or a missing result, is a diff. RED (allowlisted)
/// with `recent_row_whole` back to the block-only `recent_row_proof`.
#[tokio::test]
async fn orph_s_wrong_field_of_ours_is_a_diff() {
    let mut bad = Vec::new();
    for (i, k, v) in [
        (9usize, "sender", Some(json!("k:other"))),
        (8, "code", Some(json!("(coin.details \"zz\")"))),
        (9, "creationTime", Some(json!("2026-12-03T08:00:00Z"))),
        (8, "result", None),
        (0, "sender", Some(json!("k:other"))),
        (1, "code", Some(json!("(coin.details \"zz\")"))),
    ] {
        let (node, ours, stock, txs) = short_case(&[]);
        let (mut ours, mut stock) = (ours, stock);
        for side in [&mut ours, &mut stock] {
            let Some(r) = side.as_array_mut().and_then(|x| x.get_mut(i)) else {
                continue;
            };
            match &v {
                Some(v) => r[k] = v.clone(),
                None => {
                    r.as_object_mut().unwrap().remove(k);
                }
            }
        }
        let (class, ids) = short_compare(node, ours, stock, txs).await;
        if class != "diff" {
            bad.push(format!("row {i} {k}: {class} {ids:?}"));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

// --- The 2026-12-05 live shape: a stock page cap row whose block selects non-header fields ---

/// The live document: literal one-height arguments, no `pageInfo`, and fields the node's
/// header cannot prove (`transactions`, `minerAccount`).
const LIVE_DOC: &str = "query QOS { blocksFromHeight(startHeight: 6457665, endHeight: 6457665) \
     { edges { node { chainId height hash canonical creationTime transactions { totalCount } \
     minerAccount { accountName } } } } }";

fn live_blk(c: u8, hash: &str, canonical: bool, txs: u64) -> Value {
    json!({"node": {"chainId": c, "height": H, "hash": hash, "canonical": canonical,
        "creationTime": T_OURS, "transactions": {"totalCount": txs},
        "minerAccount": {"accountName": format!("k:miner{c}")}}})
}

fn bare(edges: Vec<Value>) -> Value {
    json!({"data": {"blocksFromHeight": {"edges": edges}}})
}

/// Ours: the 20 canonical blocks, by chain.
fn live_ours() -> Value {
    bare(
        (0..20)
            .map(|c| live_blk(c, &canon_hash(c), true, 2))
            .collect(),
    )
}

/// Stock: 20 rows (its page cap) in no order, an orphan on chain 6 beside its canonical
/// block, and no row for chain 3.
fn live_stock() -> Value {
    let mut e: Vec<Value> = (0..20u8)
        .filter(|c| *c != 3)
        .rev()
        .map(|c| live_blk(c, &canon_hash(c), true, 2))
        .collect();
    e.insert(11, live_blk(6, "ORPH6", false, 1));
    bare(e)
}

/// A context whose stock answers a `chainIds` read with `copy(chain)` and anything else with
/// its live page; every stock request body is kept.
async fn live_ctx(
    node: NodeMock,
    copy: fn(u8) -> Value,
    dir: &std::path::Path,
) -> (Ctx, Arc<Mutex<Vec<Value>>>) {
    let nu = node_server(node).await;
    let a = live_ours();
    let au = ours_fn_server(move |_| a.clone()).await;
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let s2 = seen.clone();
    let bu = ours_fn_server(move |req: &Value| {
        s2.lock().unwrap().push(req.clone());
        let q = req["query"].as_str().unwrap_or_default();
        match q.find("chainIds: [\"") {
            Some(i) => {
                let c: u8 = q[i + 12..].split('"').next().unwrap().parse().unwrap();
                copy(c)
            }
            None => live_stock(),
        }
    })
    .await;
    let ops = dir.join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(
        ops.join("QOS.graphql"),
        format!("# kdx: oracle\n{LIVE_DOC}\n"),
    )
    .unwrap();
    let cfg = c3_cfg(&nu, &au, &bu, dir, &ops, "");
    (Ctx::new(cfg).await.unwrap(), seen)
}

fn copy_ok(c: u8) -> Value {
    bare(vec![live_blk(c, &canon_hash(c), true, 2)])
}

/// The live shape is explained: stock's orphan leaves (the node's canonical block at chain 6
/// is ours), chain 3 is ours' node-proven block compared with stock's own copy read for that
/// one chain, and the rows compare as a set (stock's order does not matter).
#[tokio::test]
async fn orph_b_live_page_cap_shape_is_explained() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, seen) = live_ctx(shift_node(), copy_ok, dir.path()).await;
    let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
    assert!(un.is_empty(), "unexplained: {un:?} in {d:?}");
    let hit = d.iter().find(|e| has_hit(std::slice::from_ref(e))).unwrap();
    assert_eq!(
        hit.a.as_ref().unwrap()["readFromStock"],
        json!([[3, H, "C3"]])
    );
    assert_eq!(hit.a.as_ref().unwrap()["shifted"], json!([]));
    assert_eq!(hit.b.as_ref().unwrap()["orphans"], json!([[6, H, "ORPH6"]]));
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0]["query"]
        .as_str()
        .unwrap()
        .contains("blocksFromHeight(startHeight: 6457665, endHeight: 6457665, chainIds: [\"3\"])"));
}

/// Negative: stock's own copy of chain 3 differs from ours in a field the header cannot
/// prove: the copy joins the compare, so the field stays a difference.
#[tokio::test]
async fn orph_b_stock_copy_field_mismatch_stays_a_diff() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = live_ctx(
        shift_node(),
        |c| bare(vec![live_blk(c, &canon_hash(c), true, 5)]),
        dir.path(),
    )
    .await;
    let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
    assert!(has_hit(&d), "{d:?}");
    assert!(
        un.iter().any(|p| p.ends_with("/transactions/totalCount")),
        "unexplained: {un:?}"
    );
}

/// Negative: stock's copy for chain 3 is another block (or several rows): refused.
#[tokio::test]
async fn orph_b_stock_copy_of_another_block_is_refused() {
    for copy in [
        (|c| bare(vec![live_blk(c, "OTHER3", true, 2)])) as fn(u8) -> Value,
        |c| {
            bare(vec![
                live_blk(c, &canon_hash(c), true, 2),
                live_blk(c, "X", false, 2),
            ])
        },
        |_| bare(vec![]),
        |_| json!({"errors": [{"message": "boom"}]}),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (ctx, _) = live_ctx(shift_node(), copy, dir.path()).await;
        let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
        assert!(!has_hit(&d), "{d:?}");
        assert!(!un.is_empty());
    }
}

/// Negative: ours' chain 3 block is not the node's canonical one: refused, before any stock
/// read.
#[tokio::test]
async fn orph_b_ours_off_branch_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = shift_node();
    node.branch.insert((3, H), header(3, "NODE3"));
    let (ctx, seen) = live_ctx(node, copy_ok, dir.path()).await;
    let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
    assert!(seen.lock().unwrap().is_empty());
}

/// Negative: a header field of ours' shifted row differs from the node's header: refused even
/// though stock's copy (the same value) would agree.
#[tokio::test]
async fn orph_b_shifted_row_header_field_differs_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let wrong = "2026-12-03T09:00:05.000Z";
    let (ctx, _) = live_ctx(
        shift_node(),
        |c| {
            let mut v = copy_ok(c);
            v["data"]["blocksFromHeight"]["edges"][0]["node"]["creationTime"] =
                json!("2026-12-03T09:00:05.000Z");
            v
        },
        dir.path(),
    )
    .await;
    let mut ours = live_ours();
    ours["data"]["blocksFromHeight"]["edges"][3]["node"]["creationTime"] = json!(wrong);
    let (d, un) = shift_rules(&ctx, json!({}), ours, live_stock()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// Negative: stock lists a canonical block ours lacks (ours misses chain 3, stock has it and
/// an orphan instead of chain 4): never explained.
#[tokio::test]
async fn orph_b_ours_missing_a_row_stock_has_stays_a_diff() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _) = live_ctx(shift_node(), copy_ok, dir.path()).await;
    let ours = bare(
        (0..20)
            .filter(|c| *c != 3)
            .map(|c| live_blk(c, &canon_hash(c), true, 2))
            .collect(),
    );
    let mut stock = live_ours();
    stock["data"]["blocksFromHeight"]["edges"][4] = live_blk(6, "ORPH6", false, 1);
    let (d, un) = shift_rules(&ctx, json!({}), ours, stock).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
}

/// The referee (no live stock) cannot read stock's copy: refused, as before.
#[tokio::test]
async fn orph_b_referee_without_stock_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, seen) = live_ctx(shift_node(), copy_ok, dir.path()).await;
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QOS").unwrap();
    let ta = &ctx.targets["a"];
    let (mut a, mut b) = (answer(live_ours()), answer(live_stock()));
    let (d, _) = ctx
        .gql_rules(
            ta,
            H6::Stored(&[]),
            op,
            &serde_json::Map::new(),
            &mut a,
            &mut b,
            u64::MAX,
        )
        .await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(seen.lock().unwrap().is_empty());
}

/// The one-chain document: `chainIds` set (literal, variable or added), the rest kept.
#[test]
fn orph_b_one_chain_request() {
    use super::super::orphan_blocks::one_chain_request;
    let m = |v: Value| v.as_object().unwrap().clone();
    let (q, v) = one_chain_request(LIVE_DOC, &serde_json::Map::new(), 3).unwrap();
    assert!(
        q.contains(
            "blocksFromHeight(startHeight: 6457665, endHeight: 6457665, chainIds: [\"3\"]) \
         { edges"
        ),
        "{q}"
    );
    assert!(v.is_empty());
    let doc =
        "query Q($s: Int!, $c: [String!]) { blocksFromHeight(startHeight: $s, endHeight: $s, \
               chainIds: $c, first: 20) { edges { node { hash } } } }";
    let (q, v) = one_chain_request(doc, &m(json!({"s": 5, "c": ["1", "2"]})), 2).unwrap();
    assert!(
        q.contains("(startHeight: $s, endHeight: $s, chainIds: $c, first: 20)"),
        "{q}"
    );
    assert_eq!(v, m(json!({"s": 5, "c": ["2"]})));
    let lit = "{ blocksFromHeight(startHeight: 5, endHeight: 5, chainIds: [\"0\", \"1\"]) { edges { node { hash } } } }";
    let (q, _) = one_chain_request(lit, &serde_json::Map::new(), 1).unwrap();
    assert!(
        q.contains("(startHeight: 5, endHeight: 5, chainIds: [\"1\"])"),
        "{q}"
    );
    // The root named twice is refused.
    let twice = "{ blocksFromHeight(startHeight: 5, endHeight: 5) { edges { node { hash } } } \
                 x: blocksFromHeight(startHeight: 6, endHeight: 6) { edges { node { hash } } } }";
    assert!(one_chain_request(twice, &serde_json::Map::new(), 1).is_none());
}

/// Review L5: stock-copy reads count against the page shift's run cap. Spent, the shape is
/// refused before stock is asked.
#[tokio::test]
async fn orph_b_spent_stock_copy_run_cap_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, seen) = live_ctx(shift_node(), copy_ok, dir.path()).await;
    ctx.shift_copy_reads
        .store(0, std::sync::atomic::Ordering::Relaxed);
    let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
    assert!(!has_hit(&d), "{d:?}");
    assert!(!un.is_empty());
    assert!(seen.lock().unwrap().is_empty());
    // One read left: the live shape takes it, and the cap is then spent.
    ctx.shift_copy_reads
        .store(1, std::sync::atomic::Ordering::Relaxed);
    let (d, un) = shift_rules(&ctx, json!({}), live_ours(), live_stock()).await;
    assert!(has_hit(&d) && un.is_empty(), "{un:?}");
    assert_eq!(
        ctx.shift_copy_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// Review L2: a shifted row selecting `powHash` (and a field only stock's copy proves)
/// against a node header that carries no pow hash is refused as "not carried", not "differs".
#[test]
fn orph_b_pow_hash_the_header_lacks_is_not_called_a_difference() {
    let n = json!({"chainId": 3, "height": H, "hash": "C3", "powHash": "00ab",
        "transactions": {"totalCount": 2}});
    let why = super::super::orphan_blocks::shifted_row_proof(3, &n, &header(3, "C3")).unwrap_err();
    assert!(
        why.contains("selects powHash") && why.contains("does not carry"),
        "{why}"
    );
    assert!(!why.contains("differs"), "{why}");
    // A provable field that really differs still says so.
    let n = json!({"chainId": 3, "height": H, "hash": "C3", "creationTime": "2020-01-01T00:00:00Z",
        "transactions": {"totalCount": 2}});
    let why = super::super::orphan_blocks::shifted_row_proof(3, &n, &header(3, "C3")).unwrap_err();
    assert!(
        why.contains("differs from the node's header at creationTime"),
        "{why}"
    );
}
