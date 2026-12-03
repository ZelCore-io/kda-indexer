//! Stock rows from orphaned blocks (`run/orphan_blocks.rs`): the `blocksFromHeight` page
//! shift (`graphql-orphan-page-shift`) and the `/txs/recent` block hash
//! (`cwd-recent-orphan-block`). Hashes are synthetic; the shapes are the two 2026-12-03 live
//! cases.

use super::*;
use crate::graphql::H6;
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
/// is refused: no stock copy is on the page to compare it with.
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
                json!({"reqKey": rk, "metaData": {"blockHash": poll_block, "blockHeight": RH}}),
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
