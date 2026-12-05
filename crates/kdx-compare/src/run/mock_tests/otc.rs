//! The orphan transfer count class (`graphql-orphan-transfer-count`): a capped count walk of
//! `transfers(accountName)` whose stock count is above ours by its rows of orphaned blocks,
//! split per chain and refereed on the node.

use super::*;
use crate::graphql_window::COUNT_WALK_CAPPED_PATH;
use crate::report::{DiffEntry, DiffKind};
use crate::run::orphan_counts::{MAX_ORPHAN_BLOCKS, ORPHAN_TRANSFER_COUNT_PATH};

const TOTAL: &str = "/data/transfers/totalCount";

/// Transfer row `i` of `k:alice` on chain `c`, at height 100 + i in `block` (request key
/// shared by a row and its orphan copy).
fn row(c: u8, i: u64, block: &str) -> Value {
    json!({"cursor": "c", "node": {"requestKey": format!("rk{c}-{i:0>4}"),
        "chainId": c.to_string(), "height": 100 + i, "blockHash": block, "orderIndex": 0,
        "senderAccount": "k:alice", "receiverAccount": "k:bob", "amount": "1.0"}})
}

/// Rows `0..n` of chain `c`, each in its canonical block `B<c>-<height>`.
fn canon_rows(c: u8, n: u64) -> Vec<Value> {
    (0..n)
        .map(|i| row(c, i, &format!("B{c}-{}", 100 + i)))
        .collect()
}

/// How a side's walk pages of chain 3 misbehave (the class's own reads, not its count reads).
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// Every page is empty and says a next page, with a new cursor each time.
    Empty,
    /// Every page is the first one and gives the same cursor.
    Repeat,
}

/// A GraphQL side: the record's walk (no `c` variable) lists `rows` and counts `total`; the
/// class's per-chain reads list the chain's rows (an edge's `kdxChain` puts it on another
/// chain's list than its own `chainId`) and count them, or `counts`' value (on the walk's
/// pages, `moved`'s count on its chain); `fault` on chain 3's walk pages.
fn side(
    rows: Vec<Value>,
    total: u64,
    counts: HashMap<u8, u64>,
    moved: Option<(u8, u64)>,
    fault: Option<Fault>,
) -> impl Fn(&Value) -> Value + Clone + Send + Sync {
    move |req: &Value| {
        let v = &req["variables"];
        let first = v["first"].as_u64().unwrap_or(100) as usize;
        let at = v["after"]
            .as_str()
            .and_then(|c| c.parse::<usize>().ok())
            .unwrap_or(0);
        let (list, count) = match v["c"].as_str() {
            Some(c) => {
                assert_eq!(v["a"], json!("k:alice"));
                let l: Vec<Value> = rows
                    .iter()
                    .filter(|r| r.get("kdxChain").unwrap_or(&r["node"]["chainId"]) == &json!(c))
                    .cloned()
                    .collect();
                let n = counts
                    .get(&c.parse::<u8>().unwrap())
                    .copied()
                    .unwrap_or(l.len() as u64);
                // A count that moves between the count read (`first: 1`) and the walk.
                let n = match moved {
                    Some((mc, m)) if mc.to_string() == c && first > 1 => m,
                    _ => n,
                };
                (l, n)
            }
            None => (rows.clone(), total),
        };
        if v["c"] == json!("3") && first > 1 {
            match fault {
                Some(Fault::Empty) => {
                    return json!({"data": {"transfers": {"totalCount": count,
                        "pageInfo": {"hasNextPage": true, "endCursor": (at + 1).to_string()},
                        "edges": []}}});
                }
                Some(Fault::Repeat) => {
                    let page: Vec<Value> = list.iter().take(first).cloned().collect();
                    return json!({"data": {"transfers": {"totalCount": count,
                        "pageInfo": {"hasNextPage": true, "endCursor": "0"},
                        "edges": page}}});
                }
                None => {}
            }
        }
        let page: Vec<Value> = list.iter().skip(at).take(first).cloned().collect();
        let end = at + page.len();
        json!({"data": {"transfers": {"totalCount": count,
            "pageInfo": {"hasNextPage": end < list.len(), "endCursor": end.to_string()},
            "edges": page}}})
    }
}

/// One record: ours and stock as `side`s, the node's canonical blocks and the headers it
/// holds by hash, the class's run budget and stock read cap (`None`: the defaults), the
/// record's bound (`u64::MAX`: live) and how many times the record is compared in one run.
struct Case {
    ours: Vec<Value>,
    ours_counts: HashMap<u8, u64>,
    na: u64,
    stock: Vec<Value>,
    stock_counts: HashMap<u8, u64>,
    nb: u64,
    canon: HashMap<(u8, u64), String>,
    headers: HashMap<(u8, u64), Vec<Value>>,
    /// The node's branch answers nothing above this height (the cut read again).
    branch_top: Option<u64>,
    stock_fault: Option<Fault>,
    stock_moved: Option<(u8, u64)>,
    /// The node's header-by-hash route answers 500 on this chain.
    header_fail: Option<u8>,
    /// Call the class directly (not through the count walk); the note is its result.
    direct: bool,
    budget: Option<usize>,
    stock_reads: Option<usize>,
    record_height: u64,
    repeat: usize,
}

/// The node's header of block `hash` at (`c`, `h`), as its header-by-hash route answers it.
fn head(c: u8, h: u64, hash: &str) -> ((u8, u64), Vec<Value>) {
    (
        (c, h),
        vec![json!({"hash": hash, "height": h, "chainId": c})],
    )
}

/// The explained shape: ours 30 rows on chain 0 and 20 on chain 3; stock the same plus two
/// copies on chain 3 in orphaned blocks at heights 105 and 110 (52 against 50).
fn base() -> Case {
    let mut ours = canon_rows(0, 30);
    ours.extend(canon_rows(3, 20));
    let mut stock = ours.clone();
    stock.push(row(3, 5, "O3-105"));
    stock.push(row(3, 10, "O3-110"));
    let canon = [((3, 105), "B3-105"), ((3, 110), "B3-110")]
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    Case {
        ours,
        ours_counts: HashMap::new(),
        na: 50,
        stock,
        stock_counts: HashMap::new(),
        nb: 52,
        canon,
        headers: [head(3, 105, "O3-105"), head(3, 110, "O3-110")]
            .into_iter()
            .collect(),
        branch_top: None,
        stock_fault: None,
        stock_moved: None,
        header_fail: None,
        direct: false,
        budget: None,
        stock_reads: None,
        record_height: u64::MAX,
        repeat: 1,
    }
}

/// The record's count walk (capped at 10 rows a side) on `k`. Returns (unexplained, diff,
/// note).
async fn run(k: Case) -> (Vec<String>, Vec<DiffEntry>, String) {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 1000,
        canon: k.canon,
        headers: k.headers,
        branch_top: k.branch_top,
        header_by_hash_fail: k.header_fail,
        ..NodeMock::default()
    };
    let nu = node_server(node).await;
    let au = ours_fn_server(side(k.ours, k.na, k.ours_counts, None, None)).await;
    let bu = ours_fn_server(side(
        k.stock,
        k.nb,
        k.stock_counts,
        k.stock_moved,
        k.stock_fault,
    ))
    .await;
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    let q = "query QH7($accountName: String, $first: Int, $after: String) { \
             transfers(accountName: $accountName, first: $first, after: $after) { totalCount \
             pageInfo { hasNextPage endCursor } edges { cursor node { requestKey chainId \
             height blockHash orderIndex senderAccount receiverAccount amount } } } }";
    std::fs::write(ops.join("QH7.graphql"), format!("# kdx: oracle\n{q}\n")).unwrap();
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
        .await
        .unwrap();
    ctx.gql
        .walk_rows
        .store(10, std::sync::atomic::Ordering::Relaxed);
    if let Some(b) = k.budget {
        ctx.orphan_count_rows
            .store(b, std::sync::atomic::Ordering::Relaxed);
    }
    if let Some(r) = k.stock_reads {
        ctx.orphan_count_stock_reads
            .store(r, std::sync::atomic::Ordering::Relaxed);
    }
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QH7").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let vars = h7_vars(&[("accountName", json!("k:alice")), ("first", json!(20))]);
    if k.direct {
        let r = ctx
            .orphan_transfer_count(
                ta,
                tb,
                op,
                &vars,
                (k.na, k.nb),
                7_000_000,
                &mut Reads::default(),
            )
            .await;
        return (Vec::new(), Vec::new(), format!("{r:?}"));
    }
    let mut last = None;
    for _ in 0..k.repeat {
        let mut d = vec![DiffEntry {
            path: TOTAL.into(),
            kind: DiffKind::Changed,
            a: Some(json!(k.na)),
            b: Some(json!(k.nb)),
        }];
        let mut note = None;
        let mut st = Reads::default();
        ctx.gql_count_walk(
            ta,
            tb,
            op,
            &vars,
            &mut d,
            &mut note,
            7_000_000,
            k.record_height,
            &mut st,
        )
        .await;
        last = Some((c3_unexplained(&ctx, &d), d, note.unwrap_or_default()));
    }
    last.expect("one record at least")
}

/// Stays a capped count difference, the class's reason holding `why`.
fn refused(r: &(Vec<String>, Vec<DiffEntry>, String), why: &str) {
    let (un, d, note) = r;
    assert!(un.iter().any(|p| p == TOTAL), "{un:?} {note}");
    assert!(d.iter().any(|e| e.path == COUNT_WALK_CAPPED_PATH), "{d:?}");
    assert!(
        d.iter().all(|e| e.path != ORPHAN_TRANSFER_COUNT_PATH),
        "{d:?}"
    );
    assert!(
        note.contains("orphan transfer count not settled") && note.contains(why),
        "{why}: {note}"
    );
}

/// Every stock-only row in a block the node does not hold canonical at its height, and
/// stock's count less ours exactly those rows: explained.
#[tokio::test]
async fn orphan_transfer_count_explained_when_every_extra_row_is_an_orphan() {
    let (un, d, note) = run(base()).await;
    assert!(un.is_empty(), "{un:?} {d:?} {note}");
    let hit = d
        .iter()
        .find(|e| e.path == ORPHAN_TRANSFER_COUNT_PATH)
        .expect("the class hit");
    let b = hit.b.as_ref().unwrap();
    assert_eq!(b["orphanRows"], json!(2));
    assert_eq!(b["orphanBlocks"].as_array().unwrap().len(), 2);
    assert_eq!(hit.a.as_ref().unwrap()["chains"][0]["chain"], json!(3));
    assert!(d
        .iter()
        .all(|e| e.path != TOTAL && e.path != COUNT_WALK_CAPPED_PATH));
}

/// One tx with two transfers (orderIndex 0 and 1, same block and request key), on both
/// sides, in a canonical block, next to the proven orphan rows: the two rows are two rows, not
/// a row listed twice, so explained. Every edge has its own cursor.
#[tokio::test]
async fn orphan_transfer_count_explained_with_two_transfers_of_one_tx() {
    let mut k = base();
    let mut second = row(3, 2, "B3-102");
    second["node"]["orderIndex"] = json!(1);
    for side in [&mut k.ours, &mut k.stock] {
        let at = side
            .iter()
            .position(|r| r["node"]["blockHash"] == json!("B3-102"))
            .unwrap();
        side.insert(at + 1, second.clone());
    }
    k.ours_counts.insert(3, 21);
    k.na = 51;
    k.stock_counts.insert(3, 23);
    k.nb = 53;
    for side in [&mut k.ours, &mut k.stock] {
        for (i, r) in side.iter_mut().enumerate() {
            r["cursor"] = json!(format!("edge-{i}"));
        }
    }
    let (un, d, note) = run(k).await;
    assert!(un.is_empty(), "{un:?} {d:?} {note}");
    let hit = d
        .iter()
        .find(|e| e.path == ORPHAN_TRANSFER_COUNT_PATH)
        .expect("the class hit");
    assert_eq!(hit.b.as_ref().unwrap()["orphanRows"], json!(2));
    assert_eq!(hit.a.as_ref().unwrap()["chains"][0]["ours"], json!(21));
    assert_eq!(hit.a.as_ref().unwrap()["chains"][0]["stock"], json!(23));
    assert!(d
        .iter()
        .all(|e| e.path != TOTAL && e.path != COUNT_WALK_CAPPED_PATH));
}

/// The node's header-by-hash read of a stock-only block fails (HTTP 500): the block is not
/// proven an orphan, so a diff.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_failed_header_read() {
    let mut k = base();
    k.header_fail = Some(3);
    refused(&run(k).await, "header read failed: HTTP 500");
}

/// Stock's list omits a canonical row its count still holds: its list does not cover its
/// count, so nothing is explained (a diff).
#[tokio::test]
async fn orphan_transfer_count_refuses_when_stock_omits_a_counted_row() {
    let mut k = base();
    k.stock
        .retain(|r| r["node"]["blockHash"] != json!("B3-102"));
    k.stock_counts.insert(3, 22);
    refused(
        &run(k).await,
        "stock counts 22 on chain 3 and its list leaves out 1 of ours' rows",
    );
}

/// Review H1: ours lacks canonical row X (alone in its block); stock's paging skips X and
/// lists its one orphan row twice, so the counts balance. A row listed twice refuses.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_row_stock_lists_twice() {
    let mut k = base();
    k.ours.retain(|r| r["node"]["blockHash"] != json!("B3-107"));
    k.na = 49;
    k.stock = k.ours.clone();
    k.stock.push(row(3, 5, "O3-105"));
    k.stock.push(row(3, 5, "O3-105"));
    k.stock_counts.insert(3, 21);
    k.nb = 51;
    refused(
        &run(k).await,
        "stock lists row (O3-105, rk3-0005, 0) on chain 3 twice",
    );
    // Ours listing a row twice refuses too.
    let mut k = base();
    k.ours.push(row(3, 2, "B3-102"));
    k.ours_counts.insert(3, 21);
    k.na = 51;
    k.stock.push(row(3, 2, "B3-102"));
    k.stock_counts.insert(3, 23);
    k.nb = 53;
    refused(
        &run(k).await,
        "ours lists row (B3-102, rk3-0002, 0) on chain 3 twice",
    );
}

/// Review M1: ours lacks canonical row B3-107; stock lists it at height 108, where the node's
/// canonical block is another. The node's own height of the block (107) is used, so a diff.
/// A stock-only block the node does not know refuses too.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_block_at_a_height_the_node_does_not_give() {
    let mut k = base();
    k.ours.retain(|r| r["node"]["blockHash"] != json!("B3-107"));
    k.na = 49;
    k.stock = k.ours.clone();
    let mut x = row(3, 7, "B3-107");
    x["node"]["height"] = json!(108);
    k.stock.push(x);
    k.nb = 50;
    k.canon.insert((3, 108), "B3-108".into());
    k.headers.extend([head(3, 107, "B3-107")]);
    refused(
        &run(k).await,
        "stock's block B3-107 on chain 3 is at height 107 on the node, not 108",
    );

    let mut k = base();
    k.headers.remove(&(3, 110));
    refused(
        &run(k).await,
        "stock's block O3-110 on chain 3 is unknown to the node",
    );
}

/// Stock lists more rows outside ours' blocks than its count is above ours' (review L1).
#[tokio::test]
async fn orphan_transfer_count_refuses_more_orphan_rows_than_the_gap() {
    let mut k = base();
    k.stock.push(row(3, 12, "O3-112"));
    k.stock_counts.insert(3, 22);
    k.canon.insert((3, 112), "B3-112".into());
    k.headers.extend([head(3, 112, "O3-112")]);
    refused(
        &run(k).await,
        "stock counts 2 more than ours on chain 3 but lists 3 rows",
    );
}

/// A row of another chain in chain 3's list (review L1).
#[tokio::test]
async fn orphan_transfer_count_refuses_a_row_of_another_chain() {
    let mut k = base();
    let i = k
        .stock
        .iter()
        .position(|r| r["node"]["blockHash"] == json!("O3-110"))
        .unwrap();
    k.stock[i]["node"]["chainId"] = json!("4");
    k.stock[i]["kdxChain"] = json!("3");
    refused(&run(k).await, "chain 3's list holds a row of chain 4");
}

/// The node's cut read again on both tries of the proof (review L1).
#[tokio::test]
async fn orphan_transfer_count_refuses_when_the_cut_moves_twice() {
    let mut k = base();
    k.branch_top = Some(100);
    refused(
        &run(k).await,
        "the node's cut moved during the proof, twice",
    );
}

/// Stock lists far more rows than it counts on a chain: the walk stops past its cap
/// (review L1).
#[tokio::test]
async fn orphan_transfer_count_refuses_a_list_past_the_walk_cap() {
    let mut k = base();
    k.stock
        .extend((0..5_200).map(|i| row(3, 1_000 + i, &format!("O3-{}", 2_000 + i))));
    k.stock_counts.insert(3, 22);
    refused(&run(k).await, "b lists more than 5100 rows on chain 3");
}

/// A side whose walk makes no progress: an empty page that says a next page, or a cursor
/// given again (review L2).
#[tokio::test]
async fn orphan_transfer_count_refuses_a_walk_without_progress() {
    let mut k = base();
    k.stock_fault = Some(Fault::Empty);
    refused(
        &run(k).await,
        "b answered an empty page with a next page on chain 3",
    );
    let mut k = base();
    k.stock_fault = Some(Fault::Repeat);
    refused(&run(k).await, "b gave cursor \"0\" twice on chain 3");
}

/// The class's stock read cap spent by an earlier record of the run stops later ones
/// (review M2).
#[tokio::test]
async fn orphan_transfer_count_stock_read_cap_stops_further_records() {
    // One record reads stock 21 times (20 chain counts, one page of chain 3).
    let mut k = base();
    k.stock_reads = Some(21);
    let (un, _, note) = run(k).await;
    assert!(un.is_empty(), "{note}");
    let mut k = base();
    k.stock_reads = Some(25);
    k.repeat = 2;
    refused(
        &run(k).await,
        "the class's stock read cap (200 a run) is reached",
    );
}

/// A stock-only row whose block is the node's canonical one at its height: a diff.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_canonical_stock_only_row() {
    let mut k = base();
    k.canon.insert((3, 110), "O3-110".into());
    refused(&run(k).await, "is canonical on the node");
}

/// Stock's count above ours by more than its rows outside ours' blocks: a diff.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_gap_beyond_the_proven_rows() {
    let mut k = base();
    k.stock_counts.insert(3, 23);
    k.nb = 53;
    refused(
        &run(k).await,
        "stock counts 3 more than ours on chain 3 but lists 2 rows",
    );
}

/// The class's run budget spent, or a differing chain above the per-chain cap: a diff.
#[tokio::test]
async fn orphan_transfer_count_refuses_a_spent_budget_or_a_large_chain() {
    // 40 count reads fit, the 42 rows of chain 3 do not.
    let mut k = base();
    k.budget = Some(60);
    refused(
        &run(k).await,
        "budget exhausted: the class's run budget (20000 rows) has not 42 rows left to walk",
    );
    let mut k = base();
    k.budget = Some(10);
    refused(&run(k).await, "budget exhausted: the class's run budget (20000 rows) has not 40 rows left for the per-chain counts");

    let mut k = base();
    k.ours_counts.insert(3, 5_999);
    k.stock_counts.insert(3, 6_001);
    k.na = 30 + 5_999;
    k.nb = 30 + 6_001;
    refused(&run(k).await, "chain 3 too large to walk");
}

/// Ours above stock: the class does not run (for the record, or on any one chain).
#[tokio::test]
async fn orphan_transfer_count_leaves_ours_above_stock() {
    let mut k = base();
    std::mem::swap(&mut k.ours, &mut k.stock);
    (k.na, k.nb) = (52, 50);
    let (un, d, note) = run(k).await;
    assert!(un.iter().any(|p| p == TOTAL), "{note}");
    assert!(d.iter().all(|e| e.path != ORPHAN_TRANSFER_COUNT_PATH));
    assert!(!note.contains("orphan transfer count"), "{note}");

    // Stock above in all, ours above on chain 0.
    let mut k = base();
    k.ours_counts.insert(0, 31);
    k.na = 51;
    refused(&run(k).await, "ours counts 31 on chain 0, above stock's 30");
}

/// Ours' count on a chain off its own list.
#[tokio::test]
async fn orphan_transfer_count_guard_ours_count_off_its_list() {
    let mut k = base();
    k.ours_counts.insert(3, 21);
    k.na = 51;
    refused(&run(k).await, "ours counts 21 on chain 3 and lists 20 rows");
}

/// A stock row in a block ours lists, which ours lacks.
#[tokio::test]
async fn orphan_transfer_count_guard_stock_row_in_ours_block() {
    let mut k = base();
    let mut x = row(3, 7, "B3-107");
    x["node"]["requestKey"] = json!("rk-extra");
    k.stock.push(x);
    k.nb = 53;
    refused(&run(k).await, "a block ours lists without that row");
}

/// Stock's count moving between the count read and the walk.
#[tokio::test]
async fn orphan_transfer_count_guard_count_moved_during_walk() {
    let mut k = base();
    k.stock_moved = Some((3, 23));
    refused(
        &run(k).await,
        "count on chain 3 moved from 22 to 23 during the walk",
    );
}

/// Per-chain counts that do not sum to the record's.
#[tokio::test]
async fn orphan_transfer_count_guard_sums_off_the_record() {
    let mut k = base();
    k.na = 49;
    refused(&run(k).await, "not the record's 49 and 52");
}

/// More stock-only blocks than one compare referees.
#[tokio::test]
async fn orphan_transfer_count_guard_too_many_orphan_blocks() {
    let mut k = base();
    let n = MAX_ORPHAN_BLOCKS as u64 + 1;
    k.stock = k.ours.clone();
    k.stock
        .extend((0..n).map(|i| row(3, 200 + i, &format!("O3-{}", 300 + i))));
    k.nb = 50 + n;
    refused(&run(k).await, "stock blocks to referee, above");
}

/// The referee's bounded (stored) form: the class does not run.
#[tokio::test]
async fn orphan_transfer_count_guard_referee_bounded_form() {
    let mut k = base();
    k.record_height = 7_000_000;
    let (un, d, note) = run(k).await;
    assert!(un.iter().any(|p| p == TOTAL), "{note}");
    assert!(d.iter().all(|e| e.path != ORPHAN_TRANSFER_COUNT_PATH));
    assert!(!note.contains("orphan transfer count"), "{note}");
}

/// Called directly with ours above stock, the class itself refuses before any read.
#[tokio::test]
async fn orphan_transfer_count_guard_direct_call_ours_above() {
    let mut k = base();
    std::mem::swap(&mut k.ours, &mut k.stock);
    (k.na, k.nb) = (52, 50);
    k.direct = true;
    let (_, _, note) = run(k).await;
    assert!(
        note.starts_with("Err(") && note.contains("is not above ours' 52"),
        "{note}"
    );
}
