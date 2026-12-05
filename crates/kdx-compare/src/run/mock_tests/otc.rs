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

/// A GraphQL side: the record's walk (no `c` variable) lists `rows` and counts `total`; the
/// class's per-chain reads list the chain's rows and count them, or `counts`' value (on the
/// walk's pages, `moved`'s count on its chain).
fn side(
    rows: Vec<Value>,
    total: u64,
    counts: HashMap<u8, u64>,
    moved: Option<(u8, u64)>,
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
                    .filter(|r| r["node"]["chainId"] == json!(c))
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
        let page: Vec<Value> = list.iter().skip(at).take(first).cloned().collect();
        let end = at + page.len();
        json!({"data": {"transfers": {"totalCount": count,
            "pageInfo": {"hasNextPage": end < list.len(), "endCursor": end.to_string()},
            "edges": page}}})
    }
}

/// One record: ours and stock as `side`s, the node's canonical blocks, the class's run budget
/// (`None`: the default) and the record's bound (`u64::MAX`: live).
struct Case {
    ours: Vec<Value>,
    ours_counts: HashMap<u8, u64>,
    na: u64,
    stock: Vec<Value>,
    stock_counts: HashMap<u8, u64>,
    nb: u64,
    canon: HashMap<(u8, u64), String>,
    stock_moved: Option<(u8, u64)>,
    /// Call the class directly (not through the count walk); the note is its result.
    direct: bool,
    budget: Option<usize>,
    record_height: u64,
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
        stock_moved: None,
        direct: false,
        budget: None,
        record_height: u64::MAX,
    }
}

/// The record's count walk (capped at 10 rows a side) on `k`. Returns (unexplained, diff,
/// note).
async fn run(k: Case) -> (Vec<String>, Vec<DiffEntry>, String) {
    let dir = tempfile::tempdir().unwrap();
    let node = NodeMock {
        tip: 1000,
        canon: k.canon,
        ..NodeMock::default()
    };
    let nu = node_server(node).await;
    let au = ours_fn_server(side(k.ours, k.na, k.ours_counts, None)).await;
    let bu = ours_fn_server(side(k.stock, k.nb, k.stock_counts, k.stock_moved)).await;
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
    (c3_unexplained(&ctx, &d), d, note.unwrap_or_default())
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
/// stock's count less ours exactly those rows: explained, also when stock's list omits a
/// canonical row its count holds.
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

    // Stock's list omits a canonical row its count still holds.
    let mut k = base();
    k.stock
        .retain(|r| r["node"]["blockHash"] != json!("B3-102"));
    k.stock_counts.insert(3, 22);
    let (un, d, note) = run(k).await;
    assert!(un.is_empty(), "{un:?} {note}");
    let hit = d
        .iter()
        .find(|e| e.path == ORPHAN_TRANSFER_COUNT_PATH)
        .unwrap();
    assert_eq!(hit.b.as_ref().unwrap()["stockOmits"], json!(1));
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
