//! REST composition, v1txs, and their stored forms.

use super::*;
use crate::graphql::H6;
use crate::report::{DiffEntry, DiffKind};

/// A list server for the count walk: `rows` under `root`, `first` a page from the `after`
/// cursor (a row index), with `count` as totalCount.
pub(super) fn walk_reply(
    root: &'static str,
    rows: Vec<Value>,
    count: u64,
) -> impl Fn(&Value) -> Value + Clone + Send + Sync {
    move |req: &Value| {
        let first = req["variables"]["first"].as_u64().unwrap_or(100) as usize;
        let at = req["variables"]["after"]
            .as_str()
            .and_then(|c| c.parse::<usize>().ok())
            .unwrap_or(0);
        let page: Vec<Value> = rows.iter().skip(at).take(first).cloned().collect();
        let end = at + page.len();
        json!({"data": {root: {"totalCount": count,
            "pageInfo": {"hasNextPage": end < rows.len(), "endCursor": end.to_string()},
            "edges": page}}})
    }
}

/// The node of `h7_orphans_only_by_block`: t2 canonical in B100 at 100, and B100 the only
/// block there.
fn tc_node() -> NodeMock {
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("t2", "B100", 100, "s", "r", json!(1.5));
    node.polls.insert(k, v);
    node.headers.insert(
        (0, 100),
        vec![json!({"hash": "B100", "height": 100, "payloadHash": "P100", "chainId": 0})],
    );
    let cb = json!({"reqKey": "cb100", "events": []}).to_string();
    node.payloads.insert(
        "P100".into(),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    node
}

fn tc_row(rk: &str, block: Option<&str>) -> Value {
    let mut e = h7_xrow(rk, 100, json!(1.5), Some(("s", "r")));
    if let Some(b) = block {
        e["node"]["blockHash"] = json!(b);
    }
    e
}

fn tc_page(rows: Vec<Value>, count: u64) -> Value {
    json!({"data": {"transfers": {"totalCount": count,
        "pageInfo": {"hasNextPage": false}, "edges": rows}}})
}

fn answer(body: Value) -> crate::graphql::Answer {
    crate::graphql::Answer {
        body,
        status: 200,
        raw: String::new(),
        ms: vec![0],
    }
}

/// Ours (A) and the oracle (B) answering the walk with these rows and counts.
async fn tc_ctx(dir: &std::path::Path, ours: (Vec<Value>, u64), oracle: (Vec<Value>, u64)) -> Ctx {
    let nu = node_server(tc_node()).await;
    let au = ours_fn_server(walk_reply("transfers", ours.0, ours.1)).await;
    let bu = ours_fn_server(walk_reply("transfers", oracle.0, oracle.1)).await;
    let ops = c3_ops(dir);
    // The mock oracle is not rate-limited like the live one (at most 1 r/s): a 20,000-row walk
    // is 200 pages, minutes of waiting. The node client's rate is raised the same way.
    let mut ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir, &ops, "node_max_rps = 100000"))
        .await
        .unwrap();
    ctx.targets = std::mem::take(&mut ctx.targets)
        .into_iter()
        .map(|(n, t)| (n, t.with_test_limiter(100_000.0)))
        .collect();
    ctx
}

/// The live rules on two first pages that differ by their totalCount alone.
async fn tc_live(ctx: &Ctx, a: Value, b: Value) -> (Vec<DiffEntry>, Option<String>) {
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QH7").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let vars = h7_vars(&[("accountName", json!("s")), ("first", json!(1))]);
    let (mut a, mut b) = (answer(a), answer(b));
    ctx.gql_rules(ta, H6::Live(tb), op, &vars, &mut a, &mut b, 7_000_000)
        .await
}

/// #243's shape, the oracle's count above ours and ours = the node: the walk
/// finds the oracle's one extra row, an orphan by block on the node, and the counts differ
/// by that one row: explained, the count entry gone. A walk with one unexplained one-sided
/// row (the node does not place the oracle's extra row) and a walk whose one-sided rows do
/// not account for the counts stay unexplained, the count difference kept.
#[tokio::test]
async fn e2b_tc_the_count_walk_settles_every_one_sided_row() {
    let dir = tempfile::tempdir().unwrap();
    let page_a = tc_page(vec![tc_row("t2", Some("B100"))], 1);
    let page_b = tc_page(vec![tc_row("t2", Some("B100"))], 2);
    let walk_b = vec![tc_row("t2", Some("B100")), tc_row("q", Some("X100"))];
    let ctx = tc_ctx(
        dir.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (walk_b.clone(), 2),
    )
    .await;
    let (d, note) = tc_live(&ctx, page_a.clone(), page_b.clone()).await;
    let un = c3_unexplained(&ctx, &d);
    assert!(un.is_empty(), "{un:?} {d:?} {note:?}");
    let walk = d
        .iter()
        .find(|e| e.path == crate::graphql_window::COUNT_WALK_PATH)
        .expect("the count walk hit");
    assert_eq!(walk.a.as_ref().unwrap()["oneSided"], json!(0));
    assert_eq!(walk.b.as_ref().unwrap()["oneSided"], json!(1));
    assert!(d.iter().all(|e| e.path != "/data/transfers/totalCount"));

    // The oracle's extra row without a block: the node does not settle it.
    let dir2 = tempfile::tempdir().unwrap();
    let ctx = tc_ctx(
        dir2.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (vec![tc_row("t2", Some("B100")), tc_row("q", None)], 2),
    )
    .await;
    let (d, note) = tc_live(&ctx, page_a.clone(), page_b.clone()).await;
    let un = c3_unexplained(&ctx, &d);
    assert!(
        un.contains(&"/data/transfers/totalCount".to_string()),
        "{d:?}"
    );
    assert!(note.unwrap_or_default().contains("count walk"));

    // The one-sided rows (one) do not account for the counts (ours 1, the oracle's 3).
    let dir3 = tempfile::tempdir().unwrap();
    let ctx = tc_ctx(
        dir3.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (walk_b, 3),
    )
    .await;
    let page_b3 = tc_page(vec![tc_row("t2", Some("B100"))], 3);
    let (d, note) = tc_live(&ctx, page_a, page_b3).await;
    assert!(c3_unexplained(&ctx, &d).contains(&"/data/transfers/totalCount".to_string()));
    assert!(note.unwrap_or_default().contains("the counts differ by -2"));
}

/// A side past 5,000 rows is `count walk capped`, its own reason, unexplained.
#[tokio::test]
async fn e2b_tc_the_walk_is_capped_at_5000_rows_a_side() {
    let dir = tempfile::tempdir().unwrap();
    let many: Vec<Value> = (0..5_001)
        .map(|i| tc_row(&format!("x{i}"), Some("X100")))
        .collect();
    let ctx = tc_ctx(
        dir.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (many, 5_001),
    )
    .await;
    let page_a = tc_page(vec![tc_row("t2", Some("B100"))], 1);
    let page_b = tc_page(vec![tc_row("t2", Some("B100"))], 5_001);
    let (d, note) = tc_live(&ctx, page_a, page_b).await;
    let un = c3_unexplained(&ctx, &d);
    assert!(
        un.contains(&crate::graphql_window::COUNT_WALK_CAPPED_PATH.to_string()),
        "{un:?}"
    );
    assert!(note.unwrap_or_default().contains("count walk capped"));
}

/// The stored form: the referee walks ours bounded at the
/// record's height (its highest stored row, 100) and the frozen oracle as it is now. Ours
/// now lists a newer row at 120, which the bound leaves out: #243's stored record is
/// explained. Unbounded, that row would make the counts disagree.
#[tokio::test]
async fn e2b_tc_the_referee_walks_ours_bounded_at_the_records_height() {
    let dir = tempfile::tempdir().unwrap();
    let newer = h7_xrow("n120", 120, json!(1.5), Some(("s", "r")));
    let nu = node_server(tc_node()).await;
    let au = ours_fn_server(walk_reply(
        "transfers",
        vec![newer, tc_row("t2", Some("B100"))],
        2,
    ))
    .await;
    let walk_b = vec![tc_row("t2", Some("B100")), tc_row("q", Some("X100"))];
    let bu = ours_fn_server(walk_reply("transfers", walk_b, 2)).await;
    let ops = c3_ops(dir.path());
    let cfg = c3_cfg(&nu, &au, &bu, dir.path(), &ops, "");
    let count = DiffEntry {
        path: "/data/transfers/totalCount".into(),
        kind: DiffKind::Changed,
        a: Some(json!(1)),
        b: Some(json!(2)),
    };
    let rec = e2_stored(
        "QH7",
        json!({"accountName": "s", "first": 1}),
        tc_page(vec![tc_row("t2", Some("B100"))], 1),
        tc_page(vec![tc_row("t2", Some("B100"))], 2),
        vec![count],
    );
    let rep = e2_referee(cfg, dir.path(), &[rec]).await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "{rep:?}");
    assert_eq!(rep.by_class.get("graphql-count-walk"), Some(&1), "{rep:?}");
}

/// Ours' amount equals the node's TRANSFER text and the oracle's differs only
/// by trailing zeros: excused as `/~graphql-oracle-decimal-zeros`. Ours unlike the node, and
/// a pair equal as floats but not as decimals, stay unexplained.
#[tokio::test]
async fn e2b_x_trailing_zeros_with_ours_equal_to_the_node() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for (rk, amount) in [("t1", "0.92363"), ("t2", "0.92364"), ("t3", "0.1")] {
        let n: Value = serde_json::from_str(amount).unwrap();
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", n);
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let vars = serde_json::Map::new();
    let row = |rk: &str, amount: &str| {
        // QTransfersByAccount's identity: request key, orderIndex and block.
        let mut e = h7_xrow(rk, 100, json!(amount), Some(("s", "r")));
        e["node"]["blockHash"] = json!("B100");
        e["node"]["orderIndex"] = json!(0);
        e
    };
    let settle = |rk: &'static str, ours: &'static str, oracle: &'static str| {
        let ctx = &ctx;
        let vars = &vars;
        async move {
            let mut a = h7_page("transfers", false, vec![row(rk, ours)]);
            let mut b = h7_page("transfers", false, vec![row(rk, oracle)]);
            let (d, _) = ctx
                .gql_settle(&ctx.targets["a"], vars, &mut a, &mut b, 7_000_000, false)
                .await;
            d
        }
    };
    let zeros = "0.923630000000000000000000000000";
    let d = settle("t1", "0.92363", zeros).await;
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    let hit = d
        .iter()
        .find(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH)
        .expect("the decimal-zeros hit");
    assert_eq!(hit.a.as_ref().unwrap()["node"]["amount"], json!("0.92363"));
    // Ours' text is not the node's (0.92364).
    let d = settle("t2", "0.92363", zeros).await;
    let un = c3_unexplained(&ctx, &d);
    assert!(
        un.contains(&"/data/transfers/edges/0/node/amount".to_string()),
        "{d:?}"
    );
    // Equal as f64, not as decimals.
    let d = settle("t3", "0.1", "0.1000000000000000055511151231257827").await;
    assert!(!c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    assert!(d
        .iter()
        .all(|e| e.path != crate::graphql_norm::DECIMAL_ZEROS_PATH));
    // The text rule itself.
    use crate::graphql_norm::decimal_zeros_only;
    assert!(decimal_zeros_only("0.92363", zeros));
    assert!(decimal_zeros_only("1.0", "1"));
    assert!(!decimal_zeros_only("0.92363", "0.92363"));
    assert!(!decimal_zeros_only(
        "0.1",
        "0.1000000000000000055511151231257827"
    ));
    assert!(!decimal_zeros_only("01.5", "1.5"));
    assert!(!decimal_zeros_only("-0.5", "0.50"));
    assert!(!decimal_zeros_only("1e2", "100"));
}

/// `transaction(requestKey:)` answers: the transfer rows real clients select carry no
/// `requestKey`, `chainId` or `id`, so the row's request key and chain come from the
/// enclosing transaction (its `hash`, else the `requestKey` variable; `cmd.meta.chainId`).
/// Ours padded, the oracle trimmed, the node's event holding ours' text: the decimal-zeros
/// hit. A node value that differs, or no chain anywhere, stays a diff with its why; a row
/// that names its own key and chain keeps them over the context's.
#[tokio::test]
async fn e2b_x_transaction_transfers_take_key_and_chain_from_the_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let padded = "0.881500000000000000000000000000";
    let mut node = NodeMock::default();
    for (rk, amount) in [("t1", padded), ("t2", "0.8816000000000000000000000000")] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!({ "decimal": amount }));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let answer = |amount: &str, chain: Option<Value>, hash: Option<&str>, row: Value| {
        let mut node = row;
        node["amount"] = json!(amount);
        let mut tx = json!({"result": {"transfers": {"edges": [{"node": node}]}}});
        if let Some(c) = chain {
            tx["cmd"] = json!({"meta": {"chainId": c}});
        }
        if let Some(h) = hash {
            tx["hash"] = json!(h);
        }
        crate::graphql::Answer {
            body: json!({"data": {"transaction": tx}}),
            status: 200,
            raw: String::new(),
            ms: Vec::new(),
        }
    };
    let accounts = || json!({"senderAccount": "s", "receiverAccount": "r"});
    let at = "/data/transaction/result/transfers/edges/0/node/amount";
    let settle = |vars: Value, chain: Option<Value>, hash: Option<&'static str>, row: Value| {
        let ctx = &ctx;
        let answer = &answer;
        async move {
            let vars = vars.as_object().unwrap().clone();
            let mut a = answer(padded, chain.clone(), hash, row.clone());
            let mut b = answer("0.8815", chain, hash, row);
            ctx.gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let hit = |d: &[DiffEntry]| {
        d.iter()
            .find(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH)
            .cloned()
    };
    let why = |d: &[DiffEntry]| {
        let e = d.iter().find(|e| e.path == at).expect("the amount diff");
        e.b.as_ref().unwrap()["why"].as_str().unwrap().to_string()
    };

    // 1. Key from the variable, chain from `cmd.meta.chainId` (a string, as served).
    let d = settle(
        json!({"requestKey": "t1"}),
        Some(json!("0")),
        None,
        accounts(),
    )
    .await;
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    let node = &hit(&d).expect("the decimal-zeros hit").a.unwrap()["node"];
    assert_eq!(node["requestKey"], json!("t1"));
    assert_eq!(node["chain"], json!(0));
    // The chain as a number, the key from the answer's `hash` (no variable).
    let d = settle(json!({}), Some(json!(0)), Some("t1"), accounts()).await;
    assert!(hit(&d).is_some(), "{d:?}");

    // 2. The node's event holds another value: the amount stays a diff, with why.
    let d = settle(
        json!({"requestKey": "t2"}),
        Some(json!("0")),
        None,
        accounts(),
    )
    .await;
    assert!(hit(&d).is_none(), "{d:?}");
    assert!(c3_unexplained(&ctx, &d).contains(&at.to_string()), "{d:?}");
    assert!(why(&d).contains("no TRANSFER of the row"), "{d:?}");

    // 3. No chain in the row or the transaction: no guess.
    let d = settle(json!({"requestKey": "t1"}), None, None, accounts()).await;
    assert!(hit(&d).is_none(), "{d:?}");
    assert_eq!(why(&d), "ours' row selects no chain");
    // No key either: the key's own reason.
    let d = settle(json!({}), Some(json!("0")), None, accounts()).await;
    assert_eq!(why(&d), "ours' row selects no requestKey");

    // 4. A row that names its own key and chain keeps them over a wrong context.
    let mut own = accounts();
    own["requestKey"] = json!("t1");
    own["chainId"] = json!(0);
    let d = settle(json!({"requestKey": "t2"}), Some(json!("5")), None, own).await;
    let node = &hit(&d).expect("the row's own key and chain").a.unwrap()["node"];
    assert_eq!(node["requestKey"], json!("t1"));
    assert_eq!(node["chain"], json!(0));
}

/// The fallback to the enclosing transaction is only for the transaction's own transfers
/// list. These shapes stay unexplained (the amount diff, with why), though the node holds
/// a matching TRANSFER under the context's key and chain: a row of another transaction
/// (`block.transactions`), a `crossChainTransfer` sub-row, a root other than
/// `transaction`; a variable and `hash` that disagree; a row naming only its own chain or
/// only its own key (never mixed with the context's other value).
#[tokio::test]
async fn e2b_x_transaction_context_refuses_nested_mixed_and_foreign_rows() {
    let dir = tempfile::tempdir().unwrap();
    let padded = "0.881500000000000000000000000000";
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("t1", "B100", 100, "s", "r", json!({ "decimal": padded }));
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let accounts =
        |amount: &str| json!({"amount": amount, "senderAccount": "s", "receiverAccount": "r"});
    let xfers = |row: Value| json!({"transfers": {"edges": [{"node": row}]}});
    // Settles the answers `make` builds (ours padded, the oracle trimmed) and returns
    // the diff entries.
    let settle = |vars: Value, make: &dyn Fn(&str) -> Value| {
        let ctx = &ctx;
        let (ours, theirs) = (make(padded), make("0.8815"));
        async move {
            let vars = vars.as_object().unwrap().clone();
            let answer = |data: Value| crate::graphql::Answer {
                body: json!({ "data": data }),
                status: 200,
                raw: String::new(),
                ms: Vec::new(),
            };
            let (mut a, mut b) = (answer(ours), answer(theirs));
            ctx.gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let stays = |d: &[DiffEntry], at: &str, why: &str| {
        assert!(
            !d.iter()
                .any(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH),
            "{d:?}"
        );
        assert!(c3_unexplained(&ctx, d).contains(&at.to_string()), "{d:?}");
        let e = d.iter().find(|e| e.path == at).expect("the amount diff");
        assert_eq!(e.b.as_ref().unwrap()["why"].as_str(), Some(why), "{d:?}");
    };
    let no_key = "ours' row selects no requestKey";
    let vars = || json!({"requestKey": "t1"});
    let cmd = || json!({"meta": {"chainId": "0"}});

    // Control: the transaction's own transfers list takes the context.
    let d = settle(
        vars(),
        &|a| json!({"transaction": {"cmd": cmd(), "result": xfers(accounts(a))}}),
    )
    .await;
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH),
        "{d:?}"
    );

    // 1. Another transaction's transfers, under `result.block.transactions`.
    let d = settle(vars(), &|a| {
        let other = json!({"result": xfers(accounts(a))});
        let block = json!({"block": {"transactions": {"edges": [{"node": other}]}}});
        json!({"transaction": {"cmd": cmd(), "result": block}})
    })
    .await;
    stays(
        &d,
        "/data/transaction/result/block/transactions/edges/0/node/result/transfers/edges/0/node/amount",
        no_key,
    );

    // 2. The counterpart of a cross-chain transfer.
    let d = settle(vars(), &|a| {
        let mut row = accounts("1");
        row["crossChainTransfer"] = accounts(a);
        json!({"transaction": {"cmd": cmd(), "result": xfers(row)}})
    })
    .await;
    stays(
        &d,
        "/data/transaction/result/transfers/edges/0/node/crossChainTransfer/amount",
        no_key,
    );

    // 3. The variable and the answer's own `hash` disagree (either way round).
    for (var, hash) in [("t1", "t2"), ("t2", "t1")] {
        let d = settle(
            json!({ "requestKey": var }),
            &|a| json!({"transaction": {"hash": hash, "cmd": cmd(), "result": xfers(accounts(a))}}),
        )
        .await;
        stays(
            &d,
            "/data/transaction/result/transfers/edges/0/node/amount",
            no_key,
        );
    }

    // 4. A row naming only a chain other than the transaction's (no key), or only a key
    // other than the transaction's (no chain), is not completed from the transaction. (The
    // same chain or the same key is: see
    // `e2b_x_transaction_transfer_naming_the_transactions_own_key_or_chain`.)
    let at = "/data/transaction/result/transfers/edges/0/node/amount";
    let d = settle(vars(), &|a| {
        let mut row = accounts(a);
        row["chainId"] = json!(5);
        json!({"transaction": {"cmd": cmd(), "result": xfers(row)}})
    })
    .await;
    stays(&d, at, no_key);
    let d = settle(vars(), &|a| {
        let mut row = accounts(a);
        row["requestKey"] = json!("t9");
        json!({"transaction": {"cmd": cmd(), "result": xfers(row)}})
    })
    .await;
    stays(&d, at, "ours' row selects no chain");

    // 5. A `requestKey` variable, but the row is outside `/data/transaction/`: a
    // `transactions(...)` list, and an aliased root.
    let d = settle(vars(), &|a| {
        json!({"transactions": {"edges": [{"node": {"cmd": cmd(), "result": xfers(accounts(a))}}]}})
    })
    .await;
    stays(
        &d,
        "/data/transactions/edges/0/node/result/transfers/edges/0/node/amount",
        no_key,
    );
    let d = settle(
        vars(),
        &|a| json!({"tx": {"cmd": cmd(), "result": xfers(accounts(a))}}),
    )
    .await;
    stays(&d, "/data/tx/result/transfers/edges/0/node/amount", no_key);
}

/// The real client's transfer rows select their own `requestKey` but no chain. A row naming
/// the transaction's own key takes the transaction's chain; one naming the transaction's own
/// chain takes its key; a differing key or chain gets no context value (the why stays
/// "selects no chain" / "selects no requestKey"). A nested `crossChainTransfer`'s own key and
/// chain are never the row's: the row's identity is read from its top-level fields only.
/// Without `cmd.meta.chainId` in the answer the row's own key finds no chain; without `hash`
/// the transaction's key is the `requestKey` variable.
#[tokio::test]
async fn e2b_x_transaction_transfer_naming_the_transactions_own_key_or_chain() {
    let dir = tempfile::tempdir().unwrap();
    let padded = "0.881500000000000000000000000000";
    let mut node = NodeMock::default();
    let (k, v) = h7_xfer_poll("t1", "B100", 100, "s", "r", json!({ "decimal": padded }));
    node.polls.insert(k, v);
    let ctx = gql_ctx(node, dir.path()).await;
    let at = "/data/transaction/result/transfers/edges/0/node/amount";
    // The live query's transfer row: no chain, its own key, a null crossChainTransfer.
    let live = |amount: &str, rk: &str| {
        json!({"amount": amount, "crossChainTransfer": null, "moduleName": "coin",
            "receiverAccount": "r", "requestKey": rk, "senderAccount": "s"})
    };
    let settle = |make: &dyn Fn(&str) -> Value| {
        let ctx = &ctx;
        let (ours, theirs) = (make(padded), make("0.8815"));
        async move {
            let vars = json!({"requestKey": "t1"}).as_object().unwrap().clone();
            let answer = |data: Value| crate::graphql::Answer {
                body: json!({ "data": data }),
                status: 200,
                raw: String::new(),
                ms: Vec::new(),
            };
            let (mut a, mut b) = (answer(ours), answer(theirs));
            ctx.gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
                .await
                .0
        }
    };
    let tx = |row: Value| {
        json!({"transaction": {"hash": "t1", "cmd": {"meta": {"chainId": "0"}},
            "result": {"transfers": {"edges": [{"node": row}]}}}})
    };
    let hit = |d: &[DiffEntry]| {
        let e = d
            .iter()
            .find(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH)
            .expect("the decimal-zeros hit");
        e.a.clone().unwrap()["node"].clone()
    };
    let stays = |d: &[DiffEntry], why: &str| {
        assert!(
            !d.iter()
                .any(|e| e.path == crate::graphql_norm::DECIMAL_ZEROS_PATH),
            "{d:?}"
        );
        assert!(c3_unexplained(&ctx, d).contains(&at.to_string()), "{d:?}");
        let e = d.iter().find(|e| e.path == at).expect("the amount diff");
        assert_eq!(e.b.as_ref().unwrap()["why"].as_str(), Some(why), "{d:?}");
    };

    // 1. The live shape: the row's key is the transaction's, no chain: the hit, on the
    // transaction's chain.
    let d = settle(&|a| tx(live(a, "t1"))).await;
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));

    // 2. The row's key is not the transaction's: no chain from the transaction.
    let d = settle(&|a| tx(live(a, "t9"))).await;
    stays(&d, "ours' row selects no chain");

    // 3. The row names the transaction's chain, no key: the hit on the transaction's key.
    let chain_only = |a: &str, c: Value| json!({"amount": a, "senderAccount": "s", "receiverAccount": "r", "chainId": c});
    let d = settle(&|a| tx(chain_only(a, json!(0)))).await;
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));
    // A chain that is not the transaction's: no key from the transaction.
    let d = settle(&|a| tx(chain_only(a, json!(3)))).await;
    stays(&d, "ours' row selects no requestKey");

    // 4. A non-null crossChainTransfer naming another key and chain does not leak into the
    // row: its own key + the transaction's chain, or its own chain + the transaction's key.
    let cross = || {
        json!({"receiverAccount": "z", "requestKey": "x9", "senderAccount": "y",
            "block": {"canonical": true, "chainId": "7"}})
    };
    let d = settle(&|a| {
        let mut row = live(a, "t1");
        row["crossChainTransfer"] = cross();
        tx(row)
    })
    .await;
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));
    let d = settle(&|a| {
        let mut row = chain_only(a, json!(0));
        row["crossChainTransfer"] = cross();
        tx(row)
    })
    .await;
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));
    // A row naming nothing of its own, with a crossChainTransfer: the transaction's pair.
    let d = settle(&|a| {
        let mut row = json!({"amount": a, "senderAccount": "s", "receiverAccount": "r"});
        row["crossChainTransfer"] = cross();
        tx(row)
    })
    .await;
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));

    // 5. The row names the transaction's own key, but the answer selects no
    // `cmd.meta.chainId` (and the row no chain): there is no chain to take.
    let no_chain = |row: Value| {
        json!({"transaction": {"hash": "t1",
            "result": {"transfers": {"edges": [{"node": row}]}}}})
    };
    let d = settle(&|a| no_chain(live(a, "t1"))).await;
    stays(&d, "ours' row selects no chain");

    // 6. The live row shape with the transaction's `hash` not selected: the transaction's
    // key is the `requestKey` variable alone, and the row names it.
    let no_hash = |row: Value| {
        json!({"transaction": {"cmd": {"meta": {"chainId": "0"}},
            "result": {"transfers": {"edges": [{"node": row}]}}}})
    };
    let d = settle(&|a| no_hash(live(a, "t1"))).await;
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    let n = hit(&d);
    assert_eq!((&n["requestKey"], &n["chain"]), (&json!("t1"), &json!(0)));
}

/// A REST side answering its n-th compare request (an account or /v1/txs path) with
/// `bodies[n]` (the last one after that), and `[]` on any other path (no tip, so no lag
/// window).
pub(super) async fn reads_server(bodies: Vec<Value>) -> String {
    let n = Arc::new(Mutex::new(0usize));
    let app = Router::new().fallback(move |uri: Uri| {
        let (n, bodies) = (n.clone(), bodies.clone());
        async move {
            let p = uri.path();
            if !(p.starts_with("/v1/txs") || p.starts_with("/txs/account")) {
                return Json(json!([]));
            }
            let mut g = n.lock().unwrap();
            let body = bodies[(*g).min(bodies.len() - 1)].clone();
            *g += 1;
            Json(body)
        }
    });
    serve(app).await.trim_end_matches('/').to_string()
}

pub(super) fn rest_cfg(
    nu: &str,
    au: &str,
    bu: &str,
    out: &std::path::Path,
    b_kind: &str,
) -> CompareConfig {
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    toml::from_str(&format!(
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
kind = "{b_kind}"
"#
    ))
    .unwrap()
}

const ACCT: &str = "k:5fd26d23";

/// The block time of every `acct_row` (2026-12-03T09:00:00.123456Z), in microseconds as
/// the node's `/poll` `metaData.blockTime` gives it.
pub(super) const ACCT_TIME_US: u64 = 1_796_288_400_123_456;

pub(super) fn acct_row(rk: &str, h: u64, amount: &str) -> Value {
    json!({"requestKey": rk, "blockHash": format!("c{h}"), "chain": 9, "height": h, "idx": 0,
        "amount": amount, "fromAccount": if rk == "<coinbase>" { "" } else { "x" },
        "toAccount": ACCT, "token": "coin", "blockTime": "2026-12-03T09:00:00.123456Z",
        "crossChainAccount": null, "crossChainId": null})
}

/// The node of #1854's shape on chain 9: u1 in its block with an event naming the account,
/// and the coinbase of c7000104 paying the account 0.904046.
pub(super) fn rest_node() -> NodeMock {
    let mut node = canon_node(&[9], 6_999_990..7_000_200);
    node.polls.insert(
        "u1".into(),
        (
            9,
            json!({"reqKey": "u1", "metaData": {"blockHash": "c7000105",
                    "blockHeight": 7_000_105u64, "blockTime": ACCT_TIME_US},
                "events": [{"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
                    "params": ["x", ACCT, 1.5]}]}),
        ),
    );
    node.headers.insert(
        (9, 7_000_104),
        vec![
            json!({"hash": "c7000104", "height": 7_000_104, "chainId": 9,
            "payloadHash": "P104", "creationTime": ACCT_TIME_US}),
        ],
    );
    let cb = json!({"reqKey": "cb", "events": [{"name": "TRANSFER", "module": {"name": "coin"},
        "params": ["", ACCT, 0.904046]}]})
    .to_string();
    node.payloads.insert(
        "P104".into(),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    node
}

pub(super) const ACCT_REQ: &str = "/txs/account/k:5fd26d23?token=coin&chain=9&limit=5";

/// Ours (full, limit 5) and chainweb-data: a user row and a coinbase row only ours lists,
/// and a chainweb-data-only row at `edge` (ours' lowest height is 7000100).
pub(super) fn acct_pair(edge: u64) -> (Value, Value) {
    let shared = [
        acct_row("s1", 7_000_103, "2.0"),
        acct_row("s2", 7_000_101, "3.0"),
        acct_row("s3", 7_000_100, "4.0"),
    ];
    let mut a = vec![
        acct_row("u1", 7_000_105, "1.5"),
        acct_row("<coinbase>", 7_000_104, "0.904046"),
    ];
    a.extend(shared.iter().cloned());
    let mut b: Vec<Value> = shared.to_vec();
    b.push(acct_row("e1", edge, "5.0"));
    (Value::Array(a), Value::Array(b))
}

/// (REST records where several rules apply), #1854's shape: a user row and a
/// coinbase row only ours lists (each node-confirmed), and a chainweb-data-only row at ours'
/// bottom boundary height while ours held its limit. Each part has its rule, and the record
/// is explained, listing each rule and its rows. The chainweb-data-only row above ours'
/// lowest height leaves the record unexplained.
#[tokio::test]
async fn e2b_rest_rules_combine_row_by_row() {
    // The oracle-only row below ours' lowest height (at it, only inside the
    // lag horizon: f_m6_…).
    for (edge, explained) in [(7_000_099, true), (7_000_102, false)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = acct_pair(edge);
        let nu = node_server(rest_node()).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        if explained {
            assert_eq!(o.class, "allowlisted", "{o:?}");
            for id in [
                "cwd-missing-node",
                "cwd-missing-node-coinbase",
                "ours-limit-edge",
                "rest-compose",
            ] {
                assert!(o.allowlist_ids.contains(&id.to_string()), "{id} {o:?}");
            }
        } else {
            assert_eq!(o.class, "diff", "{o:?}");
        }
    }
}

pub(super) fn v1_row(rk: &str, h: u64) -> Value {
    json!({"requestKey": rk, "chain": 0, "height": h, "blockHash": format!("c{h}"),
        "amount": 1.5, "code": "x", "events": [], "gasLimit": 600})
}

pub(super) const V1_REQ: &str = "/v1/txs/k:5fd26d23/coin/10";

/// #1871's first reads: ours' one row at 7006546, kda-txs' four at 7006517-520.
pub(super) fn v1_first() -> (Value, Value) {
    let b: Vec<Value> = (517..=520)
        .rev()
        .map(|h| v1_row(&format!("r{h}"), 7_006_000 + h))
        .collect();
    (json!([v1_row("r546", 7_006_546)]), Value::Array(b))
}

pub(super) fn v1_node(bad: Option<&str>) -> NodeMock {
    let mut node = canon_node(&[0], 7_006_500..7_006_600);
    for h in [517u64, 518, 519, 520, 546] {
        let rk = format!("r{h}");
        let block = if bad == Some(rk.as_str()) {
            "elsewhere".to_string()
        } else {
            format!("c{}", 7_006_000 + h)
        };
        node.poll.insert(rk, (0, block));
    }
    node
}

/// /v1/txs pairs, live, #1871's shape: the pages do not overlap and kda-txs' rows end
/// lower. The re-read 60 s later agrees on the overlap: explained as oracle lag. A re-read
/// still apart, with a row kda-txs lacks on the overlap, stays unexplained.
#[tokio::test]
async fn e2b_v1txs_edge_rereads_once() {
    let (a0, b0) = v1_first();
    let all: Vec<Value> = std::iter::once(v1_row("r546", 7_006_546))
        .chain(b0.as_array().unwrap().iter().cloned())
        .collect();
    let mut gap = all.clone();
    gap.remove(2);
    for (b1, explained) in [
        (Value::Array(all.clone()), true),
        (Value::Array(gap), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(v1_node(None)).await;
        let au = reads_server(vec![a0.clone(), Value::Array(all.clone())]).await;
        let bu = reads_server(vec![b0.clone(), b1]).await;
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "kda_txs"))
            .await
            .unwrap();
        let o = v1_compare(&ctx, V1_REQ).await;
        if explained {
            assert_eq!(o.class, "allowlisted", "{o:?}");
            assert_eq!(o.allowlist_ids, vec!["kdatxs-edge-lag".to_string()]);
        } else {
            assert_eq!(o.class, "diff", "{o:?}");
        }
    }
}

pub(super) fn rest_record(
    route: &str,
    req: &str,
    a: &Value,
    b: &Value,
) -> crate::report::DiffRecord {
    crate::report::DiffRecord {
        ts: "2026-11-15T09:00:00Z".into(),
        route: route.into(),
        request: req.into(),
        a_target: "a".into(),
        b_target: "b".into(),
        a_status: Some(200),
        b_status: Some(200),
        a_body_trimmed: a.to_string(),
        b_body_trimmed: b.to_string(),
        diff: Vec::new(),
        class: "diff".into(),
        allowlisted: None,
        known_gap: None,
        curl: String::new(),
        note: None,
        body_cap: None,
        a_pages: None,
        a_tip_height: None,
        a_lowest_height: None,
    }
}

/// The stored forms in the referee. An account record of #1854's shape is
/// explained by the rules combined row by row, and its neighbour (a chainweb-data-only row
/// above ours' lowest height) stays unexplained. A /v1/txs record of #1871's shape is
/// explained when every stored row is node-canonical and a read now agrees on the overlap;
/// one stored row the node puts in another block leaves it unexplained.
#[tokio::test]
async fn e2b_the_referee_settles_stored_rest_records() {
    // Below ours' lowest height; at it the stored form has no tip to bound
    // the row by, so it stays unexplained.
    for (edge, explained) in [(7_000_099, 1), (7_000_100, 0), (7_000_102, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = acct_pair(edge);
        let nu = node_server(rest_node()).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!((rep.refereed, rep.explained), (1, explained), "{rep:?}");
        assert_eq!(rep.unexplained, 1 - explained, "{rep:?}");
        if explained == 1 {
            assert_eq!(rep.by_class.get("rest-compose"), Some(&1), "{rep:?}");
        }
    }
    let (a0, b0) = v1_first();
    let all: Vec<Value> = std::iter::once(v1_row("r546", 7_006_546))
        .chain(b0.as_array().unwrap().iter().cloned())
        .collect();
    for (bad, explained) in [(None, 1), (Some("r518"), 0)] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(v1_node(bad)).await;
        // Ours' window floor (10 rows down to 7006537) above kda-txs' rows.
        let au = paths_server(Value::Array(all.clone()), floor_rows(7_006_546, 10)).await;
        let bu = reads_server(vec![Value::Array(all.clone())]).await;
        let cfg = rest_cfg(&nu, &au, &bu, dir.path(), "kda_txs");
        let rec = rest_record("v1txs", V1_REQ, &a0, &b0);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!((rep.refereed, rep.explained), (1, explained), "{rep:?}");
        if explained == 1 {
            assert_eq!(rep.by_class.get("kdatxs-edge-lag"), Some(&1), "{rep:?}");
        }
    }
}

/// Transfers-8c8a0f56's root list selects no `pageInfo`. With `first` set it
/// is a connection of that page size, and the window referee settles it: ours' full page (2 of
/// first 2) is cut, the oracle's 1 row is complete, and ours' extra row is canonical on the node.
/// The stand-in `pageInfo` is taken off the bodies again. Without `first` the note stays.
#[tokio::test]
async fn e3_f_a_root_list_without_page_info_is_a_connection_of_first() {
    let dir = tempfile::tempdir().unwrap();
    let mut node = NodeMock::default();
    for rk in ["u", "v"] {
        let (k, v) = h7_xfer_poll(rk, "B100", 100, "s", "r", json!(1.5));
        node.polls.insert(k, v);
    }
    let ctx = gql_ctx(node, dir.path()).await;
    let r = |rk: &str| {
        json!({"node": {"amount": 1.5, "requestKey": rk,
            "block": {"height": 100, "chainId": "0"}}})
    };
    let page = |edges: Vec<Value>| answer(json!({"data": {"transfers": {"edges": edges}}}));
    let (mut a, mut b) = (page(vec![r("u"), r("v")]), page(vec![r("u")]));
    let vars = h7_vars(&[("first", json!(2))]);
    let (d, note) = ctx
        .gql_settle(&ctx.targets["a"], &vars, &mut a, &mut b, 7_000_000, false)
        .await;
    assert!(only_hits(&d), "{d:?} {note:?}");
    assert!(c3_unexplained(&ctx, &d).is_empty(), "{d:?}");
    assert!(
        d.iter()
            .any(|e| e.path == crate::graphql_window::WINDOW_PATH),
        "{d:?}"
    );
    assert!(a.body.pointer("/data/transfers/pageInfo").is_none());
    assert!(b.body.pointer("/data/transfers/pageInfo").is_none());
}

/// BlocksByHeight's page (as in the `completedBlockHeights` test) of blocks at height 58 (c0 and
/// c19), each with a nested `transactions` list without a key: `(chain, totalCount, cut, gas
/// prices)`.
fn g_page(blocks: &[(u64, u64, bool, Vec<String>)]) -> Value {
    let edges: Vec<Value> = blocks
        .iter()
        .map(|(chain, total, more, prices)| {
            let txs: Vec<Value> = prices
                .iter()
                .map(|p| json!({"node": {"cmd": {"meta": {"gasPrice": p}}}}))
                .collect();
            json!({"node": {"transactions": {"totalCount": total,
                "pageInfo": {"hasNextPage": more}, "edges": txs},
                "hash": format!("H{chain}"), "height": 58, "chainId": chain.to_string()}})
        })
        .collect();
    json!({"data": {"completedBlockHeights": {"pageInfo": {"hasNextPage": false},
        "edges": edges}}})
}

/// The node: c0's canonical block at 58 is H0, whose payload holds `n` transactions.
fn g_node(n: usize) -> NodeMock {
    let mut node = NodeMock::default();
    node.headers.insert(
        (0, 58),
        vec![json!({"hash": "H0", "height": 58, "payloadHash": "P0", "chainId": 0})],
    );
    // Each tx's signed command, its gas price ours' row's (`{i}e-8`).
    let txs: Vec<Value> = (0..n)
        .map(|i| {
            let cmd = format!("{{\"meta\": {{\"gasPrice\": {i}e-8}}}}");
            let w = json!({"hash": format!("rk{i}"), "cmd": cmd}).to_string();
            json!([kdx_types::hash::b64url_encode(w.as_bytes()), ""])
        })
        .collect();
    node.payloads
        .insert("P0".into(), json!({"transactions": txs}));
    node
}

/// #70's shape. The oracle cut c0's nested list at 20 of 126 rows and ours
/// lists all 126. The oracle's 20 are ours' first 20 in order, and the node's block holds
/// 126 txs: settled by prefix (`/~graphql-h6-prefix`), live and from the stored record. A
/// prefix out of order, and a node block of another count, stay `/~graphql-h6-unfinished`.
#[tokio::test]
async fn e3_g_a_cut_nested_list_is_settled_by_prefix() {
    let prices: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let ours = g_page(&[
        (0, 126, false, prices.clone()),
        (19, 1, false, vec!["1e-8".into()]),
    ]);
    let oracle = g_page(&[
        (0, 126, true, prices[..20].to_vec()),
        (19, 1, false, vec!["1e-8".into()]),
    ]);
    let mut swapped = prices[..20].to_vec();
    swapped.swap(0, 1);
    let oracle_bad = g_page(&[(0, 126, true, swapped), (19, 1, false, vec!["1e-8".into()])]);
    let settle = |n: usize, a: Value, b: Value| async move {
        let dir = tempfile::tempdir().unwrap();
        let ctx = gql_ctx(g_node(n), dir.path()).await;
        let (mut a, mut b) = (answer(a), answer(b));
        let (d, _) = ctx
            .gql_settle(
                &ctx.targets["a"],
                &serde_json::Map::new(),
                &mut a,
                &mut b,
                7_000_000,
                false,
            )
            .await;
        (c3_unexplained(&ctx, &d), d)
    };
    let (un, d) = settle(126, ours.clone(), oracle.clone()).await;
    assert!(un.is_empty(), "{un:?} {d:?}");
    let hit = d
        .iter()
        .find(|e| e.path == crate::graphql_scope::PREFIX_PATH)
        .expect("the prefix hit");
    assert_eq!(
        hit.a.as_ref().unwrap()["lists"][0]["node"]["txs"],
        json!(126)
    );
    // The oracle's rows are not ours' prefix in order, but every one is a
    // distinct tx of the node's block and ours is the whole block: settled as multisets.
    let (un, d) = settle(126, ours.clone(), oracle_bad).await;
    assert!(un.is_empty(), "{un:?} {d:?}");
    assert!(d
        .iter()
        .any(|e| e.path == crate::graphql_scope::PREFIX_PATH));
    // #91's shape: ours the node's order reversed, the oracle another order.
    let mut rev = prices.clone();
    rev.reverse();
    let ours_rev = g_page(&[(0, 126, false, rev), (19, 1, false, vec!["1e-8".into()])]);
    let (un, d) = settle(126, ours_rev.clone(), oracle.clone()).await;
    assert!(un.is_empty(), "{un:?} {d:?}");
    // Out of order with an oracle row the node's block does not hold (or holds once only):
    // unfinished.
    let mut stray = prices[..20].to_vec();
    stray.swap(0, 1);
    stray[5] = "999e-8".into();
    let mut twice = prices[..20].to_vec();
    twice.swap(0, 1);
    twice[5] = twice[4].clone();
    for rows in [stray, twice] {
        let o = g_page(&[(0, 126, true, rows), (19, 1, false, vec!["1e-8".into()])]);
        let (un, d) = settle(126, ours_rev.clone(), o).await;
        assert!(
            un.contains(&crate::graphql_scope::UNFINISHED_PATH.to_string()),
            "{un:?}"
        );
        assert!(format!("{d:?}").contains("in any order, oracle"), "{d:?}");
    }
    // Ours' 126 rows against a node block of 125 txs.
    let (un, d) = settle(125, ours.clone(), oracle.clone()).await;
    assert!(
        un.contains(&crate::graphql_scope::UNFINISHED_PATH.to_string()),
        "{un:?}"
    );
    assert!(
        format!("{d:?}").contains("the node's block 125 txs"),
        "{d:?}"
    );

    // The stored record, with the positional diff a live run logged.
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(g_node(126)).await;
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(
        ops.join("QG.graphql"),
        "# kdx: oracle\nquery QG { completedBlockHeights(heights: [58]) { pageInfo { hasNextPage } \
         edges { node { hash height chainId transactions { totalCount pageInfo { hasNextPage } \
         edges { node { cmd { meta { gasPrice } } } } } } } } }\n",
    )
    .unwrap();
    let cfg = c3_cfg(&nu, &nu, &nu, dir.path(), &ops, "");
    let pos = DiffEntry {
        path: "/data/completedBlockHeights/edges/0/node/chainId".into(),
        kind: DiffKind::Changed,
        a: Some(json!("0")),
        b: Some(json!("19")),
    };
    let rec = e2_stored("QG", json!({}), ours, oracle, vec![pos]);
    let rep = e2_referee(cfg, dir.path(), &[rec]).await;
    assert_eq!((rep.explained, rep.unexplained), (1, 0), "{rep:?}");
    assert_eq!(rep.by_class.get("graphql-h6-prefix"), Some(&1), "{rep:?}");
}

/// (G, #70's stored shape): `blocksFromHeight(startHeight, endHeight)` with no
/// `first` and no `pageInfo` is uncut by construction, so the G arm runs. Each block's
/// nested `transactions` selects only `cmd.meta.gasPrice` and is cut at 20 of 126 rows: ours'
/// 20 are the node's block in reverse order, the oracle's 20 its forward order. Explained by
/// prefix and multiset against the node's block. An oracle row not in the node's block stays
/// unexplained.
#[tokio::test]
async fn i_g_a_height_range_root_without_first_runs_the_g_arm() {
    let page = |prices: Vec<String>| {
        let txs: Vec<Value> = prices
            .iter()
            .map(|p| json!({"node": {"cmd": {"meta": {"gasPrice": p}}}}))
            .collect();
        json!({"data": {"blocksFromHeight": {"edges": [{"node": {"chainId": 0,
            "creationTime": "2026-11-15T09:00:00Z", "height": 58, "hash": "H0",
            "canonical": true, "transactions": {"totalCount": 126, "edges": txs}}}]}}})
    };
    let fwd: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let rev: Vec<String> = fwd.iter().rev().cloned().collect();
    let mut stray = fwd[..20].to_vec();
    stray[7] = "999e-8".into();
    // Ours' rows out of the node's block order, and a node block of another count.
    let mut swapped = rev[..20].to_vec();
    swapped.swap(0, 1);
    for (mine, oracle, node_n, explained) in [
        (rev[..20].to_vec(), fwd[..20].to_vec(), 126, 1usize),
        (rev[..20].to_vec(), stray, 126, 0),
        (swapped, fwd[..20].to_vec(), 126, 0),
        (rev[..20].to_vec(), fwd[..20].to_vec(), 127, 0),
    ] {
        let ours = page(mine.clone());
        let rev = mine;
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(g_node(node_n)).await;
        let ops = dir.path().join("ops");
        std::fs::create_dir_all(&ops).unwrap();
        std::fs::write(
            ops.join("QG70.graphql"),
            "# kdx: oracle\nquery QG70($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, \
             endHeight: $e) { edges { node { chainId creationTime height hash canonical \
             transactions { totalCount edges { node { cmd { meta { gasPrice } } } } } } } } }\n",
        )
        .unwrap();
        let cfg = c3_cfg(&nu, &nu, &nu, dir.path(), &ops, "");
        let diff = (0..20)
            .map(|i| DiffEntry {
                path: format!(
                    "/data/blocksFromHeight/edges/0/node/transactions/edges/{i}/node/cmd/meta/gasPrice"
                ),
                kind: DiffKind::Changed,
                a: Some(json!(rev[i])),
                b: Some(json!(oracle[i])),
            })
            .collect();
        let rec = e2_stored(
            "QG70",
            json!({"s": 58, "e": 58}),
            ours.clone(),
            page(oracle),
            diff,
        );
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!(rep.explained, explained, "{node_n} {explained}: {rep:?}");
        if explained == 1 {
            assert_eq!(rep.by_class.get("graphql-h6-prefix"), Some(&1), "{rep:?}");
        }
    }
}

/// #70's stored shape with the harness-limit rule's own unfinished entry (`b: Some`, as a
/// live run records it when a list read failed) is not explained: G's `cutBoth` settles only
/// its own entry (`b: None`), never the harness-limit rule's. The same record without the
/// harness-limit rule's entry is explained.
#[tokio::test]
async fn j_m1_a_stored_h6_entry_stays_unexplained_beside_a_cut_both_hit() {
    let page = |prices: &[String]| {
        let txs: Vec<Value> = prices
            .iter()
            .map(|p| json!({"node": {"cmd": {"meta": {"gasPrice": p}}}}))
            .collect();
        json!({"data": {"blocksFromHeight": {"edges": [{"node": {"chainId": 0,
            "creationTime": "2026-11-15T09:00:00Z", "height": 58, "hash": "H0",
            "canonical": true, "transactions": {"totalCount": 126, "edges": txs}}}]}}})
    };
    let fwd: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let rev: Vec<String> = fwd.iter().rev().cloned().collect();
    let list = "/data/blocksFromHeight/edges/0/node/transactions";
    for (with_h6, explained) in [(false, 1usize), (true, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(g_node(126)).await;
        let ops = dir.path().join("ops");
        std::fs::create_dir_all(&ops).unwrap();
        std::fs::write(
            ops.join("QG70.graphql"),
            "# kdx: oracle\nquery QG70($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, \
             endHeight: $e) { edges { node { chainId creationTime height hash canonical \
             transactions { totalCount edges { node { cmd { meta { gasPrice } } } } } } } } }\n",
        )
        .unwrap();
        let cfg = c3_cfg(&nu, &nu, &nu, dir.path(), &ops, "");
        let mut diff: Vec<DiffEntry> = (0..20)
            .map(|i| DiffEntry {
                path: format!("{list}/edges/{i}/node/cmd/meta/gasPrice"),
                kind: DiffKind::Changed,
                a: Some(json!(rev[i])),
                b: Some(json!(fwd[i])),
            })
            .collect();
        if with_h6 {
            diff.push(DiffEntry {
                path: crate::graphql_scope::UNFINISHED_PATH.into(),
                kind: DiffKind::Changed,
                a: Some(json!({"lists": [{"list": list, "why": "a page answered errors"}]})),
                b: Some(json!({"lists": []})),
            });
        }
        let rec = e2_stored(
            "QG70",
            json!({"s": 58, "e": 58}),
            page(&rev[..20]),
            page(&fwd[..20]),
            diff,
        );
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!(rep.explained, explained, "h6 entry {with_h6}: {rep:?}");
    }
}

/// A server for #70's shape in the live compare: the first read answers `first` (the root
/// list, nested lists cut at 20 of 126), the harness's own list read (`block(hash:)`) answers
/// `list` as one page of rows with a key each, or an error when `list` is `None`.
async fn j_live_server(first: Value, list: Option<Vec<String>>) -> String {
    ours_fn_server(move |req: &Value| {
        if req["query"].as_str().is_some_and(|q| q.contains("block(hash")) {
            let Some(rows) = &list else {
                return json!({"errors": [{"message": "cursor past the first page"}]});
            };
            let edges: Vec<Value> = rows
                .iter()
                .enumerate()
                .map(|(i, p)| {
                    json!({"node": {"cmd": {"meta": {"gasPrice": p}}}, "kdxKey": {"hash": format!("k{i}")}})
                })
                .collect();
            return json!({"data": {"block": {"c": {"pageInfo": {"hasNextPage": false,
                "endCursor": null}, "edges": edges}}}});
        }
        first.clone()
    })
    .await
}

/// A live-compare case (`gql_rules` with `H6::Live`): a root
/// `blocksFromHeight(startHeight, endHeight)` with no `first` and no `pageInfo`, each block's
/// nested `transactions` cut at 20 of 126 on both sides.
/// - the harness-limit rule reads both lists to the end: ours' 126 rows against the oracle's, in
/// another order:
///   explained.
/// - The oracle's list read fails: the harness-limit rule's own unfinished entry stays (1), so the
///   record stays unexplained, and the G arm still ran live: its prefix hit is in the diff,
///   made from the node's block through counted reads (live caps unchanged).
/// - The oracle's full list holds a row not in ours': unexplained.
#[tokio::test]
async fn j_m3_the_live_compare_runs_the_g_range_arm() {
    let page = |prices: &[String]| {
        let txs: Vec<Value> = prices
            .iter()
            .map(|p| json!({"node": {"cmd": {"meta": {"gasPrice": p}}}}))
            .collect();
        json!({"data": {"blocksFromHeight": {"edges": [{"node": {"chainId": 0,
            "creationTime": "2026-11-15T09:00:00Z", "height": 58, "hash": "H0",
            "canonical": true, "transactions": {"totalCount": 126, "edges": txs}}}]}}})
    };
    let fwd: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let rev: Vec<String> = fwd.iter().rev().cloned().collect();
    let mut stray = fwd.clone();
    stray[7] = "999e-8".into();
    // (the oracle's first page, its list read, explained, the harness-limit rule's entry, the G
    // hit)
    for (case, first, oracle_list, explained, h6_entry) in [
        ("both listed", fwd.clone(), Some(fwd.clone()), true, false),
        ("oracle's read fails", fwd.clone(), None, false, true),
        (
            "a row not in ours'",
            stray.clone(),
            Some(stray.clone()),
            false,
            false,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(g_node(126)).await;
        let au = j_live_server(page(&rev[..20]), Some(rev.clone())).await;
        let bu = j_live_server(page(&first[..20]), oracle_list).await;
        let ops = dir.path().join("ops");
        std::fs::create_dir_all(&ops).unwrap();
        std::fs::write(
            ops.join("QG70.graphql"),
            "# kdx: oracle\nquery QG70($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, \
             endHeight: $e) { edges { node { chainId creationTime height hash canonical \
             transactions { totalCount edges { node { cmd { meta { gasPrice } } } } } } } } }\n",
        )
        .unwrap();
        let cfg = c3_cfg(&nu, &au, &bu, dir.path(), &ops, "");
        let ctx = Ctx::new(cfg).await.unwrap();
        let op = ctx.gql.ops.iter().find(|o| o.stem == "QG70").unwrap();
        let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
        let vars = h7_vars(&[("s", json!(58)), ("e", json!(58))]);
        let (mut a, mut b) = (answer(page(&rev[..20])), answer(page(&first[..20])));
        let (d, note) = ctx
            .gql_rules(ta, H6::Live(tb), op, &vars, &mut a, &mut b, 7_000_000)
            .await;
        let (un, _) = ctx.allow.classify_request(
            &crate::normalize::RouteKind::Other,
            "graphql:QG70",
            &[],
            &d,
        );
        assert_eq!(un.is_empty(), explained, "{case}: {un:?} {note:?} {d:?}");
        let h6 = d
            .iter()
            .any(|e| e.path == crate::graphql_scope::UNFINISHED_PATH && e.b.is_some());
        assert_eq!(h6, h6_entry, "{case}: {d:?}");
        let prefix = d
            .iter()
            .any(|e| e.path == crate::graphql_scope::PREFIX_PATH);
        assert_eq!(prefix, case == "oracle's read fails", "{case}: {d:?}");
    }
}

/// The `cutBoth` arm explains only rows that select neither `hash`
/// nor `requestKey`. #70's shape with `requestKey` selected and ours' keys wrong (the node's
/// block holds `rk{i}`) is not explained by it: it carries no node check of the keys. The
/// keys sort as ours' rows are ordered, so the row order is the node's either way.
#[tokio::test]
async fn i_g_b_cut_both_rows_that_select_a_key_are_not_explained() {
    let rows = |prices: &[String], key: &dyn Fn(usize) -> String| -> Value {
        let txs: Vec<Value> = prices
            .iter()
            .enumerate()
            .map(|(i, p)| json!({"node": {"requestKey": key(i), "cmd": {"meta": {"gasPrice": p}}}}))
            .collect();
        json!({"data": {"blocksFromHeight": {"edges": [{"node": {"chainId": 0,
            "creationTime": "2026-11-15T09:00:00Z", "height": 58, "hash": "H0",
            "canonical": true, "transactions": {"totalCount": 126, "edges": txs}}}]}}})
    };
    let fwd: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let rev: Vec<String> = fwd.iter().rev().cloned().collect();
    let ours = rows(&rev[..20], &|i| format!("w{i:03}"));
    let oracle = rows(&fwd[..20], &|i| format!("rk{i}"));
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(g_node(126)).await;
    let ops = dir.path().join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    std::fs::write(
        ops.join("QG70K.graphql"),
        "# kdx: oracle\nquery QG70K($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, \
         endHeight: $e) { edges { node { chainId creationTime height hash canonical \
         transactions { totalCount edges { node { requestKey cmd { meta { gasPrice } } } } } } } } }\n",
    )
    .unwrap();
    let cfg = c3_cfg(&nu, &nu, &nu, dir.path(), &ops, "");
    let base = "/data/blocksFromHeight/edges/0/node/transactions/edges";
    let mut diff = Vec::new();
    for i in 0..20 {
        diff.push(DiffEntry {
            path: format!("{base}/{i}/node/requestKey"),
            kind: DiffKind::Changed,
            a: Some(json!(format!("w{i:03}"))),
            b: Some(json!(format!("rk{i}"))),
        });
        diff.push(DiffEntry {
            path: format!("{base}/{i}/node/cmd/meta/gasPrice"),
            kind: DiffKind::Changed,
            a: Some(json!(rev[i])),
            b: Some(json!(fwd[i])),
        });
    }
    let rec = e2_stored("QG70K", json!({"s": 58, "e": 58}), ours, oracle, diff);
    let rep = e2_referee(cfg, dir.path(), &[rec]).await;
    assert_eq!((rep.explained, rep.unexplained), (0, 1), "{rep:?}");
}

// The distinct-heights form is replaced by the window form:
// `e3b::e3b_tc_243_the_oracle_counts_the_windows_heights`.

/// The referee's `--max-reads` covers ours' and the oracle's reads too. #243's
/// stored record with a cap of 2 reads (one is the chain graph at the start): the walk
/// reads ours' page, then stops before the oracle's with its own reason, unexplained. With
/// the default cap the same record is explained.
#[tokio::test]
async fn e3_tc_the_referee_walk_stops_at_the_read_cap() {
    for (max_reads, explained) in [(2usize, false), (200, true)] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(tc_node()).await;
        let au = ours_fn_server(walk_reply("transfers", vec![tc_row("t2", Some("B100"))], 1)).await;
        let walk_b = vec![tc_row("t2", Some("B100")), tc_row("q", Some("X100"))];
        let bu = ours_fn_server(walk_reply("transfers", walk_b, 2)).await;
        let ops = c3_ops(dir.path());
        let cfg = c3_cfg(&nu, &au, &bu, dir.path(), &ops, "");
        let count = DiffEntry {
            path: "/data/transfers/totalCount".into(),
            kind: DiffKind::Changed,
            a: Some(json!(1)),
            b: Some(json!(2)),
        };
        let rec = e2_stored(
            "QH7",
            json!({"accountName": "s", "first": 1}),
            tc_page(vec![tc_row("t2", Some("B100"))], 1),
            tc_page(vec![tc_row("t2", Some("B100"))], 2),
            vec![count],
        );
        let log = dir.path().join("diffs-cap.jsonl");
        std::fs::write(&log, serde_json::to_string(&rec.bounded()).unwrap() + "\n").unwrap();
        let opts = crate::referee::Opts {
            logs: vec![log],
            max_reads,
            rps: 10,
        };
        let rep = crate::referee::run(cfg, &opts).await.unwrap();
        assert_eq!(rep.explained == 1, explained, "{rep:?}");
        if !explained {
            assert_eq!(rep.unexplained, 1, "{rep:?}");
            let v = serde_json::to_string(&rep.still_unexplained).unwrap();
            assert!(
                v.contains("count walk stopped: the run's read cap is reached"),
                "{v}"
            );
        }
    }
}

/// Ours' rows past the oracle's prefix are checked against the node's block
/// by their `cmd`, not by count alone. Ours' row 50 (past the oracle's 20) has a gas price
/// no tx of the node's block has: unfinished.
#[tokio::test]
async fn f_m4_rows_past_the_prefix_match_the_nodes_commands() {
    let prices: Vec<String> = (0..126).map(|i| format!("{i}e-8")).collect();
    let mut bad = prices.clone();
    bad[50] = "999e-8".into();
    let ours = g_page(&[(0, 126, false, bad), (19, 1, false, vec!["1e-8".into()])]);
    let oracle = g_page(&[
        (0, 126, true, prices[..20].to_vec()),
        (19, 1, false, vec!["1e-8".into()]),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let ctx = gql_ctx(g_node(126), dir.path()).await;
    let (mut a, mut b) = (answer(ours), answer(oracle));
    let (d, _) = ctx
        .gql_settle(
            &ctx.targets["a"],
            &serde_json::Map::new(),
            &mut a,
            &mut b,
            7_000_000,
            false,
        )
        .await;
    let un = c3_unexplained(&ctx, &d);
    assert!(
        un.contains(&crate::graphql_scope::UNFINISHED_PATH.to_string()),
        "{un:?} {d:?}"
    );
}

/// A server of ours that answers `/v1/txs` with `v1` and `/txs/account` with `acct`.
pub(super) async fn paths_server(v1: Value, acct: Value) -> String {
    let app = Router::new().fallback(move |uri: Uri| {
        let (v1, acct) = (v1.clone(), acct.clone());
        async move {
            let p = uri.path();
            Json(if p.starts_with("/v1/txs") {
                v1
            } else if p.starts_with("/txs/account") {
                acct
            } else {
                json!([])
            })
        }
    });
    serve(app).await.trim_end_matches('/').to_string()
}

/// Live, "ours full" is read from ours' own page, never from the oracle's
/// cut. Ours is complete (80 rows of limit 100, no Chainweb-Next): 79 shared rows and a
/// coinbase row the node pays (so the node-gap rule does not take the record and the
/// rows are combined row by row). Chainweb-data lists the 79 and 19 older rows ours lacks,
/// and its page is cut at its depth: a diff, though the older rows lie below ours' lowest.
#[tokio::test]
async fn f_i2_ours_full_is_read_from_ours_own_page() {
    use axum::response::IntoResponse;
    let dir = tempfile::tempdir().unwrap();
    let shared: Vec<Value> = (0..79u64)
        .map(|i| acct_row(&format!("s{i}"), 7_000_200 - i, "1.0"))
        .collect();
    let mut ours = shared.clone();
    ours.push(acct_row("<coinbase>", 7_000_104, "0.904046"));
    let mut cwd = shared;
    cwd.extend((0..19u64).map(|i| acct_row(&format!("o{i}"), 7_000_103 - i, "1.0")));
    let nu = node_server(rest_node()).await;
    let au = reads_server(vec![Value::Array(ours)]).await;
    let body = Value::Array(cwd);
    let app = Router::new().fallback(move || {
        let body = body.clone();
        async move { ([("Chainweb-Next", "next")], Json(body)).into_response() }
    });
    let bu = serve(app).await.trim_end_matches('/').to_string();
    let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
        .await
        .unwrap();
    let req = Request::new(
        "/txs/account/k:5fd26d23?token=coin&chain=9&limit=100".into(),
        Origin::Seed,
        None,
    );
    let o = ctx
        .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
        .await;
    assert_eq!(o.class, "diff", "{o:?}");
}

/// Live: kda-txs' re-read has caught up and still lists 517-520, which ours'
/// re-read (546 only) lacks. The re-reads agree on their overlap (546), but that is not
/// agreement: a diff.
#[tokio::test]
async fn f_i3_the_reread_must_cover_the_first_reads_kdatxs_rows() {
    let (a0, b0) = v1_first();
    let all: Vec<Value> = std::iter::once(v1_row("r546", 7_006_546))
        .chain(b0.as_array().unwrap().iter().cloned())
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(v1_node(None)).await;
    let au = reads_server(vec![a0.clone(), a0.clone()]).await;
    let bu = reads_server(vec![b0.clone(), Value::Array(all)]).await;
    let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "kda_txs"))
        .await
        .unwrap();
    let o = v1_compare(&ctx, V1_REQ).await;
    assert_eq!(o.class, "diff", "{o:?}");
}

/// Ours' `/txs/account` rows (coinbases included) from `top` down, `n` of them.
pub(super) fn floor_rows(top: u64, n: u64) -> Value {
    Value::Array(
        (0..n)
            .map(|i| {
                let mut r = acct_row("<coinbase>", top - i, "0.9");
                r["chain"] = json!(0);
                r
            })
            .collect(),
    )
}

/// The stored form: ours' newest `limit` rows bounded at the record's height
/// give ours' window floor, and every kda-txs-only row must lie below it. Ours' 10 rows
/// down to 7006537 put 517-520 below: explained. Ours' 10 rows down to 7006518 put 518-520
/// inside ours' window: unexplained, though the read now agrees on its overlap. Ours with
/// fewer than `limit` rows has no floor: unexplained.
#[tokio::test]
async fn f_i3_the_stored_form_reads_ours_window_floor() {
    let (a0, b0) = v1_first();
    let all: Vec<Value> = std::iter::once(v1_row("r546", 7_006_546))
        .chain(b0.as_array().unwrap().iter().cloned())
        .collect();
    for (floor, explained) in [
        (floor_rows(7_006_546, 10), 1),
        (floor_rows(7_006_527, 10), 0),
        (floor_rows(7_006_546, 9), 0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(v1_node(None)).await;
        let au = paths_server(Value::Array(all.clone()), floor).await;
        let bu = reads_server(vec![Value::Array(all.clone())]).await;
        let cfg = rest_cfg(&nu, &au, &bu, dir.path(), "kda_txs");
        let rec = rest_record("v1txs", V1_REQ, &a0, &b0);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!((rep.refereed, rep.explained), (1, explained), "{rep:?}");
    }
}

/// A one-sided row of ours listed twice settles nothing (each copy would pass
/// the node check on its own), and an oracle-only row at ours' lowest height is ours' limit
/// only inside the lag horizon (no tip here: never).
#[tokio::test]
async fn f_m6_rest_compose_refuses_duplicates_and_the_unbounded_edge() {
    for (twice, edge) in [(true, 7_000_099), (false, 7_000_100)] {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, b) = acct_pair(edge);
        if twice {
            let u1 = a[0].clone();
            a.as_array_mut().unwrap().insert(1, u1);
        }
        let nu = node_server(rest_node()).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        assert_eq!(o.class, "diff", "{twice} {edge}: {o:?}");
    }
}

/// (self-transfers, #1385's shape): a row with from = to, the same requestKey and
/// idx, is listed twice by contract (as sender and as receiver; cwd does the same). The
/// duplicate check counts it as two rows, so the stored record is explained once the node
/// confirms the row. A true duplicate (from ≠ to) still settles nothing.
#[tokio::test]
async fn i_rest_a_self_transfer_listed_twice_is_two_rows() {
    for (selfx, explained) in [(true, 1usize), (false, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = acct_pair(7_000_099);
        let mut u1 = a[0].clone();
        if selfx {
            u1["fromAccount"] = json!(ACCT);
            u1["amount"] = json!("0.000031");
        }
        let mut rows = vec![u1.clone(), u1];
        rows.extend(a.as_array().unwrap()[2..].iter().cloned());
        let a = Value::Array(rows);
        let mut node = rest_node();
        if selfx {
            // The node's TRANSFER is the self-transfer ours lists (the field proof).
            node.polls.get_mut("u1").unwrap().1["events"][0]["params"] =
                json!([ACCT, ACCT, 0.000031]);
        }
        let nu = node_server(node).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!(rep.explained, explained, "self {selfx}: {rep:?}");
        if !selfx {
            let still = serde_json::to_string(&rep.still_unexplained).unwrap();
            assert!(still.contains("listed more than once"), "{still}");
        }
    }
}

/// (REST #1966, ours' floor height): ours is full (5 rows of limit 5, counted from
/// ours' own page) and the oracle lists a row at ours' lowest height (7,000,100) that ours
/// does not: the cut falls inside that height. The row counts as below the cut when the
/// node's `/poll` places it canonical at that height → explained. Ours not full, or the row
/// in another block on the node, stays unexplained.
#[tokio::test]
async fn i_rest_an_oracle_row_at_ours_floor_height_canonical_on_the_node() {
    for (case, explained) in [("full", 1usize), ("not full", 0), ("not canonical", 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = acct_pair(7_000_100);
        let a = if case == "not full" {
            let mut x = a.as_array().unwrap().clone();
            x.remove(1);
            Value::Array(x)
        } else {
            a
        };
        let mut node = rest_node();
        let block = if case == "not canonical" {
            "c7000101"
        } else {
            "c7000100"
        };
        node.polls.insert(
            "e1".into(),
            (
                9,
                json!({"reqKey": "e1", "metaData": {"blockHash": block,
                    "blockHeight": 7_000_100u64},
                    "events": [{"name": "TRANSFER", "params": ["x", ACCT, 5.0]}]}),
            ),
        );
        let nu = node_server(node).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!(rep.explained, explained, "{case}: {rep:?}");
    }
}

/// Ours (full, limit 5) and chainweb-data with `n` oracle-only rows `e0..e{n-1}` at ours'
/// floor height 7,000,100, each canonical there on the node (the shapes of #1385, #1854 and
/// #1966: 82, 180 and 68 rows).
fn floor_n(n: usize) -> (Value, Value, NodeMock) {
    let (a, mut b) = acct_pair(7_000_100);
    let rows = b.as_array_mut().unwrap();
    rows.pop(); // acct_pair's single `e1`
    let mut node = rest_node();
    for i in 0..n {
        let rk = format!("e{i}");
        rows.push(acct_row(&rk, 7_000_100, "5.0"));
        node.polls.insert(
            rk.clone(),
            (
                9,
                json!({"reqKey": rk, "metaData": {"blockHash": "c7000100",
                    "blockHeight": 7_000_100u64},
                    "events": [{"name": "TRANSFER", "params": ["x", ACCT, 5.0]}]}),
            ),
        );
    }
    (a, b, node)
}

/// The floor check's cap is 500 rows in the referee
/// (live stays 50, as W's above-tip cap is split: 2,000 / 50). A referee record with 180
/// oracle-only rows at ours' floor is explained when the node places every one; one with 501
/// stays unexplained, naming the cap. Every `/poll` is a counted node read: 180 rows are
/// 8 reads of 25 keys.
#[tokio::test]
async fn k_rest_the_referee_floor_cap_is_500_rows() {
    let mut reads = Vec::new();
    for (n, explained) in [(1usize, 1usize), (180, 1), (500, 1), (501, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = floor_n(n);
        let nu = node_server(node).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let rep = e2_referee_capped(cfg, dir.path(), &[rec], 1_000).await;
        assert_eq!(rep.explained, explained, "{n} rows: {rep:?}");
        if explained == 0 {
            let still = serde_json::to_string(&rep.still_unexplained).unwrap();
            assert!(still.contains("501 rows, over 500"), "{still}");
        }
        reads.push(rep.node_reads);
    }
    // `/poll` takes 25 keys a read: 1 row is one read, 180 rows eight, 500 rows twenty; 501
    // are refused before any read.
    assert_eq!(reads[1], reads[0] + 7, "{reads:?}");
    assert_eq!(reads[2], reads[0] + 19, "{reads:?}");
    assert!(reads[3] <= reads[0], "{reads:?}");
}

/// Live keeps the 50-row floor cap: 180 oracle-only rows at ours' floor stay
/// unexplained (the note names the cap), 50 are placed, and the referee's raise does not
/// reach a live context.
#[tokio::test]
async fn k_rest_the_live_floor_cap_stays_50_rows() {
    for (n, class) in [(180usize, "diff"), (50, "allowlisted"), (51, "diff")] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = floor_n(n);
        let nu = node_server(node).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        assert_eq!(
            ctx.gql
                .floor_checks
                .load(std::sync::atomic::Ordering::Relaxed),
            crate::graphql_window::FLOOR_CHECKS
        );
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        assert_eq!(o.class, class, "{n} rows live: {o:?}");
    }
}

/// The chainweb-data-only row at ours' floor height 7,000,100 is a
/// coinbase row. `edit` changes the row, `node_edit` the node's coinbase for that block.
fn cb_floor(edit: impl Fn(&mut Value)) -> (Value, Value, NodeMock) {
    let (a, mut b) = acct_pair(7_000_100);
    let rows = b.as_array_mut().unwrap();
    rows.pop(); // acct_pair's `e1`
    let mut row = acct_row("<coinbase>", 7_000_100, "0.904046");
    edit(&mut row);
    rows.push(row);
    let mut node = rest_node();
    node.headers.insert(
        (9, 7_000_100),
        vec![
            json!({"hash": "c7000100", "height": 7_000_100, "chainId": 9,
            "payloadHash": "P100"}),
        ],
    );
    let cb = json!({"reqKey": "cb", "events": [{"name": "TRANSFER", "module": {"name": "coin"},
        "params": ["", ACCT, 0.904046]}]})
    .to_string();
    node.payloads.insert(
        "P100".into(),
        json!({"coinbase": kdx_types::hash::b64url_encode(cb.as_bytes())}),
    );
    (a, b, node)
}

type CbEdit = Box<dyn Fn(&mut Value)>;

/// The shapes of `cb_floor`: the matching row and each way a row can fail to match.
fn cb_cases() -> Vec<(&'static str, usize, CbEdit)> {
    vec![
        ("matches", 1, Box::new(|_| {})),
        (
            "wrong amount",
            0,
            Box::new(|r| r["amount"] = json!("0.904047")),
        ),
        (
            "amount as a number",
            1,
            Box::new(|r| r["amount"] = json!(0.904046)),
        ),
        (
            "wrong account",
            0,
            Box::new(|r| r["toAccount"] = json!("k:other")),
        ),
        (
            "not from the empty account",
            0,
            Box::new(|r| r["fromAccount"] = json!("x")),
        ),
    ]
}

/// Referee: a coinbase row at ours' floor height is placed by the
/// block's header (the row's block, canonical at that height) and its coinbase TRANSFER
/// ("" -> the row's account, the row's exact amount). A wrong amount, a wrong account, a
/// sender stays unexplained. (A row in a block that is not canonical is taken earlier by the
/// orphan rule: the arm's own refusal is `l_rest_the_coinbase_arm_wants_the_canonical_block`.)
#[tokio::test]
async fn l_rest_a_coinbase_row_at_ours_floor_is_placed_by_its_block_referee() {
    for (case, explained, edit) in cb_cases() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = cb_floor(edit);
        let nu = node_server(node).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let rep = e2_referee(cfg, dir.path(), &[rec]).await;
        assert_eq!(rep.explained, explained, "{case}: {rep:?}");
    }
}

/// Live: the same cases through a live run (`vs_target`).
#[tokio::test]
async fn l_rest_a_coinbase_row_at_ours_floor_is_placed_by_its_block_live() {
    for (case, explained, edit) in cb_cases() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = cb_floor(edit);
        let nu = node_server(node).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        let class = if explained == 1 {
            "allowlisted"
        } else {
            "diff"
        };
        assert_eq!(o.class, class, "{case}: {o:?}");
    }
}

/// The floor arm itself refuses a coinbase row whose block is not the node's
/// canonical one at the row's height (called directly: the orphan rule would otherwise take
/// such a row first), and accepts the row in the canonical block; a row without its block
/// or amount fails closed.
#[tokio::test]
async fn l_rest_the_coinbase_arm_wants_the_canonical_block() {
    type Edit = Box<dyn Fn(&mut Value)>;
    let cases: Vec<(&str, bool, Edit)> = vec![
        ("canonical", true, Box::new(|_| {})),
        (
            "other block",
            false,
            Box::new(|r| r["blockHash"] = json!("c7000101")),
        ),
        (
            "no block",
            false,
            Box::new(|r| {
                r.as_object_mut().unwrap().remove("blockHash");
            }),
        ),
        ("no amount", false, Box::new(|r| r["amount"] = json!(null))),
    ];
    for (case, ok, edit) in cases {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = cb_floor(|_| {});
        let nu = node_server(node).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let mut row = acct_row("<coinbase>", 7_000_100, "0.904046");
        edit(&mut row);
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let got = ctx.node_places_at_floor(&req, &[row]).await;
        assert_eq!(got.is_ok(), ok, "{case}: {got:?}");
        if case == "other block" {
            assert!(got.unwrap_err().contains("is not the row's"), "{case}");
        }
    }
}

/// The coinbase arm after a reorg since the run's cut was read: the row's block was canonical
/// on that cut and is an orphan now. Canonicity is read on a cut read fresh, so the row is not
/// placed.
#[tokio::test]
async fn l_rest_the_coinbase_arm_reads_a_fresh_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b, mut node) = cb_floor(|_| {});
    node.reorg.insert((9, 7_000_100), "c7000100-new".into());
    let nu = node_server(node).await;
    let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
    let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
        .await
        .unwrap();
    let row = acct_row("<coinbase>", 7_000_100, "0.904046");
    let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
    let got = ctx.node_places_at_floor(&req, &[row]).await;
    assert!(
        got.as_ref().is_err_and(|e| e.contains("is not the row's")),
        "{got:?}"
    );
}

/// The coinbase arm is three counted node reads per height (the node's cut, read fresh, the
/// header on its branch, then the payload outputs), against one for a polled row, and it stops
/// at the run's cap: with the budget it needs the row is explained, one read less and it is
/// not.
#[tokio::test]
async fn l_rest_the_coinbase_arm_takes_three_reads_and_stops_at_the_cap() {
    let run = |max: usize, poll: bool| async move {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, node) = if poll { floor_n(1) } else { cb_floor(|_| {}) };
        let nu = node_server(node).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        e2_referee_capped(cfg, dir.path(), &[rec], max).await
    };
    let polled = run(1_000, true).await;
    let cb = run(1_000, false).await;
    assert_eq!(
        (polled.explained, cb.explained),
        (1, 1),
        "{polled:?} {cb:?}"
    );
    // A polled floor row is one read; the coinbase is three.
    assert_eq!(cb.node_reads, polled.node_reads + 2, "{polled:?} {cb:?}");
    let at = run(cb.node_reads, false).await;
    assert_eq!(at.explained, 1, "{at:?}");
    assert_eq!(at.node_reads, cb.node_reads, "{at:?}");
    let under = run(cb.node_reads - 1, false).await;
    assert_eq!(under.explained, 0, "{under:?}");
    assert!(under.node_reads < cb.node_reads, "{under:?}");
}

/// The REST stored form's node polls (`node_confirms`) are reads of the run's
/// budget. With only the chain graph's read allowed, a user row only ours lists is not
/// confirmed; with the budget it is.
#[tokio::test]
async fn f_m9_rest_node_polls_count_in_max_reads() {
    let shared = [
        acct_row("s1", 7_000_103, "2.0"),
        acct_row("s2", 7_000_101, "3.0"),
        acct_row("s3", 7_000_100, "4.0"),
    ];
    let mut a = vec![acct_row("u1", 7_000_105, "1.5")];
    a.extend(shared.iter().cloned());
    let (a, b) = (Value::Array(a), Value::Array(shared.to_vec()));
    let mut reads = Vec::new();
    for (max_reads, explained) in [(200usize, 1usize), (1, 0)] {
        let dir = tempfile::tempdir().unwrap();
        let nu = node_server(rest_node()).await;
        let cfg = rest_cfg(
            &nu,
            "http://127.0.0.1:9",
            "http://127.0.0.1:9",
            dir.path(),
            "chainweb_data",
        );
        let rec = rest_record("account", ACCT_REQ, &a, &b);
        let log = dir.path().join("diffs-m9.jsonl");
        std::fs::write(&log, serde_json::to_string(&rec.bounded()).unwrap() + "\n").unwrap();
        let opts = crate::referee::Opts {
            logs: vec![log],
            max_reads,
            rps: 100,
        };
        let rep = crate::referee::run(cfg, &opts).await.unwrap();
        assert_eq!(rep.explained, explained, "{max_reads}: {rep:?}");
        reads.push(rep.node_reads);
    }
    // The chain graph and u1's `/poll` (one chunk; before the fix only the chain graph).
    assert_eq!(reads[0], 2, "{reads:?}");
}

/// In referee mode the walk reads up to 20,000 rows a side (the oracle is
/// frozen and offline), so #832's 5,001-row side is walked, not capped; live stays at 5,000
/// (above), and the referee's cap still stops a side past 20,000.
#[tokio::test]
async fn h_tc_the_referee_walks_up_to_20000_rows_a_side() {
    let dir = tempfile::tempdir().unwrap();
    let rows = |n: usize| -> Vec<Value> {
        (0..n)
            .map(|i| tc_row(&format!("x{i}"), Some("X100")))
            .collect()
    };
    let ctx = tc_ctx(
        dir.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (rows(5_001), 5_001),
    )
    .await;
    assert_eq!(
        ctx.gql.walk_rows.load(std::sync::atomic::Ordering::Relaxed),
        crate::graphql_window::COUNT_WALK_ROWS
    );
    crate::referee::referee_mode(&ctx, 1_000_000);
    assert_eq!(
        ctx.gql.walk_rows.load(std::sync::atomic::Ordering::Relaxed),
        20_000
    );
    let page_a = tc_page(vec![tc_row("t2", Some("B100"))], 1);
    let page_b = tc_page(vec![tc_row("t2", Some("B100"))], 5_001);
    let (_, note) = tc_live(&ctx, page_a.clone(), page_b).await;
    let note = note.unwrap_or_default();
    assert!(!note.contains("count walk capped"), "{note}");
    // Past 20,000 rows: capped.
    let dir2 = tempfile::tempdir().unwrap();
    let ctx = tc_ctx(
        dir2.path(),
        (vec![tc_row("t2", Some("B100"))], 1),
        (rows(20_001), 20_001),
    )
    .await;
    crate::referee::referee_mode(&ctx, 1_000_000);
    let page_b = tc_page(vec![tc_row("t2", Some("B100"))], 20_001);
    let (_, note) = tc_live(&ctx, page_a, page_b).await;
    let note = note.unwrap_or_default();
    assert!(note.contains("lists more than 20000 rows"), "{note}");
}

/// The count-walk fix: ours refusing pages above `max_first` with a complexity `LIMIT` (as ours
/// does for a document priced past 2,000), else `walk_reply`; every `first` asked is logged.
fn limit_reply(
    rows: Vec<Value>,
    count: u64,
    max_first: u64,
    firsts: Arc<Mutex<Vec<u64>>>,
) -> impl Fn(&Value) -> Value + Clone + Send + Sync {
    let ok = walk_reply("transfers", rows, count);
    move |req: &Value| {
        let first = req["variables"]["first"].as_u64().unwrap_or(100);
        firsts.lock().unwrap().push(first);
        if first > max_first {
            return json!({"data": null, "errors": [{"message":
                format!("query complexity {} exceeds 2000", first * 20 + 6),
                "extensions": {"code": "LIMIT", "limit": "complexity"}}]});
        }
        ok(req)
    }
}

/// The count-walk fix: the count walk of #243's shape when ours refuses `first: 100` on complexity:
/// it halves `first` at the same cursor until a page passes (100, 50, 25), keeps that size,
/// and settles as before. The halving is recorded in the note (sizes, and which
/// side refused); when ours refused a size the oracle's walk answered, the record carries an
/// unexplained `count-walk-ours-refused` diff. A walk refused down to `first: 1` and a walk
/// answered with another error stay unexplained, the note naming the answer's error instead
/// of "no data".
#[tokio::test]
async fn fix3_the_count_walk_halves_first_on_a_complexity_limit() {
    let page_a = tc_page(vec![tc_row("t2", Some("B100"))], 1);
    let page_b = tc_page(vec![tc_row("t2", Some("B100"))], 2);
    let walk_b = vec![tc_row("t2", Some("B100")), tc_row("q", Some("X100"))];
    let refused = crate::graphql_window::COUNT_WALK_OURS_REFUSED_PATH.to_string();
    // (ours' largest page, the oracle's largest page or None for every size, explained)
    for (max_first, oracle_max, explained) in [
        (30u64, Some(30u64), true),
        (30, None, false),
        (0, Some(30), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let firsts = Arc::new(Mutex::new(Vec::new()));
        let nu = node_server(tc_node()).await;
        let au = ours_fn_server(limit_reply(
            vec![tc_row("t2", Some("B100"))],
            1,
            max_first,
            firsts.clone(),
        ))
        .await;
        let bu = match oracle_max {
            Some(m) => {
                ours_fn_server(limit_reply(
                    walk_b.clone(),
                    2,
                    m,
                    Arc::new(Mutex::new(Vec::new())),
                ))
                .await
            }
            None => ours_fn_server(walk_reply("transfers", walk_b.clone(), 2)).await,
        };
        let ops = c3_ops(dir.path());
        let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
            .await
            .unwrap();
        let (d, note) = tc_live(&ctx, page_a.clone(), page_b.clone()).await;
        let un = c3_unexplained(&ctx, &d);
        let note = note.unwrap_or_default();
        let asked = firsts.lock().unwrap().clone();
        if max_first == 0 {
            assert!(
                un.contains(&"/data/transfers/totalCount".to_string()),
                "{un:?}"
            );
            assert_eq!(asked, [100, 50, 25, 12, 6, 3, 1], "{asked:?}");
            assert!(note.contains("first 1"), "{note}");
            assert!(note.contains("query complexity 26 exceeds 2000"), "{note}");
            continue;
        }
        assert_eq!(asked, [100, 50, 25], "{asked:?}");
        assert!(note.contains("\"oursRefused\":[100,50]"), "{note}");
        assert!(d
            .iter()
            .any(|e| e.path == crate::graphql_window::COUNT_WALK_PATH));
        if explained {
            assert!(un.is_empty(), "{un:?} {d:?} {note}");
            assert!(note.contains("\"oracleRefused\":[100,50]"), "{note}");
        } else {
            assert_eq!(un, std::slice::from_ref(&refused), "{d:?} {note}");
            assert!(note.contains("\"oracleAnswered\":100"), "{note}");
        }
    }

    // Another error: no retry, its text in the note.
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(tc_node()).await;
    let calls = Arc::new(Mutex::new(0usize));
    let c2 = calls.clone();
    let au = ours_fn_server(move |_: &Value| {
        *c2.lock().unwrap() += 1;
        json!({"data": null, "errors": [{"message": "request deadline exceeded",
            "extensions": {"code": "TIMEOUT"}}]})
    })
    .await;
    let bu = ours_fn_server(walk_reply("transfers", walk_b, 2)).await;
    let ops = c3_ops(dir.path());
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
        .await
        .unwrap();
    let (d, note) = tc_live(&ctx, page_a, page_b).await;
    assert!(c3_unexplained(&ctx, &d).contains(&"/data/transfers/totalCount".to_string()));
    let note = note.unwrap_or_default();
    assert!(note.contains("request deadline exceeded"), "{note}");
    assert_eq!(*calls.lock().unwrap(), 1);
}

/// The count-walk fix (its settling rule): `transactions(accountName)` over a walkable document.
fn ocs_ops(dir: &std::path::Path) -> std::path::PathBuf {
    let ops = dir.join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    let q = "query QH7($accountName: String, $first: Int, $after: String) { \
             transactions(accountName: $accountName, first: $first, after: $after) { \
             totalCount pageInfo { hasNextPage endCursor } edges { cursor node { id hash \
             cmd { meta { chainId sender } } result { ... on TransactionResult { height \
             block { hash chainId } } } } } } }";
    std::fs::write(ops.join("QH7.graphql"), format!("# kdx: oracle\n{q}\n")).unwrap();
    ops
}

/// A tx row of ours sent by `sender` at height `h` in block `B<h>` (synthetic keys).
fn ocs_row(rk: &str, h: u64, sender: &str) -> Value {
    let id = crate::graphql::base64_std(format!("Transaction:[\"B{h}\",\"{rk}\"]").as_bytes());
    json!({"cursor": "c", "node": {"id": id, "hash": rk,
        "cmd": {"meta": {"chainId": "0", "sender": sender}},
        "result": {"height": h, "block": {"hash": format!("B{h}"), "chainId": 0}}}})
}

/// The node placing each `(rk, h)` in `B<h>` on chain 0, its first TRANSFER (the gas) paid
/// by `payer`, followed by a cross-chain receive to it.
fn ocs_node(rows: &[(String, u64)], payer: &str) -> NodeMock {
    let mut node = NodeMock::default();
    for (rk, h) in rows {
        let ev = json!([
            {"name": "TRANSFER", "module": {"name": "coin"}, "params": [payer, "k:miner", 0.01]},
            {"name": "TRANSFER", "module": {"name": "coin"}, "params": ["", payer, 1.0]}
        ]);
        let (k, v) = h7_poll(rk, &format!("B{h}"), *h, ev);
        node.polls.insert(k, v);
    }
    node
}

/// One count walk of a `transactions(accountName: "k:s")` record: ours lists `ours` and
/// counts `na`; the oracle counts `nb` and lists `oracle`, or (`None`) answers every walk
/// page with an error (its list cannot be walked). `extra` goes into the config. Returns
/// (unexplained, diff, note).
async fn ocs_walk(
    node: NodeMock,
    ours: Vec<Value>,
    na: u64,
    nb: u64,
    extra: &str,
    spent: usize,
    oracle: Option<Vec<Value>>,
) -> (Vec<String>, Vec<DiffEntry>, String) {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node).await;
    let au = ours_fn_server(walk_reply("transactions", ours, na)).await;
    let bu = match oracle {
        Some(rows) => ours_fn_server(walk_reply("transactions", rows, nb)).await,
        None => {
            ours_fn_server(|_: &Value| {
                json!({"data": null, "errors": [{"message": "oracle: cursor paging unavailable"}]})
            })
            .await
        }
    };
    let ops = ocs_ops(dir.path());
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, extra))
        .await
        .unwrap();
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QH7").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let vars = h7_vars(&[("accountName", json!("k:s")), ("first", json!(20))]);
    let mut d = vec![DiffEntry {
        path: "/data/transactions/totalCount".into(),
        kind: DiffKind::Changed,
        a: Some(json!(na)),
        b: Some(json!(nb)),
    }];
    let mut note = None;
    let mut st = Reads::default();
    st.node = spent;
    ctx.gql_count_walk(
        ta,
        tb,
        op,
        &vars,
        &mut d,
        &mut note,
        7_000_000,
        u64::MAX,
        &mut st,
    )
    .await;
    (c3_unexplained(&ctx, &d), d, note.unwrap_or_default())
}

/// The count-walk fix (class ORACLE-COUNT-SHORT): the oracle's totalCount is ours − 1 and
/// its walked list is ours' minus exactly one row. That one row is named in the hit and
/// confirmed on the node alone (one `/poll`): canonical, in its own block, with the account as
/// sender and gas payer (first TRANSFER). An oracle list that cannot be walked, or any
/// condition broken, leaves the count difference unexplained, the note saying why.
#[tokio::test]
async fn fix3_oracle_count_short_is_settled_on_the_node() {
    let keys: Vec<(String, u64)> = (0..120u64)
        .map(|i| (format!("rk{i:03}"), 100 + i))
        .collect();
    let rows = |sender: &str| -> Vec<Value> {
        keys.iter()
            .rev()
            .map(|(rk, h)| ocs_row(rk, *h, sender))
            .collect()
    };
    let without = |rk: &str| -> Vec<Value> {
        keys.iter()
            .rev()
            .filter(|(k, _)| k != rk)
            .map(|(k, h)| ocs_row(k, *h, "k:s"))
            .collect()
    };
    let path = crate::graphql_window::ORACLE_COUNT_SHORT_PATH;
    let total = "/data/transactions/totalCount".to_string();

    // Explained: the oracle lists ours minus rk050 and counts 119; only rk050 is polled.
    let node = ocs_node(&keys, "k:s");
    let calls = node.calls.clone();
    let (un, d, note) = ocs_walk(node, rows("k:s"), 120, 119, "", 0, Some(without("rk050"))).await;
    assert!(un.is_empty(), "{un:?} {d:?} {note}");
    let hit = d.iter().find(|e| e.path == path).expect("the class hit");
    let a = hit.a.as_ref().unwrap();
    assert_eq!(a["walked"], json!(120));
    assert_eq!(a["extra"]["requestKey"], json!("rk050"), "{a}");
    assert_eq!(a["extra"]["row"]["requestKey"], json!("rk050"), "{a}");
    assert_eq!(a["extra"]["nodeHeight"], json!(150), "{a}");
    assert_eq!(hit.b.as_ref().unwrap()["count"], json!(119));
    assert!(d.iter().all(|e| e.path != total));
    let polls = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.starts_with("poll "))
        .cloned()
        .collect::<Vec<_>>();
    // The one-sided row is polled by the walk's own rules, then by this class: one key each.
    assert!(
        !polls.is_empty() && polls.len() <= 2 && polls.iter().all(|p| p == "poll 0 1"),
        "{polls:?}"
    );

    // The oracle's list cannot be walked: unexplained, nothing polled.
    let node = ocs_node(&keys, "k:s");
    let calls = node.calls.clone();
    let (un, _, note) = ocs_walk(node, rows("k:s"), 120, 119, "", 0, None).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("the oracle's list could not be walked"),
        "{note}"
    );
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .all(|c| !c.starts_with("poll ")));

    // The oracle two short: not this class.
    let (un, _, note) = ocs_walk(
        ocs_node(&keys, "k:s"),
        rows("k:s"),
        120,
        118,
        "",
        0,
        Some(without("rk050")),
    )
    .await;
    assert!(un.contains(&total), "{note}");

    // Ours' count is not ours' walked rows.
    let (un, _, note) = ocs_walk(
        ocs_node(&keys, "k:s"),
        rows("k:s")[1..].to_vec(),
        120,
        119,
        "",
        0,
        Some(without("rk050")),
    )
    .await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("ours counts 120 and lists 119 rows"),
        "{note}"
    );

    // A repeated request key.
    let mut dup = rows("k:s");
    dup[1] = dup[0].clone();
    let (un, _, note) = ocs_walk(
        ocs_node(&keys, "k:s"),
        dup,
        120,
        119,
        "",
        0,
        Some(without("rk050")),
    )
    .await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("twice"), "{note}");

    // The extra row is one the node does not hold.
    let mut node = ocs_node(&keys, "k:s");
    node.polls.remove("rk050");
    let (un, _, note) = ocs_walk(node, rows("k:s"), 120, 119, "", 0, Some(without("rk050"))).await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("rk050"), "{note}");

    // The extra row's gas payer on the node (first TRANSFER) is another account.
    let (un, _, note) = ocs_walk(
        ocs_node(&keys, "k:other"),
        rows("k:s"),
        120,
        119,
        "",
        0,
        Some(without("rk050")),
    )
    .await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("account (the sender)"), "{note}");

    // The compare's node read cap leaves it unexplained.
    let (un, _, note) = ocs_walk(
        ocs_node(&keys, "k:s"),
        rows("k:s"),
        120,
        119,
        "",
        crate::graphql_window::NODE_READS,
        Some(without("rk050")),
    )
    .await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("node reads per compare"), "{note}");
}

/// The stock self-transfer count class: a `transfers(accountName, chainId)` document the count
/// walk can page.
fn st_ops(dir: &std::path::Path) -> std::path::PathBuf {
    let ops = dir.join("ops");
    std::fs::create_dir_all(&ops).unwrap();
    let q = "query QH7($accountName: String, $chainId: String, $first: Int, $after: String) { \
             transfers(accountName: $accountName, chainId: $chainId, first: $first, \
             after: $after) { totalCount pageInfo { hasNextPage endCursor } edges { cursor \
             node { requestKey chainId height blockHash orderIndex senderAccount \
             receiverAccount amount } } } }";
    std::fs::write(ops.join("QH7.graphql"), format!("# kdx: oracle\n{q}\n")).unwrap();
    ops
}

/// Transfer row `i` of the synthetic account `k:s` (`from` -> `to`), at height 100 + i.
fn st_row(i: u64, from: &str, to: &str) -> Value {
    let h = 100 + i;
    json!({"cursor": "c", "node": {"requestKey": format!("rk{i:0>41}"), "chainId": "0",
        "height": h, "blockHash": format!("B{h}"), "orderIndex": 0,
        "senderAccount": from, "receiverAccount": to, "amount": "1.0"}})
}

/// 40 rows of `k:s`, rows 5, 17 and 30 self-transfers, the rest alternately sent and received.
/// [`st_rows`] with stock's receiver copy of each self-transfer: 43 rows.
fn twice_self() -> Vec<Value> {
    let mut rows = st_rows();
    rows.extend([5u64, 17, 30].map(|i| st_row(i, "k:s", "k:s")));
    rows
}

fn st_rows() -> Vec<Value> {
    (0..40u64)
        .map(|i| match i {
            5 | 17 | 30 => st_row(i, "k:s", "k:s"),
            i if i % 2 == 0 => st_row(i, "k:s", "k:o"),
            _ => st_row(i, "k:o", "k:s"),
        })
        .collect()
}

/// One count walk of a `transfers(accountName: "k:s", chainId: "0")` record: ours lists `ours`
/// and counts `na`, the oracle lists `oracle` and counts `nb`. `extra_raw` adds a second raw
/// difference; `walk_rows` is the walk's row cap. Returns (unexplained, diff, note).
async fn st_walk(
    ours: Vec<Value>,
    na: u64,
    oracle: Vec<Value>,
    nb: u64,
    extra_raw: bool,
    walk_rows: usize,
) -> (Vec<String>, Vec<DiffEntry>, String) {
    st_walk_served(ours, na, na, oracle, nb, extra_raw, walk_rows).await
}

/// [`st_walk`] where ours' server answers the count `served`, the record holding `na`.
async fn st_walk_served(
    ours: Vec<Value>,
    na: u64,
    served: u64,
    oracle: Vec<Value>,
    nb: u64,
    extra_raw: bool,
    walk_rows: usize,
) -> (Vec<String>, Vec<DiffEntry>, String) {
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(NodeMock::default()).await;
    let au = ours_fn_server(walk_reply("transfers", ours, served)).await;
    let bu = ours_fn_server(walk_reply("transfers", oracle, nb)).await;
    let ops = st_ops(dir.path());
    let ctx = Ctx::new(c3_cfg(&nu, &au, &bu, dir.path(), &ops, ""))
        .await
        .unwrap();
    ctx.gql
        .walk_rows
        .store(walk_rows, std::sync::atomic::Ordering::Relaxed);
    let op = ctx.gql.ops.iter().find(|o| o.stem == "QH7").unwrap();
    let (ta, tb) = (&ctx.targets["a"], &ctx.targets["b"]);
    let vars = h7_vars(&[
        ("accountName", json!("k:s")),
        ("chainId", json!("0")),
        ("first", json!(20)),
    ]);
    let mut d = vec![DiffEntry {
        path: "/data/transfers/totalCount".into(),
        kind: DiffKind::Changed,
        a: Some(json!(na)),
        b: Some(json!(nb)),
    }];
    if extra_raw {
        d.push(DiffEntry {
            path: "/data/transfers/edges/0/node/amount".into(),
            kind: DiffKind::Changed,
            a: Some(json!("1.0")),
            b: Some(json!("2.0")),
        });
    }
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
        u64::MAX,
        &mut st,
    )
    .await;
    (c3_unexplained(&ctx, &d), d, note.unwrap_or_default())
}

/// Stock counts `transfers(accountName)` as sent plus received, so each self-transfer twice.
/// Settled only when ours' whole list is walked, ours' count is its rows, stock's walked rows
/// are ours' rows, and stock's count less ours' is exactly ours' self-transfers. Ours wrong
/// (its count off its list, a row missing, a self-transfer mislabelled), a gap that is
/// negative or not the self-transfer count, a list past the walk budget, or another raw
/// difference stays unexplained.
#[tokio::test]
async fn stock_self_transfer_count_is_settled_only_by_ours_rows_and_the_identity() {
    use crate::graphql_window::{COUNT_WALK_CAPPED_PATH, STOCK_SELF_TRANSFER_COUNT_PATH};
    let total = "/data/transfers/totalCount".to_string();
    let cap = crate::graphql_window::COUNT_WALK_ROWS;

    // Explained: 40 rows, 3 self-transfers, stock 43.
    let (un, d, note) = st_walk(st_rows(), 40, st_rows(), 43, false, cap).await;
    assert!(un.is_empty(), "{un:?} {d:?} {note}");
    let hit = d
        .iter()
        .find(|e| e.path == STOCK_SELF_TRANSFER_COUNT_PATH)
        .expect("the class hit");
    assert_eq!(hit.a.as_ref().unwrap()["selfTransfers"], json!(3));
    assert_eq!(hit.a.as_ref().unwrap()["walked"], json!(40));
    assert_eq!(hit.b.as_ref().unwrap()["count"], json!(43));
    assert!(d.iter().all(|e| e.path != total));

    // Explained too when stock's list repeats its self-transfers (sender and receiver copies).
    let mut twice = st_rows();
    twice.extend([5u64, 17, 30].map(|i| st_row(i, "k:s", "k:s")));
    let (un, _, note) = st_walk(st_rows(), 40, twice.clone(), 43, false, cap).await;
    assert!(un.is_empty(), "{un:?} {note}");

    // Ours' count one off its own list (beyond the self-transfers): refused, by the identity
    // when stock's count is right, and by ours' own rows when the gap still matches.
    let (un, _, note) = st_walk(st_rows(), 39, st_rows(), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    let (un, _, note) = st_walk(st_rows(), 41, st_rows(), 44, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled: ours counts 41 and lists 40 rows"),
        "{note}"
    );

    // Ours misses a row (count and list agree) that stock lists: refused.
    let mut short = st_rows();
    short.remove(8);
    let (un, _, note) = st_walk(short.clone(), 39, st_rows(), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    assert!(
        note.contains("the oracle lists a row ours does not"),
        "{note}"
    );
    // ... and with stock missing it too, the identity alone refuses (gap 4, 3 self).
    let (un, _, note) = st_walk(short.clone(), 39, short, 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    assert!(
        note.contains("stock's count less ours is 4, ours lists 3 self-transfers"),
        "{note}"
    );

    // Ours mislabels a self-transfer (receiver wrong): 2 self-transfers against a gap of 3.
    let mut wrong = st_rows();
    wrong[17] = st_row(17, "k:s", "k:o");
    let (un, _, note) = st_walk(wrong, 40, st_rows(), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    assert!(note.contains("ours lists 2 self-transfers"), "{note}");

    // A row naming the account on neither side: refused.
    let mut foreign = st_rows();
    foreign[3] = st_row(3, "k:o", "k:x");
    let (un, _, note) = st_walk(foreign, 40, st_rows(), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    assert!(note.contains("names the account on neither side"), "{note}");

    // The gap is not the self-transfer count.
    let (un, _, note) = st_walk(st_rows(), 40, st_rows(), 44, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("stock self-transfer count not settled"),
        "{note}"
    );
    assert!(note.contains("stock's count less ours is 4"), "{note}");

    // A negative gap (stock below ours) is never this class.
    let (un, d, note) = st_walk(st_rows(), 40, st_rows(), 38, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(!note.contains("self-transfer"), "{note}");
    assert!(d.iter().all(|e| e.path != STOCK_SELF_TRANSFER_COUNT_PATH));

    // Ours' list past the walk budget: capped, unexplained.
    let (un, d, note) = st_walk(st_rows(), 40, st_rows(), 43, false, 30).await;
    assert!(un.contains(&total), "{note}");
    assert!(d.iter().any(|e| e.path == COUNT_WALK_CAPPED_PATH), "{d:?}");
    assert!(d.iter().all(|e| e.path != STOCK_SELF_TRANSFER_COUNT_PATH));

    // Another raw difference beside the count: the walk is not applied.
    let (un, d, _) = st_walk(st_rows(), 40, st_rows(), 43, true, cap).await;
    assert!(un.contains(&total), "{un:?}");
    assert!(d.iter().all(|e| e.path != STOCK_SELF_TRANSFER_COUNT_PATH));
}

/// L1: rows without their transfer index share their transaction's key, so a self-transfer
/// and its gas transfer look like one row. Two faults of ours then compensate: ours drops the
/// gas transfer (k:s to the miner, the self-transfer's request key) and labels a plain row a
/// self-transfer. Counts, sets and the gap all match; only the index rule refuses. And a stock
/// key repeated past a self-transfer's two copies is refused even with indexes.
#[tokio::test]
async fn stock_self_transfer_count_needs_indexed_rows_and_at_most_two_copies() {
    use crate::graphql_window::STOCK_SELF_TRANSFER_COUNT_PATH;
    let total = "/data/transfers/totalCount".to_string();
    let cap = crate::graphql_window::COUNT_WALK_ROWS;
    let unindexed = |rows: Vec<Value>| -> Vec<Value> {
        rows.into_iter()
            .map(|mut r| {
                r["node"].as_object_mut().unwrap().remove("orderIndex");
                r
            })
            .collect()
    };
    // Stock: the 40 rows, the gas transfer of self-transfer 5, and each self-transfer's
    // receiver copy: 44.
    let mut stock = st_rows();
    stock.push(st_row(5, "k:s", "k:miner"));
    stock.extend([5u64, 17, 30].map(|i| st_row(i, "k:s", "k:s")));
    // Ours: no gas row, and row 8 (k:s to k:o) labelled a self-transfer: 40 rows, 4 "self".
    let mut ours = st_rows();
    ours[8] = st_row(8, "k:s", "k:s");
    let (un, d, note) = st_walk(unindexed(ours), 40, unindexed(stock), 44, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(d.iter().all(|e| e.path != STOCK_SELF_TRANSFER_COUNT_PATH));
    assert!(note.contains("selects no transfer index"), "{note}");

    // Unindexed but otherwise right: still refused (the identity is not decidable).
    let mut stock = st_rows();
    stock.extend([5u64, 17, 30].map(|i| st_row(i, "k:s", "k:s")));
    let (un, _, note) = st_walk(unindexed(st_rows()), 40, unindexed(stock), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("selects no transfer index"), "{note}");

    // I1, a swap: ours lists a phantom row (99) in place of row 8, its count still 40.
    // Only the subset check refuses it (the sets have the same size and the gap matches).
    let mut swap = st_rows();
    swap[8] = st_row(99, "k:s", "k:o");
    let (un, _, note) = st_walk(swap, 40, twice_self(), 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(
        note.contains("the oracle lists a row ours does not"),
        "{note}"
    );

    // Indexed, stock lists self-transfer 5 three times (count 43, gap 3): refused.
    let mut thrice = st_rows();
    thrice.extend([5u64, 5].map(|i| st_row(i, "k:s", "k:s")));
    let (un, _, note) = st_walk(st_rows(), 40, thrice, 43, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(note.contains("self-transfer more than twice"), "{note}");
}

/// L3: live, the walk runs after the record. Ours undercounts by one; between the record and
/// the walk a reorg removed two plain rows and added a self-transfer, so the walked list (40
/// rows, 4 self-transfers) matches the record's count (40) and the gap (44 - 40). Ours' count,
/// read again after the walk, is still one short (39): refused.
#[tokio::test]
async fn stock_self_transfer_count_rereads_ours_count_after_a_live_walk() {
    use crate::graphql_window::STOCK_SELF_TRANSFER_COUNT_PATH;
    let total = "/data/transfers/totalCount".to_string();
    let cap = crate::graphql_window::COUNT_WALK_ROWS;
    // After the reorg: 40 rows, 4 self-transfers (8 now one too); stock walks the same.
    let mut after = st_rows();
    after[8] = st_row(8, "k:s", "k:s");
    let mut stock = after.clone();
    stock.extend([5u64, 8, 17, 30].map(|i| st_row(i, "k:s", "k:s")));
    // The record: ours 40, stock 44 (gap 4 = the 4 self-transfers walked).
    // Ours' server now answers 39: its count is still one short of its list.
    let (un, d, note) = st_walk_served(after.clone(), 40, 39, stock.clone(), 44, false, cap).await;
    assert!(un.contains(&total), "{note}");
    assert!(d.iter().all(|e| e.path != STOCK_SELF_TRANSFER_COUNT_PATH));
    assert!(
        note.contains("ours' count re-read after the walk is 39, not 40"),
        "{note}"
    );
    // The same with ours' count right on the re-read: explained.
    let (un, _, note) = st_walk_served(after, 40, 40, stock, 44, false, cap).await;
    assert!(un.is_empty(), "{un:?} {note}");
}

/// The coinbase part of `e2b_rest_rules_combine_row_by_row` (explained as given) with one
/// field of ours' coinbase row wrong: the node's block, payee and amount still hold, but the
/// row's `blockTime`, `idx`, cross-chain side or an extra field are not the node's, so the
/// record is a diff. RED (allowlisted) with `node_pays_coinbase`'s field checks reverted.
#[tokio::test]
async fn coinbase_only_ours_lists_is_proven_field_by_field() {
    let mut bad = Vec::new();
    let cases: [(&str, &str, Value); 4] = [
        (
            "blockTime",
            "blockTime",
            json!("2026-12-03T09:00:01.123456Z"),
        ),
        ("idx", "idx", json!(1)),
        ("cross-chain", "crossChainId", json!(3)),
        ("extra field", "memo", json!("x")),
    ];
    for (case, k, v) in cases {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, b) = acct_pair(7_000_099);
        a[1][k] = v;
        let nu = node_server(rest_node()).await;
        let (au, bu) = (reads_server(vec![a]).await, reads_server(vec![b]).await);
        let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
            .await
            .unwrap();
        let req = Request::new(ACCT_REQ.into(), Origin::Seed, None);
        let o = ctx
            .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
            .await;
        if o.class != "diff" {
            bad.push(format!(
                "{case}: want diff, got {} {:?}",
                o.class, o.allowlist_ids
            ));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}
