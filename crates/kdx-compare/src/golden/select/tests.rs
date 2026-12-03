use super::*;

const B: Bound = Bound {
    height: 4000,
    confirmations: 1000,
};
const RK: &str = "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I";

fn rest(p: &str) -> Result<Pinned, String> {
    classify(&Req::rest(p), B)
}

fn gql(q: &str, v: Value) -> Result<Pinned, String> {
    classify(&Req::gql(q, v), B)
}

fn path_of(p: &Pinned) -> &str {
    match &p.req {
        Req::Rest { path } => path,
        _ => panic!("not REST"),
    }
}

fn cwd_token(text: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD_NO_PAD.encode(text)
}

#[test]
fn rest_pinned_by_key_and_hash() {
    let p = rest(&format!("/txs/tx?requestkey={RK}")).unwrap();
    assert_eq!(p.family, "rest-tx");
    assert_eq!(p.pins, ["requestkey"]);
    assert!(!p.rewritten);
    assert_eq!(
        rest(&format!("/txs/txs?requestkey={RK}")).unwrap().pins,
        ["requestkey"]
    );
    assert_eq!(
        rest("/txs/events?blockhash=abc&limit=5").unwrap().pins,
        ["blockhash"]
    );
    assert_eq!(
        rest(&format!("/txs/events?requestkey={RK}")).unwrap().pins,
        ["requestkey"]
    );
}

#[test]
fn rest_tip_relative_routes_are_left_out() {
    for p in [
        "/txs/recent",
        "/stats",
        "/coins",
        "/v1/txs/k:abc/coin/50",
        "/api/v1/accounts/k:abc/balances",
        "/richlist.csv",
    ] {
        let e = rest(p).unwrap_err();
        assert!(e.contains("tip-relative"), "{p}: {e}");
    }
    assert!(rest("/txs/search?pactid=abc")
        .unwrap_err()
        .contains("pactid"));
    assert!(rest("/txs/account/x?maxheight=4001")
        .unwrap_err()
        .contains("above the bound"));
}

#[test]
fn rest_unbounded_lists_get_the_bound() {
    let p = rest("/txs/account/fluxteam?limit=200000").unwrap();
    assert!(p.rewritten);
    assert_eq!(
        path_of(&p),
        "/txs/account/fluxteam?limit=200000&maxheight=4000"
    );
    assert_eq!(p.pins, ["maxheight+"]);
    let p = rest("/txs/account/fluxteam").unwrap();
    assert_eq!(path_of(&p), "/txs/account/fluxteam?maxheight=4000");
    let p = rest("/txs/events?modulename=coin&name=TRANSFER").unwrap();
    assert_eq!(p.family, "rest-events");
    assert!(p.rewritten);
    let p = rest("/txs/search?search=coin.transfer").unwrap();
    assert_eq!(p.family, "rest-search");
    assert!(path_of(&p).ends_with("&maxheight=4000"));
    // Already bounded: kept as is.
    let p = rest("/txs/account/fluxteam?minheight=10&maxheight=4000").unwrap();
    assert!(!p.rewritten);
    assert_eq!(p.pins, ["maxheight"]);
}

#[test]
fn rest_error_shapes_are_kept() {
    for p in [
        "/txs/tx",
        "/txs/tx?requestkey=",
        "/txs/search",
        "/txs/search?search=a&pactid=b",
        "/txs/account/x?maxheight=abc",
    ] {
        assert_eq!(rest(p).unwrap().pins, ["error-shape"], "{p}");
    }
}

#[test]
fn rest_cwd_next_token_bounds_the_page() {
    let old = cwd_token("((3999,\"fee+o8EOlJa-OG7Gi397CVr8fwcLMBXpuA0b42CB8wVnUmo\",1),0)");
    assert_eq!(cwd_next_height(&old), Some(3999));
    let p = rest(&format!("/txs/account/antpoolkda?next={old}")).unwrap();
    assert_eq!(p.pins, ["next"]);
    assert!(!p.rewritten);
    // A `+` that arrived as a space still decodes.
    assert_eq!(cwd_next_height(&old.replace('+', " ")), Some(3999));
    let new = cwd_token("((4001,\"x\",1),0)");
    let p = rest(&format!("/txs/account/antpoolkda?next={new}")).unwrap();
    assert!(p.rewritten, "a position above the bound gets the bound");
    assert_eq!(cwd_next_height("not-a-token"), None);
    assert_eq!(cwd_next_height(&cwd_token("((,x),0)")), None);
}

#[test]
fn rest_shape_is_route_and_parameter_names() {
    let a = rest("/txs/account/a?limit=5&maxheight=10").unwrap();
    let b = rest("/txs/account/b?maxheight=20&limit=7").unwrap();
    assert_eq!(a.shape, b.shape);
    assert_eq!(a.shape, "rest-account?limit,maxheight");
}

#[test]
fn gql_pinned_roots() {
    let p = gql(
        "query Q($rk: String!) { transaction(requestKey: $rk) { hash result { ... on TransactionResult { height } } } }",
        json!({ "rk": RK }),
    )
    .unwrap();
    assert_eq!(p.family, "gql-transaction");
    assert_eq!(p.pins, ["requestKey"]);
    assert!(p.shape.starts_with("gql-transaction|"));
    let p = gql("{ block(hash: \"abc\") { hash height } }", json!({})).unwrap();
    assert_eq!(p.pins, ["hash"]);
    let p = gql(
        "{ transfers(blockHash: \"abc\") { edges { node { amount } } } }",
        json!({}),
    )
    .unwrap();
    assert_eq!(p.pins, ["blockHash"]);
    let p = gql(
        "{ events(qualifiedEventName: \"coin.TRANSFER\", maxHeight: 3000) { totalCount } }",
        json!({}),
    )
    .unwrap();
    assert_eq!(p.pins, ["maxHeight"]);
    let p = gql(
        "query($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, endHeight: $e) { edges { node { hash } } } }",
        json!({ "s": 10, "e": 20 }),
    )
    .unwrap();
    assert_eq!(p.pins, ["endHeight"]);
}

#[test]
fn gql_tip_and_state_roots_are_left_out() {
    for q in [
        "{ lastBlockHeight }",
        "{ networkInfo { networkHost } }",
        "{ blocksFromDepth(minimumDepth: 5) { edges { node { hash } } } }",
        "{ completedBlockHeights { edges { node { hash } } } }",
        "{ fungibleAccount(accountName: \"a\") { totalBalance } }",
        "{ transactionsByPublicKey(publicKey: \"k\") { totalCount } }",
        "{ transfers(accountName: \"a\") { totalCount } }",
        "{ node(id: \"x\") { id } }",
        "{ transaction(requestKey: \"x\") { hash } lastBlockHeight }",
    ] {
        assert!(gql(q, json!({})).is_err(), "{q}");
    }
    assert_eq!(
        gql("mutation { x }", json!({})).unwrap_err(),
        "gql: not a query"
    );
    assert!(gql("{ not valid", json!({})).is_err());
}

#[test]
fn gql_fields_read_now_are_left_out_anywhere() {
    let e = gql(
        "{ block(hash: \"h\") { minerAccount { accountName balance } } }",
        json!({}),
    )
    .unwrap_err();
    assert!(e.contains("balance"), "{e}");
    let e = gql(
        "{ block(hash: \"h\") { minerAccount { guard { keys } } } }",
        json!({}),
    )
    .unwrap_err();
    assert!(e.contains("minerAccount.guard"), "{e}");
    // Through a fragment.
    let e = gql(
        "query { block(hash: \"h\") { ...B } } fragment B on Block { minerAccount { ...A } } fragment A on FungibleChainAccount { balance }",
        json!({}),
    )
    .unwrap_err();
    assert!(e.contains("balance"), "{e}");
    // The miner's name is final.
    assert!(gql(
        "{ block(hash: \"h\") { minerAccount { accountName chainId } } }",
        json!({})
    )
    .is_ok());
    let p = gql(
        "{ transfers(requestKey: \"r\") { edges { node { crossChainTransfer { amount } } } } }",
        json!({}),
    )
    .unwrap();
    assert_eq!(p.caveats, ["crossChainTransfer"]);
}

#[test]
fn gql_unbounded_lists_get_the_bound() {
    // No argument: inserted into the argument list.
    let q = "query A($a: String) {\n  transactions(accountName: $a, first: 5) { totalCount edges { node { hash } } }\n}";
    let p = gql(q, json!({ "a": "k:abc" })).unwrap();
    assert!(p.rewritten);
    assert_eq!(p.pins, ["maxHeight+"]);
    let Req::Gql { query, .. } = &p.req else {
        panic!()
    };
    assert!(
        query.contains("transactions(maxHeight: 4000, accountName: $a"),
        "{query}"
    );
    // An aliased root and a field with no argument list.
    let p = gql(
        "{ t: events (qualifiedEventName: \"coin.TRANSFER\") { totalCount } }",
        json!({}),
    )
    .unwrap();
    let Req::Gql { query, .. } = &p.req else {
        panic!()
    };
    assert!(
        query.contains("events (maxHeight: 4000, qualifiedEventName"),
        "{query}"
    );
    // A variable left unset: set in the variables, the document unchanged.
    let q = "query($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, endHeight: $e) { edges { node { hash } } } }";
    let p = gql(q, json!({ "s": 10 })).unwrap();
    let Req::Gql {
        query, variables, ..
    } = &p.req
    else {
        panic!()
    };
    assert_eq!(query, q);
    assert_eq!(variables["e"], json!(4000));
    assert_eq!(p.pins, ["endHeight+"]);
    // Above the bound, or a depth filter deeper than the confirmations: left out.
    assert!(gql(
        "{ transactions(accountName: \"a\", maxHeight: 4001) { totalCount } }",
        json!({})
    )
    .is_err());
    assert!(gql(
        "{ transaction(requestKey: \"r\", minimumDepth: 2000) { hash } }",
        json!({})
    )
    .unwrap_err()
    .contains("minimumDepth"));
    assert!(gql(
        "{ transaction(requestKey: \"r\", minimumDepth: 10) { hash } }",
        json!({})
    )
    .is_ok());
}

#[test]
fn gql_cursor_is_a_caveat() {
    let p = gql(
        "{ transactions(blockHash: \"h\", after: \"abc\") { edges { node { hash } } } }",
        json!({}),
    )
    .unwrap();
    assert_eq!(p.caveats, ["cursor"]);
}

#[test]
fn gql_operation_name_selects() {
    let q = "query A { lastBlockHeight } query B { block(hash: \"h\") { hash } }";
    let mut r = Req::gql(q, json!({}));
    if let Req::Gql { operation_name, .. } = &mut r {
        *operation_name = Some("B".into());
    }
    assert!(classify(&r, B).is_ok());
    if let Req::Gql { operation_name, .. } = &mut r {
        *operation_name = Some("A".into());
    }
    assert!(classify(&r, B).is_err());
    assert!(gql(q, json!({})).is_err(), "several operations, none named");
}

#[test]
fn dedup_key_ignores_parameter_order_and_whitespace() {
    assert_eq!(
        Req::rest("/txs/account/a?limit=5&maxheight=10").id(),
        Req::rest("/txs/account/a?maxheight=10&limit=5").id()
    );
    assert_ne!(
        Req::rest("/txs/account/a?limit=5").id(),
        Req::rest("/txs/account/a?limit=6").id()
    );
    assert_eq!(
        Req::gql(
            "{ block(hash: $h) {\n  hash } }",
            json!({"h": "x", "a": {"z": 1, "b": 2}})
        )
        .id(),
        Req::gql(
            "{ block(hash: $h) { hash } }",
            json!({"a": {"b": 2, "z": 1}, "h": "x"})
        )
        .id()
    );
    assert_eq!(Req::rest("/x").id().len(), 16);
}

#[test]
fn filter_merges_duplicates_and_counts_reasons() {
    let c = |p: &str, n| Candidate {
        req: Req::rest(p),
        source: "log",
        count: n,
        last_seen_ms: Some(n * 10),
    };
    let mut st = FilterStats::default();
    let items = filter(
        vec![
            c("/txs/account/a?limit=5", 2),
            // The same after the rewrite.
            c("/txs/account/a?limit=5&maxheight=4000", 3),
            c("/txs/recent", 1),
            c("/txs/recent?limit=5", 1),
            c(&format!("/txs/tx?requestkey={RK}"), 1),
        ],
        B,
        &mut st,
    );
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].count, 5);
    // The newest time of the merged requests.
    assert_eq!(items[0].last_seen_ms, Some(30));
    assert!(items[0].original.is_some());
    assert_eq!(st.candidates, 5);
    assert_eq!(st.pinned, 3);
    assert_eq!(st.rewritten, 1);
    assert_eq!(st.duplicates, 1);
    assert_eq!(st.excluded["rest-recent: tip-relative route"], 2);
    assert_eq!(
        st.excluded_examples["rest-recent: tip-relative route"].len(),
        2
    );
}

fn item(family: &str, shape: &str, n: usize) -> Item {
    Item {
        id: format!("{shape}-{n:04}"),
        family: family.into(),
        shape: shape.into(),
        source: "log".into(),
        count: 1,
        last_seen_ms: None,
        request: Req::rest("/x"),
        original: None,
        pins: vec![],
        caveats: vec![],
    }
}

#[test]
fn stratify_keeps_rare_shapes_and_shares_families() {
    let mut items = Vec::new();
    for i in 0..1000 {
        items.push(item("rest-tx", "common", i));
    }
    items.push(item("rest-tx", "rare", 0));
    for i in 0..10 {
        items.push(item("gql-block", "g", i));
    }
    let out = stratify(items.clone(), 20, 1000);
    assert_eq!(out.len(), 20);
    assert!(out.iter().any(|i| i.shape == "rare"), "rare shape kept");
    // Families alternate while both have items.
    let gql = out.iter().filter(|i| i.family == "gql-block").count();
    assert_eq!(gql, 10);
    // The first round holds every family, and each family's turns rotate over its shapes.
    assert_ne!(out[0].family, out[1].family);
    // Per-shape cap.
    let out = stratify(items.clone(), 10_000, 5);
    assert_eq!(out.iter().filter(|i| i.shape == "common").count(), 5);
    assert_eq!(out.len(), 5 + 1 + 5);
    // Stable: the same input gives the same pick.
    let a: Vec<String> = stratify(items.clone(), 50, 100)
        .into_iter()
        .map(|i| i.id)
        .collect();
    let b: Vec<String> = stratify(items, 50, 100).into_iter().map(|i| i.id).collect();
    assert_eq!(a, b);
}

#[test]
fn log_lines_are_read_as_the_hourly_check_reads_them() {
    let r = log_line_request(r#"{"t":1,"listener":"compat","method":"GET","uri":"/txs/tx?requestkey=x","route":"/txs/tx","status":200}"#).unwrap();
    assert_eq!(r, Req::rest("/txs/tx?requestkey=x"));
    assert_eq!(
        log_line_request(r#"{"t":1,"listener":"compat","method":"GET","uri":"/x","local":true}"#),
        Err("local")
    );
    assert_eq!(
        log_line_request(r#"{"t":1,"listener":"compat","method":"GET","uri":"/x","uri_cut":true}"#),
        Err("uri-cut")
    );
    assert_eq!(
        log_line_request(r#"{"t":1,"listener":"compat","method":"POST","uri":"/x"}"#),
        Err("compat-method")
    );
    let r = log_line_request(r#"{"t":1,"listener":"graphql","method":"POST","uri":"/graphql","gql":{"operationName":"Q","query":"query Q { lastBlockHeight }","variables":{"a":1}}}"#).unwrap();
    let Req::Gql {
        query,
        variables,
        operation_name,
    } = r
    else {
        panic!()
    };
    assert_eq!(query, "query Q { lastBlockHeight }");
    assert_eq!(variables["a"], json!(1));
    assert_eq!(operation_name.as_deref(), Some("Q"));
    assert_eq!(
        log_line_request(r#"{"listener":"graphql","method":"POST","gql":[{"query":"{a}"}]}"#),
        Err("gql-batch")
    );
    assert_eq!(
        log_line_request(r#"{"listener":"graphql","method":"POST","gql_cut":true}"#),
        Err("gql-body-cut")
    );
    let r = log_line_request(r#"{"listener":"graphql","method":"GET","uri":"/graphql?query=%7B%20block(hash%3A%20%22h%22)%20%7B%20hash%20%7D%20%7D&variables=%7B%22x%22%3A2%7D"}"#).unwrap();
    assert_eq!(
        r,
        Req::gql("{ block(hash: \"h\") { hash } }", json!({"x": 2}))
    );
    assert_eq!(log_line_request("not json"), Err("bad-line"));
}

#[test]
fn logs_with_rotations_and_corpus_files_are_read() {
    let d = tempfile::tempdir().unwrap();
    let log = d.path().join("requests.jsonl");
    let line =
        |u: &str| format!(r#"{{"t":1,"listener":"compat","method":"GET","uri":"{u}"}}"#) + "\n";
    std::fs::write(&log, line("/a") + &line("/b")).unwrap();
    std::fs::write(d.path().join("requests.jsonl.1"), line("/c")).unwrap();
    std::fs::write(d.path().join("requests.jsonl.2"), "garbage\n").unwrap();
    assert_eq!(log_files(&log).len(), 3);
    let mut skips = Skips::new();
    let (c, lines) = read_logs(&[log], &mut skips).unwrap();
    assert_eq!(lines, 3);
    let paths: Vec<_> = c.iter().map(|c| c.req.clone()).collect();
    assert_eq!(paths, [Req::rest("/c"), Req::rest("/a"), Req::rest("/b")]);
    assert_eq!(skips["log: bad-line"], 1);

    let tsv = d.path().join("corpus.tsv");
    std::fs::write(
        &tsv,
        "# comment\n12\tGET\t/txs/recent\n3\tGET\t/txs/tx?requestkey=x\nbad\n{\"path\":\"/stats\"}\n{\"query\":\"{ lastBlockHeight }\"}\n",
    )
    .unwrap();
    let mut skips = Skips::new();
    let c = read_corpus(&tsv, &mut skips).unwrap();
    assert_eq!(c.len(), 4);
    assert_eq!(c[0].count, 12);
    assert!(c[3].req.is_gql());
    assert_eq!(skips["corpus: bad-line"], 1);
}

#[test]
fn every_builtin_edge_passes_the_filter_unchanged() {
    for c in edges(B.height) {
        let p = classify(&c.req, B).unwrap_or_else(|e| panic!("{:?}: {e}", c.req));
        assert!(!p.rewritten, "{:?}", c.req);
    }
}

#[test]
fn seeds_file_gives_pinned_requests() {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/seeds/mainnet01.toml");
    let c = read_seeds(&path).unwrap();
    assert!(c.len() > 10);
    let b = Bound {
        height: 7_000_000,
        confirmations: 1000,
    };
    for x in &c {
        classify(&x.req, b).unwrap_or_else(|e| panic!("{:?}: {e}", x.req));
    }
    assert!(c.iter().any(|x| x.req.is_gql()));
}

#[test]
fn rewritten_account_lists_without_minheight_carry_the_cwd_caveat() {
    // chainweb-data's account list without `minheight` is a moving window (docs/api.md).
    let p = rest("/txs/account/a?limit=5").unwrap();
    assert!(p.rewritten);
    assert_eq!(p.caveats, ["cwd-no-minheight"]);
    let p = rest("/txs/account/a?minheight=10&limit=5").unwrap();
    assert!(p.rewritten);
    assert!(p.caveats.is_empty(), "{:?}", p.caveats);
    // Events and search lists are not account lists.
    assert!(rest("/txs/events?modulename=coin&name=TRANSFER")
        .unwrap()
        .caveats
        .is_empty());
    // A pinned one (maxheight given) is not rewritten and is not moving.
    assert!(rest("/txs/account/a?maxheight=100")
        .unwrap()
        .caveats
        .is_empty());
}

#[test]
fn an_empty_maxheight_is_replaced_not_repeated() {
    let p = rest("/txs/account/a?maxheight=&limit=5").unwrap();
    assert_eq!(
        path_of(&p),
        format!("/txs/account/a?limit=5&maxheight={}", B.height)
    );
    let p = rest("/txs/account/a?maxheight").unwrap();
    assert_eq!(
        path_of(&p),
        format!("/txs/account/a?maxheight={}", B.height)
    );
}

#[test]
fn many_duplicate_log_lines_stay_as_many_candidates_as_unique_requests() {
    let d = tempfile::tempdir().unwrap();
    let log = d.path().join("requests.jsonl");
    let line = |t: u64, u: &str| {
        format!(r#"{{"t":{t},"listener":"compat","method":"GET","uri":"{u}"}}"#) + "\n"
    };
    let mut text = String::new();
    for i in 0..30_000u64 {
        // Three requests, two spellings of one (parameters in another order).
        text += &line(i, "/txs/account/a?limit=5&offset=1");
        text += &line(i + 1, "/txs/account/a?offset=1&limit=5");
        text += &line(i + 2, &format!("/txs/tx?requestkey={RK}"));
        text += &line(1_000_000 - i, "/txs/events?requestkey=x");
    }
    std::fs::write(&log, text).unwrap();
    let mut skips = Skips::new();
    let (c, lines) = read_logs(&[log], &mut skips).unwrap();
    assert_eq!(lines, 120_000);
    // Unique after normalisation: held while reading, not after.
    assert_eq!(c.len(), 3);
    assert_eq!(c.iter().map(|x| x.count).sum::<u64>(), 120_000);
    assert_eq!(c[0].count, 60_000);
    // The newest `t` of each merged request.
    assert_eq!(c[0].last_seen_ms, Some(30_000));
    assert_eq!(c[2].last_seen_ms, Some(1_000_000));
}
