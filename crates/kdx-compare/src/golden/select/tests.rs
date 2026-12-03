use super::*;

const B: Bound = Bound {
    height: 4000,
    confirmations: 1000,
    window: 20,
    edge_window: 1,
};
const RK: &str = "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I";
const BH: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn rest(p: &str) -> Result<Pinned, String> {
    classify(&Req::rest(p), B)
}

fn gql(q: &str, v: Value) -> Result<Pinned, String> {
    classify(&Req::gql(q, v), B)
}

#[test]
fn rest_allowlist_is_one_request_key_on_tx_and_txs() {
    let p = rest(&format!("/txs/tx?requestkey={RK}")).unwrap();
    assert_eq!(p.family, "rest-tx");
    assert_eq!(p.pins, ["requestkey"]);
    assert!(!p.rewritten);
    assert_eq!(p.shape, "rest-tx?requestkey");
    let p = rest(&format!("/txs/txs?requestkey={RK}")).unwrap();
    assert_eq!(p.family, "rest-txs");
    // A well-formed key stock has no row for is fine (an index miss).
    assert!(rest(&format!("/txs/tx?requestkey={BH}")).is_ok());
    // Every other route is left out, with its reason.
    for p in [
        "/txs/recent",
        "/txs/account/a?minheight=3990&maxheight=4000",
        "/txs/events?requestkey=x",
        "/txs/search?search=coin&minheight=3990&maxheight=4000",
        "/stats",
        "/txs/tx/",
    ] {
        let e = rest(p).unwrap_err();
        assert!(e.contains(NOT_ALLOWED), "{p}: {e}");
    }
    assert_eq!(
        rest(&format!("/txs/tx?requestkey={RK}&limit=1")).unwrap_err(),
        "rest-tx: needs one requestkey parameter and nothing else"
    );
    assert_eq!(
        rest("/txs/tx?requestkey=abc").unwrap_err(),
        "rest-tx: requestkey not a well-formed request key"
    );
}

#[test]
fn well_formed_keys_are_43_base64url_characters() {
    assert!(well_formed_key(RK));
    assert!(well_formed_key(BH));
    assert!(well_formed_key(
        "-_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    ));
    assert!(!well_formed_key(""));
    assert!(!well_formed_key(&RK[..42]));
    assert!(!well_formed_key(&format!("{RK}=")));
    assert!(!well_formed_key(
        "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9+"
    ));
    assert!(!well_formed_key(
        "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV%9"
    ));
}

#[test]
fn gql_allowlisted_roots_are_kept_as_written() {
    let q = "query T($k: String!) { transaction(requestKey: $k) { hash cmd { meta { chainId creationTime sender } payload { ... on ExecutionPayload { code } } } result { ... on TransactionResult { height badResult goodResult gas logs block { hash height chainId parent { hash } } } } sigs { sig } } }";
    let p = gql(q, json!({"k": RK})).unwrap();
    assert_eq!(p.family, "gql-transaction");
    assert_eq!(p.pins, ["requestKey"]);
    assert!(!p.rewritten);
    assert_eq!(p.req, Req::gql(q, json!({"k": RK})));
    // Inline key, an alias, a named fragment and a default value.
    let p = gql(
        &format!("{{ t: transaction(requestKey: \"{RK}\") {{ ...F }} }} fragment F on Transaction {{ hash }}"),
        json!({}),
    )
    .unwrap();
    assert_eq!(p.family, "gql-transaction");
    assert!(gql(
        &format!("query Q($k: String = \"{RK}\") {{ transaction(requestKey: $k) {{ hash }} }}"),
        json!({})
    )
    .is_ok());
    let p = gql(
        "query B($h: String!) { block(hash: $h) { hash height chainId creationTime payloadHash __typename } }",
        json!({"h": BH}),
    )
    .unwrap();
    assert_eq!(p.family, "gql-block");
    assert_eq!(p.pins, ["hash"]);
}

#[test]
fn gql_blocks_from_height_needs_a_short_explicit_range() {
    let q = |a: &str| {
        format!("{{ blocksFromHeight({a}) {{ edges {{ cursor node {{ hash height }} }} pageInfo {{ hasNextPage }} }} }}")
    };
    let p = gql(
        &q("startHeight: 3981, endHeight: 4000, chainIds: [\"0\", \"19\"]"),
        json!({}),
    )
    .unwrap();
    assert_eq!(p.family, "gql-blocksFromHeight");
    assert_eq!(p.pins, ["startHeight", "endHeight"]);
    assert!(gql(
        &q("startHeight: 1, endHeight: 1, chainIds: [\"0\"], first: 100"),
        json!({})
    )
    .is_ok());
    let p = gql(
        "query G($s: Int!, $e: Int, $c: [String!]) { blocksFromHeight(startHeight: $s, endHeight: $e, chainIds: $c) { edges { node { hash } } } }",
        json!({"s": 3990, "e": 3990, "c": ["3"]}),
    );
    assert!(p.is_ok(), "{p:?}");
    for (a, why) in [
        (
            "startHeight: 3980, endHeight: 4000, chainIds: [\"0\"]",
            "more than 20 heights",
        ),
        (
            "startHeight: 4000, endHeight: 4001, chainIds: [\"0\"]",
            "endHeight above the bound",
        ),
        (
            "startHeight: 3990, endHeight: 3989, chainIds: [\"0\"]",
            "endHeight below startHeight",
        ),
        (
            "startHeight: 0, endHeight: 3, chainIds: [\"0\"]",
            "startHeight missing, zero or not a height",
        ),
        (
            "startHeight: 3990, chainIds: [\"0\"]",
            "endHeight missing, zero or not a height",
        ),
        (
            "startHeight: 3990, endHeight: 3990",
            "chainIds not an explicit list of chain ids",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: []",
            "chainIds not an explicit list of chain ids",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: [\"0\", \"0\"]",
            "chainIds not an explicit list of chain ids",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: [\"x\"]",
            "chainIds not an explicit list of chain ids",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: [\"0\"], first: 0",
            "first not 1 to 100",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: [\"0\"], first: 101",
            "first not 1 to 100",
        ),
        (
            "startHeight: 3990, endHeight: 3990, chainIds: [\"0\"], after: \"x\"",
            "argument after not on the stock allowlist",
        ),
    ] {
        assert_eq!(
            gql(&q(a), json!({})).unwrap_err(),
            format!("gql-blocksFromHeight: {why}"),
            "{a}"
        );
    }
    // The window narrows it further (edges: one height).
    let one = B.for_source("edge");
    assert!(classify(
        &Req::gql(
            &q("startHeight: 3990, endHeight: 3990, chainIds: [\"0\"]"),
            json!({})
        ),
        one
    )
    .is_ok());
    assert!(classify(
        &Req::gql(
            &q("startHeight: 3990, endHeight: 3991, chainIds: [\"0\"]"),
            json!({})
        ),
        one
    )
    .is_err());
}

#[test]
fn gql_other_roots_and_selections_are_left_out_with_a_reason() {
    for (q, why) in [
        ("{ lastBlockHeight }", "gql-lastBlockHeight: root not on the stock allowlist"),
        ("{ events(qualifiedEventName: \"coin.TRANSFER\", minHeight: 3990, maxHeight: 4000) { totalCount } }", "gql-events: root not on the stock allowlist"),
        ("{ transactions(requestKey: \"x\") { totalCount } }", "gql-transactions: root not on the stock allowlist"),
        ("{ transfers(requestKey: \"x\") { totalCount } }", "gql-transfers: root not on the stock allowlist"),
        ("{ fungibleAccount(accountName: \"k:a\") { totalBalance } }", "gql-fungibleAccount: root not on the stock allowlist"),
        ("{ __typename }", "gql-__typename: root not on the stock allowlist"),
    ] {
        assert_eq!(gql(q, json!({})).unwrap_err(), why);
    }
    let t = |sel: &str| {
        gql(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ {sel} }} }}"),
            json!({}),
        )
    };
    assert_eq!(
        t("result { ... on TransactionResult { events { totalCount } } }").unwrap_err(),
        "gql-transaction: selects TxResult.events (not on the stock allowlist)"
    );
    assert_eq!(
        t("result { ... on TransactionResult { block { transactions { totalCount } } } }")
            .unwrap_err(),
        "gql-transaction: selects Block.transactions (not on the stock allowlist)"
    );
    assert_eq!(
        t("result { ... on TransactionResult { crossChainTransfer { requestKey } } }").unwrap_err(),
        "gql-transaction: selects TxResult.crossChainTransfer (not on the stock allowlist)"
    );
    assert_eq!(
        t("hash(x: 1)").unwrap_err(),
        "gql-transaction: selects Transaction.hash with arguments"
    );
    assert_eq!(
        t("hash { x }").unwrap_err(),
        "gql-transaction: selects Transaction.hash with a selection"
    );
    assert_eq!(
        gql(
            &format!("{{ block(hash: \"{BH}\") {{ minerAccount {{ balance }} }} }}"),
            json!({})
        )
        .unwrap_err(),
        "gql-block: selects Block.minerAccount (not on the stock allowlist)"
    );
    // The two block fields stock resolves with a call to its node per block.
    for f in ["minerAccount { accountName }", "powHash"] {
        assert!(
            gql(&format!("{{ block(hash: \"{BH}\") {{ {f} }} }}"), json!({})).is_err(),
            "{f}"
        );
        assert!(
            gql(
                &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ block {{ parent {{ {f} }} }} }} }} }} }}"),
                json!({})
            )
            .is_err(),
            "{f} under a transaction's block"
        );
    }
    assert_eq!(
        gql(
            &format!("{{ block(hash: \"{BH}\") {{ powHash }} }}"),
            json!({})
        )
        .unwrap_err(),
        "gql-block: selects Block.powHash (not on the stock allowlist)"
    );
    assert!(gql("mutation { x }", json!({})).is_err());
    assert!(gql("{ nope", json!({})).is_err());
}

#[test]
fn gql_introspection_operation_name_is_left_out() {
    let q = format!("query IntrospectionQuery {{ block(hash: \"{BH}\") {{ hash }} }}");
    let mut r = Req::gql(&q, json!({}));
    assert!(classify(&r, B).is_ok(), "the name alone is fine unselected");
    if let Req::Gql { operation_name, .. } = &mut r {
        *operation_name = Some("IntrospectionQuery".into());
    }
    assert_eq!(
        classify(&r, B).unwrap_err(),
        "gql: operationName IntrospectionQuery"
    );
}

#[test]
fn gql_selection_breadth_is_limited_after_expansion() {
    let block = |sel: &str| format!("{{ block(hash: \"{BH}\") {{ {sel} }} }}");
    // Alias fan-out: the same field, once under each alias.
    assert!(gql(&block("a: hash b: hash"), json!({}))
        .unwrap_err()
        .contains("twice (aliases)"));
    // The same response key and field twice is one selection (GraphQL merges it).
    assert!(gql(&block("hash hash"), json!({})).is_ok());
    // A response key reused for another field, or a second key onto a field already selected.
    assert!(gql(&block("hash: height hash"), json!({}))
        .unwrap_err()
        .contains("response key hash for two different fields"));
    assert!(gql(&block("hash height: hash"), json!({}))
        .unwrap_err()
        .contains("twice (aliases)"));
    // The same key with arguments is refused for the arguments, whatever the other copy says.
    assert!(gql(&block("parent parent(x: 1) { hash }"), json!({}))
        .unwrap_err()
        .contains("with arguments"));
    assert!(gql(&block("hash id: height"), json!({})).is_ok());
    assert!(gql(&block("h: hash i: height"), json!({})).is_ok());
    // A hundred aliases of one field.
    let many: String = (0..100).map(|i| format!("a{i}: hash ")).collect();
    assert!(gql(&block(&many), json!({})).is_err());
    // Fragments: the same fragment spread twice is merged, but the same field reached through
    // two fragments under different aliases is fan-out.
    let spread = |n: usize| {
        format!(
            "{{ block(hash: \"{BH}\") {{ {} }} }} fragment F on Block {{ hash }}",
            "...F ".repeat(n)
        )
    };
    assert!(gql(&spread(1), json!({})).is_ok());
    // The same fragment spread twice is merged.
    assert!(gql(&spread(2), json!({})).is_ok());
    assert!(gql(
        &format!("{{ block(hash: \"{BH}\") {{ ...F ...G }} }} fragment F on Block {{ hash }} fragment G on Block {{ a: hash }}"),
        json!({})
    )
    .is_err());
    // Nested parents repeat names in distinct objects: that is not fan-out.
    assert!(gql(&block("hash parent { hash parent { hash } }"), json!({})).is_ok());
    // Fragments that spread each other twice over would be walked exponentially often.
    let mut doc = format!("{{ block(hash: \"{BH}\") {{ ...F0 }} }} ");
    for i in 0..20 {
        doc.push_str(&format!(
            "fragment F{i} on Block {{ ...F{n} parent {{ ...F{n} }} }} ",
            n = i + 1
        ));
    }
    doc.push_str("fragment F20 on Block { hash }");
    // Only the item cap stops this one: merged duplicates add no fields, and the nesting stays
    // within the depth limit.
    assert_eq!(
        gql(&doc, json!({})).unwrap_err(),
        "gql-block: selection has more than 256 items"
    );
    // More than 64 selected fields in total, with every name distinct under its parent.
    let parents: String = (0..40)
        .map(|i| format!("p{i}: parent {{ hash height }} "))
        .collect();
    let e = gql(&block(&parents), json!({})).unwrap_err();
    assert!(e.contains("aliases") || e.contains("twice"), "{e}");
    // 70 fields spread over nested levels (each parent once): over the cap.
    let mut deep = String::from("hash height id");
    for _ in 0..30 {
        deep = format!("hash height id parent {{ {deep} }}");
    }
    assert_eq!(
        gql(&block(&deep), json!({})).unwrap_err(),
        "gql-block: selects more than 64 fields"
    );
}

#[test]
fn gql_merged_duplicate_selections_are_allowed() {
    let tx = |sel: &str| format!("{{ transaction(requestKey: \"{RK}\") {{ {sel} }} }}");
    // Apollo adds __typename to the operation's fields and to every fragment.
    let apollo = tx("hash result { __typename ... on TransactionResult { gas __typename } __typename } __typename");
    assert!(gql(&apollo, json!({})).is_ok());
    let named = format!(
        "{{ transaction(requestKey: \"{RK}\") {{ hash ...TxFields }} }} fragment TxFields on Transaction {{ hash __typename }}"
    );
    assert!(gql(&named, json!({})).is_ok());
    // A union payload selecting the same leaf in both members.
    let union = tx("cmd { payload { ... on ContinuationPayload { data pactId } ... on ExecutionPayload { code data } } }");
    assert!(gql(&union, json!({})).is_ok());
    // Merged selections with a sub-selection share one scope: the children merge too.
    let nested = tx("result { block { hash } } result { block { hash height } }");
    assert!(gql(&nested, json!({})).is_ok());
    // Aliases onto a merged field's children are still fan-out.
    assert!(gql(
        &tx("result { block { hash } } result { block { a: hash } }"),
        json!({})
    )
    .unwrap_err()
    .contains("twice (aliases)"));
    assert!(gql(&tx("a: hash b: hash"), json!({}))
        .unwrap_err()
        .contains("twice (aliases)"));
    // Merged duplicates count once towards the 64-field cap (200 copies of one field are one
    // field), but every item visited counts towards the 256-item cap.
    let dup = |n: usize| format!("{{ block(hash: \"{BH}\") {{ {} }} }}", "hash ".repeat(n));
    assert!(gql(&dup(200), json!({})).is_ok());
    assert_eq!(
        gql(&dup(300), json!({})).unwrap_err(),
        "gql-block: selection has more than 256 items"
    );
}

#[test]
fn gql_operation_name_selects() {
    let q = format!("query A {{ lastBlockHeight }} query B {{ block(hash: \"{BH}\") {{ hash }} }}");
    let q = q.as_str();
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
            c(&format!("/txs/tx?requestkey={RK}"), 2),
            c(&format!("/txs/tx?requestkey={RK}"), 3),
            c("/txs/recent", 1),
            c("/txs/recent?limit=5", 1),
            c(&format!("/txs/txs?requestkey={RK}"), 1),
        ],
        B,
        &mut st,
    );
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].count, 5);
    // The newest time of the merged requests.
    assert_eq!(items[0].last_seen_ms, Some(30));
    assert!(items[0].original.is_none());
    assert_eq!(st.candidates, 5);
    assert_eq!(st.pinned, 3);
    assert_eq!(st.rewritten, 0);
    assert_eq!(st.duplicates, 1);
    let why = "rest-recent: route not on the stock allowlist";
    assert_eq!(st.excluded[why], 2);
    assert_eq!(st.excluded_examples[why].len(), 2);
    // Per family, with the reasons.
    assert_eq!(st.per_family["rest-tx"].allowlisted, 2);
    assert_eq!(st.per_family["rest-recent"].excluded[why], 2);
    let text = st.per_family_text();
    assert!(
        text.contains("rest-recent: selected 0, allowlisted 0, excluded 2"),
        "{text}"
    );
    assert!(text.contains(&format!("    excluded 2: {why}")), "{text}");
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
fn seeds_file_gives_allowlisted_requests() {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/seeds/mainnet01.toml");
    let c = read_seeds(&path).unwrap();
    assert!(c.len() > 10);
    let b = Bound::new(7_000_000, 1000);
    for x in &c {
        match classify(&x.req, b) {
            Ok(_) => {}
            // Genesis: stock reads a height of 0 as "no bound".
            Err(e) if e == "gql-blocksFromHeight: startHeight missing, zero or not a height" => {}
            Err(e) => panic!("{:?}: {e}", x.req),
        }
    }
    assert!(c.iter().any(|x| x.req.is_gql()));
    assert!(!c
        .iter()
        .any(|x| format!("{:?}", x.req).contains("/txs/account")));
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

#[test]
fn every_edge_is_an_allowlisted_lookup() {
    let b = Bound::new(4000, 1000).for_source("edge");
    assert_eq!(b.window, DEFAULT_EDGE_WINDOW);
    let all = edges(4000);
    assert_eq!(all.len(), 5);
    for c in &all {
        assert_eq!(c.source, "edge");
        let p = classify(&c.req, b).unwrap_or_else(|e| panic!("{:?}: {e}", c.req));
        assert!(!p.rewritten, "{:?}", c.req);
        assert!(
            matches!(
                p.family.as_str(),
                "rest-tx" | "rest-txs" | "gql-transaction" | "gql-block" | "gql-blocksFromHeight"
            ),
            "{}",
            p.family
        );
    }
    // `filter` applies the edge window to edge candidates only.
    let wide = Req::gql(
        "{ blocksFromHeight(startHeight: 3990, endHeight: 4000, chainIds: [\"0\"]) { edges { node { hash } } } }",
        json!({}),
    );
    let cands = |source| {
        vec![Candidate {
            req: wide.clone(),
            source,
            count: 1,
            last_seen_ms: None,
        }]
    };
    let mut st = FilterStats::default();
    assert!(filter(cands("edge"), B, &mut st).is_empty());
    assert_eq!(
        st.excluded.keys().collect::<Vec<_>>(),
        ["gql-blocksFromHeight: more than 1 heights"]
    );
    assert_eq!(
        filter(cands("log"), B, &mut FilterStats::default()).len(),
        1
    );
}

#[test]
fn windows_are_checked() {
    assert!(Bound::check_windows(20, 1).is_ok());
    assert!(Bound::check_windows(0, 1).is_err());
    assert!(Bound::check_windows(21, 1).is_err());
    assert!(Bound::check_windows(20, 100).is_err());
}
