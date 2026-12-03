//! Golden classify and replay. Every request key, hash and answer here is synthetic.

use std::sync::{Arc, Mutex};

use axum::extract::OriginalUri;
use axum::routing::get;
use axum::Router;

use super::*;

/// A well-formed (43 characters, base64url) synthetic request key.
fn key(n: u32) -> String {
    format!("goldenSynthetic{n:0>28}")
}

fn side(status: u16, body: &Value, h: Option<u64>) -> Value {
    json!({"target": "t", "t": 1, "ms": 1, "status": status, "headers": {},
           "body": body.to_string(), "max_height": h})
}

/// A capture record of `/txs/tx?requestkey=<key(n)>` that passes every rule.
fn rec(n: u32) -> Value {
    let body = json!([{"requestKey": key(n), "height": 100, "result": {"status": "success"}}]);
    json!({
        "id": format!("id{n:04}"), "family": "compat:tx", "shape": "compat:tx|requestkey",
        "source": "seeds", "count": 1, "request": {"path": format!("/txs/tx?requestkey={}", key(n))},
        "pins": ["requestkey"], "bound_height": 4000, "confirmations": 1000,
        "ours_build": "abc", "maturity": "height-checked", "heights_visible": true,
        "stock_over_bound": false,
        "ours": side(200, &body, Some(100)), "stock": side(200, &body, Some(100)),
    })
}

fn live(a: &Answer) -> Live {
    Live::Answer(a.clone(), Vec::new())
}

fn accept(r: &Value) -> Result<Entry, String> {
    let pre = assess(r)?;
    let a = pre.entry.answer.clone();
    decide(pre, &NodeVerdict::Verified, Some(&a))
}

#[test]
fn classify_accepts_a_stock_confirmed_node_verified_answer() {
    let e = accept(&rec(1)).unwrap();
    assert_eq!(e.kind, "node-verified");
    assert_eq!(e.sha256, e.answer.sha256());
    assert_eq!(e.id, "id0001");
    // Key order is not a difference: stock's object with keys reversed is the same answer.
    let mut r = rec(2);
    let rev = json!([{"result": {"status": "success"}, "height": 100, "requestKey": key(2)}]);
    r["stock"] = side(200, &rev, Some(100));
    assert!(accept(&r).is_ok());
}

#[test]
fn classify_rejects_what_can_still_change() {
    let mut cases: Vec<(Value, &str)> = Vec::new();
    let mut r = rec(1);
    r["caveats"] = json!(["crossChainTransfer"]);
    cases.push((r, "caveat"));
    let mut r = rec(1);
    r["pins"] = json!(["cursor"]);
    cases.push((r, "unpinned"));
    // A tip-relative GraphQL op, even with a forged pin.
    let mut r = rec(1);
    r["request"] = json!({"query": "{ lastBlockHeight }", "variables": {}});
    cases.push((r, "time-varying request"));
    let mut r = rec(1);
    r["request"] = json!({"query": "query($a:String!){ fungibleAccount(accountName:$a){ totalBalance } }",
                          "variables": {"a": "k:synthetic"}});
    cases.push((r, "time-varying request"));
    let mut r = rec(1);
    r["request"] = json!({"path": "/txs/recent"});
    cases.push((r, "time-varying request"));
    // A latest-N account list: not on T1's immutable allowlist.
    let mut r = rec(1);
    r["request"] = json!({"path": "/txs/account/k:synthetic?limit=20"});
    cases.push((r, "not-immutable"));
    // An answer holding a balance.
    let mut r = rec(1);
    let b = json!([{"requestKey": key(1), "height": 100, "balance": "1.0"}]);
    r["ours"] = side(200, &b, Some(100));
    r["stock"] = side(200, &b, Some(100));
    cases.push((r, "time-varying field"));
    let mut r = rec(1);
    r["ours"]["max_height"] = json!(4001);
    cases.push((r, "above-bound"));
    let mut r = rec(1);
    r["confirmations"] = json!(10);
    cases.push((r, "shallow"));
    let mut r = rec(1);
    r["immature"] = json!(true);
    cases.push((r, "immature"));
    let mut r = rec(1);
    r["maturity"] = json!("unverified");
    cases.push((r, "unverified-maturity"));
    let mut r = rec(1);
    r["ours"] = side(200, &json!([]), None);
    r["stock"] = side(200, &json!([]), None);
    cases.push((r, "empty-answer"));
    let mut r = rec(1);
    r["ours"] = side(404, &json!({"error": "not found"}), None);
    r["stock"] = side(404, &json!({"error": "not found"}), None);
    cases.push((r, "not-found"));
    let mut r = rec(1);
    r["stock"] = side(
        200,
        &json!([{"requestKey": key(1), "height": 101}]),
        Some(101),
    );
    cases.push((r, "stock-differs"));
    let mut r = rec(1);
    r["stock"]["status"] = json!(500);
    cases.push((r, "capture-failed"));
    let mut r = rec(1);
    r["persistent_failure"] = json!(true);
    cases.push((r, "capture-failed"));
    for (r, want) in cases {
        let got = assess(&r).map(|_| ()).unwrap_err();
        assert!(got.starts_with(want), "{want}: got {got}");
    }
}

#[test]
fn classify_needs_the_node_and_the_live_answer() {
    let pre = || assess(&rec(1)).unwrap();
    let a = pre().entry.answer.clone();
    assert_eq!(
        decide(pre(), &NodeVerdict::NoPair, Some(&a)).unwrap_err(),
        "node-unverified: no node pair"
    );
    assert!(
        decide(pre(), &NodeVerdict::Not("node-diff".into()), Some(&a))
            .unwrap_err()
            .contains("node-diff")
    );
    let changed = Answer::new(200, br#"[{"height":100}]"#);
    assert_eq!(
        decide(pre(), &NodeVerdict::Verified, Some(&changed)).unwrap_err(),
        "ours-changed-since-capture"
    );
    assert_eq!(
        decide(pre(), &NodeVerdict::Verified, None).unwrap_err(),
        "live-unread"
    );
    // A 4xx edge answer has nothing for the node to prove: stock confirmation and live only.
    let mut r = rec(3);
    r["ours"] = side(400, &json!({"error": "bad key"}), None);
    r["stock"] = side(400, &json!({"error": "bad key"}), None);
    r["maturity"] = json!("unverified");
    let p = assess(&r).unwrap();
    assert!(!p.needs_node);
    let a = p.entry.answer.clone();
    assert_eq!(
        decide(p, &NodeVerdict::NoPair, Some(&a)).unwrap().kind,
        "edge"
    );
}

fn oc(class: &str) -> Outcome {
    Outcome {
        class: class.into(),
        record: None,
        allowlist_ids: Vec::new(),
    }
}

#[test]
fn node_verdict_reads_only_node_pairs() {
    let v = |xs: &[(&str, &str)]| {
        node_verdict(
            &xs.iter()
                .map(|(p, c)| (p.to_string(), oc(c)))
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(v(&[("compat/cwd", "match")]), NodeVerdict::NoPair);
    assert_eq!(
        v(&[("compat/node", "match"), ("compat/cwd", "diff")]),
        NodeVerdict::Verified
    );
    assert_eq!(
        v(&[("compat/node", "match"), ("gql/node", "node-unprovable")]),
        NodeVerdict::Not("node-unprovable".into())
    );
}

fn corpus_of(n: u32) -> Vec<Entry> {
    (0..n).map(|i| accept(&rec(i)).unwrap()).collect()
}

#[test]
fn corpus_round_trips_and_hash_mismatches_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    let es = corpus_of(3);
    let shapes = learn_shapes(&[rec(0)]);
    write_corpus(dir.path(), &es, &shapes).unwrap();
    let c = load_corpus(dir.path()).unwrap();
    assert_eq!(c.entries, es);
    assert_eq!(c.shapes, shapes);
    // An entry's answer edited in place (its sha256 kept): the file hash and the entry hash
    // both fail.
    let p = dir.path().join("corpus.jsonl");
    let text = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, text.replacen("success", "failure", 1)).unwrap();
    let errs = load_corpus(dir.path()).unwrap_err().join("; ");
    assert!(errs.contains("corpus.jsonl: sha256 differs"), "{errs}");
    assert!(
        errs.contains("answer does not hash to its sha256"),
        "{errs}"
    );
    // The manifest's hash of one entry changed: a manifest mismatch.
    write_corpus(dir.path(), &es, &shapes).unwrap();
    let mp = dir.path().join("manifest.json");
    let mut m: Value = serde_json::from_slice(&std::fs::read(&mp).unwrap()).unwrap();
    m["items"]["id0001"] = json!("0".repeat(64));
    std::fs::write(&mp, m.to_string()).unwrap();
    let errs = load_corpus(dir.path()).unwrap_err().join("; ");
    assert!(
        errs.contains("id0001: sha256 differs from the manifest"),
        "{errs}"
    );
    // A missing corpus is an error, not an empty corpus.
    assert!(load_corpus(&dir.path().join("none")).is_err());
}

fn sha(c: char) -> String {
    c.to_string().repeat(64)
}

#[test]
fn update_manifest_is_validated() {
    assert!(Updates::parse(EMBEDDED_UPDATES).is_ok());
    let good = format!(
        "format = \"{UPDATE_FORMAT}\"\n[[update]]\nid = \"id0001\"\nold_sha256 = \"{}\"\nnew_sha256 = \"{}\"\nreason = \"creationTime fix\"\npr = 87\n",
        sha('a'),
        sha('b')
    );
    assert_eq!(Updates::parse(&good).unwrap().0.len(), 1);
    for bad in [
        good.replace(&sha('b'), &sha('a')),
        good.replace(&sha('b'), "B"),
        good.replace("pr = 87", "pr = 0"),
        good.replace(UPDATE_FORMAT, "other/1"),
        good.replace("pr = 87", "pr = 87\nextra = 1"),
        format!("{good}{}", &good[good.find("[[update]]").unwrap()..]),
    ] {
        assert!(Updates::parse(&bad).is_err(), "{bad}");
    }
}

#[test]
fn build_check_needs_the_same_clean_build() {
    assert_eq!(build_check("abc123", Some("abc123")), Build::Same);
    assert!(matches!(
        build_check("abc123", Some("def456")),
        Build::Other(_)
    ));
    assert!(matches!(build_check("abc123", None), Build::Unknown(_)));
    assert!(matches!(
        build_check("abc123-dirty", Some("abc123-dirty")),
        Build::Unknown(_)
    ));
    assert!(matches!(
        build_check("unknown", Some("unknown")),
        Build::Unknown(_)
    ));
}

#[test]
fn judge_classes() {
    let e = accept(&rec(1)).unwrap();
    let shapes = learn_shapes(&[rec(1), rec(2)]);
    let none = Updates::default();
    let ok = Build::Same;
    let j = |l: &Live, u: &Updates, b: &Build| judge(&e, l, u, b, &shapes);
    assert_eq!(j(&live(&e.answer), &none, &ok).class, "match");
    // A value changed, same shape: golden-diff, with the new hash for a manifest entry.
    let changed = Answer::new(
        200,
        format!(
            r#"[{{"requestKey":"{}","height":100,"result":{{"status":"failure"}}}}]"#,
            key(1)
        )
        .as_bytes(),
    );
    let d = j(&live(&changed), &none, &ok);
    assert_eq!(d.class, "golden-diff");
    assert_eq!(d.new_sha256.as_deref(), Some(changed.sha256().as_str()));
    // A key gone: shape-diff (E6).
    let gone = Answer::new(200, br#"[{"height":100,"result":{"status":"success"}}]"#);
    let s = j(&live(&gone), &none, &ok);
    assert_eq!(s.class, "shape-diff");
    assert!(
        s.shape.join(";").contains("/[]/requestKey"),
        "{:?}",
        s.shape
    );
    // A reviewed update: explained only with the same build, a config error otherwise.
    let u = Updates(vec![Update {
        id: e.id.clone(),
        old_sha256: e.sha256.clone(),
        new_sha256: changed.sha256(),
        reason: "synthetic".into(),
        pr: 87,
    }]);
    let a = j(&live(&changed), &u, &ok);
    assert_eq!(
        (a.class, a.allowlist.clone()),
        ("allowlisted", vec!["golden-update:pr87".to_string()])
    );
    assert_eq!(
        j(&live(&changed), &u, &Build::Other("other build".into())).class,
        "golden-config"
    );
    // The update names another new answer: still a diff.
    assert_eq!(j(&live(&gone), &u, &ok).class, "shape-diff");
    assert_eq!(
        j(&Live::Error("refused".into()), &none, &ok).class,
        "a-error"
    );
    assert_eq!(
        j(&live(&Answer::new(500, b"boom")), &none, &ok).class,
        "a-error"
    );
    let gql_err = Answer::new(200, br#"{"data":null,"errors":[{"message":"boom"}]}"#);
    assert_eq!(j(&live(&gql_err), &none, &ok).class, "a-error");
    let busy = crate::probe::HEAVY_BUSY.as_bytes();
    assert_eq!(
        j(
            &Live::Answer(Answer::new(503, busy), busy.to_vec()),
            &none,
            &ok
        )
        .class,
        "golden-shed"
    );
}

#[test]
fn slices_rotate_over_the_whole_corpus() {
    let es = corpus_of(250);
    let mut seen = HashSet::new();
    for slot in 0..3 {
        let (s, k, n) = slice(&es, 1_000_000 + slot, 100);
        assert_eq!((s.len(), n), (100, 3));
        assert_eq!(k, (1_000_000 + slot) % 3);
        seen.extend(s.iter().map(|e| e.id.clone()));
    }
    assert_eq!(seen.len(), 250);
    // The next slot starts the cycle again; a small corpus is replayed whole.
    assert_eq!(slice(&es, 3, 100).0[0].id, slice(&es, 0, 100).0[0].id);
    assert_ne!(slice(&es, 0, 100).0[0].id, slice(&es, 1, 100).0[0].id);
    assert_eq!(slice(&es[..10], 7, 100).0.len(), 10);
}

/// A compat mock: `/txs/tx` answers the record's body, but `key(1)` answers a changed one.
async fn compat_mock(calls: Arc<Mutex<Vec<String>>>) -> String {
    let app = Router::new().fallback(get(move |OriginalUri(u): OriginalUri| {
        let calls = calls.clone();
        async move {
            let pq = u
                .path_and_query()
                .map(|x| x.to_string())
                .unwrap_or_default();
            calls.lock().unwrap().push(pq.clone());
            let k = pq.split("requestkey=").nth(1).unwrap_or("").to_string();
            if k == key(9) {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    axum::Json(json!({"error": "bad key"})),
                );
            }
            let status = if k == key(1) { "failure" } else { "success" };
            (
                axum::http::StatusCode::OK,
                axum::Json(json!([{"requestKey": k, "height": 100, "result": {"status": status}}])),
            )
        }
    }));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

fn cfg_for(compat: &str) -> CompareConfig {
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = []
allowlist = {allow:?}
[node]
url = "http://127.0.0.1:9"
[targets.compat]
url = "{compat}"
kind = "kda_indexer_compat"
"#
    ))
    .unwrap()
}

#[tokio::test]
async fn replay_reports_a_golden_diff_and_a_corpus_error() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cfg = cfg_for(&compat_mock(calls.clone()).await);
    let dir = tempfile::tempdir().unwrap();
    let records: Vec<Value> = (0..4).map(rec).collect();
    write_corpus(dir.path(), &corpus_of(4), &learn_shapes(&records)).unwrap();
    let o = ReplayOpts {
        corpus: dir.path().to_path_buf(),
        slice: 2,
        slot: 0,
        ours_metrics: None,
        rest: None,
        gql: None,
        rps: 100.0,
    };
    let mut cfg = cfg;
    cfg.golden_manifest_sha256 = Some(load_corpus(dir.path()).unwrap().manifest_sha256);
    let mut out = Vec::new();
    replay(&cfg, &o, &mut out).await.unwrap();
    let lines: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let class = |id: &str| {
        lines
            .iter()
            .find(|l| l["id"] == id)
            .map(|l| l["outcomes"][0]["class"].as_str().unwrap().to_string())
    };
    // Slot 0 of 2 slices: id0000 and id0001; id0001's answer changed.
    assert_eq!(class("golden:id0000").as_deref(), Some("match"));
    assert_eq!(class("golden:id0001").as_deref(), Some("golden-diff"));
    assert_eq!(class("golden:id0002"), None);
    let d = lines.iter().find(|l| l["id"] == "golden:id0001").unwrap();
    assert_eq!(d["outcomes"][0]["pair"], "compat/golden");
    assert_eq!(d["family"], "golden");
    let s = lines.iter().find(|l| l["id"] == "golden:slice").unwrap();
    assert_eq!(
        s["slice"],
        json!({"index": 0, "slices": 2, "size": 2, "corpus": 4})
    );
    assert_eq!(calls.lock().unwrap().len(), 2);
    // A tampered corpus: one config line, nothing asked.
    let p = dir.path().join("corpus.jsonl");
    let t = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, t.replacen("success", "failure", 1)).unwrap();
    let mut out = Vec::new();
    replay(&cfg, &o, &mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    assert_eq!(text.lines().count(), 1, "{text}");
    let v: Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(v["outcomes"][0]["class"], "golden-config");
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn classify_writes_a_corpus_from_a_capture() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cfg = cfg_for(&compat_mock(calls).await);
    let dir = tempfile::tempdir().unwrap();
    let fam = dir.path().join("cap/families");
    std::fs::create_dir_all(&fam).unwrap();
    let mut edge = rec(9);
    edge["ours"] = side(400, &json!({"error": "bad key"}), None);
    edge["stock"] = side(400, &json!({"error": "bad key"}), None);
    edge["maturity"] = json!("unverified");
    let mut shallow = rec(2);
    shallow["confirmations"] = json!(5);
    let text: String = [rec(0), edge, shallow]
        .iter()
        .map(|r| r.to_string() + "\n")
        .collect();
    std::fs::write(fam.join("compat_tx.jsonl"), text).unwrap();
    let o = ClassifyOpts {
        capture: dir.path().join("cap"),
        out: dir.path().join("corpus"),
        rest: None,
        gql: None,
        rps: 100.0,
    };
    // No node pair in the config: the 2xx answer cannot be node-verified; the edge can.
    let rep = classify(cfg, &o).await.unwrap();
    assert_eq!(rep["accepted"], 1, "{rep}");
    assert_eq!(rep["rejected"], json!({"node-unverified": 1, "shallow": 1}));
    let c = load_corpus(&o.out).unwrap();
    assert_eq!(c.entries.len(), 1);
    assert_eq!(c.entries[0].kind, "edge");
    assert_eq!(c.shapes["compat:tx|requestkey"].statuses.len(), 2);
}

// ---------------------------------------------------------------------------------------------
// Fix round 1 (PR #122 review): H1, M1, M2, M3, L1, L2
// ---------------------------------------------------------------------------------------------

#[test]
fn h1_a_superseded_answer_is_a_golden_diff_when_the_build_carries_the_update() {
    let e = accept(&rec(1)).unwrap();
    let shapes = learn_shapes(&[rec(1)]);
    let u = Updates(vec![Update {
        id: e.id.clone(),
        old_sha256: e.sha256.clone(),
        new_sha256: sha('b'),
        reason: "synthetic fix".into(),
        pr: 87,
    }]);
    // Ours runs the build whose manifest replaces the answer, and gives the old one back: a
    // revert of the reviewed change.
    let j = judge(&e, &live(&e.answer), &u, &Build::Same, &shapes);
    assert_eq!(j.class, "golden-diff");
    let note = j.note.unwrap();
    assert!(note.contains("superseded answer returned (pr87)"), "{note}");
    assert_eq!(j.new_sha256.as_deref(), Some(e.sha256.as_str()));
    // Another build (the update not deployed): the old answer is still right.
    let other = Build::Other("other build".into());
    assert_eq!(
        judge(&e, &live(&e.answer), &u, &other, &shapes).class,
        "match"
    );
    // An update of another entry, or of another old answer, does not touch this one.
    let mut u2 = u.clone();
    u2.0[0].id = "id9999".into();
    assert_eq!(
        judge(&e, &live(&e.answer), &u2, &Build::Same, &shapes).class,
        "match"
    );
    let mut u3 = u.clone();
    u3.0[0].old_sha256 = sha('c');
    assert_eq!(
        judge(&e, &live(&e.answer), &u3, &Build::Same, &shapes).class,
        "match"
    );
}

/// A capture record of a GraphQL `transaction(requestKey)` with `sel` under its result.
fn gql_rec(n: u32, sel: &str, result: Value) -> Value {
    let q = format!(
        "{{ transaction(requestKey: \"{}\") {{ result {{ ... on TransactionResult {{ {sel} }} }} }} }}",
        key(n)
    );
    let body = json!({"data": {"transaction": {"result": result}}});
    let mut r = rec(n);
    r["family"] = json!("gql:transaction");
    r["shape"] = json!("gql:transaction|synthetic");
    r["request"] = json!({"query": q, "variables": {}});
    r["pins"] = json!(["requestKey"]);
    r["ours"] = side(200, &body, Some(100));
    r["stock"] = side(200, &body, Some(100));
    r
}

#[test]
fn m1_a_cross_chain_transfer_is_rejected_through_select() {
    // The same transaction without the field passes every rule: the control.
    let plain = gql_rec(
        3,
        "transfers(first: 5) { edges { node { amount requestKey } } }",
        json!({"transfers": {"edges": [{"node": {"amount": 1, "requestKey": key(3)}}]}}),
    );
    assert!(accept(&plain).is_ok(), "{:?}", accept(&plain).err());
    // An initiation captured before its continuation: `crossChainTransfer: null`. No caveat is
    // set on the record; select's own classification sets it.
    let pending = gql_rec(
        4,
        "transfers(first: 5) { edges { node { amount requestKey crossChainTransfer { requestKey } } } }",
        json!({"transfers": {"edges": [{"node": {"amount": 1, "requestKey": key(4), "crossChainTransfer": null}}]}}),
    );
    assert!(pending.get("caveats").is_none());
    let why = assess(&pending).unwrap_err();
    assert_eq!(why, "caveat: crossChainTransfer");
    assert_eq!(reason_code(&why), "caveat");
    // A completed one cannot be told apart reliably either: also rejected.
    let done = gql_rec(
        5,
        "transfers(first: 5) { edges { node { amount ccx: crossChainTransfer { requestKey } } } }",
        json!({"transfers": {"edges": [{"node": {"amount": 1, "ccx": {"requestKey": key(6)}}}]}}),
    );
    assert_eq!(assess(&done).unwrap_err(), "caveat: crossChainTransfer");
    // select sets the caveat on the planned item itself.
    let Req::Gql { query, .. } = serde_json::from_value::<Req>(pending["request"].clone()).unwrap()
    else {
        panic!("not GraphQL")
    };
    assert_eq!(
        select::gql_caveats(&query),
        vec!["crossChainTransfer".to_string()]
    );
}

fn two_compat_cfg(a: &str, b: &str) -> CompareConfig {
    let mut cfg = cfg_for(a);
    let extra: CompareConfig = toml::from_str(&format!(
        "network = \"mainnet01\"\n[node]\nurl = \"http://127.0.0.1:9\"\n[targets.a-peer]\nurl = \"{b}\"\nkind = \"kda_indexer_compat\"\n"
    ))
    .unwrap();
    cfg.targets.extend(extra.targets);
    cfg
}

#[test]
fn m2_ours_is_never_guessed_among_several_targets() {
    let cfg = two_compat_cfg("http://127.0.0.1:1", "http://127.0.0.1:2");
    // `a-peer` sorts before `compat`: without a name, the pick is refused, not the first.
    let err = Ours::new(&cfg, None, None, 1.0).err().unwrap().to_string();
    assert!(err.contains("name ours' target explicitly"), "{err}");
    let o = Ours::new(&cfg, Some("compat"), None, 1.0).unwrap();
    assert_eq!(o.rest.as_ref().unwrap().name, "compat");
    // Naming one API leaves the other out rather than guessing it, even when the config has
    // exactly one target of that kind (here a peer).
    assert!(o.gql.is_none());
    let mut with_gpeer = cfg.clone();
    let g: CompareConfig = toml::from_str(
        "network = \"mainnet01\"\n[node]\nurl = \"http://127.0.0.1:9\"\n[targets.gpeer]\nurl = \"http://127.0.0.1:3\"\nkind = \"kda_indexer_graphql\"\n",
    )
    .unwrap();
    with_gpeer.targets.extend(g.targets);
    let o = Ours::new(&with_gpeer, Some("compat"), None, 1.0).unwrap();
    assert!(o.gql.is_none(), "the GraphQL peer was picked as ours");
    // A single target of the kind is still the default.
    let one = cfg_for("http://127.0.0.1:1");
    assert_eq!(
        Ours::new(&one, None, None, 1.0).unwrap().rest.unwrap().name,
        "compat"
    );
}

#[tokio::test]
async fn m2_replay_asks_only_the_named_target() {
    let local = Arc::new(Mutex::new(Vec::new()));
    let peer = Arc::new(Mutex::new(Vec::new()));
    let mut cfg = two_compat_cfg(
        &compat_mock(local.clone()).await,
        &compat_mock(peer.clone()).await,
    );
    let dir = tempfile::tempdir().unwrap();
    write_corpus(dir.path(), &corpus_of(2), &learn_shapes(&[rec(0)])).unwrap();
    cfg.golden_manifest_sha256 = Some(load_corpus(dir.path()).unwrap().manifest_sha256);
    let o = ReplayOpts {
        corpus: dir.path().to_path_buf(),
        slice: 2,
        slot: 0,
        ours_metrics: None,
        rest: Some("compat".into()),
        gql: None,
        rps: 100.0,
    };
    let mut out = Vec::new();
    replay(&cfg, &o, &mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(text.contains("\"compat/golden\""), "{text}");
    assert!(!text.contains("a-peer"), "{text}");
    assert_eq!(local.lock().unwrap().len(), 2);
    assert_eq!(peer.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn l1_the_corpus_must_match_the_configs_pin() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut cfg = cfg_for(&compat_mock(calls.clone()).await);
    let dir = tempfile::tempdir().unwrap();
    write_corpus(dir.path(), &corpus_of(2), &learn_shapes(&[rec(0)])).unwrap();
    let real = load_corpus(dir.path()).unwrap().manifest_sha256;
    assert_eq!(
        real,
        hex::encode(Sha256::digest(
            std::fs::read(dir.path().join("manifest.json")).unwrap()
        ))
    );
    let o = ReplayOpts {
        corpus: dir.path().to_path_buf(),
        slice: 2,
        slot: 0,
        ours_metrics: None,
        rest: None,
        gql: None,
        rps: 100.0,
    };
    // A consistent corpus that is not the pinned one, or no pin at all: a config error,
    // nothing asked.
    for pin in [Some(sha('a')), None] {
        cfg.golden_manifest_sha256 = pin.clone();
        let mut out = Vec::new();
        replay(&cfg, &o, &mut out).await.unwrap();
        let text = String::from_utf8(out).unwrap();
        assert_eq!(text.lines().count(), 1, "{text}");
        assert!(
            text.contains("golden-config") && text.contains("golden_manifest_sha256"),
            "{text}"
        );
    }
    assert_eq!(calls.lock().unwrap().len(), 0);
    cfg.golden_manifest_sha256 = Some(real.clone());
    let mut out = Vec::new();
    replay(&cfg, &o, &mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(!text.contains("golden-config"), "{text}");
    assert!(
        text.contains(&real),
        "the build summary names the manifest sha: {text}"
    );
    // The config rejects a malformed pin at load.
    cfg.golden_manifest_sha256 = Some("ABC".into());
    assert!(cfg.validate().is_err());
    cfg.golden_manifest_sha256 = Some(real);
    assert!(cfg.validate().is_ok());
}

#[test]
fn l2_corpus_loads_are_capped() {
    let dir = tempfile::tempdir().unwrap();
    write_corpus(dir.path(), &corpus_of(3), &learn_shapes(&[rec(0)])).unwrap();
    assert!(load_corpus_with(dir.path(), LIMITS).is_ok());
    let corpus_len = std::fs::metadata(dir.path().join("corpus.jsonl"))
        .unwrap()
        .len();
    let small = Limits {
        corpus_bytes: corpus_len - 1,
        ..LIMITS
    };
    let errs = load_corpus_with(dir.path(), small).unwrap_err().join("; ");
    assert!(errs.contains("corpus.jsonl: larger than the cap"), "{errs}");
    let few = Limits {
        entries: 2,
        ..LIMITS
    };
    let errs = load_corpus_with(dir.path(), few).unwrap_err().join("; ");
    assert!(errs.contains("over the cap of 2"), "{errs}");
    let side = Limits {
        side_bytes: 10,
        ..LIMITS
    };
    let errs = load_corpus_with(dir.path(), side).unwrap_err().join("; ");
    assert!(
        errs.contains("manifest.json: larger than the cap"),
        "{errs}"
    );
    const { assert!(MAX_CORPUS_BYTES >= 1 << 20 && MAX_CORPUS_ENTRIES >= 1000) };
}

/// The entry of `rec(1)` with a reviewed update to the `failure` answer the compat mock gives.
fn updated_pair() -> (Entry, Update, Answer) {
    let e = accept(&rec(1)).unwrap();
    let new = Answer::new(
        200,
        format!(
            r#"[{{"requestKey":"{}","height":100,"result":{{"status":"failure"}}}}]"#,
            key(1)
        )
        .as_bytes(),
    );
    let u = Update {
        id: e.id.clone(),
        old_sha256: e.sha256.clone(),
        new_sha256: new.sha256(),
        reason: "synthetic fix".into(),
        pr: 87,
    };
    (e, u, new)
}

#[test]
fn m3_update_accepts_a_node_verified_immutable_new_answer() {
    let (e, u, new) = updated_pair();
    let n = apply_update(
        &e,
        &u,
        Some(&new),
        &NodeVerdict::Verified,
        Some(&new),
        "abc",
    )
    .unwrap();
    assert_eq!(n.sha256, u.new_sha256);
    assert_eq!(n.answer, new);
    assert_eq!(
        (n.id.as_str(), n.request.clone()),
        (e.id.as_str(), e.request.clone())
    );
    assert_eq!(n.kind, "node-verified");
    assert_eq!(n.captured_build.as_deref(), Some("abc"));
}

#[test]
fn m3_update_rejects_what_is_not_proven() {
    let (e, u, new) = updated_pair();
    let ok = NodeVerdict::Verified;
    let why = |l: Option<&Answer>, n: &NodeVerdict, a: Option<&Answer>| {
        apply_update(&e, &u, l, n, a, "abc").unwrap_err()
    };
    // Ours does not give the manifest's new answer.
    assert!(why(Some(&e.answer), &ok, Some(&e.answer)).starts_with("not-the-update"));
    assert_eq!(why(None, &ok, None), "live-unread");
    // The node does not verify it.
    assert!(why(Some(&new), &NodeVerdict::NoPair, Some(&new)).starts_with("node-unverified"));
    assert!(why(
        Some(&new),
        &NodeVerdict::Not("node-diff".into()),
        Some(&new)
    )
    .starts_with("node-unverified"));
    // Ours changed between the node check and the re-read.
    assert_eq!(
        why(Some(&new), &ok, Some(&e.answer)),
        "ours-changed-during-update"
    );
    // The new answer is no longer immutable: a height above the bound, a tip-relative key,
    // an empty answer, a 4xx.
    let mk = |body: Value, status: u16| Answer::new(status, body.to_string().as_bytes());
    for (a, code) in [
        (
            mk(json!([{"requestKey": key(1), "height": 5000}]), 200),
            "above-bound",
        ),
        (
            mk(
                json!([{"requestKey": key(1), "height": 100, "confirmations": 7}]),
                200,
            ),
            "time-varying field",
        ),
        (mk(json!([]), 200), "empty-answer"),
        (mk(json!({"error": "x"}), 400), "status 400"),
    ] {
        let u = Update {
            new_sha256: a.sha256(),
            ..u.clone()
        };
        let w = apply_update(&e, &u, Some(&a), &ok, Some(&a), "abc").unwrap_err();
        assert!(w.starts_with(code), "{code}: {w}");
    }
}

#[tokio::test]
async fn m3_update_drops_unverified_entries_and_writes_a_new_corpus() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cfg = cfg_for(&compat_mock(calls.clone()).await);
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("corpus");
    let es = corpus_of(3);
    write_corpus(&src, &es, &learn_shapes(&[rec(0)])).unwrap();
    let before = std::fs::read(src.join("manifest.json")).unwrap();
    let corpus = load_corpus(&src).unwrap();
    let (_, u, _) = updated_pair();
    let ours = Ours::new(&cfg, None, None, 100.0).unwrap();
    let o = UpdateOpts {
        corpus: src.clone(),
        out: dir.path().join("corpus-2"),
        ours_metrics: String::new(),
        rest: None,
        gql: None,
        rps: 100.0,
    };
    // No node context: the updated entry cannot be verified and is dropped; the others stay.
    let rep = update_entries(&corpus, &Updates(vec![u]), &ours, None, "abc", &o)
        .await
        .unwrap();
    assert_eq!(rep["dropped"][0]["id"], "id0001", "{rep}");
    assert!(rep["dropped"][0]["reason"]
        .as_str()
        .unwrap()
        .starts_with("node-unverified"));
    assert_eq!(rep["accepted"], json!([]));
    let c = load_corpus(&o.out).unwrap();
    assert_eq!(
        c.entries.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["id0000", "id0002"]
    );
    assert_eq!(rep["manifest_sha256"], json!(c.manifest_sha256));
    // Only the updated entry was asked (twice: before and after the node check).
    assert_eq!(calls.lock().unwrap().len(), 2);
    // The source corpus is untouched.
    assert_eq!(std::fs::read(src.join("manifest.json")).unwrap(), before);
}

#[test]
fn m3_update_writes_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let shapes = learn_shapes(&[rec(0)]);
    let out = dir.path().join("new");
    let sha = write_corpus_atomic(&out, &corpus_of(2), &shapes).unwrap();
    assert_eq!(load_corpus(&out).unwrap().manifest_sha256, sha);
    // An existing directory is never written into.
    let before = std::fs::read(out.join("manifest.json")).unwrap();
    assert!(write_corpus_atomic(&out, &corpus_of(3), &shapes).is_err());
    assert_eq!(std::fs::read(out.join("manifest.json")).unwrap(), before);
    // A corpus that does not verify (two entries with one id) is never published, and the
    // staging directory is gone.
    let mut dup = corpus_of(2);
    dup[1].id = dup[0].id.clone();
    let bad = dir.path().join("bad");
    let err = write_corpus_atomic(&bad, &dup, &shapes)
        .unwrap_err()
        .to_string();
    assert!(err.contains("does not verify"), "{err}");
    assert!(!bad.exists());
    let left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(left, ["new"], "{left:?}");
}

// ---------------------------------------------------------------------------------------------
// Fix round 2 (PR #122 re-review): L-a, L-b, L-c
// ---------------------------------------------------------------------------------------------

fn upd(id: &str, old: &str, new: &str, pr: u64) -> Update {
    Update {
        id: id.into(),
        old_sha256: old.into(),
        new_sha256: new.into(),
        reason: "synthetic".into(),
        pr,
    }
}

#[test]
fn la_a_replaced_answer_with_ours_build_unknown_is_golden_config() {
    let (e, u, new) = updated_pair();
    let shapes = learn_shapes(&[rec(1)]);
    let us = Updates(vec![u]);
    let unknown = Build::Unknown("ours' build is unknown".into());
    // The old answer the manifest replaces, ours' build unreadable: may be a revert, never a
    // match.
    let j = judge(&e, &live(&e.answer), &us, &unknown, &shapes);
    assert_eq!(j.class, "golden-config");
    let note = j.note.unwrap();
    assert!(note.contains("pr87") && note.contains("unknown"), "{note}");
    // The new answer with the build unknown stays a config error, never allowlisted.
    assert_eq!(
        judge(&e, &live(&new), &us, &unknown, &shapes).class,
        "golden-config"
    );
    // Another known build (not restarted yet): the old answer is still right.
    let other = Build::Other("ours runs def".into());
    assert_eq!(
        judge(&e, &live(&e.answer), &us, &other, &shapes).class,
        "match"
    );
}

#[tokio::test]
async fn lb_chained_updates_are_a_config_fail_until_golden_update() {
    let (e, _, new) = updated_pair();
    let (a, b, c) = (e.sha256.clone(), new.sha256(), sha('c'));
    let chain = Updates(vec![upd(&e.id, &a, &b, 1), upd(&e.id, &b, &c, 2)]);
    // The manifest itself is valid; a cycle is not.
    let toml_of = |us: &[Update]| {
        let mut t = format!("format = \"{UPDATE_FORMAT}\"\n");
        for u in us {
            t += &format!(
                "[[update]]\nid = \"{}\"\nold_sha256 = \"{}\"\nnew_sha256 = \"{}\"\nreason = \"r\"\npr = {}\n",
                u.id, u.old_sha256, u.new_sha256, u.pr
            );
        }
        t
    };
    assert_eq!(Updates::parse(&toml_of(&chain.0)).unwrap().0.len(), 2);
    let cyc = [upd(&e.id, &a, &b, 1), upd(&e.id, &b, &a, 2)];
    let errs = Updates::parse(&toml_of(&cyc)).unwrap_err();
    assert!(errs.iter().any(|x| x.contains("cycle")), "{errs:?}");
    // The corpus still at A: a config error naming the id.
    let errs = pending_chains(std::slice::from_ref(&e), &chain);
    assert_eq!(errs.len(), 1);
    assert!(
        errs[0].contains(&e.id) && errs[0].contains("pr1 -> pr2"),
        "{errs:?}"
    );
    // At B (after `golden update` of pr1): one hop, no error.
    let at_b = Entry {
        sha256: b.clone(),
        ..e.clone()
    };
    assert!(pending_chains(&[at_b], &chain).is_empty());
    // Ours answering B (a revert of pr2) is never explained by pr1 alone.
    let shapes = learn_shapes(&[rec(1)]);
    assert_eq!(
        judge(&e, &live(&new), &chain, &Build::Same, &shapes).class,
        "golden-config"
    );
    // The replay: one config line, nothing asked.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cfg = cfg_for(&compat_mock(calls.clone()).await);
    let dir = tempfile::tempdir().unwrap();
    write_corpus(dir.path(), &corpus_of(3), &learn_shapes(&[rec(0)])).unwrap();
    let corpus = load_corpus(dir.path()).unwrap();
    let o = ReplayOpts {
        corpus: dir.path().to_path_buf(),
        slice: 3,
        slot: 0,
        ours_metrics: None,
        rest: None,
        gql: None,
        rps: 100.0,
    };
    let mut out = Vec::new();
    replay_corpus(&cfg, &o, &corpus, &chain, &Build::Same, &mut out)
        .await
        .unwrap();
    let text = String::from_utf8(out).unwrap();
    assert_eq!(text.lines().count(), 1, "{text}");
    let l: Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(l["outcomes"][0]["class"], "golden-config");
    assert!(l.to_string().contains("golden-update id0001"), "{l}");
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lb_golden_update_follows_a_chain_to_its_last_answer() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cfg = cfg_for(&compat_mock(calls.clone()).await);
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("corpus");
    write_corpus(&src, &corpus_of(3), &learn_shapes(&[rec(0)])).unwrap();
    let corpus = load_corpus(&src).unwrap();
    let (e, _, new) = updated_pair();
    let ours = Ours::new(&cfg, None, None, 100.0).unwrap();
    let run = |us: Updates, out: &str| {
        let o = UpdateOpts {
            corpus: src.clone(),
            out: dir.path().join(out),
            ours_metrics: String::new(),
            rest: None,
            gql: None,
            rps: 100.0,
        };
        let (corpus, ours) = (&corpus, &ours);
        async move {
            update_entries(corpus, &us, ours, None, "abc", &o)
                .await
                .unwrap()
        }
    };
    // A -> B -> ours' answer: ours is checked against the last hash only, and goes on to the
    // node check (no node here, so dropped there), not refused as "not the update" of pr1.
    let to_last = Updates(vec![
        upd(&e.id, &e.sha256, &sha('b'), 1),
        upd(&e.id, &sha('b'), &new.sha256(), 2),
    ]);
    let rep = run(to_last, "out-1").await;
    let d = &rep["dropped"][0];
    assert_eq!(
        (d["id"].clone(), d["pr"].clone(), d["chain"].clone()),
        (json!("id0001"), json!(2), json!([1, 2])),
        "{rep}"
    );
    assert!(
        d["reason"].as_str().unwrap().starts_with("node-unverified"),
        "{rep}"
    );
    // A -> ours' answer -> C: ours gives the middle answer, which pr2 replaced: dropped.
    let past = Updates(vec![
        upd(&e.id, &e.sha256, &new.sha256(), 1),
        upd(&e.id, &new.sha256(), &sha('c'), 2),
    ]);
    let rep = run(past, "out-2").await;
    let why = rep["dropped"][0]["reason"].as_str().unwrap();
    assert!(
        why.starts_with("not-the-update") && why.contains(&sha('c')),
        "{rep}"
    );
}

#[test]
fn lc_golden_update_needs_ours_to_be_a_node_pairs_a() {
    let mut cfg = cfg_for("http://127.0.0.1:9");
    let err = update_ours(&cfg, Some("compat"), None, 1.0)
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("not the A side"), "{err}");
    assert!(update_ours(&cfg, None, None, 1.0).is_err());
    cfg.pairs = vec![("compat".into(), "node".into())];
    assert_eq!(
        update_ours(&cfg, Some("compat"), None, 1.0)
            .unwrap()
            .rest
            .unwrap()
            .name,
        "compat"
    );
    // A peer of the same kind without a node pair is refused by name.
    let mut two = two_compat_cfg("http://127.0.0.1:9", "http://127.0.0.1:8");
    two.pairs = vec![("compat".into(), "node".into())];
    assert!(update_ours(&two, Some("a-peer"), None, 1.0).is_err());
    assert!(update_ours(&two, Some("compat"), None, 1.0).is_ok());
}
