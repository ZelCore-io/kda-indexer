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
    assert!(build_check("abc123", Some("abc123")).is_ok());
    assert!(build_check("abc123", Some("def456")).is_err());
    assert!(build_check("abc123", None).is_err());
    assert!(build_check("abc123-dirty", Some("abc123-dirty")).is_err());
    assert!(build_check("unknown", Some("unknown")).is_err());
}

#[test]
fn judge_classes() {
    let e = accept(&rec(1)).unwrap();
    let shapes = learn_shapes(&[rec(1), rec(2)]);
    let none = Updates::default();
    let ok: Result<(), String> = Ok(());
    let j = |l: &Live, u: &Updates, b: &Result<(), String>| judge(&e, l, u, b, &shapes);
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
        j(&live(&changed), &u, &Err("other build".into())).class,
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
