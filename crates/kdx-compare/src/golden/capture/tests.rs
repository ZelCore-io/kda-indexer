use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Mutex;

use axum::extract::{OriginalUri, State};
use axum::routing::{get, post};
use axum::{Json, Router};

use super::*;

const OLD: &str = "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I";
const FRESH: &str = "52Y42c5uOZc32EKgh6UEqKNMDtI_P4tnpjoqyWl2cRA";
const TIP: u64 = 5000;

/// Every request a mock saw (path and query, or the GraphQL body).
type Calls = Arc<Mutex<Vec<String>>>;

async fn serve(app: Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}

/// A compat or chainweb-data side: `/txs/recent` at the tip, `/txs/tx` with the height of the
/// key (FRESH is near the tip), anything else `[]`. `tag` marks the side in the bodies.
async fn rest_mock(tag: &'static str, calls: Calls) -> String {
    let app = Router::new()
        .fallback(get(
            |State((tag, calls)): State<(&'static str, Calls)>, OriginalUri(u): OriginalUri| async move {
                let pq = u.path_and_query().map(|x| x.to_string()).unwrap_or_default();
                calls.lock().unwrap().push(pq.clone());
                if pq.starts_with("/txs/recent") {
                    return Json(json!([{ "height": TIP, "side": tag }]));
                }
                if pq.starts_with("/txs/tx") {
                    let h = if pq.contains(FRESH) { TIP - 10 } else { 100 };
                    return Json(json!([{ "blockHeight": h, "side": tag }]));
                }
                Json(json!([]))
            },
        ))
        .with_state((tag, calls));
    serve(app).await
}

/// A chainweb-data side that answers status `fail` on everything but `/txs/recent` while
/// `fail` is not 0.
async fn flaky_rest_mock(tag: &'static str, calls: Calls, fail: Arc<AtomicU16>) -> String {
    let app = Router::new()
        .fallback(get(
            |State((tag, calls, fail)): State<(&'static str, Calls, Arc<AtomicU16>)>,
             OriginalUri(u): OriginalUri| async move {
                let pq = u
                    .path_and_query()
                    .map(|x| x.to_string())
                    .unwrap_or_default();
                calls.lock().unwrap().push(pq.clone());
                if pq.starts_with("/txs/recent") {
                    return (
                        axum::http::StatusCode::OK,
                        Json(json!([{ "height": TIP, "side": tag }])),
                    );
                }
                let st = fail.load(Ordering::Relaxed);
                if st != 0 {
                    return (
                        axum::http::StatusCode::from_u16(st).unwrap(),
                        Json(json!({"err": "busy"})),
                    );
                }
                if pq.starts_with("/txs/tx") {
                    return (
                        axum::http::StatusCode::OK,
                        Json(json!([{ "blockHeight": 100, "side": tag }])),
                    );
                }
                (axum::http::StatusCode::OK, Json(json!([])))
            },
        ))
        .with_state((tag, calls, fail));
    serve(app).await
}

async fn gql_mock(tag: &'static str, calls: Calls) -> String {
    let app = Router::new()
        .route(
            "/graphql",
            post(
                |State((tag, calls)): State<(&'static str, Calls)>, Json(body): Json<Value>| async move {
                    calls.lock().unwrap().push(body.to_string());
                    let q = body["query"].as_str().unwrap_or("");
                    if q.contains("lastBlockHeight") {
                        return Json(json!({ "data": { "lastBlockHeight": TIP } }));
                    }
                    Json(json!({ "data": { "transaction": { "result": { "height": 100 } }, "side": tag } }))
                },
            ),
        )
        .with_state((tag, calls));
    serve(app).await
}

struct Env {
    cfg: CompareConfig,
    calls: BTreeMap<&'static str, Calls>,
    dir: tempfile::TempDir,
}

async fn env() -> Env {
    env_with(None).await
}

/// `fail`: chainweb-data answers that status (but for `/txs/recent`) while it is not 0.
async fn env_with(fail: Option<Arc<AtomicU16>>) -> Env {
    let mut calls = BTreeMap::new();
    for k in ["compat", "cwd", "gql", "oracle"] {
        calls.insert(k, Calls::default());
    }
    let compat = rest_mock("ours", calls["compat"].clone()).await;
    let cwd = match fail {
        Some(f) => flaky_rest_mock("stock", calls["cwd"].clone(), f).await,
        None => rest_mock("stock", calls["cwd"].clone()).await,
    };
    let gql = gql_mock("ours", calls["gql"].clone()).await;
    let oracle = gql_mock("stock", calls["oracle"].clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path().join("compare-out");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
timeout_ms = 5000
pairs = [["compat", "cwd"], ["gql", "oracle"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "http://127.0.0.1:9"
timeout_ms = 500
[targets.compat]
url = "{compat}"
kind = "kda_indexer_compat"
[targets.cwd]
url = "{cwd}"
kind = "chainweb_data"
[targets.gql]
url = "{gql}/graphql"
kind = "kda_indexer_graphql"
[targets.oracle]
url = "{oracle}/graphql"
kind = "graphql_oracle"
max_height = 999999999
"#
    ))
    .unwrap();
    Env { cfg, calls, dir }
}

fn log_line(listener: &str, method: &str, uri: &str, gql: Option<Value>, local: bool) -> String {
    let mut v = json!({"t": 1, "listener": listener, "method": method, "uri": uri, "status": 200});
    if let Some(g) = gql {
        v["gql"] = g;
    }
    if local {
        v["local"] = json!(true);
    }
    v.to_string() + "\n"
}

fn write_log(dir: &Path) -> PathBuf {
    let p = dir.join("requests.jsonl");
    let mut s = String::new();
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/tx?requestkey={OLD}"),
        None,
        false,
    );
    // The same request again, later (t = 7): the merged record keeps the newest time.
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/tx?requestkey={OLD}"),
        None,
        false,
    )
    .replace("\"t\":1", "\"t\":7");
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/tx?requestkey={FRESH}"),
        None,
        false,
    );
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/txs?requestkey={OLD}"),
        None,
        false,
    );
    s += &log_line("compat", "GET", "/txs/recent", None, false);
    s += &log_line(
        "compat",
        "GET",
        "/txs/account/fluxteam?limit=20",
        None,
        false,
    );
    s += &log_line("compat", "GET", "/stats", None, true);
    s += &log_line(
        "graphql",
        "POST",
        "/graphql",
        Some(
            json!({"query": "query T($rk: String!) { transaction(requestKey: $rk) { result { ... on TransactionResult { height } } } }", "variables": {"rk": OLD}}),
        ),
        false,
    );
    s += &log_line(
        "graphql",
        "POST",
        "/graphql",
        Some(json!({"query": "{ lastBlockHeight }"})),
        false,
    );
    std::fs::write(&p, s).unwrap();
    p
}

/// `run`, with the oracle's 1 r/s cap swapped for a fast limiter (the cap is tested on its own).
async fn go(cfg: &CompareConfig, o: Opts) -> anyhow::Result<()> {
    let mut p = pairs(cfg, &o)?;
    if let Some(g) = p.gql.as_mut() {
        g.stock = g.stock.clone().with_test_limiter(500.0);
    }
    run_with_pairs(cfg, o, p).await
}

fn manifest(o: &Opts) -> Value {
    serde_json::from_str(&std::fs::read_to_string(o.out.join("manifest.json")).unwrap()).unwrap()
}

/// Moves the end of the last run in the manifest back by an hour: its pause has passed.
fn pause_has_passed(o: &Opts) {
    let mut m = manifest(o);
    let runs = m["runs"].as_array_mut().unwrap();
    let last = runs.last_mut().unwrap();
    let ended = last["ended_ms"].as_u64().unwrap();
    last["ended_ms"] = json!(ended - 3_600_000);
    std::fs::write(
        o.out.join("manifest.json"),
        serde_json::to_string_pretty(&m).unwrap(),
    )
    .unwrap();
}

fn opts(e: &Env, log: PathBuf) -> Opts {
    Opts {
        out: e.dir.path().join("golden"),
        logs: vec![log],
        edges: false,
        rps_ours: 500.0,
        rps_oracle: 500.0,
        rps_cwd: 500.0,
        ..Opts::default()
    }
}

fn read_jsonl(p: &Path) -> Vec<Value> {
    std::fs::read_to_string(p)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn hits(c: &Calls, needle: &str) -> usize {
    c.lock()
        .unwrap()
        .iter()
        .filter(|x| x.contains(needle))
        .count()
}

#[tokio::test]
async fn capture_writes_raw_answers_per_family_and_a_manifest() {
    let e = env().await;
    let log = write_log(e.dir.path());
    let o = opts(&e, log);
    go(&e.cfg, o.clone()).await.unwrap();

    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(o.out.join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(m["format"], FORMAT);
    assert_eq!(m["status"], "complete");
    assert_eq!(m["bound_height"], TIP - 1000);
    assert_eq!(m["tips_at_plan"]["cwd"], TIP);
    assert_eq!(m["tips_at_plan"]["oracle"], TIP);
    assert!(m["tips_at_plan"]["node"].is_null());
    // Merged while reading the log: the filter sees one candidate per unique request.
    assert_eq!(m["plan"]["filter"]["duplicates"], 0);
    assert_eq!(m["plan"]["sources"][0]["lines"], 8);
    assert_eq!(m["plan"]["sources"][0]["candidates"], 7);
    assert_eq!(m["targets"]["graphql"]["rps_stock"], 1.0);
    assert_eq!(m["plan"]["filter"]["rewritten"], 0);
    assert_eq!(m["plan"]["source_skips"]["log: local"], 1);
    assert_eq!(m["plan"]["selected"], 4);
    // Per family: selected, allowlisted, excluded with the reasons.
    let pf = &m["plan"]["filter"]["per_family"];
    assert_eq!(pf["rest-tx"]["selected"], 2);
    assert_eq!(pf["rest-txs"]["selected"], 1);
    assert_eq!(pf["gql-transaction"]["selected"], 1);
    assert_eq!(
        pf["rest-account"]["excluded"]["rest-account: route not on the stock allowlist"],
        1
    );

    // REST: the old key captured on both sides, raw.
    let tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
    assert_eq!(tx.len(), 1);
    let r = &tx[0];
    assert_eq!(r["count"], 2);
    assert_eq!(r["last_seen_ms"], 7);
    assert_eq!(r["maturity"], "height-checked");
    assert_eq!(r["stock_over_bound"], false);
    assert_eq!(r["pins"], json!(["requestkey"]));
    assert_eq!(r["bound_height"], TIP - 1000);
    assert_eq!(r["tips"]["compat"], TIP);
    assert_eq!(r["ours"]["status"], 200);
    assert_eq!(r["ours"]["target"], "compat");
    assert_eq!(r["stock"]["target"], "cwd");
    let body = r["stock"]["body"].as_str().unwrap();
    assert!(body.contains("\"side\":\"stock\""), "{body}");
    assert_eq!(
        r["stock"]["body_sha256"],
        hex::encode(Sha256::digest(body.as_bytes()))
    );
    assert_eq!(r["stock"]["max_height"], 100);

    // The account list is not on the stock allowlist: sent to neither side.
    assert!(!o.out.join("families/rest-account.jsonl").exists());
    assert_eq!(hits(&e.calls["cwd"], "/txs/account"), 0);
    assert_eq!(hits(&e.calls["compat"], "/txs/account"), 0);

    // The fresh key: ours asked, stock never.
    let imm = read_jsonl(&o.out.join("immature.jsonl"));
    assert_eq!(imm.len(), 1);
    assert!(imm[0]["request"]["path"].as_str().unwrap().contains(FRESH));
    assert!(imm[0].get("stock").is_none());
    assert_eq!(hits(&e.calls["compat"], FRESH), 1);
    assert_eq!(hits(&e.calls["cwd"], FRESH), 0);

    // GraphQL: the transaction on both sides; lastBlockHeight only as the tip read.
    let g = read_jsonl(&o.out.join("families/gql-transaction.jsonl"));
    assert_eq!(g.len(), 1);
    assert_eq!(g[0]["stock"]["target"], "oracle");
    assert!(g[0]["stock"]["body"].as_str().unwrap().contains("stock"));
    assert_eq!(hits(&e.calls["oracle"], "transaction"), 1);
    // Excluded: never sent (only the tip reads hit /txs/recent).
    assert_eq!(hits(&e.calls["cwd"], "/stats"), 0);

    // File hashes in the manifest match the files.
    let f = &m["files"]["families/rest-tx.jsonl"];
    let bytes = std::fs::read(o.out.join("families/rest-tx.jsonl")).unwrap();
    assert_eq!(f["sha256"], hex::encode(Sha256::digest(&bytes)));
    assert_eq!(f["lines"], 1);
    assert_eq!(m["records_per_family"]["rest-tx.jsonl"], 1);

    // A second run resumes: nothing is sent again but the tip reads.
    let before = e.calls["cwd"].lock().unwrap().len();
    go(&e.cfg, o.clone()).await.unwrap();
    let after: Vec<String> = e.calls["cwd"].lock().unwrap()[before..].to_vec();
    assert!(
        after.iter().all(|c| c.starts_with("/txs/recent")),
        "{after:?}"
    );
    assert_eq!(read_jsonl(&o.out.join("families/rest-tx.jsonl")).len(), 1);
    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(o.out.join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(m["runs"].as_array().unwrap().len(), 2);
    assert_eq!(m["status"], "complete");
}

#[tokio::test]
async fn plan_only_sends_nothing_but_tip_reads() {
    let e = env().await;
    let log = write_log(e.dir.path());
    let mut o = opts(&e, log);
    o.plan_only = true;
    o.edges = true;
    o.bound_height = Some(3000);
    go(&e.cfg, o.clone()).await.unwrap();
    let plan = read_jsonl(&o.out.join("plan.jsonl"));
    assert!(plan.iter().any(|i| i["source"] == "edge"));
    assert!(plan
        .iter()
        .all(|i| i["family"].as_str().unwrap().starts_with("rest-")
            || i["family"].as_str().unwrap().starts_with("gql-")));
    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(o.out.join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(m["status"], "planned");
    assert_eq!(m["bound_height"], 3000);
    assert_eq!(m["bound_from"], "flag");
    assert!(!o.out.join("immature.jsonl").exists());
    for (k, c) in &e.calls {
        for x in c.lock().unwrap().iter() {
            assert!(
                x.starts_with("/txs/recent") || x.contains("lastBlockHeight"),
                "{k}: {x}"
            );
        }
    }
}

#[tokio::test]
async fn a_cut_line_is_sealed_before_appending() {
    let e = env().await;
    let log = write_log(e.dir.path());
    let o = opts(&e, log);
    go(&e.cfg, o.clone()).await.unwrap();
    // Cut the last line of a family file, as a kill mid-write would.
    let p = o.out.join("families/rest-tx.jsonl");
    let text = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, &text[..text.len() / 2]).unwrap();
    go(&e.cfg, o.clone()).await.unwrap();
    let text = std::fs::read_to_string(&p).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "the cut line is dropped, a fresh full one follows"
    );
    assert!(serde_json::from_str::<Value>(lines[0]).is_ok());
}

#[test]
fn max_height_reads_every_height_field() {
    let v = json!({"data": {"a": [{"height": 5}, {"blockHeight": "9"}], "b": {"height": 7}}});
    assert_eq!(max_height(&v), Some(9));
    assert_eq!(max_height(&json!([])), None);
}

#[test]
fn family_file_names_are_safe() {
    assert_eq!(
        family_file("gql-events+transactions"),
        "gql-events_transactions.jsonl"
    );
    assert_eq!(family_file("rest-tx"), "rest-tx.jsonl");
}

#[test]
fn bodies_that_are_not_text_are_kept_as_base64() {
    assert_eq!(body_json(b"ok"), json!("ok"));
    assert_eq!(body_json(&[0xff, 0x00]), json!({"base64": "/wA="}));
}

// ---- S1: the oracle's rate ----

#[tokio::test]
async fn the_oracle_is_never_asked_faster_than_one_request_a_second() {
    assert_eq!(Opts::default().rps_oracle, 1.0);
    assert_eq!(Opts::default().rps_cwd, 1.0);
    let e = env().await;
    let log = write_log(e.dir.path());
    let mut o = opts(&e, log);
    // Asked for 5 r/s (and 500): the limiter still spaces requests by a second.
    for asked in [5.0, 500.0] {
        o.rps_oracle = asked;
        let p = pairs(&e.cfg, &o).unwrap();
        let g = p.gql.unwrap();
        assert!(
            g.stock.limiter_interval() >= std::time::Duration::from_secs(1),
            "asked {asked}: {:?}",
            g.stock.limiter_interval()
        );
    }
    // A lower rate is kept, and so is a lower one set on the target in the config.
    o.rps_oracle = 0.5;
    let g = pairs(&e.cfg, &o).unwrap().gql.unwrap();
    assert_eq!(
        g.stock.limiter_interval(),
        std::time::Duration::from_secs(2)
    );
    let mut cfg = e.cfg.clone();
    cfg.targets.get_mut("oracle").unwrap().rate_rps = Some(0.25);
    o.rps_oracle = 1.0;
    let g = pairs(&cfg, &o).unwrap().gql.unwrap();
    assert_eq!(
        g.stock.limiter_interval(),
        std::time::Duration::from_secs(4)
    );
    assert_eq!(oracle_rps(&e.cfg, "oracle", 5.0), 1.0);
}

// ---- S2: failures are retried, not stored as final ----

fn key_of(r: &Value) -> String {
    r["id"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn a_failed_answer_goes_to_retry_and_a_rerun_asks_again() {
    let fail = Arc::new(AtomicU16::new(500));
    let e = env_with(Some(fail.clone())).await;
    let log = write_log(e.dir.path());
    let o = opts(&e, log);
    go(&e.cfg, o.clone()).await.unwrap();

    // The two chainweb-data items (tx, txs) answered 500: not records, not done.
    let retry = read_jsonl(&o.out.join("retry.jsonl"));
    assert_eq!(retry.len(), 2);
    assert!(retry.iter().all(|r| r["stock"]["status"] == 500));
    assert!(!o.out.join("families/rest-tx.jsonl").exists());
    assert!(!o.out.join("families/rest-txs.jsonl").exists());
    // GraphQL was not affected.
    assert_eq!(
        read_jsonl(&o.out.join("families/gql-transaction.jsonl")).len(),
        1
    );
    let m = manifest(&o);
    assert_eq!(m["status"], "partial");
    assert_eq!(m["retry_pending"], 2);
    assert_eq!(m["runs"][0]["failed_to_retry"], 2);
    assert_eq!(m["runs"][0]["stock_errors"], 2);

    // chainweb-data recovers: the rerun asks for exactly those two again.
    fail.store(0, Ordering::Relaxed);
    let before = e.calls["cwd"].lock().unwrap().len();
    go(&e.cfg, o.clone()).await.unwrap();
    let asked: Vec<String> = e.calls["cwd"].lock().unwrap()[before..]
        .iter()
        .filter(|c| !c.starts_with("/txs/recent"))
        .cloned()
        .collect();
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!(read_jsonl(&o.out.join("families/rest-tx.jsonl")).len(), 1);
    assert_eq!(read_jsonl(&o.out.join("families/rest-txs.jsonl")).len(), 1);
    let m = manifest(&o);
    assert_eq!(m["status"], "complete");
    assert_eq!(m["retry_pending"], 0);
    // Nothing more to ask on a third run.
    let before = e.calls["cwd"].lock().unwrap().len();
    go(&e.cfg, o.clone()).await.unwrap();
    assert!(e.calls["cwd"].lock().unwrap()[before..]
        .iter()
        .all(|c| c.starts_with("/txs/recent")));
    let ids: Vec<String> = read_jsonl(&o.out.join("families/rest-tx.jsonl"))
        .iter()
        .map(key_of)
        .collect();
    assert_eq!(ids.len(), 1);
}

#[tokio::test]
async fn an_item_that_keeps_failing_is_kept_after_the_last_attempt() {
    let fail = Arc::new(AtomicU16::new(500));
    let e = env_with(Some(fail)).await;
    let log = write_log(e.dir.path());
    let o = opts(&e, log);
    for run in 1..MAX_ATTEMPTS {
        go(&e.cfg, o.clone()).await.unwrap();
        assert_eq!(manifest(&o)["status"], "partial", "run {run}");
    }
    go(&e.cfg, o.clone()).await.unwrap();
    let m = manifest(&o);
    assert_eq!(m["status"], "complete", "nothing is left to retry");
    assert_eq!(m["retry_pending"], 0);
    assert_eq!(m["runs"][2]["persistent_failures"], 2);
    let tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
    assert_eq!(tx.len(), 1);
    assert_eq!(tx[0]["persistent_failure"], true);
    assert_eq!(tx[0]["attempt"], MAX_ATTEMPTS);
    assert_eq!(tx[0]["stock"]["status"], 500);
}

#[tokio::test]
async fn the_run_stops_as_partial_after_consecutive_failures_on_a_target() {
    let fail = Arc::new(AtomicU16::new(500));
    let e = env_with(Some(fail)).await;
    let log = write_log(e.dir.path());
    let mut o = opts(&e, log);
    o.concurrency = 1;
    o.max_consecutive_failures = 1;
    go(&e.cfg, o.clone()).await.unwrap();
    let m = manifest(&o);
    assert_eq!(m["status"], "partial");
    assert!(m["runs"][0]["stopped_on"]
        .as_str()
        .unwrap()
        .starts_with("cwd"));
    // The second chainweb-data item was never sent (the fresh key never goes to stock).
    assert_eq!(hits(&e.calls["cwd"], &format!("requestkey={OLD}")), 1);
    assert_eq!(read_jsonl(&o.out.join("retry.jsonl")).len(), 1);
}

/// A chainweb-data side that answers `/txs/recent` at once and holds every other request for
/// two seconds (longer than the test's client timeout).
async fn slow_rest_mock(calls: Calls) -> String {
    let app = Router::new()
        .fallback(get(
            |State(calls): State<Calls>, OriginalUri(u): OriginalUri| async move {
                let pq = u
                    .path_and_query()
                    .map(|x| x.to_string())
                    .unwrap_or_default();
                calls.lock().unwrap().push(pq.clone());
                if !pq.starts_with("/txs/recent") {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
                Json(json!([{ "height": TIP, "blockHeight": 100, "side": "stock" }]))
            },
        ))
        .with_state(calls);
    serve(app).await
}

#[tokio::test]
async fn a_stock_timeout_is_final_and_never_asked_again() {
    let mut e = env().await;
    e.cfg.timeout_ms = 300;
    let slow = slow_rest_mock(e.calls["cwd"].clone()).await;
    e.cfg.targets.get_mut("cwd").unwrap().url = slow.parse().unwrap();
    // Two chainweb-data items: the first timeout stops the run before the second is sent.
    let log = e.dir.path().join("two.jsonl");
    std::fs::write(
        &log,
        log_line(
            "compat",
            "GET",
            &format!("/txs/tx?requestkey={OLD}"),
            None,
            false,
        ) + &log_line(
            "compat",
            "GET",
            &format!("/txs/txs?requestkey={OLD}"),
            None,
            false,
        ),
    )
    .unwrap();
    let mut o = opts(&e, log);
    o.concurrency = 1;
    go(&e.cfg, o.clone()).await.unwrap();
    assert_eq!(hits(&e.calls["cwd"], "/txs/txs?requestkey"), 0);
    assert!(!o.out.join("families/rest-txs.jsonl").exists());

    // A record at once: no retry line, marked as a persistent failure on the first attempt.
    assert!(read_jsonl(&o.out.join("retry.jsonl")).is_empty());
    let tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
    assert_eq!(tx.len(), 1);
    assert_eq!(tx[0]["persistent_failure"], true);
    assert_eq!(tx[0]["stock_timeout"], true);
    assert_eq!(tx[0]["attempt"], 1);
    assert_eq!(tx[0]["stock"]["timeout"], true);
    let m = manifest(&o);
    assert_eq!(m["status"], "partial");
    assert_eq!(m["runs"][0]["stopped_on"], STOPPED_ON_STOCK_TIMEOUT);
    assert_eq!(m["runs"][0]["stop_detail"], "cwd: timeout");
    assert_eq!(m["retry_pending"], 0);
    assert_eq!(m["runs"][0]["persistent_failures"], 1);

    // A rerun straight away is refused, and sends nothing at all.
    let before = e.calls["cwd"].lock().unwrap().len();
    let err = go(&e.cfg, o.clone()).await.unwrap_err().to_string();
    assert!(err.contains("pause are left"), "{err}");
    assert_eq!(e.calls["cwd"].lock().unwrap().len(), before);
    assert_eq!(manifest(&o)["runs"].as_array().unwrap().len(), 1);

    // After the pause a rerun never asks for the timed-out item again (here it stops on the
    // other one).
    pause_has_passed(&o);
    go(&e.cfg, o.clone()).await.unwrap();
    assert_eq!(
        e.calls["cwd"].lock().unwrap()[before..]
            .iter()
            .filter(|c| c.starts_with("/txs/tx?"))
            .count(),
        0
    );
    assert_eq!(read_jsonl(&o.out.join("families/rest-tx.jsonl")).len(), 1);
}

/// Four requests are queued for one target at once (`--concurrency 4`) and the target times out
/// every time. The third timeout sets the pause, and the fourth request, already queued, must
/// read it instead of starting at once (it used to be checked before the wait for the target's
/// slot). The pause is 120 s, so the run is cut after a few seconds.
#[tokio::test]
async fn a_request_queued_behind_timeouts_waits_for_the_pause_they_set() {
    let mut e = env().await;
    e.cfg.timeout_ms = 300;
    let slow = slow_rest_mock(e.calls["compat"].clone()).await;
    e.cfg.targets.get_mut("compat").unwrap().url = slow.parse().unwrap();
    let keys = [
        OLD,
        "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9A",
        "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9B",
        "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9C",
    ];
    let log = e.dir.path().join("four.jsonl");
    let lines: String = keys
        .iter()
        .map(|k| {
            log_line(
                "compat",
                "GET",
                &format!("/txs/tx?requestkey={k}"),
                None,
                false,
            )
        })
        .collect();
    std::fs::write(&log, lines).unwrap();
    let mut o = opts(&e, log);
    o.concurrency = 4;
    let run = tokio::time::timeout(std::time::Duration::from_secs(4), go(&e.cfg, o)).await;
    // Still waiting out the pause when the clock ran out (three timeouts take about a second).
    assert!(
        run.is_err(),
        "the fourth request did not wait for the pause"
    );
    assert_eq!(hits(&e.calls["compat"], "/txs/tx?requestkey"), 3);
}

#[tokio::test]
async fn a_gateway_error_from_stock_stops_the_run_and_502_504_are_final() {
    for (status, final_) in [(502u16, true), (504, true), (503, false)] {
        let fail = Arc::new(AtomicU16::new(status));
        let e = env_with(Some(fail)).await;
        let mut o = opts(&e, write_log(e.dir.path()));
        o.concurrency = 1;
        go(&e.cfg, o.clone()).await.unwrap();
        let m = manifest(&o);
        assert_eq!(m["status"], "partial", "{status}");
        assert_eq!(m["runs"][0]["stopped_on"], STOPPED_ON_STOCK_TIMEOUT);
        assert_eq!(m["runs"][0]["stop_detail"], format!("cwd: status {status}"));
        // Stopped on the first one: the second chainweb-data item was never sent (the fresh
        // key never goes to stock).
        assert_eq!(
            hits(&e.calls["cwd"], &format!("requestkey={OLD}")),
            1,
            "{status}"
        );
        let mut tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
        tx.extend(read_jsonl(&o.out.join("families/rest-txs.jsonl")));
        let retry = read_jsonl(&o.out.join("retry.jsonl"));
        if final_ {
            // Like a timeout: a record at once, never asked again.
            assert_eq!(tx.len(), 1, "{status}");
            assert_eq!(tx[0]["stock_timeout"], true);
            assert!(retry.is_empty());
        } else {
            // 503 stops the run, but the item stays to retry on a later run.
            assert!(tx.is_empty());
            assert_eq!(retry.len(), 1);
        }
    }
}

#[tokio::test]
async fn a_500_from_stock_is_still_retried_not_final() {
    // The retry path (500 goes to retry.jsonl, the run goes on) is kept for other 5xx.
    let fail = Arc::new(AtomicU16::new(500));
    let e = env_with(Some(fail)).await;
    let o = opts(&e, write_log(e.dir.path()));
    go(&e.cfg, o.clone()).await.unwrap();
    assert_eq!(read_jsonl(&o.out.join("retry.jsonl")).len(), 2);
    assert!(read_jsonl(&o.out.join("families/rest-tx.jsonl")).is_empty());
}

#[tokio::test]
async fn edge_shapes_sent_to_stock_are_all_allowlisted() {
    let e = env().await;
    let log = e.dir.path().join("none.jsonl");
    std::fs::write(&log, "").unwrap();
    let mut o = opts(&e, log);
    o.edges = true;
    o.plan_only = true;
    go(&e.cfg, o.clone()).await.unwrap();
    let plan = read_jsonl(&o.out.join("plan.jsonl"));
    assert_eq!(plan.len(), 5);
    let m = manifest(&o);
    assert_eq!(m["plan"]["filter"]["rewritten"], 0);
    assert_eq!(m["plan"]["filter"]["excluded"], json!({}));
    let b = Bound::new(TIP - 1000, 1000);
    for it in &plan {
        let r = it["request"].to_string();
        let item: Item = serde_json::from_value(it.clone()).unwrap();
        assert_eq!(select::unsafe_for_stock(&item, b), None, "{r}");
        assert!(it.get("original").is_none(), "{r}");
    }
}

#[tokio::test]
async fn resuming_a_plan_with_unsafe_items_is_refused_until_pruned() {
    let e = env().await;
    let mut o = opts(&e, write_log(e.dir.path()));
    o.plan_only = true;
    go(&e.cfg, o.clone()).await.unwrap();
    // An old plan: an account list in a window, as an older build planned it.
    let plan_path = o.out.join("plan.jsonl");
    let mut text = std::fs::read_to_string(&plan_path).unwrap();
    let old = Item {
        id: "old-account".into(),
        family: "rest-account".into(),
        shape: "rest-account?limit,maxheight,minheight".into(),
        source: "log".into(),
        count: 1,
        last_seen_ms: None,
        request: Req::rest(&format!(
            "/txs/account/fluxteam?limit=20&minheight={}&maxheight={}",
            TIP - 2000,
            TIP - 1000
        )),
        original: None,
        pins: vec!["minheight".into(), "maxheight".into()],
        caveats: vec![],
    };
    text += &(serde_json::to_string(&old).unwrap() + "\n");
    std::fs::write(&plan_path, text).unwrap();
    o.plan_only = false;
    let err = go(&e.cfg, o.clone()).await.unwrap_err().to_string();
    assert!(err.contains("golden prune"), "{err}");
    assert_eq!(hits(&e.calls["cwd"], "/txs/account"), 0);
    // After the prune the rest runs, and the pruned item is not asked.
    let rep = super::super::prune::prune(&super::super::prune::PruneOpts {
        out: o.out.clone(),
        max_window: 20,
        edge_window: 1,
        dry_run: false,
    })
    .unwrap();
    assert_eq!(rep.dropped_total(), 1);
    go(&e.cfg, o.clone()).await.unwrap();
    assert_eq!(hits(&e.calls["cwd"], "/txs/account"), 0);
    assert_eq!(read_jsonl(&o.out.join("families/rest-tx.jsonl")).len(), 1);
    assert_eq!(manifest(&o)["status"], "complete");
}

fn cwd_target(e: &Env) -> Target {
    pairs(&e.cfg, &Opts::default()).unwrap().rest.unwrap().stock
}

#[tokio::test]
async fn a_target_is_paused_after_trouble() {
    let e = env().await;
    let cwd = cwd_target(&e);
    let oracle = pairs(&e.cfg, &Opts::default()).unwrap().gql.unwrap().stock;
    let h = Health::new(10);
    let now = Instant::now();
    let timeout = json!({"error": "timed out", "timeout": true});
    let five = json!({"status": 503});
    assert!(!failed(&json!({"status": 200})));
    assert!(failed(&five) && failed(&json!({"status": 429})) && failed(&timeout));
    assert!(!failed(&json!({"status": 404})));

    // chainweb-data: no request for at least 60 s after a timeout.
    assert!(h.pause_left(&cwd.name, now).is_none());
    h.note(&cwd, &timeout, now);
    assert!(h.pause_left(&cwd.name, now).unwrap() >= std::time::Duration::from_secs(60));
    assert!(h
        .pause_left(&cwd.name, now + std::time::Duration::from_secs(61))
        .is_none());
    // The oracle: no request for at least 120 s after a single timeout.
    h.note(&cwd, &json!({"status": 200}), now);
    h.note(&oracle, &timeout, now);
    assert!(h.pause_left(&oracle.name, now).unwrap() >= std::time::Duration::from_secs(120));
    assert!(h
        .pause_left(&oracle.name, now + std::time::Duration::from_secs(121))
        .is_none());
    // A 502, 503 or 504 from stock pauses it like a timeout; a 500 alone does not.
    for (st, paused) in [
        (502, true),
        (503, true),
        (504, true),
        (500, false),
        (429, false),
    ] {
        let h = Health::new(10);
        h.note(&cwd, &json!({ "status": st }), now);
        assert_eq!(h.pause_left(&cwd.name, now).is_some(), paused, "{st}");
    }
    // Three failures in a row pause any target, as the run mode pauses the oracle.
    let h = Health::new(10);
    let five = json!({"status": 500});
    h.note(&oracle, &five, now);
    h.note(&oracle, &five, now);
    assert!(h.pause_left(&oracle.name, now).is_none());
    h.note(&oracle, &five, now);
    assert!(h.pause_left(&oracle.name, now).unwrap() >= crate::run::BACKOFF_FIRST);
    // A good answer ends the streak.
    assert!(h.tripped().is_none());
    assert!(h.halted().is_none(), "a 500 does not stop the run");
    h.note(&oracle, &json!({"status": 200}), now);
    assert!(Health::new(1).tripped().is_none());
    let t = Health::new(2);
    t.note(&oracle, &five, now);
    assert!(t.tripped().is_none());
    t.note(&oracle, &five, now);
    assert_eq!(t.tripped().unwrap().0, oracle.name);
}

#[tokio::test]
async fn the_first_stock_timeout_or_gateway_error_halts_stock() {
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let (cwd, oracle, ours) = (
        p.rest.clone().unwrap().stock,
        p.gql.clone().unwrap().stock,
        p.rest.unwrap().ours,
    );
    let now = Instant::now();
    // Ours timing out, a 429, a 500 or a refused connection on stock: no stop.
    let h = Health::new(10);
    h.note(&ours, &json!({"error": "timed out", "timeout": true}), now);
    h.note(&cwd, &json!({"status": 429}), now);
    h.note(&cwd, &json!({"status": 500}), now);
    h.note(
        &oracle,
        &json!({"error": "connection refused", "timeout": false, "connect": true}),
        now,
    );
    assert!(h.halted().is_none());
    // The first stock timeout, 502, 503 or 504 stops it, and says which.
    for (a, what) in [
        (
            json!({"error": "timed out", "timeout": true}),
            "oracle: timeout",
        ),
        (json!({"status": 502}), "oracle: status 502"),
        (json!({"status": 503}), "oracle: status 503"),
        (json!({"status": 504}), "oracle: status 504"),
    ] {
        let h = Health::new(10);
        h.note(&oracle, &a, now);
        assert_eq!(h.halted().as_deref(), Some(what));
        // Nothing more is sent to stock (a pause is still running; this checks the gate).
        assert!(send(&cwd, &Req::rest("/txs/recent"), &h).await.is_none());
    }
    assert!(stock_gave_up(&json!({"status": 502})) && stock_gave_up(&json!({"status": 504})));
    assert!(!stock_gave_up(&json!({"status": 503})) && !stock_gave_up(&json!({"status": 500})));
}

// ---- S4: files are read in blocks ----

#[test]
fn seal_drops_a_cut_line_and_file_summary_streams() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("f.jsonl");
    // Whole lines, then a cut one longer than a read block.
    let big = "x".repeat(300_000);
    std::fs::write(
        &p,
        format!("{{\"id\":\"a\"}}\n{{\"id\":\"b\"}}\n{{\"id\":\"{big}"),
    )
    .unwrap();
    seal(&p).unwrap();
    assert_eq!(
        std::fs::read_to_string(&p).unwrap(),
        "{\"id\":\"a\"}\n{\"id\":\"b\"}\n"
    );
    // A file that ends in a newline is left alone; a single cut line empties it.
    seal(&p).unwrap();
    assert_eq!(std::fs::read(&p).unwrap().len(), 22);
    std::fs::write(&p, "{\"id\":").unwrap();
    seal(&p).unwrap();
    assert_eq!(std::fs::read(&p).unwrap().len(), 0);
    seal(&d.path().join("missing")).unwrap();

    // A summary of more than one block equals the one-shot hash.
    let mut text = String::new();
    for i in 0..40_000 {
        text += &format!("{{\"n\":{i}}}\n");
    }
    std::fs::write(&p, &text).unwrap();
    let s = file_summary(&p).unwrap();
    assert_eq!(s["lines"], 40_000);
    assert_eq!(s["bytes"], text.len());
    assert_eq!(s["sha256"], hex::encode(Sha256::digest(text.as_bytes())));
}

// ---- Fix round 2: transport errors, resume pause, tip refresher ----

/// A chainweb-data side that answers `/txs/recent` and drops the connection of every other
/// request without a response (a reset after the request was received).
async fn resetting_rest_mock(calls: Calls) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = l.accept().await.unwrap();
            let calls = calls.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = head
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_string();
                calls.lock().unwrap().push(path.clone());
                if path.starts_with("/txs/recent") {
                    let body = format!("[{{\"height\":{TIP}}}]");
                    let _ = sock
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                }
                // Anything else: dropped without an answer.
            });
        }
    });
    format!("http://{addr}")
}

fn two_item_log(e: &Env) -> PathBuf {
    let log = e.dir.path().join("two.jsonl");
    std::fs::write(
        &log,
        log_line(
            "compat",
            "GET",
            &format!("/txs/tx?requestkey={OLD}"),
            None,
            false,
        ) + &log_line(
            "compat",
            "GET",
            &format!("/txs/txs?requestkey={OLD}"),
            None,
            false,
        ),
    )
    .unwrap();
    log
}

#[tokio::test]
async fn a_transport_error_after_connecting_is_final_like_a_timeout() {
    // The two kinds of transport error, as reqwest reports them.
    let e = env().await;
    let cwd = cwd_target(&e);
    let reset = resetting_rest_mock(Calls::default()).await;
    let client = reqwest::Client::new();
    let err = client
        .get(format!("{reset}/txs/tx"))
        .send()
        .await
        .unwrap_err();
    let a = answer(&cwd, 1, Err(err.into()));
    assert_eq!(a["timeout"], false);
    assert_eq!(a["connect"], false, "{a}");
    assert!(stock_gave_up(&a) && stock_stop(&a));
    let err = client.get("http://127.0.0.1:9/").send().await.unwrap_err();
    let a = answer(&cwd, 1, Err(err.into()));
    assert_eq!(a["connect"], true, "{a}");
    assert!(failed(&a) && !stock_gave_up(&a) && !stock_stop(&a));
    // Answers stored before the flag existed keep their old reading.
    assert!(!stock_gave_up(&json!({"error": "reset", "timeout": false})));

    // Stock halts the run, and says why.
    let h = Health::new(10);
    h.note(
        &cwd,
        &json!({"error": "closed", "timeout": false, "connect": false}),
        Instant::now(),
    );
    assert_eq!(h.halted().as_deref(), Some("cwd: transport error"));
    assert!(h.pause_left("cwd", Instant::now()).is_some());
    // Ours resetting is no stock stop.
    let ours = pairs(&e.cfg, &Opts::default()).unwrap().rest.unwrap().ours;
    let h = Health::new(10);
    h.note(
        &ours,
        &json!({"error": "closed", "timeout": false, "connect": false}),
        Instant::now(),
    );
    assert!(h.halted().is_none());
}

#[tokio::test]
async fn a_reset_from_stock_stops_the_run_and_a_rerun_waits_out_the_pause() {
    let mut e = env().await;
    let reset = resetting_rest_mock(e.calls["cwd"].clone()).await;
    e.cfg.targets.get_mut("cwd").unwrap().url = reset.parse().unwrap();
    let mut o = opts(&e, two_item_log(&e));
    o.concurrency = 1;
    go(&e.cfg, o.clone()).await.unwrap();
    // The first item is a final record, the second was never sent, nothing is left to retry.
    assert_eq!(hits(&e.calls["cwd"], "/txs/tx?requestkey"), 1);
    assert_eq!(hits(&e.calls["cwd"], "/txs/txs?requestkey"), 0);
    let tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
    assert_eq!(tx.len(), 1);
    assert_eq!(tx[0]["persistent_failure"], true);
    assert_eq!(tx[0]["stock_timeout"], true);
    assert_eq!(tx[0]["stock"]["connect"], false);
    assert!(read_jsonl(&o.out.join("retry.jsonl")).is_empty());
    let m = manifest(&o);
    assert_eq!(m["status"], "partial");
    assert_eq!(m["runs"][0]["stopped_on"], STOPPED_ON_STOCK_TIMEOUT);
    assert_eq!(m["runs"][0]["stop_detail"], "cwd: transport error");

    // Straight away: refused, nothing sent (not even a tip read), manifest unchanged.
    let before = e.calls["cwd"].lock().unwrap().len();
    let err = go(&e.cfg, o.clone()).await.unwrap_err().to_string();
    assert!(err.contains("pause are left"), "{err}");
    assert_eq!(e.calls["cwd"].lock().unwrap().len(), before);
    assert_eq!(manifest(&o)["runs"].as_array().unwrap().len(), 1);

    // After the pause the rerun goes on with the item that was never sent (and stops on it).
    pause_has_passed(&o);
    go(&e.cfg, o.clone()).await.unwrap();
    assert_eq!(hits(&e.calls["cwd"], "/txs/tx?requestkey"), 1);
    assert_eq!(hits(&e.calls["cwd"], "/txs/txs?requestkey"), 1);
}

#[tokio::test]
async fn a_refused_connection_to_stock_stays_retryable_without_a_stop() {
    let e = env().await;
    let a = json!({"error": "connection refused", "timeout": false, "connect": true});
    assert!(failed(&a) && !stock_gave_up(&a) && !stock_stop(&a));
    let h = Health::new(10);
    h.note(&cwd_target(&e), &a, Instant::now());
    assert!(h.halted().is_none());
    assert!(h.pause_left("cwd", Instant::now()).is_none());
}

#[tokio::test]
async fn resume_wait_reads_the_last_run_and_the_target_it_stopped_on() {
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let run = |stopped: Value, detail: &str| {
        json!({"runs": [
            {"stopped_on": "stock-timeout", "stop_detail": "oracle: timeout", "ended_ms": 1},
            {"stopped_on": stopped, "stop_detail": detail, "ended_ms": 1_000_000},
        ]})
    };
    let t = 1_000_000u64;
    // Stock GraphQL indexer: 120 s; chainweb-data: 60 s; another or no name: the longer.
    let m = run(json!("stock-timeout"), "oracle: timeout");
    assert_eq!(
        resume_wait(&m, t + 1_000, &p),
        Some(Duration::from_secs(119))
    );
    assert_eq!(resume_wait(&m, t + 120_000, &p), None);
    let m = run(json!("stock-timeout"), "cwd: transport error");
    assert_eq!(
        resume_wait(&m, t + 10_000, &p),
        Some(Duration::from_secs(50))
    );
    assert_eq!(resume_wait(&m, t + 60_000, &p), None);
    let m = run(json!("stock-timeout"), "elsewhere: status 503");
    assert_eq!(resume_wait(&m, t, &p), Some(Duration::from_secs(120)));
    let m = run(json!("stock-timeout"), "");
    assert_eq!(resume_wait(&m, t, &p), Some(Duration::from_secs(120)));
    // Only the last run counts, and only a stock stop.
    assert_eq!(resume_wait(&run(Value::Null, ""), t, &p), None);
    assert_eq!(
        resume_wait(&run(json!("oracle: 3 consecutive failures"), ""), t, &p),
        None
    );
    assert_eq!(resume_wait(&json!({}), t, &p), None);
    assert_eq!(resume_wait(&json!({"runs": []}), t, &p), None);
}

#[tokio::test]
async fn the_tip_refresher_reads_nothing_from_a_halted_or_paused_stock_target() {
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let (cwd, oracle) = (p.rest.clone().unwrap().stock, p.gql.clone().unwrap().stock);
    let now = Instant::now();

    // Nothing wrong: every target is read, stock included.
    let h = Health::new(10);
    let t = tips_except(&e.cfg, &p, Some(&h)).await;
    assert!(t.contains_key("cwd") && t.contains_key("oracle") && t.contains_key("compat"));

    // A pause on one stock target quiets that one only (ours is never quiet).
    h.note(&cwd, &json!({"status": 429}), now);
    for _ in 0..BACKOFF_AFTER {
        h.note(&cwd, &json!({"status": 429}), now);
    }
    let before = (
        hits(&e.calls["cwd"], "/txs/recent"),
        hits(&e.calls["oracle"], "lastBlockHeight"),
    );
    let t = tips_except(&e.cfg, &p, Some(&h)).await;
    assert!(!t.contains_key("cwd") && t.contains_key("oracle") && t.contains_key("compat"));
    assert_eq!(hits(&e.calls["cwd"], "/txs/recent"), before.0);
    assert_eq!(hits(&e.calls["oracle"], "lastBlockHeight"), before.1 + 1);

    // Halted: both stock targets, whatever the pauses.
    let h = Health::new(10);
    h.note(
        &oracle,
        &json!({"error": "timed out", "timeout": true}),
        now,
    );
    let (c0, o0) = (
        hits(&e.calls["cwd"], "/txs/recent"),
        e.calls["oracle"].lock().unwrap().len(),
    );
    let t = tips_except(&e.cfg, &p, Some(&h)).await;
    assert!(t.contains_key("compat") && t.contains_key("gql"));
    assert!(!t.contains_key("cwd") && !t.contains_key("oracle"));
    assert_eq!(hits(&e.calls["cwd"], "/txs/recent"), c0);
    assert_eq!(e.calls["oracle"].lock().unwrap().len(), o0);
}

/// The refresher used to choose its targets before reading, so a request ahead of it on a
/// target's gate could halt the run or set a pause after the choice and before the read.
#[tokio::test]
async fn a_tip_read_queued_behind_a_request_sees_the_halt_or_pause_that_request_sets() {
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let (cwd, oracle) = (p.rest.clone().unwrap().stock, p.gql.clone().unwrap().stock);
    let read = |h: Arc<Health>| {
        let (cfg, p) = (e.cfg.clone(), p.clone());
        tokio::spawn(async move { tips_except(&cfg, &p, Some(&h)).await })
    };
    let stock_hits = || {
        (
            hits(&e.calls["cwd"], "/txs/recent"),
            e.calls["oracle"].lock().unwrap().len(),
        )
    };

    // A request holds both gates, as `send` does from its pause check to its answer. While it
    // does, the read waits; the request times out and halts the run; the read then sends
    // nothing to stock.
    let h = Arc::new(Health::new(10));
    let held = (
        h.gate("cwd").lock_owned().await,
        h.gate("oracle").lock_owned().await,
    );
    let before = stock_hits();
    let task = read(h.clone());
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!task.is_finished(), "the read must wait for the gate");
    assert_eq!(stock_hits(), before);
    h.note(
        &oracle,
        &json!({"error": "timed out", "timeout": true}),
        Instant::now(),
    );
    drop(held);
    let t = task.await.unwrap();
    assert!(!t.contains_key("cwd") && !t.contains_key("oracle") && t.contains_key("compat"));
    assert_eq!(stock_hits(), before, "a halted run reads no stock tip");

    // The same for a pause set by the request ahead: that target is skipped, the other read.
    let h = Arc::new(Health::new(10));
    let held = h.gate("cwd").lock_owned().await;
    let before = stock_hits();
    let task = read(h.clone());
    tokio::time::sleep(Duration::from_millis(150)).await;
    for _ in 0..=BACKOFF_AFTER {
        h.note(&cwd, &json!({"status": 429}), Instant::now());
    }
    drop(held);
    let t = task.await.unwrap();
    assert!(!t.contains_key("cwd") && t.contains_key("oracle"));
    assert_eq!(hits(&e.calls["cwd"], "/txs/recent"), before.0);
    assert_eq!(stock_hits().1, before.1 + 1);
}

/// A target already halted or paused is skipped before its gate: a request that is sleeping out
/// a pause holds the gate for up to 15 minutes, and the read must not queue behind it.
#[tokio::test]
async fn a_tip_read_does_not_queue_behind_a_halted_or_paused_target() {
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let cwd = p.rest.clone().unwrap().stock;
    async fn read(
        cfg: &CompareConfig,
        p: &Pairs,
        h: &Health,
    ) -> Option<BTreeMap<String, Option<u64>>> {
        tokio::time::timeout(Duration::from_secs(5), tips_except(cfg, p, Some(h)))
            .await
            .ok()
    }

    // Paused cwd, its gate held: the read returns at once with cwd absent, the rest read.
    let h = Health::new(10);
    for _ in 0..=BACKOFF_AFTER {
        h.note(&cwd, &json!({"status": 429}), Instant::now());
    }
    let _held = h.gate("cwd").lock_owned().await;
    let t = read(&e.cfg, &p, &h)
        .await
        .expect("the read must not wait for the gate");
    assert!(!t.contains_key("cwd") && t.contains_key("oracle") && t.contains_key("compat"));

    // Halted, both stock gates held: no stock read, no wait.
    let h = Health::new(10);
    h.note(
        &cwd,
        &json!({"error": "timed out", "timeout": true}),
        Instant::now(),
    );
    let _held = (
        h.gate("cwd").lock_owned().await,
        h.gate("oracle").lock_owned().await,
    );
    let t = read(&e.cfg, &p, &h)
        .await
        .expect("the read must not wait for the gate");
    assert!(!t.contains_key("cwd") && !t.contains_key("oracle") && t.contains_key("gql"));
}

/// A stock tip read that fails is one more failed stock request: it halts the run (timeout, 502,
/// 503, 504) or counts towards a pause, so a request queued on the gate does not go on to stock.
#[tokio::test]
async fn a_failed_stock_tip_read_halts_the_run_like_a_request() {
    for status in [502u16, 503, 504] {
        let mut e = env().await;
        let calls = Calls::default();
        let c = calls.clone();
        let url = serve(
            Router::new().fallback(get(move |OriginalUri(u): OriginalUri| {
                let c = c.clone();
                async move {
                    c.lock().unwrap().push(u.to_string());
                    (axum::http::StatusCode::from_u16(status).unwrap(), "busy")
                }
            })),
        )
        .await;
        e.cfg.targets.get_mut("cwd").unwrap().url = url.parse().unwrap();
        let p = pairs(&e.cfg, &Opts::default()).unwrap();
        let h = Health::new(10);
        let t = tips_except(&e.cfg, &p, Some(&h)).await;
        assert_eq!(t.get("cwd"), Some(&None), "status {status}");
        let why = h.halted().unwrap_or_default();
        assert_eq!(why, format!("cwd: status {status}"));
        // The run is halted: the next read sends nothing more to either stock target.
        let n = calls.lock().unwrap().len();
        let o = e.calls["oracle"].lock().unwrap().len();
        let t = tips_except(&e.cfg, &p, Some(&h)).await;
        assert!(!t.contains_key("cwd") && !t.contains_key("oracle"));
        assert_eq!(calls.lock().unwrap().len(), n);
        assert_eq!(e.calls["oracle"].lock().unwrap().len(), o);
    }

    // A timeout halts and pauses the target, for the GraphQL oracle too.
    let mut e = env().await;
    let url = serve(Router::new().route(
        "/graphql",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Json(json!({}))
        }),
    ))
    .await;
    e.cfg.targets.get_mut("oracle").unwrap().url = format!("{url}/graphql").parse().unwrap();
    e.cfg.timeout_ms = 200;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let h = Health::new(10);
    let t = tips_except(&e.cfg, &p, Some(&h)).await;
    assert_eq!(t.get("oracle"), Some(&None));
    assert_eq!(h.halted().as_deref(), Some("oracle: timeout"));
    assert!(h.pause_left("oracle", Instant::now()).is_some());

    // Good answers (and ours, whatever it answers) halt nothing and leave the failure count alone.
    let e = env().await;
    let p = pairs(&e.cfg, &Opts::default()).unwrap();
    let h = Health::new(2);
    let oracle = p.gql.clone().unwrap().stock;
    h.note(&oracle, &json!({"status": 429}), Instant::now());
    let t = tips_except(&e.cfg, &p, Some(&h)).await;
    assert_eq!(t.get("oracle"), Some(&Some(TIP)));
    assert!(h.halted().is_none());
    h.note(&oracle, &json!({"status": 429}), Instant::now());
    assert_eq!(
        h.tripped().map(|x| x.1),
        Some(2),
        "a good tip read does not reset the count"
    );
}

/// The tip read that starts a run goes through the same gate, halt and pause check, and
/// [`Health::note`] as the refresher's: a stock tip read that fails on a resumed plan (or one
/// made with `--bound-height`) halts the run before any item is sent.
#[tokio::test]
async fn the_tip_read_at_the_start_of_a_run_halts_on_a_stock_failure() {
    for status in [502u16, 503, 504] {
        let mut e = env().await;
        let mut o = opts(&e, write_log(e.dir.path()));
        o.concurrency = 1;
        o.bound_height = Some(3000);
        // Plan only: the tips are read once, by the planner (good answers), nothing is captured.
        let mut plan = o.clone();
        plan.plan_only = true;
        go(&e.cfg, plan).await.unwrap();
        // Resume with chainweb-data failing every request, its tip read included.
        let calls = Calls::default();
        let c = calls.clone();
        let url = serve(
            Router::new().fallback(get(move |OriginalUri(u): OriginalUri| {
                let c = c.clone();
                async move {
                    c.lock().unwrap().push(u.to_string());
                    (axum::http::StatusCode::from_u16(status).unwrap(), "busy")
                }
            })),
        )
        .await;
        e.cfg.targets.get_mut("cwd").unwrap().url = url.parse().unwrap();
        go(&e.cfg, o.clone()).await.unwrap();
        let m = manifest(&o);
        assert_eq!(m["status"], "partial", "{status}");
        assert_eq!(m["runs"][0]["stopped_on"], STOPPED_ON_STOCK_TIMEOUT);
        assert_eq!(m["runs"][0]["stop_detail"], format!("cwd: status {status}"));
        // The tip read was the only request stock saw: it halted the run before any item.
        assert_eq!(calls.lock().unwrap().len(), 1, "{status}");
    }
}
