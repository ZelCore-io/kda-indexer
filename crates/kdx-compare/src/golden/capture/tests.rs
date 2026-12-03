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
    let mut calls = BTreeMap::new();
    for k in ["compat", "cwd", "gql", "oracle"] {
        calls.insert(k, Calls::default());
    }
    let compat = rest_mock("ours", calls["compat"].clone()).await;
    let cwd = rest_mock("stock", calls["cwd"].clone()).await;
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
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/tx?requestkey={OLD}"),
        None,
        false,
    );
    s += &log_line(
        "compat",
        "GET",
        &format!("/txs/tx?requestkey={FRESH}"),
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
    run(&e.cfg, o.clone()).await.unwrap();

    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(o.out.join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(m["format"], FORMAT);
    assert_eq!(m["status"], "complete");
    assert_eq!(m["bound_height"], TIP - 1000);
    assert_eq!(m["tips_at_plan"]["cwd"], TIP);
    assert_eq!(m["tips_at_plan"]["oracle"], TIP);
    assert!(m["tips_at_plan"]["node"].is_null());
    assert_eq!(m["plan"]["filter"]["duplicates"], 1);
    assert_eq!(m["plan"]["filter"]["rewritten"], 1);
    assert_eq!(m["plan"]["source_skips"]["log: local"], 1);
    assert_eq!(m["plan"]["selected"], 4);

    // REST: the old key captured on both sides, raw.
    let tx = read_jsonl(&o.out.join("families/rest-tx.jsonl"));
    assert_eq!(tx.len(), 1);
    let r = &tx[0];
    assert_eq!(r["count"], 2);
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

    // The account list went out with the bound added, the original kept.
    let acct = read_jsonl(&o.out.join("families/rest-account.jsonl"));
    assert_eq!(acct.len(), 1);
    assert_eq!(
        acct[0]["request"]["path"],
        format!("/txs/account/fluxteam?limit=20&maxheight={}", TIP - 1000)
    );
    assert_eq!(
        acct[0]["original"]["path"],
        "/txs/account/fluxteam?limit=20"
    );
    assert_eq!(
        hits(
            &e.calls["cwd"],
            "/txs/account/fluxteam?limit=20&maxheight=4000"
        ),
        1
    );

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
    run(&e.cfg, o.clone()).await.unwrap();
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
    run(&e.cfg, o.clone()).await.unwrap();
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
    run(&e.cfg, o.clone()).await.unwrap();
    // Cut the last line of a family file, as a kill mid-write would.
    let p = o.out.join("families/rest-tx.jsonl");
    let text = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, &text[..text.len() / 2]).unwrap();
    run(&e.cfg, o.clone()).await.unwrap();
    let text = std::fs::read_to_string(&p).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "the cut line and a fresh full one");
    assert!(serde_json::from_str::<Value>(lines[0]).is_err());
    assert!(serde_json::from_str::<Value>(lines[1]).is_ok());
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
