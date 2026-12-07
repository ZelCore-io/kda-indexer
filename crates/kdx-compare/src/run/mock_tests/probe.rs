//! Node-forward probes (E1, `probe-batch`): a block the node serves in full (two user txs and
//! a coinbase, each with events that decode), and ours (REST and GraphQL) answering for it,
//! correctly or with one fault.

use kdx_types::blake2b_256;
use kdx_types::hash::b64url_encode;

use super::*;
use crate::probe::{run_probes, ProbeOpts};

const CHAIN: u8 = 0;
const HEIGHT: u64 = 1000;
const TIP: u64 = 2000;
const TIME_US: u64 = 1_796_288_400_123_456;
const TIME: &str = "2026-12-03T09:00:00.123456Z";

fn h32(tag: &str) -> String {
    blake2b_256(tag.as_bytes()).to_b64url()
}

fn ev(module: &str, name: &str, params: Value) -> Value {
    json!({"params": params, "name": name, "module": {"namespace": null, "name": module},
        "moduleHash": format!("mh-{module}")})
}

/// The block: its hash, header, payload, the user txs `(request key, events)` and the
/// coinbase `(reqKey, events)`.
struct Blk {
    hash: String,
    header: Value,
    payload: Value,
    txs: Vec<(String, Vec<Value>)>,
    cb: (String, Vec<Value>),
}

fn block(chain: u8, height: u64, tx_events: Vec<Vec<Value>>) -> Blk {
    let enc = |v: &Value| b64url_encode(v.to_string().as_bytes());
    let mut rows = Vec::new();
    let mut txs = Vec::new();
    for (i, evs) in tx_events.into_iter().enumerate() {
        let cmd = json!({"payload": {"exec": {"code": format!("(tx {i})"), "data": {}}},
            "meta": {"chainId": chain.to_string(), "sender": "k:a", "gasLimit": 1000,
            "gasPrice": 0.00000001, "ttl": 28800, "creationTime": 1_796_288_000u64},
            "signers": [], "nonce": format!("n{height}-{i}"), "networkId": "mainnet01"});
        let text = cmd.to_string();
        let rk = blake2b_256(text.as_bytes()).to_b64url();
        let out = json!({"gas": 5, "result": {"status": "success", "data": "ok"},
            "reqKey": rk, "logs": "L", "events": evs, "metaData": null,
            "continuation": null, "txId": 7});
        let tx = json!({"hash": rk, "sigs": [], "cmd": text});
        rows.push(json!([enc(&tx), enc(&out)]));
        txs.push((rk, evs));
    }
    let cb_rk = h32(&format!("cb {chain} {height}"));
    let cb_evs = vec![ev("coin", "TRANSFER", json!(["", "k:miner", 2.3]))];
    let cb = json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": cb_rk, "logs": null, "events": cb_evs, "metaData": null,
        "continuation": null, "txId": null});
    let hash = h32(&format!("block {chain} {height}"));
    let ph = h32(&format!("payload {chain} {height}"));
    let miner = json!({"account": "k:miner", "predicate": "keys-all", "public-keys": ["m"]});
    let header = json!({"nonce": "1", "creationTime": TIME_US, "parent": h32("parent"),
        "adjacents": {"1": h32("adj")}, "target": h32("target"), "payloadHash": ph,
        "chainId": chain, "weight": h32("weight"), "height": height,
        "chainwebVersion": "mainnet01", "epochStart": 1, "featureFlags": 0, "hash": hash});
    let payload = json!({"transactions": rows, "minerData": enc(&miner),
        "transactionsHash": h32("txs"), "outputsHash": h32("outs"), "payloadHash": ph,
        "coinbase": enc(&cb)});
    Blk {
        hash,
        header,
        payload,
        txs,
        cb: (cb_rk, cb_evs),
    }
}

/// The usual block: tx 0 a coin transfer k:a -> k:b of 1.5, tx 1 a transfer k:b -> k:c of 0.25
/// and a custom event with a Pact decimal and integer.
fn usual() -> Blk {
    block(
        CHAIN,
        HEIGHT,
        vec![
            vec![ev("coin", "TRANSFER", json!(["k:a", "k:b", 1.5]))],
            vec![
                ev("coin", "TRANSFER", json!(["k:b", "k:c", 0.25])),
                ev(
                    "dex",
                    "SWAP",
                    json!(["k:b", {"decimal": "1.10"}, {"int": 3}]),
                ),
            ],
        ],
    )
}

fn install(node: &mut NodeMock, b: &Blk) {
    let c = b.header["chainId"].as_u64().unwrap() as u8;
    let h = b.header["height"].as_u64().unwrap();
    node.canon.insert((c, h), b.hash.clone());
    node.branch.insert((c, h), b.header.clone());
    node.payloads.insert(
        b.header["payloadHash"].as_str().unwrap().to_string(),
        b.payload.clone(),
    );
}

/// What ours serves: REST event and transfer rows, GraphQL transaction hashes and events.
#[derive(Clone, Default)]
struct Ours {
    events: Vec<Value>,
    xfers: Vec<Value>,
    gql_txs: Vec<String>,
    gql_events: Vec<Value>,
    no_block: bool,
    calls: Arc<Mutex<usize>>,
    /// Requests asked, in order: a REST path and query, or `gql <list>`.
    log: Arc<Mutex<Vec<String>>>,
    /// `(substring of the logged request, status, body)`: the first match answers instead.
    faults: Arc<Mutex<Vec<(String, u16, String)>>>,
    /// Like `faults`, but each answers once (checked first, then dropped).
    once: Arc<Mutex<Vec<(String, u16, String)>>>,
    /// `/txs/events` always names a next page (an answer that never ends).
    endless: bool,
}

/// The fault answer for request `what`, logging it.
fn faulted(o: &Ours, what: String) -> Option<Response> {
    *o.calls.lock().unwrap() += 1;
    let hit = {
        let mut once = o.once.lock().unwrap();
        once.iter()
            .position(|(k, _, _)| what.contains(k.as_str()))
            .map(|i| once.remove(i))
    };
    let hit = hit.or_else(|| {
        o.faults
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _, _)| what.contains(k.as_str()))
            .cloned()
    });
    o.log.lock().unwrap().push(what);
    hit.map(|(_, st, body)| {
        (
            axum::http::StatusCode::from_u16(st).unwrap(),
            [("Retry-After", "1")],
            body,
        )
            .into_response()
    })
}

/// Ours' correct answers for `b`, written out from the test's own block (not from the probe).
fn ours_for(b: &Blk) -> Ours {
    let mut o = Ours::default();
    let add = |rest_rk: &str, gql_rk: &str, evs: &[Value], cb: bool, o: &mut Ours| {
        for (i, e) in evs.iter().enumerate() {
            let module = e["module"]["name"].as_str().unwrap();
            let name = e["name"].as_str().unwrap();
            let idx = if cb { 0 } else { i as i64 };
            o.events.push(
                json!({"name": format!("{module}.{name}"), "params": e["params"],
                "moduleHash": e["moduleHash"], "chain": CHAIN, "height": HEIGHT,
                "blockTime": TIME, "blockHash": b.hash, "requestKey": rest_rk, "idx": idx}),
            );
            o.gql_events
                .push(json!({"requestKey": gql_rk, "orderIndex": idx,
                "qualifiedName": format!("{module}.{name}"), "moduleName": module, "name": name,
                "parameters": e["params"].to_string(), "chainId": CHAIN, "height": HEIGHT}));
            if name == "TRANSFER" {
                let p = &e["params"];
                o.xfers
                    .push(json!({"blockHash": b.hash, "requestKey": rest_rk,
                    "chain": CHAIN, "height": HEIGHT, "idx": idx, "token": module,
                    "fromAccount": p[0], "toAccount": p[1], "crossChainAccount": null,
                    "crossChainId": null, "amount": p[2], "blockTime": TIME}));
            }
        }
    };
    for (rk, evs) in &b.txs {
        add(rk, rk, evs, false, &mut o);
        o.gql_txs.push(rk.clone());
    }
    add("<coinbase>", &b.cb.0, &b.cb.1, true, &mut o);
    o
}

async fn ours_server(o: Ours) -> String {
    let app = Router::new()
        .route(
            "/txs/recent",
            get(|| async { Json(json!([{"height": TIP}])) }),
        )
        .route(
            "/txs/events",
            get(
                |State(o): State<Ours>,
                 uri: Uri,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Some(r) = faulted(&o, uri.to_string()) {
                        return r;
                    }
                    let pre = format!("{}.", q["modulename"]);
                    let rows: Vec<Value> = o
                        .events
                        .iter()
                        .filter(|r| {
                            let n = r["name"].as_str().unwrap();
                            n.starts_with(&pre) && n.contains(q["name"].as_str())
                        })
                        .cloned()
                        .collect();
                    // Later pages list nothing new, and still name a next page.
                    let rows = if q.contains_key("next") { Vec::new() } else { rows };
                    if o.endless {
                        return ([("Chainweb-Next", "more")], Json(Value::Array(rows)))
                            .into_response();
                    }
                    Json(Value::Array(rows)).into_response()
                },
            ),
        )
        .route(
            "/txs/account/{a}",
            get(
                |State(o): State<Ours>,
                 uri: Uri,
                 Path(a): Path<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    if let Some(r) = faulted(&o, uri.to_string()) {
                        return r;
                    }
                    let mut rows = Vec::new();
                    for r in o.xfers.iter().filter(|r| r["token"] == json!(q["token"])) {
                        for side in ["fromAccount", "toAccount"] {
                            if r[side] == json!(a) {
                                rows.push(r.clone());
                            }
                        }
                    }
                    Json(Value::Array(rows)).into_response()
                },
            ),
        )
        .route(
            "/graphql",
            post(
                |State(o): State<Ours>, Json(body): Json<Value>| async move {
                    let q = body["query"].as_str().unwrap_or("");
                    let list = if q.contains("ProbeTxs") {
                        "transactions"
                    } else {
                        "events"
                    };
                    if let Some(r) = faulted(&o, format!("gql {list}")) {
                        return r;
                    }
                    if o.no_block {
                        return Json(json!({"data": {"block": null}})).into_response();
                    }
                    let (field, nodes): (&str, Vec<Value>) = if q.contains("ProbeTxs") {
                        (
                            "transactions",
                            o.gql_txs.iter().map(|h| json!({"hash": h})).collect(),
                        )
                    } else {
                        ("events", o.gql_events.clone())
                    };
                    let edges: Vec<Value> = nodes.into_iter().map(|n| json!({"node": n})).collect();
                    Json(json!({"data": {"block": {field: {
                    "pageInfo": {"hasNextPage": false, "endCursor": null}, "edges": edges}}}}))
                    .into_response()
                },
            ),
        )
        .with_state(o);
    serve(app).await
}

async fn probe_ctx(node: NodeMock, ours: Ours, out: &std::path::Path) -> Ctx {
    let nu = node_server(node).await;
    let ou = ours_server(ours).await;
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
rate_rps = 1000.0
pairs = [["compat", "node"], ["gql", "node"]]
allowlist = {allow:?}
out_dir = {out:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.compat]
url = "{ou}"
kind = "kda_indexer_compat"
[targets.gql]
url = "{ou}graphql"
kind = "kda_indexer_graphql"
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// The lines of one probe run of `at` (or drawn blocks when empty).
async fn probe(node: NodeMock, ours: Ours, at: Vec<(u8, u64)>, blocks: usize) -> Vec<Value> {
    let opts = ProbeOpts {
        blocks,
        seed: 7,
        at,
        ..test_opts()
    };
    probe_opts(node, ours, opts).await
}

/// Default options without the pacing and shed waits.
fn test_opts() -> ProbeOpts {
    ProbeOpts {
        heavy_pace_ms: 0,
        shed_retry_ms: 0,
        ..ProbeOpts::default()
    }
}

async fn probe_opts(node: NodeMock, ours: Ours, opts: ProbeOpts) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let ctx = probe_ctx(node, ours, dir.path()).await;
    let pairs = crate::probe::probe_pairs(&ctx.cfg);
    let mut out = Vec::new();
    run_probes(&ctx, &pairs, &opts, &mut out).await.unwrap();
    String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn class_of(line: &Value, pair: &str) -> String {
    line["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["pair"] == json!(pair))
        .map(|o| o["class"].as_str().unwrap().to_string())
        .unwrap_or_else(|| panic!("no {pair} in {line}"))
}

fn stat(line: &Value, pair: &str, k: &str) -> u64 {
    line["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["pair"] == json!(pair))
        .and_then(|o| o["probe"][k].as_u64())
        .unwrap_or(0)
}

async fn one(ours: Ours) -> Value {
    let b = usual();
    let mut node = NodeMock {
        tip: TIP,
        ..NodeMock::default()
    };
    install(&mut node, &b);
    let mut lines = probe(node, ours, vec![(CHAIN, HEIGHT)], 0).await;
    assert_eq!(lines.len(), 1);
    lines.remove(0)
}

#[tokio::test]
async fn probe_exact_match_on_both_apis() {
    let l = one(ours_for(&usual())).await;
    assert_eq!(l["family"], json!("probe"));
    assert_eq!(l["skip"], Value::Null);
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&l, p), "match", "{l}");
        for k in ["missing", "extra", "wrong", "unchecked"] {
            assert_eq!(stat(&l, p, k), 0, "{p} {k}: {l}");
        }
    }
    // REST: 4 events (coin.TRANSFER asked once lists the three transfers, dex.SWAP one) and 5
    // transfer rows (k:a 1, k:b 2, k:c 1, k:miner 1).
    assert_eq!(stat(&l, "compat/node", "matched"), 3 + 1 + 5, "{l}");
    // GraphQL: 2 txs and 4 events.
    assert_eq!(stat(&l, "gql/node", "matched"), 2 + 4, "{l}");
    assert!(stat(&l, "compat/node", "queries") >= 6);
}

#[tokio::test]
async fn probe_missing_tx_is_a_diff() {
    let b = usual();
    let mut o = ours_for(&b);
    let gone = b.txs[1].0.clone();
    o.events.retain(|r| r["requestKey"] != json!(gone));
    o.xfers.retain(|r| r["requestKey"] != json!(gone));
    o.gql_txs.retain(|h| *h != gone);
    o.gql_events.retain(|r| r["requestKey"] != json!(gone));
    let l = one(o).await;
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&l, p), "node-diff", "{l}");
        assert!(stat(&l, p, "missing") > 0, "{l}");
    }
}

#[tokio::test]
async fn probe_extra_tx_is_a_diff() {
    let b = usual();
    let mut o = ours_for(&b);
    let extra = h32("not in the block");
    let mut row = o.events[0].clone();
    row["requestKey"] = json!(extra);
    o.events.push(row);
    o.gql_txs.push(extra);
    let l = one(o).await;
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&l, p), "node-diff", "{l}");
        assert_eq!(stat(&l, p, "extra"), 1, "{l}");
        assert_eq!(stat(&l, p, "missing"), 0, "{l}");
    }
}

#[tokio::test]
async fn probe_wrong_event_param_is_a_diff() {
    let b = usual();
    let mut o = ours_for(&b);
    // The Pact decimal "1.10" written as "1.1": a different value text, so not the node's.
    let swap =
        |r: &Value| r["name"] == json!("dex.SWAP") || r["qualifiedName"] == json!("dex.SWAP");
    for r in o.events.iter_mut().filter(|r| swap(r)) {
        r["params"][1] = json!({"decimal": "1.1"});
    }
    for r in o.gql_events.iter_mut().filter(|r| swap(r)) {
        r["parameters"] = json!(json!(["k:b", {"decimal": "1.1"}, {"int": 3}]).to_string());
    }
    let l = one(o).await;
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&l, p), "node-diff", "{l}");
        assert_eq!(stat(&l, p, "wrong"), 1, "{l}");
        assert_eq!(stat(&l, p, "missing") + stat(&l, p, "extra"), 0, "{l}");
    }
    // An amount written in another form of the same value is equal (exact decimal).
    let mut o = ours_for(&b);
    for r in o.xfers.iter_mut() {
        if r["amount"] == json!(1.5) {
            r["amount"] = json!("1.50");
        }
    }
    assert_eq!(class_of(&one(o).await, "compat/node"), "match");
}

#[tokio::test]
async fn probe_node_down_is_not_compared() {
    let b = usual();
    let o = ours_for(&b);
    let calls = o.calls.clone();
    let mut node = NodeMock {
        tip: TIP,
        branch_fail: true,
        ..NodeMock::default()
    };
    install(&mut node, &b);
    let lines = probe(node, o, vec![(CHAIN, HEIGHT)], 0).await;
    assert_eq!(lines.len(), 1);
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&lines[0], p), "node-unreachable", "{}", lines[0]);
    }
    assert_eq!(
        *calls.lock().unwrap(),
        0,
        "ours is not asked without the node's block"
    );
}

#[tokio::test]
async fn probe_skips_heights_near_the_tip() {
    let b = usual();
    let o = ours_for(&b);
    let calls = o.calls.clone();
    let mut node = NodeMock {
        tip: TIP,
        ..NodeMock::default()
    };
    install(&mut node, &b);
    let node_calls = node.calls.clone();
    // min(tip) - max(min_depth 10, margin 5) = 1990: 1991 is near the tip, 1990 is not.
    let lines = probe(
        node.clone(),
        o.clone(),
        vec![(CHAIN, TIP - 9), (CHAIN, TIP - 10)],
        0,
    )
    .await;
    assert_eq!(lines[0]["skip"], json!("near-tip"), "{}", lines[0]);
    assert!(lines[0]["outcomes"].as_array().unwrap().is_empty());
    assert_ne!(lines[1]["skip"], json!("near-tip"), "{}", lines[1]);
    assert!(
        !node_calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.contains(&format!("minheight={}", TIP - 9))),
        "no node read for a skipped height"
    );
    // Drawn blocks stay at or below the top.
    let lines = probe(node, o, vec![], 12).await;
    assert!(!lines.is_empty());
    for l in &lines {
        assert!(l["height"].as_u64().unwrap() <= TIP - 10, "{l}");
    }
    let _ = calls;
}

// ---------------------------------------------------------------------------------------
// Fix round 1: incomplete pairs, shedding, the empty quota, cross-chain rows, re-checks.

fn fault(o: &Ours, key: &str, status: u16, body: &str) {
    o.faults
        .lock()
        .unwrap()
        .push((key.to_string(), status, body.to_string()));
}

fn stats_of(line: &Value, pair: &str) -> Value {
    line["outcomes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["pair"] == json!(pair))
        .map(|o| o["probe"].clone())
        .unwrap_or_else(|| panic!("no {pair} in {line}"))
}

/// The lines of one run on block `b` (served by the node at TIP), given blocks `at` or a
/// re-check in `opts`.
async fn run_block(b: &Blk, ours: Ours, opts: ProbeOpts) -> Vec<Value> {
    let mut node = NodeMock {
        tip: TIP,
        ..NodeMock::default()
    };
    install(&mut node, b);
    probe_opts(node, ours, opts).await
}

async fn one_block(b: &Blk, ours: Ours, opts: ProbeOpts) -> Value {
    let c = b.header["chainId"].as_u64().unwrap() as u8;
    let h = b.header["height"].as_u64().unwrap();
    let mut lines = run_block(
        b,
        ours,
        ProbeOpts {
            at: vec![(c, h)],
            ..opts
        },
    )
    .await;
    assert_eq!(lines.len(), 1);
    lines.remove(0)
}

#[tokio::test]
async fn probe_refused_query_is_never_match() {
    let o = ours_for(&usual());
    fault(&o, "name=SWAP", 429, "slow down");
    let l = one(o).await;
    assert_eq!(class_of(&l, "compat/node"), "node-unprovable", "{l}");
    assert_eq!(stat(&l, "compat/node", "refused"), 1, "{l}");
    assert!(
        stat(&l, "compat/node", "matched") > 0,
        "the other queries matched: {l}"
    );
    assert_eq!(stats_of(&l, "compat/node")["complete"], json!(false));
    assert_eq!(class_of(&l, "gql/node"), "match", "{l}");
}

#[tokio::test]
async fn probe_partial_answer_is_never_match() {
    let mut o = ours_for(&usual());
    o.endless = true;
    let l = one(o).await;
    assert_eq!(class_of(&l, "compat/node"), "node-unprovable", "{l}");
    assert!(stat(&l, "compat/node", "partial") > 0, "{l}");
    assert_eq!(stat(&l, "compat/node", "missing"), 0, "{l}");
    assert!(stat(&l, "compat/node", "matched") > 0, "{l}");
}

#[tokio::test]
async fn probe_budget_spent_is_never_match() {
    let opts = ProbeOpts {
        max_queries: 3,
        ..test_opts()
    };
    let l = one_block(&usual(), ours_for(&usual()), opts).await;
    for p in ["compat/node", "gql/node"] {
        assert_eq!(class_of(&l, p), "node-unprovable", "{l}");
        assert_eq!(stats_of(&l, p)["budget"], json!(true), "{p}: {l}");
    }
    assert!(stat(&l, "compat/node", "matched") > 0, "{l}");
}

#[tokio::test]
async fn probe_capped_block_is_never_match() {
    // One tx paying 45 accounts: 47 transfer accounts and 1 event name, over the 40 asked.
    let evs: Vec<Value> = (0..45)
        .map(|i| ev("coin", "TRANSFER", json!(["k:s", format!("k:r{i}"), 1.0])))
        .collect();
    let b = block(CHAIN, HEIGHT, vec![evs]);
    let l = one_block(&b, ours_for(&b), test_opts()).await;
    assert_eq!(class_of(&l, "compat/node"), "node-unprovable", "{l}");
    assert_eq!(stat(&l, "compat/node", "capped"), 48 - 40, "{l}");
    assert!(stat(&l, "compat/node", "matched") > 0, "{l}");
    for k in ["missing", "extra", "wrong"] {
        assert_eq!(stat(&l, "compat/node", k), 0, "{k}: {l}");
    }
    assert_eq!(class_of(&l, "gql/node"), "match", "{l}");
}

#[tokio::test]
async fn probe_designed_shedding_is_not_compared_and_a_real_5xx_is_ours_error() {
    use crate::probe::{HEAVY_BUSY, SEARCH_WAIT_TIMEOUT};
    let cases: [(u16, &str, &str); 6] = [
        (503, HEAVY_BUSY, "node-unprovable"),
        (504, SEARCH_WAIT_TIMEOUT, "node-unprovable"),
        (503, crate::probe::IN_FLIGHT_BUSY, "node-unprovable"),
        (503, "", "a-error"),
        (504, "request deadline exceeded", "a-error"),
        (500, "internal error", "a-error"),
    ];
    for (st, body, want) in cases {
        let o = ours_for(&usual());
        fault(&o, "name=SWAP", st, body);
        let log = o.log.clone();
        let l = one(o).await;
        assert_eq!(class_of(&l, "compat/node"), want, "{st} {body:?}: {l}");
        let shed = u64::from(want == "node-unprovable");
        assert_eq!(stat(&l, "compat/node", "shed"), shed, "{st} {body:?}: {l}");
        assert_eq!(stat(&l, "compat/node", "ours_error"), 1 - shed, "{st}: {l}");
        let asked = log
            .lock()
            .unwrap()
            .iter()
            .filter(|u| u.contains("name=SWAP"))
            .count();
        assert_eq!(asked, 2, "asked once more: {st} {body:?}");
    }
}

/// Answers the next matching request with `status`/`body`, once.
fn fault_once(o: &Ours, key: &str, status: u16, body: &str) {
    o.once
        .lock()
        .unwrap()
        .push((key.to_string(), status, body.to_string()));
}

#[tokio::test]
async fn probe_wrong_row_in_a_partial_answer_is_a_diff() {
    let mut o = ours_for(&usual());
    o.endless = true;
    for r in o
        .events
        .iter_mut()
        .filter(|r| r["name"] == json!("dex.SWAP"))
    {
        r["params"][1] = json!({"decimal": "1.1"});
    }
    let l = one(o).await;
    assert_eq!(class_of(&l, "compat/node"), "node-diff", "{l}");
    assert!(stat(&l, "compat/node", "partial") > 0, "{l}");
    assert_eq!(stat(&l, "compat/node", "wrong"), 1, "{l}");
}

#[tokio::test]
async fn probe_a_real_5xx_on_any_attempt_is_ours_error() {
    use crate::probe::HEAVY_BUSY;
    // (first answer, the retry's answer): a shed and a real 500 in either order.
    type Answer<'a> = (u16, &'a str);
    let cases: [(Answer, Answer); 3] = [
        ((503, HEAVY_BUSY), (500, "internal error")),
        ((500, "internal error"), (503, HEAVY_BUSY)),
        ((500, "internal error"), (429, "slow down")),
    ];
    for ((s1, b1), (s2, b2)) in cases {
        let o = ours_for(&usual());
        fault_once(&o, "name=SWAP", s1, b1);
        fault(&o, "name=SWAP", s2, b2);
        let log = o.log.clone();
        let l = one(o).await;
        let at = format!("{s1} then {s2}");
        assert_eq!(class_of(&l, "compat/node"), "a-error", "{at}: {l}");
        assert_eq!(stat(&l, "compat/node", "ours_error"), 1, "{at}: {l}");
        assert_eq!(stat(&l, "compat/node", "shed"), 0, "{at}: {l}");
        assert_eq!(stat(&l, "compat/node", "refused"), 0, "{at}: {l}");
        let asked = log
            .lock()
            .unwrap()
            .iter()
            .filter(|u| u.contains("name=SWAP"))
            .count();
        assert_eq!(asked, 2, "asked once more: {at}");
    }
    // GraphQL: a 500, then the designed LIMIT on the retry.
    let o = ours_for(&usual());
    fault_once(&o, "gql events", 500, "internal error");
    let limit =
        json!({"data": null, "errors": [{"message": "x", "extensions": {"code": "LIMIT"}}]});
    fault(&o, "gql events", 200, &limit.to_string());
    let l = one(o).await;
    assert_eq!(class_of(&l, "gql/node"), "a-error", "{l}");
    assert_eq!(stat(&l, "gql/node", "ours_error"), 1, "{l}");
    assert_eq!(stat(&l, "gql/node", "refused"), 0, "{l}");
}

#[test]
fn shed_markers_are_ours_texts() {
    // The probe tells designed shedding by kdx-api's own texts: they must not drift.
    let server = include_str!("../../../../kdx-api/src/server.rs");
    let search = include_str!("../../../../kdx-api/src/search.rs");
    assert!(server.contains(&format!("{:?}", crate::probe::HEAVY_BUSY)));
    assert!(search.contains(&format!("{:?}", crate::probe::SEARCH_WAIT_TIMEOUT)));
    assert!(server.contains(&format!(
        "IN_FLIGHT_BUSY: &str = {:?}",
        crate::probe::IN_FLIGHT_BUSY
    )));
    let gql = include_str!("../../../../kdx-graphql/src/error.rs");
    assert!(gql.contains(&format!("Code::Limit => {:?}", crate::probe::GQL_LIMIT)));
    assert!(crate::probe::is_shed(
        503,
        crate::probe::HEAVY_BUSY.as_bytes()
    ));
    assert!(!crate::probe::is_shed(
        504,
        crate::probe::HEAVY_BUSY.as_bytes()
    ));
    assert!(!crate::probe::is_shed(503, b"internal error"));
}

#[tokio::test]
async fn probe_empty_blocks_past_the_quota_are_not_asked() {
    // Top 20 (node tip 30 less min_depth 10); every block on chains 0-9 is coinbase-only.
    let mut node = NodeMock {
        tip: 30,
        ..NodeMock::default()
    };
    for c in 0..10 {
        for h in 1..=20 {
            install(&mut node, &block(c, h, vec![]));
        }
    }
    // ours lists nothing: every block asked is a diff, and must be reported.
    let o = Ours::default();
    let calls = o.calls.clone();
    let opts = ProbeOpts {
        blocks: 8,
        seed: 7,
        ..test_opts()
    };
    let lines = probe_opts(node, o, opts).await;
    let asked: Vec<&Value> = lines
        .iter()
        .filter(|l| !l["outcomes"].as_array().unwrap().is_empty())
        .collect();
    assert_eq!(asked.len(), 2, "a quarter of 8: {lines:?}");
    for l in &asked {
        assert_eq!(class_of(l, "compat/node"), "node-diff", "{l}");
        assert_eq!(class_of(l, "gql/node"), "node-diff", "{l}");
    }
    assert!(lines.iter().any(|l| l["skip"] == json!("empty-quota")));
    // Each block asked: REST coin TRANSFER and k:miner, GraphQL its two lists. Nothing else.
    assert_eq!(*calls.lock().unwrap(), 4 * asked.len());
}

#[tokio::test]
async fn probe_finds_sparse_blocks_with_a_tx_within_the_read_budget() {
    // Top 200 (node tip 210 less min_depth 10) on chains 0-9; one block in 25 has a user tx,
    // sparser than mainnet's 2-6%. 40 node reads: 20 single-block draws would find about one.
    let mut node = NodeMock {
        tip: 210,
        ..NodeMock::default()
    };
    for c in 0..10 {
        for h in 1..=200 {
            let txs = if h % 25 == 0 {
                vec![vec![ev("coin", "TRANSFER", json!(["k:a", "k:b", 1.5]))]]
            } else {
                vec![]
            };
            install(&mut node, &block(c, h, txs));
        }
    }
    let calls = node.calls.clone();
    let opts = ProbeOpts {
        blocks: 8,
        seed: 7,
        max_node_reads: 40,
        ..test_opts()
    };
    let lines = probe_opts(node, Ours::default(), opts).await;
    let asked: Vec<&Value> = lines
        .iter()
        .filter(|l| !l["outcomes"].as_array().unwrap().is_empty())
        .collect();
    assert_eq!(asked.len(), 8, "{lines:?}");
    let with_tx = asked
        .iter()
        .filter(|l| l["height"].as_u64().unwrap() % 25 == 0)
        .count();
    assert!(with_tx >= 6, "at most a quarter empty: {lines:?}");
    // Every block probed once, none near the tip, none a genesis height.
    let mut at: Vec<(u64, u64)> = asked
        .iter()
        .map(|l| (l["chain"].as_u64().unwrap(), l["height"].as_u64().unwrap()))
        .collect();
    at.sort();
    at.dedup();
    assert_eq!(at.len(), 8);
    assert!(at.iter().all(|&(_, h)| (1..=200).contains(&h)), "{at:?}");
    // Two node reads per draw: a header range and a payload batch.
    let calls = calls.lock().unwrap();
    let ranges = calls
        .iter()
        .filter(|c| c.contains("/header/branch"))
        .count();
    let batches = calls
        .iter()
        .filter(|c| c.contains("/outputs/batch"))
        .count();
    assert_eq!(ranges, batches, "{calls:?}");
    assert!(ranges <= 20, "{ranges} draws");
}

/// Chains 0-9 at heights 1-20, a user tx only at `tx` heights; tip 30 (top 20).
fn window_node(tx: &[u64]) -> NodeMock {
    let mut node = NodeMock {
        tip: 30,
        ..NodeMock::default()
    };
    for c in 0..10 {
        for h in 1..=20 {
            let txs = if tx.contains(&h) {
                vec![vec![ev("coin", "TRANSFER", json!(["k:a", "k:b", 1.5]))]]
            } else {
                vec![]
            };
            install(&mut node, &block(c, h, txs));
        }
    }
    node
}

/// One kept block (`blocks: 1`, so no empty one): its height and the last window read's
/// `(minheight, maxheight)`.
async fn kept_one(node: NodeMock, seed: u64) -> (u64, (u64, u64)) {
    let calls = node.calls.clone();
    let opts = ProbeOpts {
        blocks: 1,
        seed,
        ..test_opts()
    };
    let lines = probe_opts(node, Ours::default(), opts).await;
    let asked: Vec<&Value> = lines
        .iter()
        .filter(|l| !l["outcomes"].as_array().unwrap().is_empty())
        .collect();
    assert_eq!(asked.len(), 1, "{lines:?}");
    let q = |c: &str, k: &str| -> u64 {
        let v = c.split(&format!("{k}=")).nth(1).unwrap();
        v.split('&').next().unwrap().parse().unwrap()
    };
    let calls = calls.lock().unwrap();
    let last = calls
        .iter()
        .rev()
        .find(|c| c.contains("/header/branch") && c.contains("minheight"))
        .unwrap();
    (
        asked[0]["height"].as_u64().unwrap(),
        (q(last, "minheight"), q(last, "maxheight")),
    )
}

#[tokio::test]
async fn probe_window_keeps_a_seeded_block_with_a_tx_not_only_the_highest() {
    // Tx blocks at 7 and 12. A seed pins the kept block, and a draw whose window holds both
    // can keep the lower one (the highest-first rule never would).
    let seen_low_with_both = {
        let mut hit = None;
        for seed in 0..40 {
            let (h, (lo, hi)) = kept_one(window_node(&[7, 12]), seed).await;
            assert!([7, 12].contains(&h), "seed {seed}: kept {h}");
            assert!(
                (lo..=hi).contains(&h),
                "seed {seed}: {h} outside {lo}..={hi}"
            );
            if h == 7 && hi >= 12 {
                hit = Some(seed);
                break;
            }
        }
        hit.expect("some seed keeps 7 from a window that holds 12")
    };
    // The same seed keeps the same block.
    let again = kept_one(window_node(&[7, 12]), seen_low_with_both).await;
    assert_eq!(again.0, 7);
    assert!(again.1 .1 >= 12, "{again:?}");
}

#[tokio::test]
async fn probe_window_reaches_adjacent_tx_blocks_alike() {
    // Tx blocks at 11 and 12, back to back. Keeping the highest would reach 11 only from a
    // draw at exactly 11; the uniform pick keeps either from any draw at 12-20.
    let (mut n11, mut n12) = (0, 0);
    for seed in 0..30 {
        match kept_one(window_node(&[11, 12]), seed).await.0 {
            11 => n11 += 1,
            12 => n12 += 1,
            h => panic!("seed {seed}: kept {h}"),
        }
    }
    assert!(n11 >= 8 && n12 >= 8, "11: {n11}, 12: {n12}");
}

#[tokio::test]
async fn probe_window_without_its_payload_batch_is_not_compared() {
    // Every window read fails at the header range: each draw is node-unreachable, ours is
    // never asked.
    let mut node = window_node(&[7, 12]);
    node.branch_fail = true;
    let o = Ours::default();
    let calls = o.calls.clone();
    let opts = ProbeOpts {
        blocks: 4,
        seed: 1,
        ..test_opts()
    };
    let lines = probe_opts(node, o, opts).await;
    assert_eq!(lines.len(), 4, "{lines:?}");
    for l in &lines {
        for p in ["compat/node", "gql/node"] {
            assert_eq!(class_of(l, p), "node-unreachable", "{l}");
        }
    }
    assert_eq!(*calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn probe_window_skips_a_payload_the_batch_left_out() {
    // The payload of the tx block at 12 is gone on every chain: 12 is never kept, 7 is, and
    // nothing is compared against a block the node did not serve.
    let without_12 = || {
        let mut n = window_node(&[7, 12]);
        let gone: Vec<String> = n
            .branch
            .iter()
            .filter(|((_, h), _)| *h == 12)
            .map(|(_, hd)| hd["payloadHash"].as_str().unwrap().to_string())
            .collect();
        for ph in &gone {
            n.payloads.remove(ph);
        }
        n
    };
    for seed in 0..10 {
        let (h, (lo, hi)) = kept_one(without_12(), seed).await;
        assert_eq!(h, 7, "seed {seed}: window {lo}..={hi}");
    }
    // A drawn empty block whose payload is gone (no tx in its window) is node-unreachable.
    let mut node = window_node(&[]);
    node.payloads.clear();
    let lines = probe_opts(
        node,
        Ours::default(),
        ProbeOpts {
            blocks: 4,
            seed: 2,
            ..test_opts()
        },
    )
    .await;
    assert!(!lines.is_empty());
    for l in &lines {
        assert_eq!(class_of(l, "compat/node"), "node-unreachable", "{l}");
    }
}

fn xchain_block() -> Blk {
    block(
        CHAIN,
        HEIGHT,
        vec![vec![
            ev("coin", "TRANSFER_XCHAIN", json!(["k:a", "k:dst", 1.5, "5"])),
            ev("coin", "TRANSFER", json!(["k:a", "", 1.5])),
        ]],
    )
}

#[tokio::test]
async fn probe_compares_the_cross_chain_account() {
    let b = xchain_block();
    let with = |acct: &str| {
        let mut o = ours_for(&b);
        for r in o.xfers.iter_mut().filter(|r| r["toAccount"] == json!("")) {
            r["crossChainAccount"] = json!(acct);
            r["crossChainId"] = json!(5);
        }
        o
    };
    let l = one_block(&b, with("k:dst"), test_opts()).await;
    assert_eq!(class_of(&l, "compat/node"), "match", "{l}");
    let l = one_block(&b, with("k:other"), test_opts()).await;
    assert_eq!(class_of(&l, "compat/node"), "node-diff", "{l}");
    assert_eq!(stat(&l, "compat/node", "wrong"), 1, "{l}");
    assert!(l.to_string().contains("crossChainAccount"), "{l}");
}

#[tokio::test]
async fn probe_recheck_asks_exactly_the_queries_that_differed() {
    use crate::probe::Recheck;
    let b = usual();
    let wrong = || {
        let mut o = ours_for(&b);
        for r in o
            .xfers
            .iter_mut()
            .filter(|r| r["toAccount"] == json!("k:c"))
        {
            r["amount"] = json!(0.26);
        }
        o
    };
    let first = one_block(&b, wrong(), test_opts()).await;
    assert_eq!(class_of(&first, "compat/node"), "node-diff", "{first}");
    assert_eq!(class_of(&first, "gql/node"), "match", "{first}");
    let keys: std::collections::BTreeSet<String> = stats_of(&first, "compat/node")["differed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k.as_str().unwrap().to_string())
        .collect();
    // k:b's and k:c's account lists hold the row.
    assert_eq!(keys.len(), 2, "{first}");
    assert!(
        keys.iter().all(|k| k.starts_with("/txs/account/")),
        "{keys:?}"
    );
    let rc = |block: &str| Recheck {
        chain: CHAIN,
        height: HEIGHT,
        block: Some(block.to_string()),
        pairs: [("compat/node".to_string(), keys.clone())].into(),
    };
    let again = |o: Ours, r: Recheck| {
        let b = &b;
        async move {
            let mut lines = run_block(
                b,
                o,
                ProbeOpts {
                    recheck: vec![r],
                    ..test_opts()
                },
            )
            .await;
            assert_eq!(lines.len(), 1);
            lines.remove(0)
        }
    };
    // Fixed: only those queries, only that pair, and they match.
    let fixed = ours_for(&b);
    let log = fixed.log.clone();
    let l = again(fixed, rc(&b.hash)).await;
    assert_eq!(l["outcomes"].as_array().unwrap().len(), 1, "{l}");
    assert_eq!(class_of(&l, "compat/node"), "match", "{l}");
    let asked: std::collections::BTreeSet<String> = log.lock().unwrap().iter().cloned().collect();
    assert_eq!(asked, keys);
    assert_eq!(log.lock().unwrap().len(), 2);
    // Still wrong: a diff.
    assert_eq!(
        class_of(&again(wrong(), rc(&b.hash)).await, "compat/node"),
        "node-diff"
    );
    // One of them refused, the other equal: not compared, never match.
    let half = ours_for(&b);
    fault(&half, keys.iter().next().unwrap(), 429, "");
    assert_eq!(
        class_of(&again(half, rc(&b.hash)).await, "compat/node"),
        "node-unprovable"
    );
    // A key the block no longer yields: not compared.
    let mut extra = rc(&b.hash);
    extra
        .pairs
        .get_mut("compat/node")
        .unwrap()
        .insert("/txs/account/k%3Agone?token=coin".into());
    let l = again(ours_for(&b), extra).await;
    assert_eq!(class_of(&l, "compat/node"), "node-unprovable", "{l}");
    assert_eq!(stat(&l, "compat/node", "unasked"), 1, "{l}");
    // The node's block changed: not the block that differed.
    let l = again(ours_for(&b), rc("another-hash")).await;
    assert_eq!(class_of(&l, "compat/node"), "node-unprovable", "{l}");
}

#[tokio::test]
async fn probe_never_asks_a_genesis_height() {
    let mut node = NodeMock {
        tip: 900_000,
        ..NodeMock::default()
    };
    let b = usual();
    install(&mut node, &b);
    let lines = probe(node, ours_for(&b), vec![(CHAIN, 0), (12, 852_054)], 0).await;
    for l in &lines {
        assert_eq!(l["skip"], json!("genesis"), "{l}");
    }
    assert!(crate::probe::parse_at("20:5").is_err());
}

#[tokio::test]
async fn probe_graphql_limit_is_refused_and_other_errors_are_ours_error() {
    let err = |codes: &[Option<&str>]| {
        let es: Vec<Value> = codes
            .iter()
            .map(|c| match c {
                Some(c) => json!({"message": "x", "extensions": {"code": c}}),
                None => json!({"message": "x"}),
            })
            .collect();
        json!({"data": null, "errors": es}).to_string()
    };
    let cases: [(String, &str); 5] = [
        (err(&[Some("LIMIT")]), "node-unprovable"),
        (err(&[Some("LIMIT"), Some("LIMIT")]), "node-unprovable"),
        (err(&[Some("LIMIT"), Some("INTERNAL")]), "a-error"),
        (err(&[Some("INTERNAL_SERVER_ERROR")]), "a-error"),
        (err(&[None]), "a-error"),
    ];
    for (body, want) in cases {
        let o = ours_for(&usual());
        fault(&o, "gql events", 200, &body);
        let l = one(o).await;
        assert_eq!(class_of(&l, "gql/node"), want, "{body}: {l}");
        let refused = u64::from(want == "node-unprovable");
        assert_eq!(stat(&l, "gql/node", "refused"), refused, "{body}: {l}");
        assert_eq!(
            stat(&l, "gql/node", "ours_error"),
            1 - refused,
            "{body}: {l}"
        );
        assert_eq!(class_of(&l, "compat/node"), "match", "{l}");
    }
}
