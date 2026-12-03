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
                |State(o): State<Ours>, Query(q): Query<HashMap<String, String>>| async move {
                    *o.calls.lock().unwrap() += 1;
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
                    Json(Value::Array(rows))
                },
            ),
        )
        .route(
            "/txs/account/{a}",
            get(
                |State(o): State<Ours>,
                 Path(a): Path<String>,
                 Query(q): Query<HashMap<String, String>>| async move {
                    *o.calls.lock().unwrap() += 1;
                    let mut rows = Vec::new();
                    for r in o.xfers.iter().filter(|r| r["token"] == json!(q["token"])) {
                        for side in ["fromAccount", "toAccount"] {
                            if r[side] == json!(a) {
                                rows.push(r.clone());
                            }
                        }
                    }
                    Json(Value::Array(rows))
                },
            ),
        )
        .route(
            "/graphql",
            post(
                |State(o): State<Ours>, Json(body): Json<Value>| async move {
                    *o.calls.lock().unwrap() += 1;
                    if o.no_block {
                        return Json(json!({"data": {"block": null}}));
                    }
                    let q = body["query"].as_str().unwrap_or("");
                    let (field, nodes): (&str, Vec<Value>) = if q.contains("ProbeTxs") {
                        (
                            "transactions",
                            o.gql_txs.iter().map(|h| json!({"hash": h})).collect(),
                        )
                    } else {
                        ("events", o.gql_events.clone())
                    };
                    let edges: Vec<Value> = nodes.into_iter().map(|n| json!({"node": n})).collect();
                    Json(json!({"data": {"block": {field: {"totalCount": edges.len(),
                    "pageInfo": {"hasNextPage": false, "endCursor": null}, "edges": edges}}}}))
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
    let dir = tempfile::tempdir().unwrap();
    let ctx = probe_ctx(node, ours, dir.path()).await;
    let pairs = crate::probe::probe_pairs(&ctx.cfg);
    let opts = ProbeOpts {
        blocks,
        seed: 7,
        at,
        ..ProbeOpts::default()
    };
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
