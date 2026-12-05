//! Ours' rows proven whole on the node (PR #111, fix round 3): a `/v1/txs` row only ours
//! lists (`kdatxs-gap`, `kdatxs-missing-node`) and a `/txs/search` row only ours lists (the
//! oracle-gap arm), each against the tx's `/poll` entry, the canonical header at its
//! (chain, height) and the signed command in that block's `payloadWithOutputs`. [`NodeTx`]
//! builds one tx the node serves in full (a command hashing to its request key, a header
//! and payload that decode and verify) and the rows ours would answer for it.

use kdx_types::blake2b_256;
use kdx_types::hash::b64url_encode;

use super::*;
use crate::gen::Origin;

/// The queried account of every case here.
pub(super) const ACCT: &str = "k:5fd26d23";
/// The block's creationTime, 2026-12-03T09:00:00.123456Z, and ours' text of it.
const TX_TIME_US: u64 = 1_796_288_400_123_456;
const TX_TIME: &str = "2026-12-03T09:00:00.123456Z";
/// The command's `meta.creationTime` (seconds).
const CREATED: u64 = 1_796_288_000;

fn h32(tag: &str) -> String {
    blake2b_256(tag.as_bytes()).to_b64url()
}

/// The `outputsHash` of a payload with coinbase output `cb` and tx outputs `outs` (served as
/// their JSON text), and the `payloadHash` it makes with the claimed `transactionsHash`
/// `h32("txs")`: the roots the node's payload read recomputes
/// ([`crate::gen::random::outputs_committed`]).
pub(super) fn committed_roots(cb: &Value, outs: &[&Value]) -> (String, String) {
    use kdx_decode::merkle::{outputs_root, payload_root};
    let out = outputs_root(
        cb.to_string().as_bytes(),
        outs.iter().map(|o| o.to_string().into_bytes()),
    );
    let txs = kdx_types::Hash32::from_b64url(&h32("txs")).expect("a hash");
    (out.to_b64url(), payload_root(&txs, &out).to_b64url())
}

/// A test request key or block hash: 32 bytes, base64url.
pub(super) fn key(tag: &str) -> String {
    h32(tag)
}

/// Block `key("block {chain} {height}")`, the canonical one at (chain, height) on the node's
/// branch, its payload holding one tx per output of `outs` (the tx's hash its output's
/// `reqKey`), the outputs bound to the header's `payloadHash`. Returns the block hash.
pub(super) fn install_block(node: &mut NodeMock, chain: u8, height: u64, outs: &[Value]) -> String {
    let enc = |v: &Value| b64url_encode(v.to_string().as_bytes());
    let block = h32(&format!("block {chain} {height}"));
    let cb = json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": h32("cb"), "logs": null, "events": [], "metaData": null,
        "continuation": null, "txId": null});
    let (out_root, ph) = committed_roots(&cb, &outs.iter().collect::<Vec<_>>());
    let rows: Vec<Value> = outs
        .iter()
        .map(|o| {
            let tx = json!({"hash": o["reqKey"], "sigs": [], "cmd": "{}"});
            json!([enc(&tx), enc(o)])
        })
        .collect();
    let miner = json!({"account": "k:m", "predicate": "keys-all", "public-keys": ["m"]});
    let header = json!({"nonce": "1", "creationTime": TX_TIME_US, "parent": h32("parent"),
        "adjacents": {"1": h32("adj")}, "target": h32("target"), "payloadHash": ph,
        "chainId": chain, "weight": h32("weight"), "height": height,
        "chainwebVersion": "mainnet01", "epochStart": 1, "featureFlags": 0, "hash": block});
    let payload = json!({"transactions": rows, "minerData": enc(&miner),
        "transactionsHash": h32("txs"), "outputsHash": out_root, "payloadHash": ph,
        "coinbase": enc(&cb)});
    node.canon.insert((chain, height), block.clone());
    node.branch.insert((chain, height), header);
    node.payloads.insert(ph, payload);
    block
}

/// Gives every block that `node.polls` places a tx in a payload the node serves, its outputs
/// committed to the block's header: per (chain, block, height), one output per polled tx
/// carrying its `/poll` `events` (or `events[key]` where given: the payload output's own,
/// which `/poll` re-renders) and its `result`. The block's header stored in `node.headers` or
/// `node.branch` (the one whose `hash` is the block) gains the fields a payload read decodes
/// and the `payloadHash`; a block with no stored header gets no payload. Polled request keys
/// must be 32-byte hashes ([`key`]). Every block's coinbase output holds `cb_events`. A block
/// whose stored header already names a `payloadHash` is left as it is.
pub(super) fn commit_polls(node: &mut NodeMock, events: &HashMap<String, Value>, cb_events: Value) {
    let enc = |v: &Value| b64url_encode(v.to_string().as_bytes());
    let mut blocks: std::collections::BTreeMap<(u8, String, u64), Vec<Value>> =
        std::collections::BTreeMap::new();
    let mut polled: Vec<(&String, &(u8, Value))> = node.polls.iter().collect();
    polled.sort_by(|a, b| a.0.cmp(b.0));
    for (rk, (c, p)) in polled {
        let (Some(b), Some(h)) = (
            p.pointer("/metaData/blockHash").and_then(Value::as_str),
            p.pointer("/metaData/blockHeight").and_then(Value::as_u64),
        ) else {
            continue;
        };
        let evs = events
            .get(rk)
            .cloned()
            .unwrap_or_else(|| p.get("events").cloned().unwrap_or_else(|| json!([])));
        let res = p
            .get("result")
            .cloned()
            .unwrap_or_else(|| json!({"status": "success", "data": "ok"}));
        blocks.entry((*c, b.to_string(), h)).or_default().push(
            json!({"gas": 1, "result": res, "reqKey": rk, "logs": null, "events": evs,
                "metaData": null, "continuation": null, "txId": null}),
        );
    }
    let cb = json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": h32("cb"), "logs": null, "events": cb_events, "metaData": null,
        "continuation": null, "txId": null});
    let miner = json!({"account": "k:m", "predicate": "keys-all", "public-keys": ["m"]});
    for ((c, b, h), outs) in blocks {
        let (out_root, ph) = committed_roots(&cb, &outs.iter().collect::<Vec<_>>());
        let full = |hd: &mut Value| {
            let base = json!({"nonce": "1", "creationTime": TX_TIME_US, "parent": h32("parent"),
                "adjacents": {"1": h32("adj")}, "target": h32("target"),
                "chainId": c, "weight": h32("weight"), "height": h,
                "chainwebVersion": "mainnet01", "epochStart": 1, "featureFlags": 0});
            for (k, v) in base.as_object().unwrap() {
                if hd.get(k).is_none() {
                    hd[k] = v.clone();
                }
            }
            hd["payloadHash"] = json!(ph);
        };
        // A block whose header already names a payload keeps it (committed earlier).
        let committed = node
            .headers
            .get(&(c, h))
            .into_iter()
            .flatten()
            .chain(node.branch.get(&(c, h)))
            .any(|x| x["hash"] == json!(b) && x.get("payloadHash").is_some());
        if committed {
            continue;
        }
        let mut found = false;
        for hd in node.headers.get_mut(&(c, h)).into_iter().flatten() {
            if hd["hash"] == json!(b) {
                full(hd);
                found = true;
            }
        }
        if let Some(hd) = node
            .branch
            .get_mut(&(c, h))
            .filter(|x| x["hash"] == json!(b))
        {
            full(hd);
            found = true;
        }
        if !found {
            continue;
        }
        let rows: Vec<Value> = outs
            .iter()
            .map(|o| {
                let tx = json!({"hash": o["reqKey"], "sigs": [], "cmd": "{}"});
                json!([enc(&tx), enc(o)])
            })
            .collect();
        let payload = json!({"transactions": rows, "minerData": enc(&miner),
            "transactionsHash": h32("txs"), "outputsHash": out_root, "payloadHash": ph,
            "coinbase": enc(&cb)});
        node.payloads.insert(ph, payload);
    }
}

/// One user tx the node serves in full on (chain, height).
#[derive(Clone)]
pub(super) struct NodeTx {
    pub rk: String,
    pub chain: u8,
    pub height: u64,
    pub block: String,
    code: Option<String>,
    cmd: Value,
    out: Value,
    header: Value,
    payload: Value,
}

impl NodeTx {
    /// An exec of `code` sent by [`ACCT`]: one `coin.TRANSFER` of 1.5 from it to `k:z`.
    pub(super) fn exec(chain: u8, height: u64, code: &str) -> Self {
        let payload = json!({"exec": {"code": code, "data": {"ks": {"keys": ["ab"],
            "pred": "keys-all"}}}});
        Self::build(chain, height, payload, Some(code), |_| {})
    }

    /// [`NodeTx::exec`] with its block payload output edited by `edit` before the block's
    /// hashes are computed (the `/poll` entry starts as a copy of that output).
    pub(super) fn exec_with(
        chain: u8,
        height: u64,
        code: &str,
        edit: impl FnOnce(&mut Value),
    ) -> Self {
        let payload = json!({"exec": {"code": code, "data": {"ks": {"keys": ["ab"],
            "pred": "keys-all"}}}});
        Self::build(chain, height, payload, Some(code), edit)
    }

    /// The block's payload, as the node serves it.
    pub(super) fn payload_mut(&mut self) -> &mut Value {
        &mut self.payload
    }

    /// A continuation (step 1 of pact `P`) sent by [`ACCT`], with the same transfer.
    pub(super) fn cont(chain: u8, height: u64) -> Self {
        let payload = json!({"cont": {"pactId": "P", "step": 1, "rollback": false,
            "data": {}, "proof": null}});
        Self::build(chain, height, payload, None, |_| {})
    }

    fn build(
        chain: u8,
        height: u64,
        payload: Value,
        code: Option<&str>,
        edit: impl FnOnce(&mut Value),
    ) -> Self {
        let cmd = json!({"payload": payload, "meta": {"chainId": chain.to_string(),
            "sender": ACCT, "gasLimit": 1000, "gasPrice": 0.00000001, "ttl": 28800,
            "creationTime": CREATED}, "signers": [{"pubKey": "ab"}],
            "nonce": format!("n{height}"), "networkId": "mainnet01"});
        let text = cmd.to_string();
        let rk = blake2b_256(text.as_bytes()).to_b64url();
        let block = h32(&format!("block {chain} {height}"));
        let events = json!([{"name": "TRANSFER", "module": {"name": "coin", "namespace": null},
            "params": [ACCT, "k:z", 1.5], "moduleHash": "mh"}]);
        let mut out = json!({"gas": 5, "result": {"status": "success", "data": "Write succeeded"},
            "reqKey": rk, "logs": "L1", "events": events, "metaData": null,
            "continuation": null, "txId": 7});
        edit(&mut out);
        let cb = json!({"gas": 0, "result": {"status": "success", "data": "ok"},
            "reqKey": h32("cb"), "logs": null, "events": [], "metaData": null,
            "continuation": null, "txId": null});
        let enc = |v: &Value| b64url_encode(v.to_string().as_bytes());
        let (outs, ph) = committed_roots(&cb, &[&out]);
        let tx = json!({"hash": rk, "sigs": [{"sig": "s1"}], "cmd": text});
        let miner = json!({"account": "k:m", "predicate": "keys-all", "public-keys": ["m"]});
        let header = json!({"nonce": "1", "creationTime": TX_TIME_US, "parent": h32("parent"),
            "adjacents": {"1": h32("adj")}, "target": h32("target"), "payloadHash": ph,
            "chainId": chain, "weight": h32("weight"), "height": height,
            "chainwebVersion": "mainnet01", "epochStart": 1, "featureFlags": 0, "hash": block});
        let payload = json!({"transactions": [[enc(&tx), enc(&out)]], "minerData": enc(&miner),
            "transactionsHash": h32("txs"), "outputsHash": outs, "payloadHash": ph,
            "coinbase": enc(&cb)});
        Self {
            rk,
            chain,
            height,
            block,
            code: code.map(str::to_string),
            cmd,
            out,
            header,
            payload,
        }
    }

    /// The node's `/poll` entry for the tx.
    pub(super) fn poll(&self) -> Value {
        let mut p = self.out.clone();
        p["metaData"] = json!({"blockHash": self.block, "blockHeight": self.height,
            "blockTime": TX_TIME_US, "prevBlockHash": h32("parent")});
        p
    }

    /// The node serves the tx: its `/poll` entry, the block as the canonical one at its
    /// (chain, height) and the block's payload.
    pub(super) fn install(&self, node: &mut NodeMock) {
        node.polls
            .insert(self.rk.clone(), (self.chain, self.poll()));
        node.canon
            .insert((self.chain, self.height), self.block.clone());
        node.branch
            .insert((self.chain, self.height), self.header.clone());
        let ph = self.header["payloadHash"].as_str().unwrap().to_string();
        node.payloads.insert(ph, self.payload.clone());
    }

    /// The `/v1/txs` row (`TxDetail`) ours serves for the tx, every field the node's.
    pub(super) fn v1_row(&self) -> Value {
        let cont = self.cmd.pointer("/payload/cont").cloned();
        let c = |k: &str| {
            cont.as_ref()
                .and_then(|x| x.get(k))
                .cloned()
                .unwrap_or(Value::Null)
        };
        let data = cont
            .as_ref()
            .map(|x| x["data"].clone())
            .unwrap_or_else(|| self.cmd["payload"]["exec"]["data"].clone());
        let (initial, prev) = if cont.is_some() {
            (json!("(coin.transfer-crosschain)"), json!(["(step 0)"]))
        } else {
            (Value::Null, Value::Null)
        };
        json!({"blockHash": self.block, "blockTime": TX_TIME, "chain": self.chain,
            "code": self.code, "continuation": null,
            "creationTime": crate::report::iso_secs(CREATED), "data": data,
            "events": [{"name": "coin.TRANSFER", "params": [ACCT, "k:z", 1.5]}],
            "gas": 5, "gasLimit": 1000, "gasPrice": 1e-8, "height": self.height,
            "initialCode": initial, "logs": "L1", "metadata": null,
            "nonce": self.cmd["nonce"], "pactId": c("pactId"), "previousSteps": prev,
            "proof": c("proof"), "requestKey": self.rk, "result": "Write succeeded",
            "rollback": c("rollback"), "sender": ACCT,
            "signers": [{"pubKey": "ab", "clist": []}], "sigs": [{"sig": "s1"}],
            "step": c("step"), "success": true, "ttl": 28800, "txid": 7})
    }

    /// The `/txs/search` row (`TxSummary`) ours serves for the tx.
    pub(super) fn search_row(&self) -> Value {
        json!({"requestKey": self.rk, "chain": self.chain, "height": self.height,
            "blockHash": self.block, "blockTime": TX_TIME, "code": self.code,
            "continuation": null, "creationTime": crate::report::iso_secs(CREATED),
            "initialCode": null, "previousSteps": null, "result": "TxSucceeded",
            "sender": ACCT})
    }
}

/// chainweb-data's `/txs/tx` answer for `t` in block `block`: an event naming the account.
fn cwd_tx(t: &NodeTx, block: &str) -> Value {
    json!({"requestKey": t.rk, "blockHash": block, "events": [
        {"name": "coin.TRANSFER", "params": [ACCT, "k:z", 1.5]}]})
}

/// A chainweb-data mock answering `tx` on `/txs/tx`, `[]` elsewhere.
async fn cwd_server(tx: Value) -> String {
    let app = Router::new().fallback(move |uri: Uri| {
        let tx = tx.clone();
        async move {
            if uri.path().starts_with("/txs/tx") {
                Json(tx)
            } else {
                Json(json!([]))
            }
        }
    });
    serve(app).await.trim_end_matches('/').to_string()
}

const V1_REQ: &str = "/v1/txs/k:5fd26d23/coin/10";

/// The `kdatxs-gap` arm: kda-txs (stock) lists nothing, ours lists `row`, chainweb-data's
/// `/txs/tx` answers `cwd`; the node is `node`. The class and the allowlist ids.
async fn kdatxs_gap(node: NodeMock, row: Value, cwd: Value) -> (String, Vec<String>) {
    use super::e2b::reads_server;
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(node).await;
    let (au, bu, cu) = (
        reads_server(vec![json!([row])]).await,
        reads_server(vec![json!([])]).await,
        cwd_server(cwd).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let out = dir.path();
    let cfg: crate::config::CompareConfig = toml::from_str(&format!(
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
kind = "kda_txs"
[targets.c]
url = "{cu}"
kind = "chainweb_data"
"#
    ))
    .unwrap();
    let ctx = Ctx::new(cfg).await.unwrap();
    let req = Request::new(V1_REQ.into(), Origin::Seed, None);
    let o = ctx
        .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
        .await;
    (o.class, o.allowlist_ids)
}

fn v1_node() -> (NodeMock, NodeTx) {
    let t = NodeTx::exec(0, 7_006_546, "(coin.transfer \"k:5fd26d23\" \"k:z\" 1.5)");
    let mut node = super::canon_node(&[0], 7_006_500..7_006_600);
    t.install(&mut node);
    (node, t)
}

/// A `/v1/txs` row ours lists with one wrong field.
fn wrong_fields(t: &NodeTx) -> Vec<(&'static str, Value)> {
    let mut out = Vec::new();
    let mut add = |what: &'static str, k: &str, v: Value| {
        let mut r = t.v1_row();
        r[k] = v;
        out.push((what, r));
    };
    add(
        "code",
        "code",
        json!("(coin.transfer \"k:5fd26d23\" \"k:z\" 9.9)"),
    );
    add(
        "data",
        "data",
        json!({"ks": {"keys": ["ff"], "pred": "keys-all"}}),
    );
    add(
        "creationTime",
        "creationTime",
        json!("2026-12-03T08:00:00Z"),
    );
    add(
        "an event param",
        "events",
        json!([{"name": "coin.TRANSFER", "params": [ACCT, "k:z", 2.5]}]),
    );
    add("a dropped event", "events", json!([]));
    add("gas", "gas", json!(6));
    add("blockTime", "blockTime", json!("2026-12-03T09:00:00.123Z"));
    add("sender", "sender", json!("k:other"));
    add("sigs", "sigs", json!([{"sig": "s2"}]));
    add("result", "result", json!("Write failed"));
    add("txid", "txid", json!(8));
    add("metadata", "metadata", json!({"x": 1}));
    add("an extra field", "memo", json!("x"));
    out
}

/// M1 and L4: the `kdatxs-gap` arm proves ours' row whole on the node. The correct row
/// leaves as kdatxs-gap; the re-review's orphan copy (ours keeps the tx in an orphaned
/// block `O`, which chainweb-data also keeps and names) and a row with any wrong field are
/// diffs. RED (allowlisted) with the arm's `node_confirms` reverted (the orphan copy), or
/// with `node_confirms` back to the block-and-account check (the wrong fields).
#[tokio::test]
async fn kdatxs_gap_proves_ours_row_whole_on_the_node() {
    let (node, t) = v1_node();
    let (class, ids) = kdatxs_gap(node.clone(), t.v1_row(), cwd_tx(&t, &t.block)).await;
    assert_eq!(class, "allowlisted", "control: {ids:?}");
    assert_eq!(ids, vec!["kdatxs-gap".to_string()]);
    let mut bad = Vec::new();
    let mut orphan = t.v1_row();
    orphan["blockHash"] = json!("O");
    let (class, ids) = kdatxs_gap(node.clone(), orphan, cwd_tx(&t, "O")).await;
    if class != "diff" {
        bad.push(format!("orphan copy: {class} {ids:?}"));
    }
    for (what, row) in wrong_fields(&t) {
        let (class, ids) = kdatxs_gap(node.clone(), row, cwd_tx(&t, &t.block)).await;
        if class != "diff" {
            bad.push(format!("{what}: {class} {ids:?}"));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// The tx's payload with its output's result data replaced by `data`, every hash kept.
fn tampered(t: &NodeTx, data: &str) -> Value {
    let mut out = t.out.clone();
    out["result"]["data"] = json!(data);
    let mut p = t.payload.clone();
    p["transactions"][0][1] = json!(b64url_encode(out.to_string().as_bytes()));
    p
}

/// PR #123 M1: the payload output a row is proven against is the one the canonical header
/// commits to. A payload whose output bytes do not hash to its `outputsHash`, or whose roots
/// do not hash to the header's `payloadHash`, does not read: never a match. RED (Ok) with
/// [`crate::gen::random::outputs_committed`] not called.
#[test]
fn a_payload_output_the_header_does_not_commit_to_does_not_read() {
    use crate::gen::random::payload_tx_committed;
    let (_, t) = v1_node();
    assert!(payload_tx_committed(&t.header, &t.payload, &t.rk).is_ok());
    let p = tampered(&t, "Write tampered");
    let e = payload_tx_committed(&t.header, &p, &t.rk).unwrap_err();
    assert!(e.contains("outputsHash"), "{e}");
    // The payload's own outputsHash and payloadHash claims follow the tampered output; the
    // header's payloadHash does not.
    let mut out = t.out.clone();
    out["result"]["data"] = json!("Write tampered");
    let cb: Value = serde_json::from_slice(
        &kdx_types::hash::b64url_decode(t.payload["coinbase"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let (outs, ph) = committed_roots(&cb, &[&out]);
    let mut p2 = p.clone();
    p2["outputsHash"] = json!(outs);
    let mut ctl = p2.clone();
    ctl["payloadHash"] = json!(ph);
    let mut hd = t.header.clone();
    hd["payloadHash"] = json!(ph);
    assert!(payload_tx_committed(&hd, &ctl, &t.rk).is_ok(), "control");
    // The payload keeps the header's payloadHash, so `decode_checked` reads it and only the
    // recomputed roots tell it apart. RED (Ok) with that comparison in `outputs_committed` off.
    assert_eq!(p2["payloadHash"], t.header["payloadHash"]);
    let e = payload_tx_committed(&t.header, &p2, &t.rk).unwrap_err();
    assert!(e.contains("header's payloadHash"), "{e}");
}

/// PR #123 M1 through the `kdatxs-gap` arm: the node serves a payload whose output was
/// altered under the header's hashes, and ours' row equals the altered output. Not proven:
/// a diff, never the allowlisted gap. RED (allowlisted) with the node's payload read back to
/// `decode_checked` alone.
#[tokio::test]
async fn kdatxs_gap_refuses_an_output_the_header_does_not_commit_to() {
    let (mut node, t) = v1_node();
    let ph = t.header["payloadHash"].as_str().unwrap().to_string();
    node.payloads.insert(ph, tampered(&t, "Write tampered"));
    let mut row = t.v1_row();
    row["result"] = json!("Write tampered");
    let (class, ids) = kdatxs_gap(node, row, cwd_tx(&t, &t.block)).await;
    assert_eq!(class, "diff", "{ids:?}");
}

/// L4: a continuation row ours lists (its `initialCode` and `previousSteps` come from the
/// defpact's earlier txs, which no read proves) is a diff on the `kdatxs-gap` arm, though
/// every other field is the node's. RED (allowlisted) with `node_confirms` back to the
/// block-and-account check.
#[tokio::test]
async fn kdatxs_gap_refuses_a_continuation_row() {
    let t = NodeTx::cont(0, 7_006_546);
    let mut node = super::canon_node(&[0], 7_006_500..7_006_600);
    t.install(&mut node);
    let (class, ids) = kdatxs_gap(node, t.v1_row(), cwd_tx(&t, &t.block)).await;
    assert_eq!(class, "diff", "{ids:?}");
}

/// L4 on `kdatxs-missing-node` (`rest_compose`, kda-txs lists the account's other rows):
/// ours' correct row passes; a row with a wrong code, data, creationTime or event param, a
/// continuation row, and a tx that names the account only outside a transfer are refused.
/// RED (Ok) with `node_confirms` back to the block-and-account check.
#[tokio::test]
async fn kdatxs_missing_node_proves_ours_row_whole_on_the_node() {
    let (mut node, t) = v1_node();
    let c = NodeTx::cont(0, 7_006_547);
    c.install(&mut node);
    let out = tempfile::tempdir().unwrap();
    let (ctx, _) = setup(node, SideMock::default(), SideMock::default(), out.path()).await;
    let req = Request::new(V1_REQ.into(), Origin::Seed, None);
    let run = |row: Value| {
        let (ctx, req) = (&ctx, &req);
        async move {
            let stock = json!([]);
            let rks = super::super::request_keys(&stock);
            let (mut va, mut vb) = (json!([row]), stock);
            ctx.rest_compose(
                req,
                true,
                &mut va,
                &mut vb,
                true,
                Some(7_006_600),
                Some(7_006_400),
                &rks,
            )
            .await
        }
    };
    assert!(run(t.v1_row()).await.is_ok(), "control");
    let mut bad = Vec::new();
    let mut cases = wrong_fields(&t);
    cases.push(("a continuation", c.v1_row()));
    for (what, row) in cases {
        if let Ok(x) = run(row).await {
            bad.push(format!("{what}: {x:?}"));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// M2: the `/txs/search` oracle-gap arm. ours lists canonical `h1` that stock lacks. The
/// correct row (its code holds the term) leaves as oracle-gap. The re-review's row, with
/// code `(coin.details "zzzz")` and sender `not-the-sender` where the node's command says
/// otherwise, is a diff; so is a true row whose node code lacks the term (an over-matching
/// search), and a term with a `LIKE` wildcard. RED (allowlisted) with the command proof
/// (wrong code and sender) or `search_row_fits_query` (no term, wildcard) reverted.
#[tokio::test]
async fn search_gap_proves_the_command_and_the_term() {
    const REQ: &str = "/txs/search?search=Au4cjML8&minheight=7392000&maxheight=7392500&limit=10";
    let t0 = || super::row("t0", 1, 7_392_000, "c7392000");
    let run = |t: NodeTx, ours: Value, req: &'static str| async move {
        let out = tempfile::tempdir().unwrap();
        let mut node = super::canon_node(&[1], 7_392_000..7_392_500);
        t.install(&mut node);
        let a = SideMock {
            search: json!([ours, t0()]),
            ..SideMock::default()
        };
        let b = SideMock {
            search: json!([t0()]),
            recent: super::recent_at(7_400_400),
            ..SideMock::default()
        };
        let (ctx, _) = setup(node, a, b, out.path()).await;
        compare(&ctx, req).await
    };
    let t = NodeTx::exec(1, 7_392_368, "(free.Au4cjML8.f 1)");
    let (class, ids, paths) = run(t.clone(), t.search_row(), REQ).await;
    assert_eq!(class, "allowlisted", "control: {ids:?} {paths:?}");
    assert_eq!(ids, vec!["oracle-gap".to_string()]);
    let mut bad = Vec::new();
    let mut wrong = t.search_row();
    wrong["code"] = json!("(coin.details \"zzzz\")");
    wrong["sender"] = json!("not-the-sender");
    let mut cases = vec![("wrong code and sender", t.clone(), wrong, REQ)];
    let mut w = t.search_row();
    w["code"] = json!("(free.Au4cjML8.f 2)");
    cases.push(("wrong code holding the term", t.clone(), w, REQ));
    let mut w = t.search_row();
    w["sender"] = json!("not-the-sender");
    cases.push(("wrong sender", t.clone(), w, REQ));
    let mut w = t.search_row();
    w["creationTime"] = json!("2026-12-03T08:00:00Z");
    cases.push(("wrong creationTime", t.clone(), w, REQ));
    let other = NodeTx::exec(1, 7_392_368, "(coin.details \"zzzz\")");
    cases.push(("no term", other.clone(), other.search_row(), REQ));
    cases.push((
        "a wildcard term",
        t.clone(),
        t.search_row(),
        "/txs/search?search=Au4cjML_&minheight=7392000&maxheight=7392500&limit=10",
    ));
    let c = NodeTx::cont(1, 7_392_368);
    let mut cr = c.search_row();
    cr["code"] = json!("(free.Au4cjML8.f 1)");
    cases.push(("a continuation", c, cr, REQ));
    for (what, t, ours, req) in cases {
        let (class, ids, _) = run(t, ours, req).await;
        if class != "diff" {
            bad.push(format!("{what}: {class} {ids:?}"));
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// One `/txs/account` compare against chainweb-data: ours lists `ours`, stock `stock`.
async fn account_compare(req: &str, ours: Value, stock: Value) -> (String, Vec<String>) {
    use super::e2b::{reads_server, rest_cfg, rest_node};
    let dir = tempfile::tempdir().unwrap();
    let nu = node_server(rest_node()).await;
    let (au, bu) = (
        reads_server(vec![ours]).await,
        reads_server(vec![stock]).await,
    );
    let ctx = Ctx::new(rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data"))
        .await
        .unwrap();
    let req = Request::new(req.into(), Origin::Seed, None);
    let o = ctx
        .vs_target(&req, &ctx.targets["a"], &ctx.targets["b"], None)
        .await;
    (o.class, o.allowlist_ids)
}

/// L1: a node-true row of the account that the request's other filters exclude (a height
/// bound, another chain, an unknown filter) is a diff, not cwd-missing-node; with only the
/// token filter it leaves. L2: the coinbase row paying the account on a `token=free.tok`
/// page is a diff, not cwd-missing-node-coinbase; on the `coin` page it leaves. RED
/// (allowlisted) with `account_row_is_queried` back to the token check (L1), or its call in
/// `node_pays_coinbase` removed (L2).
#[tokio::test]
async fn account_rows_must_meet_every_filter_of_the_request() {
    use super::e2b::acct_row;
    let s1 = acct_row("s1", 7_000_106, "2.0");
    let u1 = acct_row("u1", 7_000_105, "1.5");
    let cb = acct_row("<coinbase>", 7_000_104, "0.904046");
    let base = "/txs/account/k:5fd26d23?chain=9&limit=5";
    let mut bad = Vec::new();
    for (case, q, row, want) in [
        ("control", "&token=coin", &u1, Some("cwd-missing-node")),
        (
            "below minheight",
            "&token=coin&minheight=7000106",
            &u1,
            None,
        ),
        (
            "above maxheight",
            "&token=coin&maxheight=7000104",
            &u1,
            None,
        ),
        ("an unknown filter", "&token=coin&foo=1", &u1, None),
        (
            "coinbase control",
            "&token=coin",
            &cb,
            Some("cwd-missing-node-coinbase"),
        ),
        ("coinbase, other token", "&token=free.tok", &cb, None),
    ] {
        let req = format!("{base}{q}");
        let (class, ids) = account_compare(&req, json!([s1, row]), json!([s1])).await;
        let ok = match want {
            Some(id) => class == "allowlisted" && ids.contains(&id.to_string()),
            None => class == "diff",
        };
        if !ok {
            bad.push(format!("{case}: {class} {ids:?}"));
        }
    }
    let (class, ids) = account_compare(
        "/txs/account/k:5fd26d23?token=coin&chain=8&limit=5",
        json!([u1]),
        json!([]),
    )
    .await;
    if class != "diff" {
        bad.push(format!("another chain: {class} {ids:?}"));
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// L3: on a `search=` page whose stock answer is not full, dropping stock's cont-history
/// rows no longer cuts ours to stock's remaining count: ours' two extra rows at the tail
/// (which no rule proves) stay a diff. RED (allowlisted, search-cont-history only) with the
/// truncation unconditional again.
#[tokio::test]
async fn search_cont_history_keeps_ours_whole_when_stock_is_not_full() {
    let row = |rk: &str, h: u64| super::row(rk, 1, h, &format!("c{h}"));
    let hist = |rk: &str, h: u64| {
        let mut r = row(rk, h);
        r["code"] = Value::Null;
        r["initialCode"] = json!("(coin.transfer-crosschain)");
        r
    };
    let real = [
        row("r1", 7_392_300),
        row("r2", 7_392_200),
        row("r3", 7_392_100),
    ];
    let mut ours = real.to_vec();
    ours.extend([row("x1", 7_392_050), row("x2", 7_392_040)]);
    let stock = vec![
        hist("k1", 7_392_350),
        real[0].clone(),
        hist("k2", 7_392_250),
        real[1].clone(),
        real[2].clone(),
    ];
    let out = tempfile::tempdir().unwrap();
    let node = super::canon_node(&[1], 7_392_000..7_392_500);
    let a = SideMock {
        search: Value::Array(ours),
        ..SideMock::default()
    };
    let b = SideMock {
        search: Value::Array(stock),
        recent: super::recent_at(7_400_400),
        ..SideMock::default()
    };
    let (ctx, _) = setup(node, a, b, out.path()).await;
    let (class, ids, paths) = compare(
        &ctx,
        "/txs/search?search=coin.transfer&minheight=7392000&maxheight=7392500&limit=10",
    )
    .await;
    assert_eq!(class, "diff", "{ids:?} {paths:?}");
}

// --- cwd-tx-gap-node (PR #128 round 1): chainweb-data 404 on /txs/tx, [] on /txs/txs ---

/// One compare of `path`: ours (`kda_indexer_compat`) answers 200 `ours`, chainweb-data
/// answers `sb` with `stock`, the node is `node`. The class and the allowlist ids.
async fn tx_gap_compare(
    node: NodeMock,
    path: &str,
    ours: Value,
    (sb, stock): (u16, Value),
) -> (String, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let side = |status: u16, body: Value| {
        Router::new().fallback(move || {
            let body = body.clone();
            async move {
                (
                    axum::http::StatusCode::from_u16(status).unwrap(),
                    Json(body),
                )
            }
        })
    };
    let (nu, au, bu) = (
        node_server(node).await,
        serve(side(200, ours)).await,
        serve(side(sb, stock)).await,
    );
    let cfg = super::e2b::rest_cfg(&nu, &au, &bu, dir.path(), "chainweb_data");
    let ctx = Ctx::new(cfg).await.unwrap();
    let (class, ids, _) = compare(&ctx, path).await;
    (class, ids)
}

/// H1 and M2: the rule's wiring end to end on both routes. Ours' row proven whole on the
/// node leaves as `cwd-tx-gap-node`; a row with any wrong field (events, gas, sender, code,
/// creationTime, logs, txid, metadata, result, an extra field ...) is a diff. RED with
/// `tx_gap_row_proof` back to the result-only check (the wrong fields), or with
/// `tx_gap.is_some()` dropped from `status_explained` (the controls).
#[tokio::test]
async fn tx_gap_proves_ours_row_whole_on_both_routes() {
    let (node, t) = v1_node();
    let tx = format!("/txs/tx?requestkey={}", t.rk);
    let txs = format!("/txs/txs?requestkey={}", t.rk);
    let gap = vec!["cwd-tx-gap-node".to_string()];
    let (class, ids) =
        tx_gap_compare(node.clone(), &tx, t.v1_row(), (404, json!("not found"))).await;
    assert_eq!(
        (class.as_str(), &ids),
        ("allowlisted", &gap),
        "/txs/tx control"
    );
    let (class, ids) =
        tx_gap_compare(node.clone(), &txs, json!([t.v1_row()]), (200, json!([]))).await;
    assert_eq!(
        (class.as_str(), &ids),
        ("allowlisted", &gap),
        "/txs/txs control"
    );
    let mut bad = Vec::new();
    for (what, row) in wrong_fields(&t) {
        let (class, ids) = tx_gap_compare(node.clone(), &tx, row.clone(), (404, json!("x"))).await;
        if class != "diff" {
            bad.push(format!("/txs/tx {what}: {class} {ids:?}"));
        }
        let (class, ids) = tx_gap_compare(node.clone(), &txs, json!([row]), (200, json!([]))).await;
        if class != "diff" {
            bad.push(format!("/txs/txs {what}: {class} {ids:?}"));
        }
    }
    // Ours' copy in a block that is not the canonical one: a diff.
    let mut orphan = t.v1_row();
    orphan["blockHash"] = json!("O");
    let (class, ids) = tx_gap_compare(node.clone(), &tx, orphan, (404, json!("x"))).await;
    if class != "diff" {
        bad.push(format!("orphan block: {class} {ids:?}"));
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// M2: only a 404 or an empty list from chainweb-data is a stock gap. Stock listing another
/// row, or failing, never takes the rule. RED with the stock-404/empty gate dropped.
#[tokio::test]
async fn tx_gap_needs_stock_404_or_empty() {
    let (node, t) = v1_node();
    let txs = format!("/txs/txs?requestkey={}", t.rk);
    let tx = format!("/txs/tx?requestkey={}", t.rk);
    let mut other = t.v1_row();
    other["gas"] = json!(6);
    let (class, ids) = tx_gap_compare(
        node.clone(),
        &txs,
        json!([t.v1_row()]),
        (200, json!([other])),
    )
    .await;
    assert_eq!(class, "diff", "stock lists a different row: {ids:?}");
    let (class, ids) = tx_gap_compare(node.clone(), &tx, t.v1_row(), (200, other)).await;
    assert_eq!(class, "diff", "stock answers a different row: {ids:?}");
    let (class, ids) = tx_gap_compare(node, &tx, t.v1_row(), (500, json!("boom"))).await;
    assert!(
        !ids.contains(&"cwd-tx-gap-node".to_string()),
        "{class} {ids:?}"
    );
}
