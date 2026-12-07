//! `transfers(accountName)` on an account with many txs and few transfers.
//!
//! An account's txs without a transfer (all of a big account's txs before chainweb had
//! events) are not read: without `fungibleName` the list walks the account's `xfer` lists of
//! every module, and `isNFT: true` walks only its txs with an NFT ledger event. Both used to
//! read the account's every tx (`acct` postings), which timed out on real big accounts:
//! `last: 1` read every tx older than the first transfer, and `isNFT: true` on an account
//! without NFT transfers read every tx it has. The pages are the same as before; the tests
//! bound the work with [`kdx_graphql::txlist::tx_loads`].

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kdx_api::{Api, ApiSettings, Store, TipWatch};
use kdx_decode::{decode_block, index_block, DecodedBlock, VerifyReport};
use kdx_graphql::txlist::tx_loads;
use kdx_graphql::{build_schema, GraphqlSettings, KdxSchema};
use kdx_hot::HotDict;
use kdx_segment::{Manifest, RangeKind, RangeWriter, WriteOpts};
use kdx_types::blake2b_256;
use kdx_types::hash::b64url_encode;
use serde_json::{json, Value};

/// Made-up principals.
const BIG: &str = "k:0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c";
const PEER: &str = "k:1f2e3d4c5b6a79881f2e3d4c5b6a79881f2e3d4c5b6a79881f2e3d4c5b6a7988";
const NO_NFT: &str = "k:2a2a2a2a3b3b3b3b4c4c4c4c5d5d5d5d6e6e6e6e7f7f7f7f8a8a8a8a9b9b9b9b";
const FRONTIER: u32 = 10;
/// Txs of `BIG` without a transfer in each of the three oldest blocks.
const TOUCHES: usize = 100;

/// Most txs one list call below may read: its page and its `totalCount` walk, a few each.
/// The account walk read every one of `BIG`'s 300 older txs or `NO_NFT`'s 150.
const MAX_LOADS: u64 = 10;

/// Tests in this file read the process-wide load counter one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

#[derive(Clone, Copy)]
enum Tx {
    /// Sent by `BIG`, one `coin.NOTE` naming it: an `acct` posting, no transfer.
    Touch,
    /// A transfer `(module, from, to, amount)` sent by `from`.
    Xfer(
        Option<&'static str>,
        &'static str,
        &'static str,
        &'static str,
        f64,
    ),
    /// A marmalade-v2 ledger NFT transfer from `BIG` to `PEER`.
    Nft,
}

fn ev(ns: Option<&str>, module: &str, name: &str, params: Value) -> Value {
    json!({"params": params, "name": name,
           "module": {"namespace": ns, "name": module},
           "moduleHash": b64url_encode(&[11; 32])})
}

fn hash_of(tag: u8, c: u8, h: u32) -> [u8; 32] {
    let mut b = [tag; 32];
    b[0] = 0x80 | c;
    b[1] = h as u8;
    b
}

fn block(c: u8, h: u32, txs: &[Tx]) -> DecodedBlock {
    let mut out_txs = Vec::new();
    for (i, t) in txs.iter().enumerate() {
        let (sender, events) = match *t {
            Tx::Touch => (BIG, vec![ev(None, "coin", "NOTE", json!([BIG]))]),
            Tx::Xfer(ns, m, from, to, amt) => {
                (from, vec![ev(ns, m, "TRANSFER", json!([from, to, amt]))])
            }
            Tx::Nft => (
                BIG,
                vec![ev(
                    Some("marmalade-v2"),
                    "ledger",
                    "TRANSFER",
                    json!(["t:fake-token", BIG, PEER, 1.0]),
                )],
            ),
        };
        let cmd = json!({
            "payload": {"exec": {"data": null, "code": format!("(tx {c} {h} {i})")}},
            "meta": {"sender": sender, "chainId": c.to_string(),
                     "creationTime": 1_700_000_000u64 + u64::from(h),
                     "gasLimit": 1000, "gasPrice": 1e-8, "ttl": 600},
            "signers": [{"pubKey": "fake-key"}],
            "nonce": format!("n-{c}-{h}-{i}"),
            "networkId": "mainnet01",
        })
        .to_string();
        let rk = blake2b_256(cmd.as_bytes()).to_b64url();
        let tx =
            serde_json::to_vec(&json!({"hash": rk, "sigs": [{"sig": "ab"}], "cmd": cmd})).unwrap();
        let out = serde_json::to_vec(&json!({"gas": 1,
            "result": {"status": "success", "data": 1}, "reqKey": rk, "logs": null,
            "events": events, "metaData": null, "continuation": null, "txId": null}))
        .unwrap();
        out_txs.push(json!([b64url_encode(&tx), b64url_encode(&out)]));
    }
    let cb = serde_json::to_vec(
        &json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": b64url_encode(&hash_of(0xCB, c, h)), "logs": null,
        "events": [ev(None, "coin", "COINBASE", json!(["k:miner", 2.5]))],
        "metaData": null, "continuation": null, "txId": null}),
    )
    .unwrap();
    let miner = br#"{"account":"k:miner","predicate":"keys-all","public-keys":["m"]}"#;
    let payload_hash = b64url_encode(&hash_of(0xA4, c, h));
    let header = json!({
        "nonce": "1", "creationTime": 1_700_000_000_000_000u64 + u64::from(h) * 30_000_000,
        "parent": b64url_encode(&hash_of(0xB0, c, h.saturating_sub(1))),
        "adjacents": {"5": b64url_encode(&hash_of(0xAD, c, h))},
        "target": b64url_encode(&[0xff; 32]), "payloadHash": payload_hash, "chainId": c,
        "weight": b64url_encode(&[1; 32]), "height": h, "chainwebVersion": "mainnet01",
        "epochStart": 1, "featureFlags": 0, "hash": b64url_encode(&hash_of(0xB0, c, h))
    });
    let payload = json!({
        "transactions": out_txs, "minerData": b64url_encode(miner),
        "transactionsHash": b64url_encode(&hash_of(0xA7, c, h)),
        "outputsHash": b64url_encode(&hash_of(0xA8, c, h)),
        "payloadHash": payload_hash, "coinbase": b64url_encode(&cb),
    });
    decode_block(&header, &payload).expect("block decodes")
}

/// `(chain, height, txs)`; heights below [`FRONTIER`] are frozen in two step ranges.
fn blocks() -> Vec<(u8, u32, Vec<Tx>)> {
    let coin = |from, to, amt| Tx::Xfer(None, "coin", from, to, amt);
    vec![
        // BIG's txs before its first transfer: none of them may be read.
        (0, 1, vec![Tx::Touch; TOUCHES]),
        (0, 2, vec![Tx::Touch; TOUCHES]),
        (1, 3, vec![Tx::Touch; TOUCHES]),
        // BIG's oldest transfer, of a second module.
        (0, 4, vec![Tx::Xfer(Some("kaddex"), "kdx", BIG, PEER, 0.5)]),
        (0, 6, vec![coin(BIG, PEER, 2.0), Tx::Touch]),
        // An account with many coin transfers and no NFT transfer.
        (1, 7, vec![coin(NO_NFT, PEER, 1.0); TOUCHES]),
        (1, 8, vec![Tx::Nft]),
        // Hot.
        (0, FRONTIER, vec![coin(PEER, BIG, 3.0)]),
        (0, 11, vec![coin(NO_NFT, PEER, 1.0); TOUCHES / 2]),
        (1, 11, vec![Tx::Touch]),
    ]
}

struct Fx {
    _dir: tempfile::TempDir,
    schema: KdxSchema,
}

fn fixture() -> Fx {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    let mut t = hot.rw().unwrap();
    let mut dict = HotDict::load(&t).unwrap();
    let all = blocks();
    let segdir = d.path().join("segments");
    let mut m = Manifest::new("mainnet01");
    let mut first_txnum = 0;
    for (start, end) in [(0, 5), (5, FRONTIER)] {
        let mut w = RangeWriter::create(
            &segdir,
            &d.path().join(format!("etl-{start}")),
            "mainnet01",
            RangeKind::Step,
            start,
            end,
            first_txnum,
            WriteOpts::new(1, 0),
        )
        .unwrap();
        for (c, h, txs) in all.iter().filter(|b| (start..end).contains(&b.1)) {
            let ib = index_block(&block(*c, *h, txs), &VerifyReport::default(), &mut dict)
                .expect("block indexes");
            w.push(&ib).unwrap();
        }
        let entry = w.finish().unwrap();
        first_txnum = entry.end_txnum();
        m.push(entry).unwrap();
    }
    m.commit(&segdir).unwrap();
    t.set_frozen_frontier(FRONTIER).unwrap();
    t.set_next_txnum(first_txnum).unwrap();
    for (c, h, txs) in all.iter().filter(|b| b.1 >= FRONTIER) {
        let ib = index_block(&block(*c, *h, txs), &VerifyReport::default(), &mut dict)
            .expect("block indexes");
        kdx_hot::tail::apply(&mut t, &ib, &mut dict).unwrap();
    }
    dict.persist(&mut t).unwrap();
    t.commit().unwrap();
    let store = Arc::new(Store::open(hot, d.path()).unwrap());
    let settings = ApiSettings {
        network: "mainnet01".into(),
        deadline: Duration::from_secs(5),
        max_in_flight: 16,
        max_body_bytes: 8 << 20,
        v1txs_max_body_bytes: 8 << 20,
        v1txs_deadline: Duration::from_secs(30),
        rate_per_ip: 20,
        rate_burst: 40,
        trusted_proxies: Vec::new(),
        read_threads: 2,
        ready_max_lag: 10,
        max_event_lists: 64,
        heavy_waiting_per_client: 32,
    };
    let st = Api::new(store, settings, TipWatch::default()).state();
    Fx {
        _dir: d,
        schema: build_schema(st, GraphqlSettings::default(), None),
    }
}

const SEL: &str = "totalCount pageInfo { hasNextPage hasPreviousPage startCursor endCursor } \
                   edges { cursor node { requestKey chainId height moduleName senderAccount \
                   receiverAccount amount } }";

/// The `transfers` connection of `args`, and the txs read to answer it.
async fn transfers(fx: &Fx, args: &str) -> (Value, u64) {
    let q = format!("{{ transfers({args}) {{ {SEL} }} }}");
    let before = tx_loads();
    let r = fx.schema.execute(q.as_str()).await;
    let loads = tx_loads() - before;
    assert!(r.errors.is_empty(), "{q}: {:?}", r.errors);
    let v = r.data.into_json().unwrap();
    (v["transfers"].clone(), loads)
}

fn heights(c: &Value) -> Vec<(i64, i64, String)> {
    c["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            let n = &e["node"];
            (
                n["chainId"].as_i64().unwrap(),
                n["height"].as_i64().unwrap(),
                n["moduleName"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// `last: N` without a cursor is the oldest end of the newest-first list, with stock's
/// `totalCount` and `pageInfo`, and reads only the txs on the page: none of the account's
/// 300 txs older than its first transfer.
#[tokio::test]
async fn last_on_a_big_account_reads_its_transfers_only() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let fx = fixture();
    let a = format!("accountName: \"{BIG}\"");
    let (full, _) = transfers(&fx, &format!("{a}, first: 50")).await;
    let want = vec![
        (0, 10, "coin".to_owned()),
        (0, 6, "coin".to_owned()),
        (0, 4, "kaddex.kdx".to_owned()),
    ];
    assert_eq!(heights(&full), want);
    assert_eq!(full["totalCount"], 3);
    let edges = full["edges"].as_array().unwrap().clone();

    let (c, loads) = transfers(&fx, &format!("{a}, last: 1")).await;
    assert_eq!(c["edges"].as_array().unwrap()[..], edges[2..], "last: 1");
    assert_eq!(c["totalCount"], 3);
    assert_eq!(c["pageInfo"]["hasPreviousPage"], true);
    assert_eq!(c["pageInfo"]["hasNextPage"], false);
    assert_eq!(c["pageInfo"]["startCursor"], edges[2]["cursor"]);
    assert!(loads <= MAX_LOADS, "last: 1 read {loads} txs");

    let (c, loads) = transfers(&fx, &format!("{a}, last: 2")).await;
    assert_eq!(c["edges"].as_array().unwrap()[..], edges[1..], "last: 2");
    assert!(loads <= MAX_LOADS, "last: 2 read {loads} txs");

    let (c, loads) = transfers(&fx, &format!("{a}, chainId: \"0\", last: 1")).await;
    assert_eq!(heights(&c), want[2..]);
    assert!(loads <= MAX_LOADS, "chainId last: 1 read {loads} txs");

    // `before: C` is the rows above C: from the oldest row, the two newer ones.
    let cur = edges[2]["cursor"].as_str().unwrap();
    let (c, _) = transfers(&fx, &format!("{a}, last: 5, before: \"{cur}\"")).await;
    assert_eq!(c["edges"].as_array().unwrap()[..], edges[..2]);

    // The first page reads its rows' txs only, too.
    let (c, loads) = transfers(&fx, &format!("{a}, first: 1")).await;
    assert_eq!(c["edges"].as_array().unwrap()[..], edges[..1]);
    assert!(loads <= MAX_LOADS, "first: 1 read {loads} txs");
}

/// `isNFT: true` on an account with 150 coin transfers and no NFT transfer is an empty page
/// with `totalCount` 0, read without loading its txs; an account's NFT transfers are listed.
#[tokio::test]
async fn nft_transfers_of_an_account_without_nfts_are_empty_and_cheap() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let fx = fixture();
    let (c, loads) = transfers(
        &fx,
        &format!("accountName: \"{NO_NFT}\", first: 10, isNFT: true"),
    )
    .await;
    assert_eq!(c["edges"], json!([]));
    assert_eq!(c["totalCount"], 0);
    assert_eq!(c["pageInfo"]["hasNextPage"], false);
    assert_eq!(c["pageInfo"]["hasPreviousPage"], false);
    assert!(
        loads <= MAX_LOADS,
        "isNFT on an account without NFTs read {loads} txs"
    );

    // Its plain transfers are all there.
    let (c, _) = transfers(&fx, &format!("accountName: \"{NO_NFT}\", first: 1")).await;
    assert_eq!(c["totalCount"], 150);

    let (c, loads) = transfers(
        &fx,
        &format!("accountName: \"{BIG}\", first: 10, isNFT: true"),
    )
    .await;
    assert_eq!(heights(&c), vec![(1, 8, "marmalade-v2.ledger".to_owned())]);
    assert_eq!(c["totalCount"], 1);
    assert!(loads <= MAX_LOADS, "isNFT read {loads} txs");
    let (c, _) = transfers(
        &fx,
        &format!("accountName: \"{BIG}\", last: 1, isNFT: true"),
    )
    .await;
    assert_eq!(heights(&c), vec![(1, 8, "marmalade-v2.ledger".to_owned())]);
}
