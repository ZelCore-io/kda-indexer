//! `transfers` walks start at the events fork, and `isNFT: true` reads only an account's
//! txs that hold a trusted ledger's `TRANSFER` event.
//!
//! The fixture is fork-shaped: a long history of txs with no events just below mainnet01's
//! events fork (chainweb emits none there), then transfers from the fork on. The pages are
//! compared with the old plans (no fork floor: a store without network meta; no narrowing:
//! the `test-hooks` switch), and the work is bounded with the `test-hooks` tx-load counter.
//! The counters and the switches are process-wide, so each test here holds [`LOCK`] (through
//! [`lock`], which resets the switches when it is taken and when it is dropped).

use std::sync::Arc;
use std::time::Duration;

use kdx_api::store::test_hooks::{and_probes, reset_and_chunk, set_and_chunk, tx_rows};
use kdx_api::{Api, ApiSettings, Store, TipWatch};
use kdx_decode::Family;
use kdx_decode::{decode_block, index_block, DecodedBlock, VerifyReport};
use kdx_graphql::txlist::test_hooks::{
    key_steps, nft_skips, set_nft_bulk, set_nft_narrowing, set_nft_precheck, set_nft_read_ahead,
    set_xfer_narrowing, tx_loads,
};
use kdx_graphql::{build_schema, GraphqlSettings, KdxSchema};
use kdx_hot::HotDict;
use kdx_segment::{Manifest, RangeKind, RangeWriter, WriteOpts};
use kdx_types::blake2b_256;
use kdx_types::hash::b64url_encode;
use kdx_types::{Dict, DictKind, TxKey};
use serde_json::{json, Value};
use tokio::sync::{Mutex, MutexGuard};

/// Mainnet01's events fork: chainweb emits no events below it.
const EVENTS_FORK: u32 = 1_138_000;
/// Heights of the pre-events history on chain 0 (one tx each by Alice and by Dave).
const PRE: u32 = 60;
/// Dave's coin transfers after the fork (no NFT among them).
const DAVE_COIN: u32 = 40;
/// Txs a bounded page may load.
const MAX_LOADS: u64 = 10;

const ALICE: &str = "k:alice";
const BOB: &str = "k:bob";
const CAROL: &str = "k:carol";
const DAVE: &str = "k:dave";
const NOBODY: &str = "k:nobody";
/// An account with a long coin history and no NFT, in a few big blocks between and after
/// the ledger transfers (not in [`ACCOUNTS`]: its pages are checked for their cost).
const ERIN: &str = "k:erin";
/// Erin's coin txs per block.
const ERIN_TXS: u32 = 400;
/// The receiver of Erin's coin.
const SINK: &str = "k:sink";
/// Posting keys an `isNFT` page of Erin's may read (her list holds 2,400 keys).
const MAX_KEY_STEPS: u64 = 100;
const ACCOUNTS: [&str; 5] = [ALICE, BOB, CAROL, DAVE, NOBODY];
/// An account whose coin txs alternate with other accounts' ledger transfers on chain 2
/// (Gil's to Hal), [`FRED_ALT`] pairs per block over the second frozen range and a few in
/// the hot tail, with five NFT transfers of its own (three at one frozen height, on chains
/// 2, 3 and 4): an intersection that seeks costs a seek per alternation.
const FRED: &str = "k:fred";
const GIL: &str = "k:gil";
const HAL: &str = "k:hal";
/// Fred's coin tx and Gil's ledger transfer pairs per chain-2 block.
const FRED_ALT: u32 = 16;
/// Fred's chain-2 blocks in the second frozen range (`EVENTS_FORK + 2 ..`).
const FRED_FROZEN_BLOCKS: u32 = 18;

/// A busy account named in marketplace txs that move other accounts' NFTs: each of its
/// chain-5 txs pays coin and emits a ledger transfer of Jon's to Kim, so the account's
/// postings and the ledgers' `TRANSFER` postings share every one of them, but only two
/// (one frozen, one hot) give it a row. The narrowed walk's keys are all its txs.
const IVY: &str = "k:ivy";
const JON: &str = "k:jon";
const KIM: &str = "k:kim";
/// Ivy's marketplace txs per chain-5 block.
const IVY_TXS: u32 = 4;
/// Ivy's chain-5 blocks: `EVENTS_FORK + 2 ..` (frozen up to `FROZEN[2]`, then hot).
const IVY_BLOCKS: u32 = 21;

/// The miner of every block: its account postings hold each coinbase, and no coinbase of the
/// fixture has a transfer (as mainnet01's have none for a long time after the events fork).
/// It has [`MINER_ROWS`] transfers of two tokens, on chain 6: one tx in the middle of the
/// frozen history and two in the hot tail, with coinbases before, between and after.
const MINER: &str = "k:miner";
const MINER_ROWS: usize = 4;
/// An account with transfers of more tokens than the walk merges lists for, one tx each.
const ZOE: &str = "k:zoe";
const ZOE_TOKENS: usize = kdx_graphql::txlist::MAX_XFER_LISTS + 1;

/// The trusted ledgers: the two defaults and a configured one.
const V1: &str = "marmalade.ledger";
const V2: &str = "marmalade-v2.ledger";
const CUSTOM: &str = "n_test.ledger";

static LOCK: Mutex<()> = Mutex::const_new(());

/// The `test-hooks` switches at their defaults: narrowing and the bulk intersection on,
/// the bulk chunk 4,096.
fn reset_hooks() {
    set_nft_narrowing(true);
    set_nft_bulk(true);
    set_nft_precheck(true);
    set_nft_read_ahead(true);
    set_xfer_narrowing(true);
    reset_and_chunk();
}

/// [`LOCK`] held; the switches are reset again when it is dropped, also when the test
/// panics.
struct Locked(#[allow(dead_code)] MutexGuard<'static, ()>);

impl Drop for Locked {
    fn drop(&mut self) {
        reset_hooks();
    }
}

/// The test lock, with the trusted ledgers set and the switches at their defaults.
async fn lock() -> Locked {
    let g = LOCK.lock().await;
    kdx_hot::nft::set_ledgers(vec![V1.into(), V2.into(), CUSTOM.into()]);
    reset_hooks();
    Locked(g)
}

fn ev(qual_module: &str, name: &str, params: Value) -> Value {
    let (ns, module) = match qual_module.rsplit_once('.') {
        Some((ns, m)) => (Some(ns), m),
        None => (None, qual_module),
    };
    json!({"params": params, "name": name,
           "module": {"namespace": ns, "name": module},
           "moduleHash": b64url_encode(&[11; 32])})
}

fn coin(from: &str, to: &str, amount: f64) -> Value {
    ev("coin", "TRANSFER", json!([from, to, amount]))
}

fn nft(ledger: &str, token: &str, from: &str, to: &str) -> Value {
    ev(ledger, "TRANSFER", json!([token, from, to, 1.0]))
}

/// One user tx: its sender and its events.
struct Tx {
    sender: &'static str,
    events: Vec<Value>,
}

fn tx(sender: &'static str, events: Vec<Value>) -> Tx {
    Tx { sender, events }
}

fn hash_of(tag: u8, c: u8, h: u32) -> [u8; 32] {
    let mut b = [tag; 32];
    b[0] = 0x80 | c;
    b[1] = h as u8;
    b[2] = (h >> 8) as u8;
    b
}

/// Block `(c, h)` with a coinbase and `txs` as its user txs.
fn block(c: u8, h: u32, txs: &[Tx]) -> DecodedBlock {
    let mut rows = Vec::new();
    for (i, t) in txs.iter().enumerate() {
        let cmd = json!({
            "payload": {"exec": {"data": null, "code": format!("(tx {c} {h} {i})")}},
            "meta": {"sender": t.sender, "chainId": c.to_string(),
                     "creationTime": 1_700_000_000u64 + u64::from(h),
                     "gasLimit": 1000, "gasPrice": 1e-8, "ttl": 600},
            "signers": [{"pubKey": "key"}],
            "nonce": format!("n-{c}-{h}-{i}"),
            "networkId": "mainnet01",
        })
        .to_string();
        let rk = blake2b_256(cmd.as_bytes()).to_b64url();
        let body =
            serde_json::to_vec(&json!({"hash": rk, "sigs": [{"sig": "ab"}], "cmd": cmd})).unwrap();
        let out = serde_json::to_vec(&json!({"gas": 1,
            "result": {"status": "success", "data": 1}, "reqKey": rk, "logs": null,
            "events": t.events, "metaData": null, "continuation": null, "txId": null}))
        .unwrap();
        rows.push(json!([b64url_encode(&body), b64url_encode(&out)]));
    }
    // Below the fork the coinbase has no event either.
    let cb_events = if h >= EVENTS_FORK {
        vec![ev("coin", "COINBASE", json!(["k:miner", 2.5]))]
    } else {
        Vec::new()
    };
    let cb = serde_json::to_vec(
        &json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": b64url_encode(&hash_of(0xCB, c, h)), "logs": null,
        "events": cb_events, "metaData": null, "continuation": null, "txId": null}),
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
        "transactions": rows, "minerData": b64url_encode(miner),
        "transactionsHash": b64url_encode(&hash_of(0xA7, c, h)),
        "outputsHash": b64url_encode(&hash_of(0xA8, c, h)),
        "payloadHash": payload_hash, "coinbase": b64url_encode(&cb),
    });
    decode_block(&header, &payload).expect("block decodes")
}

/// The blocks, oldest first.
fn blocks() -> Vec<(u8, u32, Vec<Tx>)> {
    let f = EVENTS_FORK;
    let mut v: Vec<(u8, u32, Vec<Tx>)> = Vec::new();
    // The pre-events history: txs with no events, sent by Alice and Dave.
    for h in f - PRE..f {
        v.push((0, h, vec![tx(ALICE, vec![]), tx(DAVE, vec![])]));
    }
    for h in f - 3..f {
        v.push((1, h, vec![tx(ALICE, vec![])]));
    }
    v.extend([
        (
            0,
            f,
            vec![
                tx(
                    ALICE,
                    vec![nft(V2, "t:1", ALICE, BOB), coin(BOB, ALICE, 2.5)],
                ),
                tx(ALICE, vec![coin(ALICE, DAVE, 1.5)]),
            ],
        ),
        // One tx moving tokens on two trusted ledgers: listed once, with both rows.
        (
            1,
            f,
            vec![tx(
                ALICE,
                vec![
                    nft(V1, "t:4", ALICE, BOB),
                    coin(ALICE, CAROL, 0.5),
                    nft(CUSTOM, "t:5", BOB, ALICE),
                ],
            )],
        ),
        // Non-NFT `TRANSFER`s only: a fungible module's, and an untrusted ledger's with
        // the NFT shape.
        (
            0,
            f + 1,
            vec![
                tx(
                    ALICE,
                    vec![
                        ev("kaddex.kdx", "TRANSFER", json!([ALICE, CAROL, 3.5])),
                        nft("n_fake.ledger", "t:9", ALICE, CAROL),
                    ],
                ),
                tx(BOB, vec![ev("coin", "NOTE", json!([CAROL]))]),
            ],
        ),
        // Alice sends a ledger transfer between Bob and Carol (no row of hers), and a
        // tx from Carol on the configured ledger.
        (
            1,
            f + 2,
            vec![
                tx(ALICE, vec![nft(V1, "t:2", BOB, CAROL)]),
                tx(CAROL, vec![nft(CUSTOM, "t:3", CAROL, ALICE)]),
            ],
        ),
        (
            0,
            f + 3,
            vec![
                tx(
                    BOB,
                    vec![nft(V1, "t:6", BOB, CAROL), nft(CUSTOM, "t:7", CAROL, BOB)],
                ),
                tx(BOB, vec![coin(BOB, ALICE, 1.0)]),
            ],
        ),
        (
            1,
            f + 4,
            vec![tx(ALICE, vec![nft(V2, "t:8", CAROL, ALICE)])],
        ),
    ]);
    // Dave's coin transfers: many txs, no NFT.
    for i in 0..DAVE_COIN {
        let c = (i % 2) as u8;
        v.push((c, f + 5 + i, vec![tx(DAVE, vec![coin(DAVE, BOB, 0.1)])]));
    }
    v.push((
        0,
        f + 5 + DAVE_COIN,
        vec![tx(CAROL, vec![nft(V2, "t:1", BOB, CAROL)])],
    ));
    // Erin's coin txs: two blocks between the ledger transfers (one in each frozen range of
    // the frozen fixture), four after the last one (hot).
    let erin = |c: u8, h: u32| {
        let txs = (0..ERIN_TXS)
            .map(|_| tx(ERIN, vec![coin(ERIN, SINK, 0.1)]))
            .collect();
        (c, h, txs)
    };
    // Fred's alternation: chain 2, a coin tx of his then a ledger transfer of Gil's,
    // FRED_ALT times per block; frozen from f + 2 to f + 19, hot from f + 20 on.
    let fred = |h: u32, pairs: u32, own: Option<Tx>| {
        let mut txs: Vec<Tx> = (0..pairs)
            .flat_map(|i| {
                [
                    tx(FRED, vec![coin(FRED, SINK, 0.1)]),
                    tx(GIL, vec![nft(V2, &format!("t:g{h}-{i}"), GIL, HAL)]),
                ]
            })
            .collect();
        if let Some(t) = own {
            txs.insert(txs.len() / 2, t);
        }
        (2, h, txs)
    };
    v.push(fred(
        f + 1,
        2,
        Some(tx(FRED, vec![nft(CUSTOM, "t:f3", FRED, GIL)])),
    ));
    for h in f + 2..f + 2 + FRED_FROZEN_BLOCKS {
        let own = (h == f + 10).then(|| tx(FRED, vec![nft(V2, "t:f1", GIL, FRED)]));
        v.push(fred(h, FRED_ALT, own));
    }
    // Fred's NFTs on two more chains at f + 10, each the only user tx of its block: a
    // cursor on the chain-3 one is the last tx of its chain at that height, so the resume
    // bound past it is not a stored key and the chain-4 one must stay out of the next page.
    v.push((3, f + 10, vec![tx(FRED, vec![nft(V2, "t:f4", FRED, GIL)])]));
    v.push((
        4,
        f + 10,
        vec![tx(GIL, vec![nft(CUSTOM, "t:f5", GIL, FRED)])],
    ));
    for h in f + 20..f + 23 {
        let own = (h == f + 21).then(|| tx(GIL, vec![nft(V1, "t:f2", FRED, HAL)]));
        v.push(fred(h, 3, own));
    }
    for h in f + 2..f + 2 + IVY_BLOCKS {
        let mut txs: Vec<Tx> = (0..IVY_TXS)
            .map(|i| {
                tx(
                    IVY,
                    vec![
                        coin(IVY, SINK, 0.1),
                        nft(V2, &format!("t:j{h}-{i}"), JON, KIM),
                    ],
                )
            })
            .collect();
        if h == f + 12 {
            txs.insert(4, tx(IVY, vec![nft(V1, "t:i1", JON, IVY)]));
        }
        if h == f + 21 {
            txs.insert(3, tx(KIM, vec![nft(V2, "t:i2", IVY, KIM)]));
        }
        v.push((5, h, txs));
    }
    let kdx = |from: &str, to: &str| ev("kaddex.kdx", "TRANSFER", json!([from, to, 3.5]));
    v.push((
        6,
        f + 12,
        vec![tx(SINK, vec![coin(SINK, MINER, 1.0), kdx(SINK, MINER)])],
    ));
    v.push((6, f + 30, vec![tx(SINK, vec![kdx(MINER, SINK)])]));
    v.push((6, f + 31, vec![tx(SINK, vec![coin(SINK, MINER, 2.0)])]));
    let zoe = (0..ZOE_TOKENS)
        .map(|i| {
            let token = format!("n_zoe.token-{i}");
            tx(ZOE, vec![ev(&token, "TRANSFER", json!([ZOE, SINK, 1.0]))])
        })
        .collect();
    v.push((7, f + 13, zoe));
    v.push(erin(1, f + 1));
    v.push(erin(1, f + 3));
    for i in 1..=4 {
        v.push(erin(0, f + 5 + DAVE_COIN + i));
    }
    v
}

/// The frozen fixture's step ranges: `[FROZEN[0], FROZEN[1])` and `[FROZEN[1], FROZEN[2])`;
/// heights from `FROZEN[2]` on stay hot. The ranges split the NFT heights, Erin's blocks
/// and Dave's coin run.
const FROZEN: [u32; 3] = [EVENTS_FORK - PRE, EVENTS_FORK + 2, EVENTS_FORK + 20];

struct Fx {
    _dir: tempfile::TempDir,
    schema: KdxSchema,
    store: Arc<Store>,
}

/// A hot-only store of [`blocks`] on `network` (None: no network meta, so no fork heights
/// are known and the walks read every key, the old path).
fn fixture(network: Option<&str>) -> Fx {
    fixture_at(network, false)
}

/// [`fixture`], with the heights below `FROZEN[2]` in two frozen step ranges when `frozen`
/// (as the freezer writes them), so that the walks and their seeks cross range and
/// frontier boundaries.
fn fixture_at(network: Option<&str>, frozen: bool) -> Fx {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 64,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    let mut t = hot.rw().unwrap();
    let mut dict = HotDict::load(&t).unwrap();
    if let Some(n) = network {
        t.set_meta(kdx_hot::env::meta::NETWORK, n.as_bytes())
            .unwrap();
    }
    let mut all = blocks();
    all.sort_by_key(|(c, h, _)| (*h, *c));
    let hot_from = if frozen { FROZEN[2] } else { 0 };
    if frozen {
        let segdir = d.path().join("segments");
        let mut m = Manifest::new("mainnet01");
        let mut first_txnum = 0;
        for (start, end) in [(FROZEN[0], FROZEN[1]), (FROZEN[1], FROZEN[2])] {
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
                let b = block(*c, *h, txs);
                let ib =
                    index_block(&b, &VerifyReport::default(), &mut dict).expect("block indexes");
                w.push(&ib).unwrap();
            }
            let entry = w.finish().unwrap();
            first_txnum = entry.end_txnum();
            m.push(entry).unwrap();
        }
        m.commit(&segdir).unwrap();
        t.set_frozen_frontier(FROZEN[2]).unwrap();
        t.set_next_txnum(first_txnum).unwrap();
    }
    for (c, h, txs) in all.iter().filter(|b| b.1 >= hot_from) {
        let b = block(*c, *h, txs);
        let ib = index_block(&b, &VerifyReport::default(), &mut dict).expect("block indexes");
        kdx_hot::tail::apply(&mut t, &ib, &mut dict).unwrap();
    }
    dict.persist(&mut t).unwrap();
    t.commit().unwrap();
    let store = Arc::new(Store::open(hot, d.path()).unwrap());
    let settings = ApiSettings {
        network: "mainnet01".into(),
        deadline: Duration::from_secs(10),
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
    let st = Api::new(store.clone(), settings, TipWatch::default()).state();
    Fx {
        _dir: d,
        schema: build_schema(st, GraphqlSettings::default(), None),
        store,
    }
}

const FIELDS: &str = "totalCount edges { cursor node { requestKey chainId height orderIndex \
                      moduleName senderAccount receiverAccount amount } } \
                      pageInfo { hasNextPage hasPreviousPage startCursor endCursor }";

/// The transfers connection of `args` (`totalCount` included) and the txs it loaded.
async fn page(fx: &Fx, args: &str, total: bool) -> (Value, u64) {
    let fields = if total {
        FIELDS.to_owned()
    } else {
        FIELDS.replacen("totalCount ", "", 1)
    };
    let q = format!("{{ transfers({args}) {{ {fields} }} }}");
    let before = tx_loads();
    let r = fx.schema.execute(q.as_str()).await;
    let loads = tx_loads() - before;
    assert!(r.errors.is_empty(), "{args}: {:?}", r.errors);
    let v = serde_json::to_value(&r.data).unwrap();
    (v["transfers"].clone(), loads)
}

fn edges(c: &Value) -> &Vec<Value> {
    c["edges"].as_array().unwrap()
}

/// Every page shape of `account` (`extra` added): first/last pages, each chain filter, and
/// a page resumed both ways from every edge (chain 2 only for [`FRED`], the only account
/// with chain-2 history). Compares `a` with `b` and returns the count of pages compared.
async fn compare(a: &Fx, b: &Fx, account: &str, extra: &str, toggle: Toggle) -> usize {
    let mut n = 0;
    for chain in [
        "",
        ", chainId: \"0\"",
        ", chainId: \"1\"",
        ", chainId: \"2\"",
    ] {
        if chain.contains('2') && account != FRED {
            continue;
        }
        for p in [
            "first: 1",
            "first: 2",
            "first: 100",
            "last: 1",
            "last: 3",
            "last: 100",
        ] {
            let args = format!("accountName: \"{account}\"{extra}{chain}, {p}");
            let (x, y) = both(a, b, &args, toggle).await;
            assert_eq!(x, y, "{args}");
            n += 1;
            for e in edges(&x) {
                let c = e["cursor"].as_str().unwrap();
                for more in [
                    format!("after: \"{c}\", first: 2"),
                    format!("before: \"{c}\", last: 2"),
                    format!("before: \"{c}\", last: 100"),
                    format!("after: \"{c}\", first: 100"),
                ] {
                    let args = format!("accountName: \"{account}\"{extra}{chain}, {more}");
                    let (x, y) = both(a, b, &args, toggle).await;
                    assert_eq!(x, y, "{args}");
                    n += 1;
                }
            }
        }
    }
    n
}

/// A `test-hooks` switch turned off for the second store of a comparison (None: both
/// with the defaults).
type Toggle = Option<fn(bool)>;

/// `args` on `a`, then on `b` (with the `toggle` switch off).
async fn both(a: &Fx, b: &Fx, args: &str, toggle: Toggle) -> (Value, Value) {
    let (x, _) = page(a, args, true).await;
    if let Some(t) = toggle {
        t(false);
    }
    let (y, _) = page(b, args, true).await;
    if let Some(t) = toggle {
        t(true);
    }
    (x, y)
}

/// The rows of a connection as listed: `(height, sender, receiver)`.
fn rows(c: &Value) -> Vec<(i64, String, String)> {
    edges(c)
        .iter()
        .map(|e| {
            let n = &e["node"];
            (
                n["height"].as_i64().unwrap(),
                n["senderAccount"].as_str().unwrap_or("").to_owned(),
                n["receiverAccount"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

/// `isNFT: true` reads the same edges, cursors, page info and `totalCount` narrowed (only
/// the account's txs with a trusted ledger's `TRANSFER`) as unnarrowed (every tx of the
/// account), for every account and page shape, on one store.
#[tokio::test]
async fn nft_pages_narrowed_answer_as_unnarrowed() {
    let _g = lock().await;
    // Hot only, and with the history split over two frozen ranges and the hot tail: the
    // seeks of both walk orders cross range and frontier boundaries.
    for frozen in [true, false] {
        let fx = fixture_at(Some("mainnet01"), frozen);
        let mut n = 0;
        for acct in ACCOUNTS.iter().chain([&ERIN, &FRED]) {
            n += compare(&fx, &fx, acct, ", isNFT: true", Some(set_nft_narrowing)).await;
        }
        assert!(n > 250, "the fixture gives rows to resume from: {n}");
    }
    let fx = fixture(Some("mainnet01"));
    // The rows are the fixture's, from all three trusted ledgers and none from the
    // untrusted one; the tx with two ledgers' transfers is listed once with both rows.
    let (c, _) = page(
        &fx,
        &format!("accountName: \"{ALICE}\", isNFT: true, first: 100"),
        true,
    )
    .await;
    let f = i64::from(EVENTS_FORK);
    assert_eq!(
        rows(&c),
        vec![
            (f + 4, CAROL.to_owned(), ALICE.to_owned()),
            (f + 2, CAROL.to_owned(), ALICE.to_owned()),
            (f, BOB.to_owned(), ALICE.to_owned()),
            (f, ALICE.to_owned(), BOB.to_owned()),
            (f, ALICE.to_owned(), BOB.to_owned()),
        ],
        "{c}"
    );
    assert_eq!(c["totalCount"], json!(5), "{c}");
    for (acct, want) in [(BOB, 7), (CAROL, 6), (DAVE, 0), (NOBODY, 0)] {
        let (c, _) = page(
            &fx,
            &format!("accountName: \"{acct}\", isNFT: true, last: 100"),
            true,
        )
        .await;
        assert_eq!(edges(&c).len(), want, "{acct}: {c}");
        assert_eq!(c["totalCount"], json!(want), "{acct}: {c}");
    }
}

/// Same edges, order, cursors, page info and `totalCount` with the events floor (mainnet01)
/// as without it (no network meta), for every account, fungible and NFT, every page shape.
#[tokio::test]
async fn transfer_walks_from_the_events_fork_answer_as_before() {
    let _g = lock().await;
    let new = fixture(Some("mainnet01"));
    let old = fixture(None);
    let mut n = 0;
    for acct in ACCOUNTS {
        for extra in ["", ", isNFT: true"] {
            n += compare(&new, &old, acct, extra, None).await;
        }
    }
    assert!(n > 400, "the fixture gives rows to resume from: {n}");
    // `last` beyond the total lists every row, the oldest being the fork's first.
    let (c, _) = page(&new, &format!("accountName: \"{ALICE}\", last: 100"), true).await;
    let e = edges(&c);
    assert_eq!(e[e.len() - 1]["node"]["height"], json!(EVENTS_FORK), "{c}");
    assert_eq!(c["pageInfo"]["hasPreviousPage"], json!(false), "{c}");
}

/// The pages that read a long pre-events history before the floor and the narrowing load a
/// few txs now: `last: 1` of an account whose oldest txs have no events (checked against the
/// account postings, without their own narrowing), and `isNFT` of an
/// account with many coin transfers and no NFT. The old plans load far more.
#[tokio::test]
async fn pages_over_a_pre_events_history_load_a_few_txs() {
    let _g = lock().await;
    let new = fixture(Some("mainnet01"));
    let old = fixture(None);
    for args in [
        format!("accountName: \"{ALICE}\", last: 1"),
        format!("accountName: \"{ALICE}\", last: 1, chainId: \"0\""),
        format!("accountName: \"{DAVE}\", last: 1"),
        format!("accountName: \"{DAVE}\", first: 10, isNFT: true"),
        format!("accountName: \"{NOBODY}\", first: 10, isNFT: true"),
        format!("accountName: \"{ALICE}\", first: 10, isNFT: true"),
    ] {
        let (_, loads) = page(&new, &args, false).await;
        assert!(loads <= MAX_LOADS, "{args}: loaded {loads} txs");
    }
    // Without the floor `last: 1` loads Alice's whole pre-events history first.
    set_xfer_narrowing(false);
    let (_, loads) = page(&old, &format!("accountName: \"{ALICE}\", last: 1"), false).await;
    assert!(loads >= u64::from(PRE), "no floor: loaded {loads} txs");
    set_xfer_narrowing(true);
    // Without the narrowing an NFT-less account's `isNFT` page loads each of its txs:
    // from the fork on with the floor, its whole history without.
    set_nft_narrowing(false);
    let nft10 = format!("accountName: \"{DAVE}\", first: 10, isNFT: true");
    let (_, loads) = page(&new, &nft10, false).await;
    assert!(
        loads >= u64::from(DAVE_COIN),
        "no narrowing: loaded {loads} txs"
    );
    let (_, loads) = page(&old, &nft10, false).await;
    assert!(
        loads >= u64::from(DAVE_COIN + PRE),
        "no narrowing, no floor: loaded {loads} txs"
    );
    set_nft_narrowing(true);
}

/// The fungible pages of an account read its transfer postings of every token: the same
/// edges, order, cursors, page info and `totalCount` as its account postings give, for every
/// page shape, hot only and over frozen ranges.
#[tokio::test]
async fn account_transfer_pages_narrowed_answer_as_unnarrowed() {
    let _g = lock().await;
    for frozen in [true, false] {
        let fx = fixture_at(Some("mainnet01"), frozen);
        let mut n = 0;
        for acct in [ALICE, CAROL, NOBODY, MINER] {
            n += compare(&fx, &fx, acct, "", Some(set_xfer_narrowing)).await;
        }
        assert!(n > 100, "the fixture gives rows to resume from: {n}");
        // One account with more tokens than the walk merges: its account postings, as before.
        for p in ["first: 3", "last: 3", "first: 100", "last: 100"] {
            let args = format!("accountName: \"{ZOE}\", {p}");
            let (x, y) = both(&fx, &fx, &args, Some(set_xfer_narrowing)).await;
            assert_eq!(x, y, "{args}");
            assert_eq!(x["totalCount"], json!(ZOE_TOKENS), "{args}");
        }
    }
}

/// A miner's account postings hold a coinbase per block that gives no transfer row. The
/// pages at either end of its transfers load only its transfers: `last: 1` does not read the
/// coinbases below the oldest one, and neither does the `first`/`after` page that reaches
/// it (which has to see that no row is left).
#[tokio::test]
async fn transfer_pages_skip_a_miners_coinbases_without_transfers() {
    let _g = lock().await;
    for frozen in [true, false] {
        let fx = fixture_at(Some("mainnet01"), frozen);
        let (all, loads) = page(&fx, &format!("accountName: \"{MINER}\", first: 100"), false).await;
        assert_eq!(edges(&all).len(), MINER_ROWS, "{all}");
        assert_eq!(all["pageInfo"]["hasNextPage"], json!(false), "{all}");
        assert!(loads <= MAX_LOADS, "first: 100 loaded {loads} txs");
        let last = &edges(&all)[MINER_ROWS - 1];
        let (c, loads) = page(&fx, &format!("accountName: \"{MINER}\", last: 1"), false).await;
        assert_eq!(edges(&c), std::slice::from_ref(last), "{c}");
        assert!(loads <= MAX_LOADS, "last: 1 loaded {loads} txs");
        // The old plan reads every coinbase from the fork up.
        set_xfer_narrowing(false);
        let (d, loads) = page(&fx, &format!("accountName: \"{MINER}\", last: 1"), false).await;
        set_xfer_narrowing(true);
        assert_eq!(c, d);
        assert!(loads > 4 * MAX_LOADS, "not narrowed: loaded {loads} txs");
    }
}

/// A `totalCount` the stored counts cannot answer walks from the fork too: an account's
/// NFT count without the narrowing (the old plan) decodes only its txs from the fork on.
/// Without the floor it decodes the pre-events history as well. The counts agree.
#[tokio::test]
async fn total_count_walks_from_the_events_fork() {
    let _g = lock().await;
    let new = fixture(Some("mainnet01"));
    let old = fixture(None);
    // Alice's txs from the fork on, plus the page's.
    let bound = 2 * MAX_LOADS;
    for args in [
        format!("accountName: \"{ALICE}\", first: 1"),
        format!("accountName: \"{ALICE}\", last: 1"),
        format!("accountName: \"{ALICE}\", first: 1, isNFT: true"),
    ] {
        let (c, loads) = page(&new, &args, true).await;
        assert!(loads <= bound, "{args}: loaded {loads} txs");
        set_nft_narrowing(false);
        let (d, loads) = page(&new, &args, true).await;
        assert!(loads <= bound, "{args}, no narrowing: loaded {loads} txs");
        let (e, old_loads) = page(&old, &args, true).await;
        set_nft_narrowing(true);
        assert_eq!(c, d, "{args}");
        assert_eq!(c, e, "{args}");
        if args.contains("isNFT") {
            assert!(
                old_loads >= u64::from(PRE),
                "{args}, no narrowing, no floor: loaded {old_loads} txs"
            );
        }
    }
}

/// The pages of an account with a long history and no NFT read a bounded number of posting
/// keys and load no tx, newest first and oldest first (`first`, `last`, `after`, `before`,
/// each chain filter), hot and frozen: the intersection with the ledger `TRANSFER` postings
/// seeks past the runs of the account's keys. The plan without the narrowing loads each of
/// the account's txs.
#[tokio::test]
async fn nft_pages_of_a_long_history_read_a_bounded_number_of_keys() {
    let _g = lock().await;
    for frozen in [true, false] {
        let fx = fixture_at(Some("mainnet01"), frozen);
        // The bulk intersection of the frozen ranges probes the shorter side: here the
        // ledgers' lists, as Erin's is longer.
        let (erin, ledgers) = frozen_lens(&fx, ERIN);
        if frozen {
            assert!(erin > 2 * ledgers, "Erin {erin}, ledgers {ledgers}");
        }
        let (c, _) = page(
            &fx,
            &format!("accountName: \"{ALICE}\", isNFT: true, first: 100"),
            false,
        )
        .await;
        let cursors: Vec<String> = edges(&c)
            .iter()
            .map(|e| e["cursor"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(cursors.len(), 5, "{c}");
        let mut shapes = vec!["first: 10".to_owned(), "last: 10".to_owned()];
        for cur in [&cursors[0], &cursors[2], &cursors[4]] {
            shapes.push(format!("after: \"{cur}\", first: 10"));
            shapes.push(format!("before: \"{cur}\", last: 10"));
        }
        for chain in ["", ", chainId: \"0\"", ", chainId: \"1\""] {
            for p in &shapes {
                let args = format!("accountName: \"{ERIN}\", isNFT: true{chain}, {p}");
                let (steps, probes) = (key_steps(), and_probes());
                let (c, loads) = page(&fx, &args, false).await;
                let (steps, probes) = (key_steps() - steps, and_probes() - probes);
                assert!(edges(&c).is_empty(), "{args}: {c}");
                assert!(
                    probes <= erin.min(ledgers),
                    "{args} (frozen {frozen}): probed {probes} values"
                );
                assert!(
                    loads <= MAX_LOADS,
                    "{args} (frozen {frozen}): loaded {loads}"
                );
                assert!(
                    steps <= MAX_KEY_STEPS,
                    "{args} (frozen {frozen}): read {steps} posting keys"
                );
            }
        }
        // The old plan loads each of Erin's txs.
        set_nft_narrowing(false);
        for p in ["first: 10", "last: 10"] {
            let args = format!("accountName: \"{ERIN}\", isNFT: true, {p}");
            let (_, loads) = page(&fx, &args, false).await;
            assert!(loads >= u64::from(6 * ERIN_TXS), "{args}: loaded {loads}");
        }
        set_nft_narrowing(true);
    }
}

/// The posting seeks of the store view, on the frozen fixture: for each list (long and
/// short, account and event), from every key, the keys just around it (absent keys), the
/// first and last keys, past both ends and the range and frontier boundaries,
/// `postings_at_or_below` gives the keys `<= k` newest first and `postings_oldest_from` the
/// keys `>= k` oldest first, as the full walk filtered.
#[tokio::test]
async fn posting_seeks_from_every_kind_of_key() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let view = fx
        .store
        .view(std::time::Instant::now() + Duration::from_secs(60))
        .unwrap();
    let d = view.dict();
    let mut lists: Vec<(Family, u64)> = [ALICE, BOB, DAVE, ERIN]
        .iter()
        .map(|a| {
            (
                Family::Acct,
                u64::from(d.find(DictKind::Account, a).unwrap()),
            )
        })
        .collect();
    for l in [V1, V2, CUSTOM] {
        let id = d
            .find(DictKind::EventName, &format!("{l}.TRANSFER"))
            .unwrap();
        lists.push((Family::Evt, u64::from(id)));
    }
    let q = kdx_api::PostingQuery::default();
    for (fam, e) in lists {
        let full: Vec<TxKey> = view
            .postings(fam, e, q)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!full.is_empty(), "{fam:?} {e}");
        let mut probes = vec![TxKey(0), TxKey(u64::MAX), full[0], full[full.len() - 1]];
        for h in FROZEN {
            for h in [h - 1, h, h + 1] {
                probes.extend([TxKey::new(h, 0, 0), TxKey::new(h, 255, u16::MAX)]);
            }
        }
        for k in &full {
            probes.extend([*k, TxKey(k.0 - 1), TxKey(k.0 + 1), TxKey(k.0 + (1 << 8))]);
        }
        for (i, k) in probes.into_iter().enumerate() {
            // A few keys from every probe; the whole walk from some.
            let take = if i % 97 == 0 { usize::MAX } else { 3 };
            let le: Vec<TxKey> = view
                .postings_at_or_below(fam, e, q, k)
                .unwrap()
                .take(take)
                .map(Result::unwrap)
                .collect();
            let want: Vec<TxKey> = full
                .iter()
                .copied()
                .filter(|x| *x <= k)
                .take(take)
                .collect();
            assert_eq!(le, want, "{fam:?} {e}: <= {k:?}");
            let ge: Vec<TxKey> = view
                .postings_oldest_from(fam, e, k)
                .unwrap()
                .take(take)
                .map(Result::unwrap)
                .collect();
            let want: Vec<TxKey> = full
                .iter()
                .rev()
                .copied()
                .filter(|x| *x >= k)
                .take(take)
                .collect();
            assert_eq!(ge, want, "{fam:?} {e}: >= {k:?}");
        }
        // A seek above the query's own `before` keeps that bound.
        let mid = full[full.len() / 2];
        let bounded = kdx_api::PostingQuery {
            before: Some(mid),
            ..q
        };
        let le: Vec<TxKey> = view
            .postings_at_or_below(fam, e, bounded, full[0])
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let want: Vec<TxKey> = full.iter().copied().filter(|x| *x < mid).collect();
        assert_eq!(le, want, "{fam:?} {e}: before {mid:?}");
    }
}

/// The ascending posting seek from a key that is not a stored tx, on the frozen fixture:
/// Dave's coin txs at odd offsets make blocks on chain 1 alone at their heights, so the
/// probe `(h, 0, 0)` has no chain-0 slot at `h` and the frozen part starts from the first
/// TxNum of `h` (the fallback after the TxNum lookup). That first TxNum is the chain-1
/// coinbase `(h, 1, 0)`, which is in the `coin.COINBASE` event list: the seek must return
/// it first, then the rest of the list, oldest first.
#[tokio::test]
async fn posting_seek_from_a_key_without_a_stored_tx() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let view = fx
        .store
        .view(std::time::Instant::now() + Duration::from_secs(60))
        .unwrap();
    let cb = view
        .dict()
        .find(DictKind::EventName, "coin.COINBASE")
        .unwrap();
    let cb = u64::from(cb);
    let full: Vec<TxKey> = view
        .postings_oldest_from(Family::Evt, cb, TxKey(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut probed = 0;
    for i in (1..DAVE_COIN).step_by(2) {
        let h = EVENTS_FORK + 5 + i;
        if h >= FROZEN[2] {
            break;
        }
        let first = TxKey::new(h, 1, 0);
        assert!(full.contains(&first), "coinbase at {h}");
        assert!(
            !full.contains(&TxKey::new(h, 0, 0)),
            "no chain-0 block at {h}"
        );
        let got: Vec<TxKey> = view
            .postings_oldest_from(Family::Evt, cb, TxKey::new(h, 0, 0))
            .unwrap()
            .take(2)
            .map(Result::unwrap)
            .collect();
        let want: Vec<TxKey> = full
            .iter()
            .copied()
            .filter(|k| *k >= first)
            .take(2)
            .collect();
        assert_eq!(got, want, "from ({h}, 0, 0)");
        assert_eq!(got[0], first, "from ({h}, 0, 0)");
        probed += 1;
    }
    assert!(probed >= 5, "frozen chain-1-only heights probed: {probed}");
}

/// The bulk intersection of the frozen ranges answers as the intersection that seeks
/// through them: the same edges, cursors, page info and `totalCount`, for every account
/// and page shape (each chain filter, resumed both ways from every edge), on the frozen
/// fixture (two ranges and a hot tail, with the default chunk and one of 3 probes) and hot
/// only. The 3-probe chunk runs for the accounts whose windows cross chunks (Fred and
/// Erin); the others' windows fit one chunk of 3 or have no list in the range.
#[tokio::test]
async fn nft_bulk_intersection_answers_as_the_seeks() {
    let _g = lock().await;
    let all: Vec<&str> = ACCOUNTS.iter().copied().chain([ERIN, FRED]).collect();
    // A chunk of 3 probes: the bulk walk resumes inside each range's window.
    for (frozen, chunk, accts, min) in [
        (true, 4096, &all[..], 400),
        (true, 3, &[ERIN, FRED][..], 100),
        (false, 4096, &all[..], 400),
    ] {
        let fx = fixture_at(Some("mainnet01"), frozen);
        set_and_chunk(chunk);
        let mut n = 0;
        for acct in accts {
            n += compare(&fx, &fx, acct, ", isNFT: true", Some(set_nft_bulk)).await;
        }
        reset_and_chunk();
        assert!(n > min, "the fixture gives rows to resume from: {n}");
    }
    // Fred's rows: his five NFT transfers, one in the first frozen range, three at one
    // height of the second (chains 4, 3 and 2) and one hot.
    let fx = fixture_at(Some("mainnet01"), true);
    let (c, _) = page(
        &fx,
        &format!("accountName: \"{FRED}\", isNFT: true, first: 100"),
        true,
    )
    .await;
    let f = i64::from(EVENTS_FORK);
    assert_eq!(
        rows(&c),
        vec![
            (f + 21, FRED.to_owned(), HAL.to_owned()),
            (f + 10, GIL.to_owned(), FRED.to_owned()),
            (f + 10, FRED.to_owned(), GIL.to_owned()),
            (f + 10, GIL.to_owned(), FRED.to_owned()),
            (f + 1, FRED.to_owned(), GIL.to_owned()),
        ],
        "{c}"
    );
    // The page after the chain-3 row (the last tx of chain 3 at f + 10) resumes below it:
    // the chain-2 row and the older one, not the chain-4 row above the cursor.
    let cur = edges(&c)[2]["cursor"].as_str().unwrap().to_owned();
    let (d, _) = page(
        &fx,
        &format!("accountName: \"{FRED}\", isNFT: true, after: \"{cur}\", first: 100"),
        false,
    )
    .await;
    assert_eq!(rows(&d), rows(&c)[3..].to_vec(), "{d}");
}

/// An account whose txs alternate with other accounts' ledger transfers: its `isNFT` pages
/// read a bounded number of posting keys through the frozen ranges (each range is
/// intersected in bulk), newest and oldest first, each chain filter. The intersection that
/// seeks through them reads a key or a seek per alternation.
#[tokio::test]
async fn nft_pages_of_an_alternating_history_read_a_bounded_number_of_keys() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let alternations = u64::from(FRED_ALT * FRED_FROZEN_BLOCKS);
    let (fred, ledgers) = frozen_lens(&fx, FRED);
    for chain in ["", ", chainId: \"2\"", ", chainId: \"0\""] {
        for p in ["first: 10", "last: 10", "first: 1", "last: 1"] {
            let args = format!("accountName: \"{FRED}\", isNFT: true{chain}, {p}");
            let (steps, probes) = (key_steps(), and_probes());
            let (c, loads) = page(&fx, &args, false).await;
            let (steps, probes) = (key_steps() - steps, and_probes() - probes);
            assert!(loads <= MAX_LOADS, "{args}: loaded {loads}");
            assert!(steps <= MAX_KEY_STEPS, "{args}: read {steps} posting keys");
            // The frozen part: at most the shorter side's entries.
            assert!(
                probes <= fred.min(ledgers),
                "{args}: probed {probes} values"
            );
            set_nft_bulk(false);
            let old = key_steps();
            let (d, _) = page(&fx, &args, false).await;
            let old = key_steps() - old;
            set_nft_bulk(true);
            assert_eq!(c, d, "{args}");
            // The pages that walk the whole frozen part (all three rows, or none on
            // chain 0) cost the seeking plan a step per alternation.
            if !p.ends_with(": 1") || chain.contains('0') {
                assert!(
                    old >= alternations,
                    "{args}: the seeking plan read {old} keys"
                );
            }
        }
    }
}

/// The posting lists of `account` and of the trusted ledgers' `TRANSFER` events in `view`.
fn lists(view: &kdx_api::store::View, account: &str) -> ((Family, u64), Vec<(Family, u64)>) {
    let d = view.dict();
    let a = (
        Family::Acct,
        u64::from(d.find(DictKind::Account, account).unwrap()),
    );
    let ledgers = [V1, V2, CUSTOM]
        .iter()
        .map(|l| {
            let id = d
                .find(DictKind::EventName, &format!("{l}.TRANSFER"))
                .unwrap();
            (Family::Evt, u64::from(id))
        })
        .collect();
    (a, ledgers)
}

/// The entries below [`FROZEN`]`[2]` (the frozen part of the frozen fixture) of `account`'s
/// posting list, and of the trusted ledgers' `TRANSFER` lists together.
fn frozen_lens(fx: &Fx, account: &str) -> (u64, u64) {
    let view = fx
        .store
        .view(std::time::Instant::now() + Duration::from_secs(60))
        .unwrap();
    let (a, ledgers) = lists(&view, account);
    let q = kdx_api::PostingQuery {
        before: Some(TxKey::new(FROZEN[2], 0, 0)),
        ..Default::default()
    };
    let len = |(f, e): (Family, u64)| view.postings(f, e, q).unwrap().count() as u64;
    (len(a), ledgers.into_iter().map(len).sum())
}

/// The bulk walk of the frozen ranges on the store view (frozen fixture):
/// - Lists that never meet (Erin's coin txs and the ledgers' transfers) emit no key, so
///   only the walk's own clock bounds it: with a 1-probe chunk and a deadline already
///   passed it ends with a deadline error, newest and oldest first, and nothing else.
///   Without the deadline the same walk probes the ranges and finds no key.
/// - Newest first below a bound that is not a stored key, just above the last tx of its
///   chain at its height (a page cursor's resume bound), it keeps only the keys below the
///   bound: Fred's match on a higher chain at that height is left out. The TxNum bound of
///   such a key is its whole height, so the key filter is what keeps it exact.
#[tokio::test]
async fn frozen_bulk_walks_keep_their_bound_and_deadline() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let view = fx
        .store
        .view(std::time::Instant::now() + Duration::from_secs(60))
        .unwrap();
    let q = kdx_api::PostingQuery::default();
    let (fred, ledgers) = lists(&view, FRED);
    let all: Vec<TxKey> = view
        .frozen_and_any(fred, ledgers.clone(), q, None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let h = EVENTS_FORK + 10;
    let at = |c: u8| {
        all.iter()
            .copied()
            .find(|k| k.height() == h && k.chain() == c)
    };
    let (Some(c3), Some(_)) = (at(3), at(4)) else {
        panic!("Fred's matches at {h} on chains 3 and 4: {all:?}");
    };
    // The resume bound of a cursor on the chain-3 tx (`through_tx`): not a stored key.
    let upper = TxKey(c3.0 + (1 << 8));
    let got: Vec<TxKey> = view
        .frozen_and_any(
            fred,
            ledgers,
            kdx_api::PostingQuery {
                before: Some(upper),
                ..q
            },
            None,
        )
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let want: Vec<TxKey> = all.iter().copied().filter(|k| *k < upper).collect();
    assert_eq!(got, want, "below {upper:?}");
    assert_eq!(got.first(), Some(&c3), "below {upper:?}");

    let (erin, ledgers) = lists(&view, ERIN);
    set_and_chunk(1);
    for desc in [true, false] {
        let walk = |until| {
            if desc {
                view.frozen_and_any(erin, ledgers.clone(), q, until)
            } else {
                view.frozen_and_any_oldest_from(erin, ledgers.clone(), TxKey(0), until)
            }
            .unwrap()
            .collect::<Vec<_>>()
        };
        let probes = and_probes();
        let got = walk(None);
        let probes = and_probes() - probes;
        assert!(got.is_empty(), "desc {desc}: {got:?}");
        assert!(probes > 100, "desc {desc}: probed {probes} values");
        let got = walk(Some(std::time::Instant::now()));
        assert!(
            matches!(got[..], [Err(kdx_api::ApiError::Deadline)]),
            "desc {desc}: {got:?}"
        );
    }
}

/// The live shape of an empty `isNFT` page: a busy account whose txs nearly all emit
/// another account's ledger transfer. Every one of them is a key of the narrowed walk; the
/// record pre-check skips those whose ledger transfers do not name the account, so a page
/// loads only the txs that give it rows (the plan before the check loaded each key). The
/// pages, cursors and counts are the ones the walk without the check gives.
#[tokio::test]
async fn nft_pages_of_a_busy_account_load_only_its_own_transfers() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let bystanders = u64::from(IVY_TXS * IVY_BLOCKS);
    for chain in ["", ", chainId: \"5\"", ", chainId: \"0\""] {
        for p in ["first: 10", "last: 10", "first: 1", "last: 1"] {
            let args = format!("accountName: \"{IVY}\", isNFT: true{chain}, {p}");
            let skips = nft_skips();
            let (c, loads) = page(&fx, &args, false).await;
            let skips = nft_skips() - skips;
            assert!(loads <= 2, "{args}: loaded {loads}");
            set_nft_precheck(false);
            let (d, old) = page(&fx, &args, false).await;
            set_nft_precheck(true);
            assert_eq!(c, d, "{args}");
            // A page that walks every key (both rows, none before) loaded each of
            // Ivy's txs before the check; the check skipped them instead.
            if !p.ends_with(": 1") && !chain.contains('0') {
                assert!(
                    old >= bystanders,
                    "{args}: the plan without the check loaded {old}"
                );
                assert!(skips >= bystanders, "{args}: skipped {skips}");
            }
        }
    }
    let r = rows(
        &page(
            &fx,
            &format!("accountName: \"{IVY}\", isNFT: true, first: 10"),
            true,
        )
        .await
        .0,
    );
    let f = i64::from(EVENTS_FORK);
    assert_eq!(
        r,
        vec![
            (f + 21, IVY.to_owned(), KIM.to_owned()),
            (f + 12, JON.to_owned(), IVY.to_owned()),
        ]
    );
    // Every page shape, resumed both ways from every edge, with `totalCount` (the count
    // walk takes the check too): the same as without the check.
    let n = compare(&fx, &fx, IVY, ", isNFT: true", Some(set_nft_precheck)).await;
    assert!(n > 20, "{n} pages");
    // Jon's and Kim's pages give the rows the check keeps (the ledger sides).
    for acct in [JON, KIM] {
        compare(&fx, &fx, acct, ", isNFT: true", Some(set_nft_precheck)).await;
    }
}

/// The narrowed NFT page walks read their candidates' records ahead in batches (frozen
/// fixture): a page of Ivy's, whose keys are all her marketplace txs (four per chain-5
/// block, a few to a compressed row), decompresses each tx row once per batch rather than
/// once per key, and answers as the walk that reads each record when it reaches its key:
/// the same edges, cursors, page info and `totalCount` for every page shape, resumed both
/// ways from every edge (the read-ahead's batches hold both of Ivy's rows, newest and
/// oldest first). Other accounts' NFT pages answer the same too.
#[tokio::test]
async fn nft_pages_read_their_candidates_ahead_in_batches() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let frozen = u64::from(IVY_TXS * (FROZEN[2] - EVENTS_FORK - 2));
    for p in ["first: 10", "last: 10"] {
        for chain in ["", ", chainId: \"5\""] {
            let args = format!("accountName: \"{IVY}\", isNFT: true{chain}, {p}");
            let rows = tx_rows();
            let (c, _) = page(&fx, &args, false).await;
            let on = tx_rows() - rows;
            set_nft_read_ahead(false);
            let rows = tx_rows();
            let (d, _) = page(&fx, &args, false).await;
            let off = tx_rows() - rows;
            set_nft_read_ahead(true);
            assert_eq!(c, d, "{args}");
            assert_eq!(edges(&c).len(), 2, "{args}");
            // At least one row per frozen key one by one; a few keys to a row in batches.
            eprintln!("{args}: tx rows read ahead {on}, one by one {off}");
            assert!(off >= frozen, "{args}: one by one {off}");
            assert!(
                on > 0 && on * 3 <= off,
                "{args}: {on} rows read ahead, {off} without"
            );
        }
    }
    let n = compare(&fx, &fx, IVY, ", isNFT: true", Some(set_nft_read_ahead)).await;
    assert!(n > 20, "{n} pages");
    for acct in [JON, KIM, FRED, ALICE, BOB, ERIN] {
        compare(&fx, &fx, acct, ", isNFT: true", Some(set_nft_read_ahead)).await;
    }
}

/// The store view's read-ahead of tx records (frozen fixture): in order, each `Some` the
/// record `View::tx` reads, the hot and missing keys `None`, each compressed row read once
/// for a run of keys in it; and nothing read once the deadline has passed.
#[tokio::test]
async fn tx_read_ahead_answers_as_the_reads_and_stops_at_the_deadline() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    let view = fx
        .store
        .view(std::time::Instant::now() + Duration::from_secs(60))
        .unwrap();
    let (ivy, _) = lists(&view, IVY);
    let mut keys: Vec<TxKey> = view
        .postings(ivy.0, ivy.1, kdx_api::PostingQuery::default())
        .unwrap()
        .map(Result::unwrap)
        .collect();
    // A key that is no stored tx, between two of hers.
    keys.insert(5, TxKey::new(EVENTS_FORK + 10, 5, 999));
    let hot = keys.iter().filter(|k| k.height() >= FROZEN[2]).count();
    assert!(hot > 0 && hot < keys.len());
    let rows = tx_rows();
    let ahead = view.txs_ahead(&keys, std::time::Instant::now() + Duration::from_secs(60));
    let read = tx_rows() - rows;
    assert_eq!(ahead.len(), keys.len());
    for (k, r) in keys.iter().zip(&ahead) {
        if k.height() >= FROZEN[2] || k.pos() == 999 {
            assert!(r.is_none(), "{k:?}");
        } else {
            assert_eq!(r.as_ref(), Some(&view.tx(*k).unwrap().unwrap()), "{k:?}");
        }
    }
    let frozen = (keys.len() - hot - 1) as u64;
    assert!(
        read > 0 && read * 3 <= frozen,
        "{read} rows for {frozen} records"
    );
    // Oldest first as well (the last/before walk's order).
    let mut asc = keys.clone();
    asc.reverse();
    let mut back = view.txs_ahead(&asc, std::time::Instant::now() + Duration::from_secs(60));
    back.reverse();
    assert_eq!(back, ahead);
    // A passed deadline reads no row and gives no record.
    let rows = tx_rows();
    let none = view.txs_ahead(&keys, std::time::Instant::now());
    assert_eq!(tx_rows() - rows, 0);
    assert!(none.iter().all(Option::is_none));
}

/// The `isNFT` transfers page of `args` (no `totalCount`) on a request whose deadline is
/// `deadline`: the messages of its errors, and its data.
async fn page_by(fx: &Fx, args: &str, deadline: std::time::Instant) -> (Vec<String>, Value) {
    let fields = FIELDS.replacen("totalCount ", "", 1);
    let q = format!("{{ transfers({args}) {{ {fields} }} }}");
    let req = async_graphql::Request::new(q).data(kdx_graphql::ReqCtx { deadline });
    let r = fx.schema.execute(req).await;
    let errs = r.errors.iter().map(|e| e.message.clone()).collect();
    (
        errs,
        serde_json::to_value(&r.data).unwrap()["transfers"].clone(),
    )
}

/// An error of the narrowed NFT key walk reaches the answer through the read-ahead, in its
/// place (frozen fixture, a 1-probe chunk): on a request whose deadline has passed, the
/// bulk intersection ends the walk with a deadline error, after the keys it gave before
/// (Ivy's first page) or with none (the others, and her `last` page, which walks oldest
/// first). The page is that error, read ahead or not, never the short page the keys before
/// it make with `hasNextPage: false`. With time to spare the same pages answer.
#[tokio::test]
async fn nft_key_walk_errors_pass_through_the_read_ahead() {
    let _g = lock().await;
    let fx = fixture_at(Some("mainnet01"), true);
    set_and_chunk(1);
    for acct in [IVY, ERIN, FRED] {
        for p in ["first: 5", "last: 5"] {
            let args = format!("accountName: \"{acct}\", isNFT: true, {p}");
            let later = std::time::Instant::now() + Duration::from_secs(60);
            let (errs, ok) = page_by(&fx, &args, later).await;
            assert!(errs.is_empty(), "{args}: {errs:?}");
            for on in [true, false] {
                set_nft_read_ahead(on);
                let (errs, data) = page_by(&fx, &args, std::time::Instant::now()).await;
                assert_eq!(errs, ["request deadline exceeded"], "{args}, ahead {on}");
                assert!(data.is_null(), "{args}, ahead {on}: {data}");
                let (errs, again) = page_by(&fx, &args, later).await;
                assert!(errs.is_empty() && again == ok, "{args}, ahead {on}");
            }
            set_nft_read_ahead(true);
        }
    }
    reset_and_chunk();
}
