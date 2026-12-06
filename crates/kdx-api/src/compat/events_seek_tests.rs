//! `/txs/events` with an account `param` seeks the account's postings (intersected with the
//! name or module lists) instead of walking every event of the module, and a pattern `name`
//! with `modulename` walks the lists of the event names it matches. Both answer the same
//! rows, tokens and pages as the module walk; an unknown account answers empty at once.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kdx_decode::{decode_block, index_block, DecodedBlock, VerifyReport};
use kdx_hot::HotDict;
use kdx_segment::{Manifest, RangeKind, RangeWriter, WriteOpts};
use kdx_types::hash::b64url_encode;
use serde_json::{json, Value};

use super::events::{page_counted, Filter};
use super::{Page, Paging, Params, SearchSettings};
use crate::cursor::Cursor;
use crate::store::{Store, View};

/// Frozen ranges `[1, 4)` and `[4, 6)`, then hot heights 6..=8: the seek reads both parts.
const FROZEN: [u32; 3] = [1, 4, 6];
const TOP: u32 = 8;
const CAP: usize = 64;

fn acct(c: char) -> String {
    format!("k:{}", c.to_string().repeat(64))
}

fn ev(module: &str, name: &str, params: Value) -> Value {
    let (ns, m) = match module.rsplit_once('.') {
        Some((ns, m)) => (json!(ns), m),
        None => (Value::Null, module),
    };
    json!({"params": params, "name": name, "module": {"namespace": ns, "name": m},
        "moduleHash": b64url_encode(&[11; 32])})
}

fn yield_ev(name: &str, from: &str, to: &str) -> Value {
    ev(
        "pact",
        name,
        json!(["1", "coin.transfer-crosschain",
            [from, to, {"keys": ["ab"], "pred": "keys-all"}, "1", 1.5]]),
    )
}

/// The events of tx `i` of block `(chain, height)`: the account `a` appears in some of them
/// at the top level, nested in a list, or nested in an object; `c` (every tx's sender) in
/// the rest.
fn tx_events(chain: u8, height: u32, i: usize) -> Vec<Value> {
    let (a, b, c) = (acct('a'), acct('b'), acct('c'));
    let who = if (height + u32::from(chain)).is_multiple_of(2) {
        &a
    } else {
        &c
    };
    match i {
        0 => vec![
            ev("coin", "TRANSFER", json!([who, b, 1.0])),
            yield_ev("X_YIELD", who, &b),
        ],
        1 => vec![
            ev(
                "pact",
                "X_RESUME",
                json!(["1", "coin.transfer-crosschain", [b, who]]),
            ),
            ev("free.m", "EVT", json!([{"who": {"deep": [who]}}])),
        ],
        2 => vec![ev("coin", "TRANSFER", json!([c, b, 2.0]))],
        // `XZYIELD` is matched by the pattern `X_YIELD` (`_` is one character).
        3 if height.is_multiple_of(2) => vec![yield_ev("XZYIELD", &a, &b)],
        3 => vec![yield_ev("X_YIELD", &c, &b), yield_ev("X_YIELD", &a, &c)],
        _ => vec![],
    }
}

fn block(chain: u8, height: u32) -> DecodedBlock {
    let h32 = |tag: u8, h: u32| {
        let mut b = [tag; 32];
        b[0] = (h >> 8) as u8;
        b[1] = h as u8;
        b[2] = chain;
        b
    };
    let sender = acct('c');
    let txs: Vec<_> = (0..4)
        .map(|i| {
            let cmd = json!({
                "payload": {"exec": {"data": null, "code": format!("(f {height} {i})")}},
                "meta": {"sender": sender, "chainId": chain.to_string(),
                         "creationTime": 1_700_000_000u64 + u64::from(height),
                         "gasLimit": 1000, "gasPrice": 1e-8, "ttl": 600},
                "signers": [{"pubKey": "c-key"}],
                "nonce": format!("n-{chain}-{height}-{i}"),
                "networkId": "mainnet01",
            })
            .to_string();
            let rk = kdx_types::blake2b_256(cmd.as_bytes()).to_b64url();
            let tx = serde_json::to_vec(&json!({"hash": rk, "sigs": [{"sig": "ab"}], "cmd": cmd}))
                .unwrap();
            let out = serde_json::to_vec(&json!({"gas": 1,
                "result": {"status": "success", "data": 1}, "reqKey": rk, "logs": null,
                "events": tx_events(chain, height, i),
                "metaData": null, "continuation": null, "txId": null}))
            .unwrap();
            json!([b64url_encode(&tx), b64url_encode(&out)])
        })
        .collect();
    let cb = serde_json::to_vec(
        &json!({"gas": 0, "result": {"status": "success", "data": "ok"},
        "reqKey": b64url_encode(&h32(0xCB, height)), "logs": null,
        "events": [ev("coin", "TRANSFER", json!(["", acct('a'), 1.0]))],
        "metaData": null, "continuation": null, "txId": null}),
    )
    .unwrap();
    let miner = format!(r#"{{"account":"{sender}","predicate":"keys-all","public-keys":["m"]}}"#);
    let payload_hash = b64url_encode(&h32(0xA4, height));
    let header = json!({
        "nonce": "1", "creationTime": 1_700_000_000_000_000u64 + u64::from(height) * 30_000_000,
        "parent": b64url_encode(&h32(0xB0, height.saturating_sub(1))),
        "adjacents": {"5": b64url_encode(&h32(0xAD, height))},
        "target": b64url_encode(&[0xff; 32]), "payloadHash": payload_hash, "chainId": chain,
        "weight": b64url_encode(&[1; 32]), "height": height, "chainwebVersion": "mainnet01",
        "epochStart": 1, "featureFlags": 0, "hash": b64url_encode(&h32(0xB0, height))
    });
    let payload = json!({
        "transactions": txs, "minerData": b64url_encode(miner.as_bytes()),
        "transactionsHash": b64url_encode(&h32(0xA7, height)),
        "outputsHash": b64url_encode(&h32(0xA8, height)),
        "payloadHash": payload_hash, "coinbase": b64url_encode(&cb),
    });
    decode_block(&header, &payload).expect("block decodes")
}

/// Heights 1..=8 on chains 0..=2: 1..=5 frozen in two ranges, 6..=8 hot.
fn store() -> (tempfile::TempDir, Arc<Store>) {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    let mut t = hot.rw().unwrap();
    let mut dict = HotDict::load(&t).unwrap();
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
        for h in start..end {
            for c in 0..=2 {
                let ib = index_block(&block(c, h), &VerifyReport::default(), &mut dict).unwrap();
                w.push(&ib).unwrap();
            }
        }
        let entry = w.finish().unwrap();
        first_txnum = entry.end_txnum();
        m.push(entry).unwrap();
    }
    m.commit(&segdir).unwrap();
    t.set_frozen_frontier(FROZEN[2]).unwrap();
    t.set_next_txnum(first_txnum).unwrap();
    for h in FROZEN[2]..=TOP {
        for c in 0..=2 {
            let ib = index_block(&block(c, h), &VerifyReport::default(), &mut dict).unwrap();
            kdx_hot::tail::apply(&mut t, &ib, &mut dict).unwrap();
        }
    }
    dict.persist(&mut t).unwrap();
    t.commit().unwrap();
    let store = Arc::new(Store::open(hot, d.path()).unwrap());
    (d, store)
}

fn view(store: &Arc<Store>) -> View {
    store
        .view(Instant::now() + Duration::from_secs(60))
        .unwrap()
}

fn filter(q: &[(&str, String)]) -> Filter {
    Filter::from_params(&Params::new(
        q.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
    ))
}

fn pg(
    limit: usize,
    offset: u64,
    next: Option<Cursor>,
    range: (Option<u32>, Option<u32>),
) -> Paging {
    Paging {
        limit,
        offset,
        next,
        stock: None,
        min_height: range.0,
        max_height: range.1,
        empty: false,
    }
}

/// The page of `q` and the tx outputs it decoded, by the seek (`seek`) or the module walk.
fn fetch(v: &View, q: &[(&str, String)], p: &Paging, seek: bool) -> (Page, u64) {
    page_counted(v, filter(q), p, SearchSettings::default(), CAP, false, seek).unwrap()
}

/// Every page of `q` at `limit`, following `Chainweb-Next`: rows and tokens.
fn walk(
    v: &View,
    q: &[(&str, String)],
    limit: usize,
    range: (Option<u32>, Option<u32>),
    seek: bool,
) -> Vec<(Vec<Value>, Option<Cursor>)> {
    let mut out = Vec::new();
    let mut next = None;
    loop {
        let (p, _) = fetch(v, q, &pg(limit, 0, next, range), seek);
        assert!(!p.truncated);
        next = p.next;
        out.push((p.rows, p.next));
        if next.is_none() {
            return out;
        }
        assert!(out.len() < 1000, "paging loops");
    }
}

fn queries() -> Vec<Vec<(&'static str, String)>> {
    let (a, b, c) = (acct('a'), acct('b'), acct('c'));
    let s = |x: &str| x.to_string();
    vec![
        // The production shape: a pattern name (`_`) and an account in nested params.
        vec![
            ("name", s("X_YIELD")),
            ("modulename", s("pact")),
            ("param", a.clone()),
        ],
        vec![
            ("name", s("X_YIELD")),
            ("modulename", s("pact")),
            ("param", format!("%{a}%")),
        ],
        vec![
            ("name", s("YIELD")),
            ("modulename", s("pact")),
            ("param", a.clone()),
        ],
        vec![("modulename", s("pact")), ("param", a.clone())],
        vec![
            ("modulename", s("coin")),
            ("name", s("TRANSFER")),
            ("param", a.clone()),
        ],
        vec![("modulename", s("free.m")), ("param", a.clone())],
        vec![("name", s("TRANSFER")), ("param", b.clone())],
        vec![
            ("modulename", s("pact")),
            ("name", s("X%D")),
            ("param", c.clone()),
        ],
        vec![
            ("modulename", s("coin")),
            ("param", c.clone()),
            ("search", s("TRANSFER")),
        ],
        vec![("modulename", s("pact")), ("name", s("X_YIELD"))],
        vec![("modulename", s("pact")), ("name", s("X\\_YIELD"))],
        vec![
            ("modulename", s("pact")),
            ("name", s("_RESUME")),
            ("param", b.clone()),
        ],
        // Not one principal: the module walk either way.
        vec![("modulename", s("pact")), ("param", format!("{a}\",\"{b}"))],
        vec![("modulename", s("pact")), ("param", s("k:aaaa"))],
        // Empty answers.
        vec![
            ("modulename", s("pact")),
            ("name", s("NOPE_X")),
            ("param", a.clone()),
        ],
        vec![("modulename", s("nope")), ("param", a.clone())],
        vec![("modulename", s("pact")), ("param", acct('0'))],
    ]
}

/// The seek answers every page of every query as the module walk does: rows, order,
/// `Chainweb-Next` tokens, offsets and height bounds, across the frozen and hot parts.
#[test]
fn seek_pages_equal_the_module_walk() {
    let (_d, store) = store();
    let v = view(&store);
    let mut nonempty = 0;
    for q in queries() {
        let full = fetch(&v, &q, &pg(250, 0, None, (None, None)), false).0;
        assert!(full.next.is_none(), "{q:?}");
        if !full.rows.is_empty() {
            nonempty += 1;
        }
        for range in [
            (None, None),
            (Some(3), Some(7)),
            (Some(6), None),
            (None, Some(5)),
        ] {
            for limit in [1, 2, 3, 7, 250] {
                assert_eq!(
                    walk(&v, &q, limit, range, true),
                    walk(&v, &q, limit, range, false),
                    "{q:?} limit {limit} range {range:?}"
                );
            }
        }
        for offset in 0..=full.rows.len() as u64 + 1 {
            let p = pg(3, offset, None, (None, None));
            let (new, old) = (fetch(&v, &q, &p, true).0, fetch(&v, &q, &p, false).0);
            assert_eq!(
                (new.rows, new.next),
                (old.rows, old.next),
                "{q:?} offset {offset}"
            );
        }
    }
    assert!(nonempty >= 10, "{nonempty} queries with rows");
    // The production query has rows in both the frozen ranges and the hot part.
    let q = &queries()[0];
    let heights: Vec<u64> = fetch(&v, q, &pg(250, 0, None, (None, None)), true)
        .0
        .rows
        .iter()
        .map(|r| r["height"].as_u64().unwrap())
        .collect();
    assert!(
        heights.iter().any(|&h| h < u64::from(FROZEN[2])),
        "{heights:?}"
    );
    assert!(
        heights.iter().any(|&h| h >= u64::from(FROZEN[2])),
        "{heights:?}"
    );
}

/// The seek reads only the account's txs of the listed events; the module walk reads every
/// tx of the module.
#[test]
fn seek_decodes_fewer_txs() {
    let (_d, store) = store();
    let v = view(&store);
    let q = [
        ("name", "X_YIELD".to_string()),
        ("modulename", "pact".to_string()),
        ("param", acct('a')),
    ];
    let p = pg(250, 0, None, (None, None));
    let (new, n_new) = fetch(&v, &q, &p, true);
    let (old, n_old) = fetch(&v, &q, &p, false);
    assert_eq!(new.rows, old.rows);
    assert!(!new.rows.is_empty());
    assert!(n_new < n_old, "seek decoded {n_new}, walk {n_old}");
    // The candidates are exactly the txs holding both the account and an event name the
    // pattern `X_YIELD` matches (`pact.X_YIELD`, `pact.XZYIELD`).
    let with_both = (1..=TOP)
        .flat_map(|h| (0..=2u8).map(move |c| (c, h)))
        .map(|(c, h)| {
            (0..4)
                .filter(|&i| {
                    let evs = tx_events(c, h, i);
                    let a = acct('a');
                    evs.iter()
                        .any(|e| e["name"] == "X_YIELD" || e["name"] == "XZYIELD")
                        && evs.iter().any(|e| e.to_string().contains(&a))
                })
                .count() as u64
        })
        .sum::<u64>();
    assert_eq!(n_new, with_both);
}

/// An account the dictionary does not hold answers an empty page without reading a tx.
#[test]
fn unknown_account_answers_empty_without_walking() {
    let (_d, store) = store();
    let v = view(&store);
    for q in [
        vec![
            ("name", "X_YIELD".to_string()),
            ("modulename", "pact".to_string()),
            ("param", acct('0')),
        ],
        vec![
            ("modulename", "coin".to_string()),
            ("param", format!("%{}%", acct('9'))),
        ],
        vec![("name", "TRANSFER".to_string()), ("param", acct('0'))],
    ] {
        let p = pg(100, 0, None, (None, None));
        let (new, n_new) = fetch(&v, &q, &p, true);
        assert!(new.rows.is_empty() && new.next.is_none(), "{q:?}");
        assert_eq!(n_new, 0, "{q:?}");
        let (old, n_old) = fetch(&v, &q, &p, false);
        assert!(old.rows.is_empty(), "{q:?}");
        assert!(n_old > 0, "{q:?}: the module walk reads the module's txs");
    }
}
