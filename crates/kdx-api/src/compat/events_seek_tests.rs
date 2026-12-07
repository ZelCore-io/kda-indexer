//! `/txs/events` with a pattern `name` and `modulename` walks the postings of the event names
//! the pattern matches (the module's name list, with the LIKE the rows are filtered with)
//! instead of the module's wildcard list. Both answer the same rows, tokens and pages. The
//! `param` filter is the plain LIKE on the params text either way, so the fixture holds
//! principals as whole values, inside a longer string, as an object key, and as prefixes of
//! other principals.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kdx_decode::{decode_block, index_block, DecodedBlock, VerifyReport};
use kdx_hot::env::Txn as _;
use kdx_hot::HotDict;
use kdx_segment::{Manifest, RangeKind, RangeWriter, WriteOpts};
use kdx_types::hash::b64url_encode;
use serde_json::{json, Value};

use super::events::{page_counted, Filter};
use super::{Page, Paging, Params, SearchSettings};
use crate::cursor::Cursor;
use crate::store::{Store, View};

/// Frozen ranges `[1, 4)` and `[4, 6)`, then hot heights 6..=8: both parts are read.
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
        2 => {
            let mut v = vec![ev("coin", "TRANSFER", json!([c, b, 2.0]))];
            // Forms of a principal the account index does not hold as a posting.
            if height.is_multiple_of(2) {
                v.push(ev("free.m", "EVT2", json!([format!("pay {a}")])));
            }
            if height.is_multiple_of(3) {
                v.push(ev("free.m", "EVT2", json!([{ a.clone(): 1 }])));
            }
            // A principal that is a prefix of another one.
            v.push(ev("free.m", "EVT", json!(["r:ns.ks-2", "r:ns.ks"])));
            v.push(ev("free.m", "EVT2", json!(["r:ns.ks-2"])));
            // Escapes and keys put prefixes into the text: `\r:zz` holds `r:zz`.
            if height % 4 == 1 {
                v.push(ev("free.m", "EVT2", json!(["\r:zz", {"m:key": "v"}])));
            }
            // Past the place cap: the tx holds only the overflow mark (frozen h2, hot h7).
            if height == 2 || height == 7 {
                let many = "k: ".repeat(kdx_decode::ptok::MAX_PLACES_PER_TX);
                v.push(ev("free.m", "EVT2", json!([format!("{many}r:big")])));
            }
            v
        }
        // `XZYIELD` is matched by the pattern `X_YIELD` (`_` is one character).
        3 if height.is_multiple_of(2) => vec![yield_ev("XZYIELD", &a, &b)],
        3 => vec![yield_ev("X_YIELD", &c, &b), yield_ev("X_YIELD", &a, &c)],
        // A rare module naming the busy account `a` (frozen h3, hot h8), and at h2 and h7 an
        // output with no JSON value form (`unrepresentable`): no event of it is readable.
        // A name that exists only in hot data (hot h8): no frozen range holds it.
        4 if height == 8 => vec![
            ev("free.rare", "EVT", json!([a])),
            ev("free.hot", "HOT_ONLY", json!(["hot"])),
        ],
        4 if height == 3 => vec![ev("free.rare", "EVT", json!([a]))],
        4 if unrepresentable(height) => vec![ev("free.m", "EVT", json!([a]))],
        _ => vec![],
    }
}

/// Heights whose tx 4 returns a string `parse_untrusted` refuses (its output is stored as raw
/// bytes, `render_output` answers `Unrepresentable`): anyone can send one.
fn unrepresentable(height: u32) -> bool {
    height == 2 || height == 7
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
    let txs: Vec<_> = (0..5)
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
            let data = if i == 4 && unrepresentable(height) {
                json!("$serde_json::private::Number")
            } else {
                json!(1)
            };
            let out = serde_json::to_vec(&json!({"gas": 1,
                "result": {"status": "success", "data": data}, "reqKey": rk, "logs": null,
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
    let (d, s, _) = store_opts(true);
    (d, s)
}

/// [`store`]; `first_optional: false` writes the first range without its optional files
/// (no `ptok.pst`: an index that does not cover it).
fn store_opts(first_optional: bool) -> (tempfile::TempDir, Arc<Store>, Arc<kdx_hot::HotStore>) {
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
            WriteOpts {
                optional_files: first_optional || start != FROZEN[0],
                ..WriteOpts::new(1, 0)
            },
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
    // The store opted in to hot `ptok` rows (what `add-index --only ptok` sets).
    t.set_meta_u64(kdx_hot::env::meta::PTOK_HOT, 1).unwrap();
    for h in FROZEN[2]..=TOP {
        for c in 0..=2 {
            let ib = index_block(&block(c, h), &VerifyReport::default(), &mut dict).unwrap();
            kdx_hot::tail::apply(&mut t, &ib, &mut dict).unwrap();
        }
    }
    dict.persist(&mut t).unwrap();
    t.commit().unwrap();
    let store = Arc::new(Store::open(hot.clone(), d.path()).unwrap());
    (d, store, hot)
}

fn view(store: &Arc<Store>) -> View {
    store
        .view(Instant::now() + Duration::from_secs(3600))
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
        vec![("modulename", s("pact")), ("name", s("X_YIELD"))],
        vec![("modulename", s("pact")), ("name", s("X\\_YIELD"))],
        vec![("modulename", s("pact")), ("name", s("X%D"))],
        vec![("modulename", s("pact")), ("name", s("_RESUME"))],
        vec![("modulename", s("pact")), ("name", s("%"))],
        vec![
            ("modulename", s("pact")),
            ("name", s("X%D")),
            ("param", c.clone()),
        ],
        vec![
            ("modulename", s("pact")),
            ("name", s("_RESUME")),
            ("param", b.clone()),
        ],
        vec![
            ("modulename", s("coin")),
            ("name", s("TRANS_ER")),
            ("param", b.clone()),
        ],
        vec![
            ("modulename", s("coin")),
            ("param", c.clone()),
            ("search", s("TRANSFER")),
        ],
        // Plain names and no name: unchanged paths.
        vec![("modulename", s("pact")), ("param", a.clone())],
        vec![
            ("modulename", s("coin")),
            ("name", s("TRANSFER")),
            ("param", a.clone()),
        ],
        vec![("name", s("TRANSFER")), ("param", b.clone())],
        // A principal as a memo, an object key and a value (`free.m`), and prefix principals.
        vec![("modulename", s("free.m")), ("param", a.clone())],
        vec![("modulename", s("free.m")), ("param", format!("pay {a}"))],
        vec![
            ("modulename", s("free.m")),
            ("name", s("EVT_")),
            ("param", a.clone()),
        ],
        vec![
            ("modulename", s("free.m")),
            ("name", s("EV_")),
            ("param", s("r:ns.ks")),
        ],
        vec![
            ("modulename", s("free.m")),
            ("name", s("EV_")),
            ("param", s("r:ns.ks-2")),
        ],
        vec![("modulename", s("free.m")), ("name", s("EV_2"))],
        // Param tokens: escapes, object keys, strict prefixes of a `k:` account (short and
        // long literal heads), wildcards after the head, a head with a non-token byte.
        vec![("modulename", s("free.m")), ("param", s("r:zz"))],
        vec![("modulename", s("free.m")), ("param", s("r:big"))],
        vec![("modulename", s("free.m")), ("param", s("r:bi"))],
        vec![("modulename", s("free.m")), ("param", s("m:key"))],
        vec![("modulename", s("free.m")), ("param", s("m:ke_"))],
        vec![("modulename", s("free.m")), ("param", s("r:ns_ks"))],
        vec![("modulename", s("free.m")), ("param", s("r:ns.ks%2"))],
        vec![("modulename", s("free.m")), ("param", s("k:"))],
        vec![("modulename", s("pact")), ("param", s("k:aaaaaaaaaaaa"))],
        vec![
            ("modulename", s("pact")),
            ("param", format!("k:a%{}", "a".repeat(60))),
        ],
        vec![("modulename", s("free.m")), ("param", s("pay k:aaa"))],
        vec![("modulename", s("free.m")), ("param", s("\\r:zz"))],
        // A rare module and the busy account: the seek reads at most the module's txs.
        vec![("modulename", s("free.rare")), ("param", a.clone())],
        vec![("modulename", s("free.rare")), ("param", s("k:"))],
        vec![("modulename", s("free.rare")), ("param", b.clone())],
        // Not one principal.
        vec![("modulename", s("pact")), ("param", format!("{a}\",\"{b}"))],
        vec![("modulename", s("pact")), ("param", s("k:aaaa"))],
        // Empty answers.
        vec![
            ("modulename", s("pact")),
            ("name", s("NOPE_X")),
            ("param", a.clone()),
        ],
        vec![("modulename", s("nope")), ("name", s("X_YIELD"))],
        vec![("modulename", s("pact")), ("param", acct('0'))],
    ]
}

/// The name lookup answers every page of every query as the module walk does: rows, order,
/// `Chainweb-Next` tokens, offsets and height bounds, across the frozen and hot parts.
#[test]
fn seek_pages_equal_the_module_walk() {
    let (_d, store) = store();
    let v = view(&store);
    let mut nonempty = 0;
    for q in queries() {
        let (full, n_walk) = fetch(&v, &q, &pg(250, 0, None, (None, None)), false);
        assert!(full.next.is_none(), "{q:?}");
        // The seek's candidates are a subset of the walk's: never more decodes.
        let n_seek = fetch(&v, &q, &pg(250, 0, None, (None, None)), true).1;
        assert!(
            n_seek <= n_walk,
            "{q:?}: seek decoded {n_seek}, walk {n_walk}"
        );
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
    assert!(nonempty >= 15, "{nonempty} queries with rows");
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

/// A pattern name is looked up in the module's event names: only the txs holding a matching
/// event are read, where the module walk reads every tx of the module.
#[test]
fn pattern_name_decodes_fewer_txs_than_the_module_walk() {
    let (_d, store) = store();
    let v = view(&store);
    let q = [
        ("name", "X_YIELD".to_string()),
        ("modulename", "pact".to_string()),
    ];
    let p = pg(250, 0, None, (None, None));
    let (new, n_new) = fetch(&v, &q, &p, true);
    let (old, n_old) = fetch(&v, &q, &p, false);
    assert_eq!(new.rows, old.rows);
    assert!(!new.rows.is_empty());
    assert!(n_new < n_old, "lookup decoded {n_new}, walk {n_old}");
    // The candidates are exactly the txs holding an event the pattern matches
    // (`pact.X_YIELD`, `pact.XZYIELD`).
    let holding = (1..=TOP)
        .flat_map(|h| (0..=2u8).map(move |c| (c, h)))
        .map(|(c, h)| {
            (0..4)
                .filter(|&i| {
                    tx_events(c, h, i)
                        .iter()
                        .any(|e| e["name"] == "X_YIELD" || e["name"] == "XZYIELD")
                })
                .count() as u64
        })
        .sum::<u64>();
    assert_eq!(n_new, holding);
}

/// A pattern that matches no event name of the module answers empty without reading a tx.
#[test]
fn pattern_matching_no_name_answers_empty_without_walking() {
    let (_d, store) = store();
    let v = view(&store);
    let q = [
        ("name", "NOPE_X".to_string()),
        ("modulename", "pact".to_string()),
    ];
    let p = pg(100, 0, None, (None, None));
    let (new, n_new) = fetch(&v, &q, &p, true);
    assert!(new.rows.is_empty() && new.next.is_none());
    assert_eq!(n_new, 0);
    let (old, n_old) = fetch(&v, &q, &p, false);
    assert!(old.rows.is_empty());
    assert!(n_old > 0, "the module walk reads the module's txs");
}

/// The seek and the module walk give the same pages for `q` (rows and `next` tokens, at
/// two page sizes), and return the rows.
fn same_as_walk(v: &View, q: &[(&str, String)]) -> Vec<Value> {
    for limit in [1, 250] {
        let new = walk(v, q, limit, (None, None), true);
        let old = walk(v, q, limit, (None, None), false);
        assert_eq!(new, old, "{q:?} at limit {limit}");
    }
    walk(v, q, 250, (None, None), true)
        .into_iter()
        .flat_map(|(rows, _)| rows)
        .collect()
}

/// `Like` is case-sensitive on names: `x_yield` matches nothing in `pact` on either path.
#[test]
fn lowercase_pattern_name_matches_nothing_on_both_paths() {
    let (_d, store) = store();
    let v = view(&store);
    let q = [
        ("name", "x_yield".to_string()),
        ("modulename", "pact".to_string()),
    ];
    assert!(same_as_walk(&v, &q).is_empty());
    // The upper-case spelling does match, so the empty answer is not a fixture accident.
    let up = [
        ("name", "X_YIELD".to_string()),
        ("modulename", "pact".to_string()),
    ];
    assert!(!same_as_walk(&v, &up).is_empty());
}

/// An event's name is module-qualified (`free.m.EVT`), and a pattern may spell the module into
/// it (`m.EV_`, with the dot): the lookup matches it as the module walk does.
#[test]
fn pattern_crossing_the_module_dot_matches_like_the_walk() {
    let (_d, store) = store();
    let v = view(&store);
    for name in ["m.EV_", "free.m.EV_", "m.EVT", "%.EVT"] {
        let q = [
            ("name", name.to_string()),
            ("modulename", "free.m".to_string()),
        ];
        let rows = same_as_walk(&v, &q);
        assert!(!rows.is_empty(), "{name}");
        assert!(rows
            .iter()
            .all(|r| r["name"].as_str().unwrap().starts_with("free.m.EVT")));
    }
    // A pattern whose dot part matches nothing answers empty on both paths.
    let q = [
        ("name", "m.NOPE_".to_string()),
        ("modulename", "free.m".to_string()),
    ];
    assert!(same_as_walk(&v, &q).is_empty());
}

/// A name that exists only in hot heights (no frozen range holds it) is found by the lookup,
/// by exact name and by pattern.
#[test]
fn name_seen_only_in_hot_data_is_found() {
    let (_d, store) = store();
    let v = view(&store);
    for name in ["HOT_ONLY", "HOT_ON_Y", "HOT%"] {
        let q = [
            ("name", name.to_string()),
            ("modulename", "free.hot".to_string()),
        ];
        let rows = same_as_walk(&v, &q);
        assert!(!rows.is_empty(), "{name} is in the hot tail");
        assert!(rows
            .iter()
            .all(|r| r["height"].as_u64().unwrap() == 8 || r["height"].is_null()));
    }
}

/// A `next` token from another query, sent where no name matches: the lookup answers empty
/// with no `next`, as the module walk does.
#[test]
fn stale_next_token_with_no_matching_name_answers_empty() {
    let (_d, store) = store();
    let v = view(&store);
    let live = [
        ("name", "X_YIELD".to_string()),
        ("modulename", "pact".to_string()),
    ];
    let first = fetch(&v, &live, &pg(1, 0, None, (None, None)), true).0;
    let token = first.next.expect("a second page exists");
    let q = [
        ("name", "NOPE_X".to_string()),
        ("modulename", "pact".to_string()),
    ];
    let p = pg(100, 0, Some(token), (None, None));
    let (new, n_new) = fetch(&v, &q, &p, true);
    let (old, _) = fetch(&v, &q, &p, false);
    assert!(new.rows.is_empty() && new.next.is_none());
    assert_eq!(n_new, 0);
    assert_eq!(new.rows, old.rows);
    assert_eq!(new.next, old.next);
}

/// More matching names than the cap: the module's list is walked as before, same answer.
#[test]
fn pattern_over_the_cap_falls_back_to_the_module_walk() {
    let (_d, store) = store();
    let v = view(&store);
    let q = [
        ("name", "X_YIELD".to_string()),
        ("modulename", "pact".to_string()),
    ];
    let p = pg(250, 0, None, (None, None));
    // Two names match; a cap of 1 refuses the lookup.
    let run = |cap: usize, seek: bool| {
        page_counted(
            &v,
            filter(&q),
            &p,
            SearchSettings::default(),
            cap,
            false,
            seek,
        )
        .unwrap()
    };
    let (capped, n_capped) = run(1, true);
    let (walk, n_walk) = run(CAP, false);
    let (looked_up, n_looked_up) = run(CAP, true);
    assert_eq!(capped.rows, walk.rows);
    assert_eq!(looked_up.rows, walk.rows);
    assert_eq!(n_capped, n_walk);
    assert!(n_looked_up < n_walk);
}

/// The `param` seek reads only the txs of the matching tokens; an unknown account reads none.
/// (`k:aaa…` is in nearly every tx of the fixture, so rarer tokens show the cut.)
#[test]
fn param_seek_decodes_only_the_tokens_txs() {
    let (_d, store) = store();
    let v = view(&store);
    assert!(v.ptok_ready().unwrap());
    let p = pg(250, 0, None, (None, None));
    for q in [
        vec![
            ("modulename", "free.m".to_string()),
            ("param", "r:zz".to_string()),
        ],
        vec![
            ("modulename", "free.m".to_string()),
            ("param", "r:ns.ks".to_string()),
        ],
    ] {
        let (new, n_new) = fetch(&v, &q, &p, true);
        let (old, n_old) = fetch(&v, &q, &p, false);
        assert_eq!(new.rows, old.rows);
        assert!(!new.rows.is_empty());
        assert!(n_new < n_old, "{q:?}: seek decoded {n_new}, walk {n_old}");
    }
    let q = [("modulename", "pact".to_string()), ("param", acct('f'))];
    let (page, n) = fetch(&v, &q, &p, true);
    assert!(page.rows.is_empty() && page.next.is_none());
    // The overflow txs are `free.m` txs: not in the `pact` lists, so none is read.
    assert_eq!(n, 0, "an unknown account reads nothing outside the module");
    // Within their module the overflow txs are read (6, frozen and hot), never more than
    // the walk reads.
    let q = [("modulename", "free.m".to_string()), ("param", acct('f'))];
    let (page, n) = fetch(&v, &q, &p, true);
    assert!(page.rows.is_empty());
    assert_eq!(n, 6, "only the module's overflow txs");
    assert!(n < fetch(&v, &q, &p, false).1);
    // A token only an overflowed tx holds is still found, frozen and hot.
    let q = [
        ("modulename", "free.m".to_string()),
        ("param", "r:big".to_string()),
    ];
    let (new, old) = (fetch(&v, &q, &p, true), fetch(&v, &q, &p, false));
    assert_eq!(new.0.rows, old.0.rows);
    assert_eq!(new.0.rows.len(), 6);
    assert!(new.1 < old.1);
    // A literal head with a non-token byte takes the walk.
    let q = [
        ("modulename", "free.m".to_string()),
        ("param", format!("pay {}", acct('a'))),
    ];
    assert_eq!(fetch(&v, &q, &p, true).1, fetch(&v, &q, &p, false).1);
}

fn assert_all_equal(v: &View) {
    for q in queries() {
        for limit in [2, 250] {
            assert_eq!(
                walk(v, &q, limit, (None, None), true),
                walk(v, &q, limit, (None, None), false),
                "{q:?} limit {limit}"
            );
        }
    }
}

/// A range without `ptok.pst`: the index does not cover the store, so `param` walks.
#[test]
fn uncovered_range_takes_the_walk() {
    let (_d, store, _hot) = store_opts(false);
    let v = view(&store);
    assert!(!v.ptok_ready().unwrap());
    let q = [("modulename", "pact".to_string()), ("param", acct('a'))];
    let p = pg(250, 0, None, (None, None));
    assert_eq!(fetch(&v, &q, &p, true).1, fetch(&v, &q, &p, false).1);
    assert_all_equal(&v);
}

/// Hot postings dropped: the walk until the backfill restores them; the backfill is
/// resumable (a re-run adds nothing) and the seek then answers as before.
#[test]
fn hot_backfill_restores_the_seek() {
    let (_d, store, hot) = store_opts(true);
    let q = [("modulename", "pact".to_string()), ("param", acct('a'))];
    let p = pg(250, 0, None, (None, None));
    let before = fetch(&view(&store), &q, &p, true);
    let mut t = hot.rw().unwrap();
    let st = kdx_hot::sndr::drop_family(&mut t, kdx_decode::Family::Ptok).unwrap();
    assert!(st.postings > 0);
    t.commit().unwrap();
    let v = view(&store);
    assert!(!v.ptok_ready().unwrap());
    assert_eq!(fetch(&v, &q, &p, true).1, fetch(&v, &q, &p, false).1);
    assert_all_equal(&v);
    drop(v);
    let mut t = hot.rw().unwrap();
    let dict = HotDict::load(&t).unwrap();
    let st = kdx_hot::sndr::backfill_ptok(&mut t, dict.mem()).unwrap();
    assert!(st.inserted > 0);
    let again = kdx_hot::sndr::backfill_ptok(&mut t, dict.mem()).unwrap();
    assert_eq!(again.inserted, 0, "a re-run adds nothing");
    t.commit().unwrap();
    let v = view(&store);
    assert!(v.ptok_ready().unwrap());
    let after = fetch(&v, &q, &p, true);
    assert_eq!((after.0.rows, after.1), (before.0.rows, before.1));
    assert_all_equal(&v);
}

/// A rare module and a busy account: the seek reads only the module's txs that hold the
/// account, never the account's other txs (where replacing the module's list would read
/// every tx of the account).
#[test]
fn rare_module_busy_account_decodes_at_most_the_walk() {
    let (_d, store) = store();
    let v = view(&store);
    assert!(v.ptok_ready().unwrap());
    let p = pg(250, 0, None, (None, None));
    let q = [
        ("modulename", "free.rare".to_string()),
        ("param", acct('a')),
    ];
    let (new, n_new) = fetch(&v, &q, &p, true);
    let (old, n_old) = fetch(&v, &q, &p, false);
    assert_eq!(new.rows, old.rows);
    // h3 and h8 on three chains.
    assert_eq!(new.rows.len(), 6);
    assert_eq!((n_new, n_old), (6, 6));
    // Small windows re-seek the busy side; same answer.
    for range in [(Some(3), Some(3)), (Some(4), Some(8)), (Some(8), None)] {
        assert_eq!(
            walk(&v, &q, 1, range, true),
            walk(&v, &q, 1, range, false),
            "{range:?}"
        );
    }
}

/// An output with no JSON value form (`"$serde_json::private::Number"`) is not an error for
/// the `ptok` derivation: the record gives only the overflow entity, as `extract` posts it,
/// and the seek answers as the walk does (neither can read its events).
#[test]
fn unrepresentable_output_posts_only_the_overflow_entity() {
    let (_d, store, hot) = store_opts(true);
    let t = hot.ro().unwrap();
    let dict = HotDict::load(&t).unwrap();
    let key = kdx_types::TxKey::new(7, 0, 5);
    let raw = t
        .get(kdx_hot::Table::TailTxs, &key.to_be_bytes())
        .unwrap()
        .expect("hot tx");
    let r = kdx_types::record::decode_tx(&raw).unwrap();
    assert!(matches!(
        kdx_decode::render_output(&r, dict.mem()),
        Err(kdx_decode::render::RenderError::Unrepresentable(_))
    ));
    assert_eq!(
        kdx_hot::sndr::ptok_entities(&r, dict.mem()).unwrap(),
        vec![kdx_decode::ptok::OVERFLOW_ENTITY]
    );
    drop(t);
    assert_all_equal(&view(&store));
}

/// A store that never opted in (no `Meta ptok_hot`) gets no family-7 hot row from the tail,
/// so an older binary can run on it; the seek is off (the walk answers).
#[test]
fn tail_writes_no_ptok_rows_without_the_opt_in() {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap();
    let mut t = hot.rw().unwrap();
    assert!(!kdx_hot::sndr::ptok_hot_ready(&t).unwrap());
    let mut dict = HotDict::load(&t).unwrap();
    for h in 0..3 {
        let ib = index_block(&block(0, h), &VerifyReport::default(), &mut dict).unwrap();
        assert!(ib
            .idx
            .iter()
            .any(|x| x.postings.iter().any(|p| p.0 == kdx_decode::Family::Ptok)));
        kdx_hot::tail::apply(&mut t, &ib, &mut dict).unwrap();
    }
    let f7 = t
        .scan(kdx_hot::Table::TailPostings, &[7], |k| k[0] == 7)
        .unwrap();
    assert!(f7.is_empty(), "{} family-7 rows", f7.len());
    let other = t.scan(kdx_hot::Table::TailPostings, &[], |_| true).unwrap();
    assert!(!other.is_empty());
}
