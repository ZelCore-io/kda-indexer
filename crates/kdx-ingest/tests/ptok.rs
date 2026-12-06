//! The `ptok` posting family (7) on real mainnet blocks (`common/mod.rs`): the tail writes
//! it only on a store that opted in (`Meta ptok_hot`), and a tx whose output has no JSON
//! value form (anyone can send one) neither stalls the freezer nor the hot backfill: it is
//! posted under the overflow entity on every path.

mod common;

use std::collections::BTreeSet;

use common::*;
use kdx_decode::ptok::OVERFLOW_ENTITY;
use kdx_decode::Family;
use kdx_hot::tables::parse_txkey;
use kdx_hot::{HotStore, Table, Txn};
use kdx_types::TxKey;

/// The family-7 `TailPostings` rows as (entity, key).
fn ptok_rows(hot: &HotStore) -> BTreeSet<(u64, TxKey)> {
    let ro = hot.ro().unwrap();
    ro.scan(Table::TailPostings, &[7], |k| k[0] == 7)
        .unwrap()
        .into_iter()
        .map(|(k, _)| {
            (
                u64::from_be_bytes(k[1..9].try_into().unwrap()),
                parse_txkey(&k[9..]).unwrap(),
            )
        })
        .collect()
}

fn linear(n: usize) -> Vec<Place> {
    branch(&(0..n).collect::<Vec<_>>(), 0, 0, 0)
}

/// A store that never opted in holds no family-7 row (an older binary, whose freezer
/// rejects family 7, runs on it with no manual step); its frozen steps still get `ptok.pst`.
#[test]
fn the_tail_writes_no_ptok_rows_until_the_store_opts_in() {
    let pool = pool();
    let d = tempfile::tempdir().unwrap();
    let c = ctx(d.path(), 2, 1000, 2);
    assert!(!kdx_hot::sndr::ptok_hot_ready(&c.hot.ro().unwrap()).unwrap());
    let all = linear(POOL_LEN);
    apply_linear(&c, &pool, &all[..10], 5);
    assert!(ptok_rows(&c.hot).is_empty());
    while kdx_ingest::freezer::tick(&c).unwrap().is_some() {}
    let ro = c.hot.ro().unwrap();
    for (k, _) in ro.scan(Table::TailPostings, &[], |_| true).unwrap() {
        assert!(k[0] <= Family::Sndr as u8, "{k:?}");
    }
    drop(ro);
    // Opted in: the blocks applied from here carry their rows.
    opt_in_ptok(&c);
    apply_linear(&c, &pool, &all[10..], 5);
    let rows = ptok_rows(&c.hot);
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|(_, k)| k.height() >= 10), "{rows:?}");
}

/// Unrepresentable outputs at every height: the freezer freezes every step (no stall), each
/// such tx is in the frozen overflow list, and the hot backfill over the remaining tail
/// succeeds and reproduces the rows the tail wrote.
#[test]
fn unrepresentable_outputs_freeze_and_backfill_under_the_overflow_entity() {
    let pool = pool();
    let d = tempfile::tempdir().unwrap();
    let c = ctx(d.path(), 2, 1000, 2);
    opt_in_ptok(&c);
    let hostile = apply_linear_hostile(&c, &pool, &linear(POOL_LEN), 1);
    assert!(hostile.len() > 4, "{hostile:?}");
    // The tail posts them under the overflow entity (as `extract` does).
    let rows = ptok_rows(&c.hot);
    for k in &hostile {
        assert!(rows.contains(&(OVERFLOW_ENTITY, *k)), "{k:?}");
    }

    while kdx_ingest::freezer::tick(&c).unwrap().is_some() {}
    let frontier = c.hot.ro().unwrap().frozen_frontier().unwrap();
    assert!(frontier >= 4, "{frontier}");
    let dict = c.dict.lock().unwrap().mem().clone();
    let seg = kdx_segment::Segments::open(&c.segdir, std::sync::Arc::new(dict)).unwrap();
    assert!(seg.ptok_ready());
    let frozen: BTreeSet<TxKey> = seg
        .postings(Family::Ptok, OVERFLOW_ENTITY)
        .map(|n| seg.txkey(n).unwrap())
        .collect();
    let want: BTreeSet<TxKey> = hostile
        .iter()
        .filter(|k| k.height() < frontier)
        .copied()
        .collect();
    assert!(!want.is_empty());
    assert!(want.is_subset(&frozen), "{want:?} {frozen:?}");

    // The hot backfill (what `add-index --only ptok` runs) over a tail holding them.
    let before = ptok_rows(&c.hot);
    assert!(before
        .iter()
        .any(|(e, k)| *e == OVERFLOW_ENTITY && hostile.contains(k)));
    let mut txn = c.hot.rw().unwrap();
    kdx_hot::sndr::drop_family(&mut txn, Family::Ptok).unwrap();
    let dict = kdx_hot::HotDict::load(&txn).unwrap();
    let st = kdx_hot::sndr::backfill_ptok(&mut txn, dict.mem()).unwrap();
    assert!(st.inserted > 0);
    txn.commit().unwrap();
    assert_eq!(ptok_rows(&c.hot), before);
}
