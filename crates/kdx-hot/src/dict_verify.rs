//! Read-only consistency check of the persisted dictionaries (`kda-indexer verify dict`).
//!
//! Per kind it checks that `DictRev` ids are dense from 0, that every `DictRev` row
//! (id → name) has the matching `DictFwd` row (`fwd_key(name)` → id), and that every
//! `DictFwd` row points at a `DictRev` row holding that name. A name stored under two ids
//! (a duplicate) always shows as a `DictRev` row whose `DictFwd` points elsewhere, because
//! `DictFwd` holds one id per name; the ids of each duplicate are then resolved exactly.
//!
//! Memory is bounded: rows are read in chunks of [`CHUNK`], each in its own short read txn,
//! and only problem rows are kept (at most [`KEEP_MAX`] per kind for the duplicate
//! resolution, [`LIST_MAX`] per class in the report). It runs beside a live writer: names are
//! append-only, and each chunk compares the two tables inside one txn.

use std::collections::BTreeMap;

use anyhow::Result;
use kdx_types::DictKind;
use serde::Serialize;

use crate::dict::fwd_key;
use crate::env::{be_u32, HotStore, Txn};
use crate::tables::Table;

/// Rows per read txn.
pub const CHUNK: usize = 10_000;
/// Mismatched `DictRev` rows kept per kind to resolve duplicates (the rest are only counted).
pub const KEEP_MAX: usize = 100_000;
/// Problems listed per class and kind in the report.
pub const LIST_MAX: usize = 100;

/// A name held under more than one id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Duplicate {
    pub name: String,
    /// Ascending; the first is the one `DictFwd` should name.
    pub ids: Vec<u32>,
    /// The id `DictFwd` holds for the name (None: no row, or it names another id).
    pub fwd: Option<u32>,
}

/// A `DictRev` row whose `DictFwd` row is missing or holds another id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RevMismatch {
    pub id: u32,
    pub name: String,
    pub fwd: Option<u32>,
}

/// A `DictFwd` row whose id has no `DictRev` row, or one with another name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FwdMismatch {
    /// The `DictFwd` key: the name, or `0x…` hex for a hashed (long-name) or non-UTF-8 key.
    pub key: String,
    pub id: u32,
    /// The name `DictRev` holds at `id` (None: no row).
    pub rev: Option<String>,
}

/// A hole in the `DictRev` ids: `expected` was next, `found` came instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Gap {
    pub expected: u32,
    pub found: u32,
}

/// Rows stored under one account id that a problem row names (`Account` kind only). The
/// reconciler and the NFT jobs read the account name of these rows from `DictRev`, so after a
/// wrong `DictRev` row they may hold another account's answer (`docs/operations.md`, "A store
/// with a repeated name").
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct IdRows {
    pub id: u32,
    pub balances: u64,
    pub balance_dirty: u64,
    pub nft_balances: u64,
    pub nft_holder_details: u64,
}

/// The result for one kind. Counts are exact; the lists hold the first [`LIST_MAX`].
#[derive(Debug, Clone, Default, Serialize)]
pub struct KindReport {
    pub kind: String,
    pub rev_rows: u64,
    pub fwd_rows: u64,
    pub gaps: u64,
    pub bad_keys: u64,
    pub not_utf8: u64,
    pub rev_mismatches: u64,
    pub fwd_mismatches: u64,
    pub duplicate_names: u64,
    /// More mismatched `DictRev` rows than [`KEEP_MAX`]: duplicates beyond them are not listed.
    pub truncated: bool,
    pub gap_list: Vec<Gap>,
    pub duplicates: Vec<Duplicate>,
    pub rev_mismatch_list: Vec<RevMismatch>,
    pub fwd_mismatch_list: Vec<FwdMismatch>,
    /// `Account` only: per id named in the lists above, the rows stored under it.
    pub id_rows: Vec<IdRows>,
}

impl KindReport {
    /// Problems found (a duplicate is also counted as a `DictRev` mismatch).
    pub fn problems(&self) -> u64 {
        self.gaps + self.bad_keys + self.not_utf8 + self.rev_mismatches + self.fwd_mismatches
    }
}

fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(2 + 2 * b.len());
    s.push_str("0x");
    for x in b {
        s.push_str(&format!("{x:02x}"));
    }
    s
}

fn key_text(k: &[u8]) -> String {
    match std::str::from_utf8(k) {
        Ok(s) if k.first() != Some(&0xFF) => s.to_owned(),
        _ => hex(k),
    }
}

/// Check one kind (see the module doc).
pub fn check_kind(hs: &HotStore, k: DictKind) -> Result<KindReport> {
    check_kind_chunked(hs, k, CHUNK)
}

/// [`check_kind`] with `chunk` rows per read txn (tests use small chunks).
pub fn check_kind_chunked(hs: &HotStore, k: DictKind, chunk: usize) -> Result<KindReport> {
    let chunk = chunk.max(1);
    let mut r = KindReport {
        kind: format!("{k:?}"),
        ..Default::default()
    };
    // DictRev → DictFwd, with density.
    let mut kept: Vec<RevMismatch> = Vec::new();
    let mut next: u32 = 0;
    let mut after: Option<Vec<u8>> = None;
    loop {
        let txn = hs.ro()?;
        let rows = txn.scan_chunk(Table::DictRev(k), after.as_deref(), chunk, |_| true)?;
        for (key, v) in &rows {
            let Some(id) = be_u32(key) else {
                r.bad_keys += 1;
                continue;
            };
            r.rev_rows += 1;
            if id != next {
                r.gaps += 1;
                if r.gap_list.len() < LIST_MAX {
                    r.gap_list.push(Gap {
                        expected: next,
                        found: id,
                    });
                }
            }
            next = id.saturating_add(1);
            let Ok(name) = std::str::from_utf8(v) else {
                r.not_utf8 += 1;
                continue;
            };
            let fwd = txn
                .get(Table::DictFwd(k), &fwd_key(v))?
                .map(|f| be_u32(&f).unwrap_or(u32::MAX));
            if fwd != Some(id) {
                r.rev_mismatches += 1;
                let m = RevMismatch {
                    id,
                    name: name.to_owned(),
                    fwd,
                };
                if r.rev_mismatch_list.len() < LIST_MAX {
                    r.rev_mismatch_list.push(m.clone());
                }
                if kept.len() < KEEP_MAX {
                    kept.push(m);
                } else {
                    r.truncated = true;
                }
            }
        }
        drop(txn);
        if rows.len() < chunk {
            break;
        }
        after = rows.last().map(|(key, _)| key.clone());
    }

    // DictFwd → DictRev.
    let mut after: Option<Vec<u8>> = None;
    loop {
        let txn = hs.ro()?;
        let rows = txn.scan_chunk(Table::DictFwd(k), after.as_deref(), chunk, |_| true)?;
        for (key, v) in &rows {
            r.fwd_rows += 1;
            let Some(id) = be_u32(v) else {
                r.bad_keys += 1;
                continue;
            };
            let rev = txn.get(Table::DictRev(k), &id.to_be_bytes())?;
            if rev.as_deref().map(|n| fwd_key(n).into_owned()) != Some(key.clone()) {
                r.fwd_mismatches += 1;
                if r.fwd_mismatch_list.len() < LIST_MAX {
                    r.fwd_mismatch_list.push(FwdMismatch {
                        key: key_text(key),
                        id,
                        rev: rev.map(|n| String::from_utf8_lossy(&n).into_owned()),
                    });
                }
            }
        }
        drop(txn);
        if rows.len() < chunk {
            break;
        }
        after = rows.last().map(|(key, _)| key.clone());
    }

    // Duplicates: every id holding a name is either a mismatched DictRev row or the id
    // DictFwd holds for that name (when DictRev agrees there).
    let mut by_name: BTreeMap<&str, (Vec<u32>, Option<u32>)> = BTreeMap::new();
    for m in &kept {
        let e = by_name.entry(m.name.as_str()).or_default();
        e.0.push(m.id);
        e.1 = m.fwd;
    }
    let txn = hs.ro()?;
    for (name, (mut ids, fwd)) in by_name {
        if let Some(f) = fwd {
            if !ids.contains(&f)
                && txn.get(Table::DictRev(k), &f.to_be_bytes())?.as_deref() == Some(name.as_bytes())
            {
                ids.push(f);
            }
        }
        if ids.len() > 1 {
            ids.sort_unstable();
            r.duplicate_names += 1;
            if r.duplicates.len() < LIST_MAX {
                r.duplicates.push(Duplicate {
                    name: name.to_owned(),
                    ids,
                    fwd,
                });
            }
        }
    }
    if k == DictKind::Account {
        r.id_rows = id_rows(hs, &r)?;
    }
    Ok(r)
}

/// Rows under `prefix` in `t` (0 for a table the store does not have).
fn count_prefix(txn: &impl Txn, t: Table, prefix: &[u8]) -> Result<u64> {
    if !txn.has_table(t) {
        return Ok(0);
    }
    Ok(txn.scan(t, prefix, |key| key.starts_with(prefix))?.len() as u64)
}

/// [`IdRows`] of every id the report lists (at most 3 × [`LIST_MAX`] ids, one short read txn;
/// each table is keyed by account id first, so each count is a prefix scan).
fn id_rows(hs: &HotStore, r: &KindReport) -> Result<Vec<IdRows>> {
    let mut ids = std::collections::BTreeSet::new();
    ids.extend(r.duplicates.iter().flat_map(|d| d.ids.iter().copied()));
    ids.extend(r.rev_mismatch_list.iter().map(|m| m.id));
    ids.extend(r.fwd_mismatch_list.iter().map(|m| m.id));
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let txn = hs.ro()?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let p = id.to_be_bytes();
        let mut holder = vec![crate::nft::DETAIL_HOLDER];
        holder.extend_from_slice(&p);
        out.push(IdRows {
            id,
            balances: count_prefix(&txn, Table::Balances, &p)?,
            balance_dirty: count_prefix(&txn, Table::BalanceDirty, &p)?,
            nft_balances: count_prefix(&txn, Table::NftBalances, &p)?,
            nft_holder_details: count_prefix(&txn, Table::NftDetails, &holder)?,
        });
    }
    Ok(out)
}

/// Check every kind.
pub fn check(hs: &HotStore) -> Result<Vec<KindReport>> {
    DictKind::ALL.iter().map(|&k| check_kind(hs, k)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::Geometry;
    use crate::HotDict;
    use kdx_types::DictMut;

    fn store() -> (tempfile::TempDir, HotStore) {
        let dir = tempfile::tempdir().unwrap();
        let hs = HotStore::open(dir.path(), Geometry::default()).unwrap();
        (dir, hs)
    }

    fn put_names(hs: &HotStore, k: DictKind, names: &[&str]) {
        let mut txn = hs.rw().unwrap();
        let mut d = HotDict::load(&txn).unwrap();
        for n in names {
            d.intern(k, n);
        }
        d.persist(&mut txn).unwrap();
        txn.commit().unwrap();
    }

    #[test]
    fn a_healthy_store_has_no_problems() {
        let (_d, hs) = store();
        let long = "x".repeat(2_000);
        put_names(&hs, DictKind::Account, &["a", "b", "c", &long]);
        put_names(&hs, DictKind::Module, &["coin"]);
        for chunk in [1, 2, 3, CHUNK] {
            for k in DictKind::ALL {
                let r = check_kind_chunked(&hs, k, chunk).unwrap();
                assert_eq!(r.problems(), 0, "{k:?} chunk {chunk}: {r:?}");
            }
        }
        let r = check_kind(&hs, DictKind::Account).unwrap();
        assert_eq!((r.rev_rows, r.fwd_rows), (4, 4));
    }

    /// The shape a stale `HotDict` left before `persist` checked MDBX: the same name
    /// at a second id, `DictFwd` moved to the later id.
    #[test]
    fn a_name_at_two_ids_is_a_duplicate() {
        let (_d, hs) = store();
        put_names(&hs, DictKind::Account, &["a", "b", "c"]);
        let mut txn = hs.rw().unwrap();
        txn.put(Table::DictRev(DictKind::Account), &3u32.to_be_bytes(), b"b")
            .unwrap();
        txn.put(Table::DictFwd(DictKind::Account), b"b", &3u32.to_be_bytes())
            .unwrap();
        txn.commit().unwrap();
        for chunk in [1, 2, CHUNK] {
            let r = check_kind_chunked(&hs, DictKind::Account, chunk).unwrap();
            assert_eq!(r.duplicate_names, 1);
            assert_eq!(
                r.duplicates,
                vec![Duplicate {
                    name: "b".into(),
                    ids: vec![1, 3],
                    fwd: Some(3),
                }]
            );
            assert_eq!(r.rev_mismatches, 1);
            assert_eq!(r.fwd_mismatches, 0);
            assert_eq!(r.gaps, 0);
            assert!(r.problems() > 0);
        }
    }

    /// A stale writer that overwrote another name's id: `DictFwd` of the lost name points
    /// at an id now holding a different name.
    #[test]
    fn an_overwritten_id_is_a_mismatch() {
        let (_d, hs) = store();
        put_names(&hs, DictKind::Account, &["a", "b", "c"]);
        let mut txn = hs.rw().unwrap();
        txn.put(Table::DictRev(DictKind::Account), &2u32.to_be_bytes(), b"z")
            .unwrap();
        txn.put(Table::DictFwd(DictKind::Account), b"z", &2u32.to_be_bytes())
            .unwrap();
        txn.commit().unwrap();
        // A balance row and a dirty mark under the overwritten id, one balance row elsewhere.
        let mut txn = hs.rw().unwrap();
        crate::balances::mark_row(&mut txn, 2, 0, 0, 5, None).unwrap();
        txn.put(Table::Balances, &crate::balances::bal_key(2, 0, 0), b"x")
            .unwrap();
        txn.put(Table::Balances, &crate::balances::bal_key(1, 0, 0), b"x")
            .unwrap();
        txn.commit().unwrap();
        let r = check_kind(&hs, DictKind::Account).unwrap();
        assert_eq!(
            r.id_rows,
            vec![IdRows {
                id: 2,
                balances: 1,
                balance_dirty: 1,
                ..Default::default()
            }]
        );
        assert_eq!(r.duplicate_names, 0);
        assert_eq!(r.rev_mismatches, 0);
        assert_eq!(r.fwd_mismatches, 1);
        assert_eq!(
            r.fwd_mismatch_list,
            vec![FwdMismatch {
                key: "c".into(),
                id: 2,
                rev: Some("z".into()),
            }]
        );
    }

    #[test]
    fn holes_and_orphans_are_reported() {
        let (_d, hs) = store();
        put_names(&hs, DictKind::PubKey, &["p0", "p1", "p2"]);
        let mut txn = hs.rw().unwrap();
        txn.del(Table::DictRev(DictKind::PubKey), &1u32.to_be_bytes())
            .unwrap();
        txn.commit().unwrap();
        let r = check_kind_chunked(&hs, DictKind::PubKey, 1).unwrap();
        assert_eq!(r.gaps, 1);
        assert_eq!(
            r.gap_list,
            vec![Gap {
                expected: 1,
                found: 2
            }]
        );
        // `p1` in DictFwd now names a missing id.
        assert_eq!(r.fwd_mismatches, 1);
        assert_eq!(r.fwd_mismatch_list[0].rev, None);
        assert_eq!(r.problems(), 2);
    }
}
