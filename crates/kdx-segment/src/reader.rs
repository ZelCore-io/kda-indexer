//! Read side over every range listed in the manifest (spec §3.5–§3.7).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use kdx_decode::Family;
use kdx_types::record::{decode_block_with, decode_tx, BlockRecord, TxRecord};
use kdx_types::{Dict, Hash32, TxKey};

use crate::adj::record_block_hash;
use crate::blockfile::BlockFile;
use crate::files::{file_name, FileKind};
use crate::filter::KeyFilters;
use crate::keys::Keys;
use crate::manifest::{Manifest, RangeEntry, RangeKind};
use crate::phf::{Index, KeyIndex};
use crate::postings::{and_any, ListMemo, ListRef, PostingIter, Postings};
use crate::writer::{FileStat, RangeInfo, SLOT_WIDTH};

/// Reads `kf.fil` into memory and checks it against `range.toml`: size and blake3 as listed,
/// a valid header, and key counts that fit the range (a filter of `n` distinct prefixes for
/// at most `rk_keys` / `bh_keys` keys, empty exactly when the range has none). Any failure
/// is an error; the caller then reads the range without a filter.
fn load_filters(p: &Path, st: &FileStat, info: &RangeInfo) -> Result<KeyFilters> {
    let bytes = std::fs::read(p).with_context(|| format!("read {}", p.display()))?;
    if bytes.len() as u64 != st.bytes {
        bail!("{} bytes, range.toml lists {}", bytes.len(), st.bytes);
    }
    let h = blake3::hash(&bytes).to_hex();
    if h.as_str() != st.blake3 {
        bail!("blake3 {h} differs from range.toml");
    }
    let f = KeyFilters::from_bytes(&bytes)?;
    for (what, n, keys) in [
        ("bh", f.bh.len(), info.bh_keys),
        ("rk", f.rk.len(), info.rk_keys),
    ] {
        if n > keys || (n == 0) != (keys == 0) {
            bail!("{what} filter holds {n} keys for {keys} index keys");
        }
    }
    Ok(f)
}

/// One opened range or step.
pub struct RangeReader {
    pub info: RangeInfo,
    pub txs: BlockFile,
    pub blocks: BlockFile,
    pub keys: Keys,
    pub rk: Index,
    pub bh: Index,
    /// By `Family as usize`, the required families only (`Family::REQUIRED`).
    pub postings: Vec<Postings>,
    /// `sndr.pst`: `None` when `range.toml` does not list it, or lists it but the
    /// file is missing (a WARN and `kdx_segment_optional_missing`).
    pub sndr: Option<Postings>,
    /// `ptok.pst`: like `sndr`. Present means every tx of the range has its param-token
    /// postings (the compat `param` seek reads it only when every range has one).
    pub ptok: Option<Postings>,
    /// `kf.fil`, in owned memory: `None` when not listed, missing, or not trusted
    /// (size, blake3, header or key counts disagree with `range.toml`). Without it every
    /// lookup probes the range's index, as before the filter existed.
    pub filter: Option<KeyFilters>,
    /// Set bits of `blocks.present` before each 64-bit word.
    rank: Vec<u32>,
    /// Identity of the `range.toml` this reader opened: a swap renames a new one into
    /// place, so a different identity means the files on disk are no longer these.
    toml_id: Option<FileId>,
}

/// `(device, inode, mtime s, mtime ns)` of a file.
type FileId = (u64, u64, i64, i64);

fn file_id(p: &Path) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(p).ok()?;
    Some((m.dev(), m.ino(), m.mtime(), m.mtime_nsec()))
}

impl RangeReader {
    pub fn open(dir: &Path, e: &RangeEntry, network: &str) -> Result<RangeReader> {
        Self::open_opts(dir, e, network, true)
    }

    /// [`Self::open`]; with `filters` false the range's `kf.fil` is not read (lookups probe
    /// the index, as without a filter).
    pub fn open_opts(
        dir: &Path,
        e: &RangeEntry,
        network: &str,
        filters: bool,
    ) -> Result<RangeReader> {
        match Self::open_once(dir, e, network, filters) {
            // A committed swap moved a file between `resolve` and `open`: resolve again.
            Err(_) if crate::swap::pending(dir, e.start) => {
                Self::open_once(dir, e, network, filters)
            }
            r => r,
        }
    }

    fn open_once(dir: &Path, e: &RangeEntry, network: &str, filters: bool) -> Result<RangeReader> {
        let f = |k: FileKind| crate::swap::resolve(dir, &file_name(network, k, e.start, e.end));
        let toml_id = file_id(&f(FileKind::Range));
        let info = RangeInfo::load(&f(FileKind::Range))?;
        if info.entry() != *e {
            bail!(
                "range.toml of {}..{} disagrees with the manifest",
                e.start,
                e.end
            );
        }
        if info.slot_width != SLOT_WIDTH {
            bail!(
                "range {}..{}: slot width {}",
                e.start,
                e.end,
                info.slot_width
            );
        }
        let txs = BlockFile::open(&f(FileKind::Txs))?;
        let blocks = BlockFile::open(&f(FileKind::Blocks))?;
        let keys = Keys::open(&f(FileKind::Keys))?;
        let rk = Index::open(&f(FileKind::Rk))?;
        let bh = Index::open(&f(FileKind::Bh))?;
        let mut postings = Vec::new();
        for fam in Family::REQUIRED {
            postings.push(Postings::open(&f(FileKind::of_family(fam)), e.first_txnum)?);
        }
        // Optional files: present iff listed. Listed but missing: read without it (WARN +
        // counter). A listed `sndr.pst` with a bad header fails the open; a `kf.fil` that
        // cannot be trusted only turns the filter off (it can never make a key unfindable).
        let listed = |k: FileKind| {
            let n = file_name(network, k, e.start, e.end);
            info.files.get(&n).map(|st| (f(k), st.clone()))
        };
        let missing = |file: &'static str, p: &Path| {
            tracing::warn!(
                range = %format!("{}..{}", e.start, e.end),
                path = %p.display(),
                "segment: range.toml lists {file} but the file is missing; the range is read without it (`segments add-index` restores it)"
            );
            kdx_metrics::get().segment_optional_missing(file);
        };
        let sndr = match listed(FileKind::Sndr) {
            Some((p, _)) if !p.exists() => {
                missing("sndr", &p);
                None
            }
            Some((p, _)) => Some(Postings::open(&p, e.first_txnum)?),
            None => None,
        };
        let ptok = match listed(FileKind::Ptok) {
            Some((p, _)) if !p.exists() => {
                missing("ptok", &p);
                None
            }
            Some((p, _)) => Some(Postings::open(&p, e.first_txnum)?),
            None => None,
        };
        let filter = match listed(FileKind::KeyFilter).filter(|_| filters) {
            Some((p, _)) if !p.exists() => {
                missing("kf", &p);
                None
            }
            Some((p, st)) => match load_filters(&p, &st, &info) {
                Ok(x) => Some(x),
                Err(err) => {
                    tracing::warn!(
                        range = %format!("{}..{}", e.start, e.end),
                        path = %p.display(),
                        "segment: key filter not trusted ({err:#}); the range is probed without it"
                    );
                    kdx_metrics::get().key_filter_untrusted.inc();
                    None
                }
            },
            None => None,
        };
        let p = &blocks.header.present;
        let mut rank = Vec::with_capacity(p.len().div_ceil(8));
        let mut acc = 0u32;
        for w in p.chunks(8) {
            rank.push(acc);
            acc += w.iter().map(|b| b.count_ones()).sum::<u32>();
        }
        if txs.records() != e.tx_count
            || blocks.records() != e.block_count
            || acc as u64 != e.block_count
        {
            bail!(
                "range {}..{}: record counts differ from the manifest",
                e.start,
                e.end
            );
        }
        if keys.tx_count() != e.tx_count || keys.slots() as u64 != blocks.header.slots {
            bail!(
                "range {}..{}: keys.ef disagrees with the record files",
                e.start,
                e.end
            );
        }
        Ok(RangeReader {
            info,
            txs,
            blocks,
            keys,
            rk,
            bh,
            postings,
            sndr,
            ptok,
            filter,
            rank,
            toml_id,
        })
    }

    /// Posting file of a family: a required one, or `sndr.pst` when the range has it.
    pub fn family(&self, f: Family) -> Option<&Postings> {
        match f {
            Family::Sndr => self.sndr.as_ref(),
            Family::Ptok => self.ptok.as_ref(),
            _ => self.postings.get(f as usize),
        }
    }

    /// False only when the range's filter rules the request key out; true without a filter.
    pub fn may_have_rk(&self, rk: &Hash32) -> bool {
        self.filter.as_ref().is_none_or(|x| x.rk.contains_hash(rk))
    }

    /// False only when the range's filter rules the block hash out; true without a filter.
    pub fn may_have_bh(&self, h: &Hash32) -> bool {
        self.filter.as_ref().is_none_or(|x| x.bh.contains_hash(h))
    }

    pub fn slots(&self) -> usize {
        self.keys.slots()
    }

    pub fn slot(&self, chain: u8, height: u32) -> Option<usize> {
        if height < self.info.start || height >= self.info.end || chain as u32 >= SLOT_WIDTH {
            return None;
        }
        Some((height - self.info.start) as usize * SLOT_WIDTH as usize + chain as usize)
    }

    /// (chain, height) of a slot.
    pub fn slot_pos(&self, slot: usize) -> (u8, u32) {
        (
            (slot % SLOT_WIDTH as usize) as u8,
            self.info.start + (slot / SLOT_WIDTH as usize) as u32,
        )
    }

    pub fn present(&self, slot: usize) -> bool {
        let p = &self.blocks.header.present;
        slot / 8 < p.len() && p[slot / 8] & (1 << (slot % 8)) != 0
    }

    /// Record index in `blocks.seg` of a present slot.
    fn block_index(&self, slot: usize) -> Option<u64> {
        if !self.present(slot) {
            return None;
        }
        let w = slot / 64;
        let p = &self.blocks.header.present;
        let mut r = self.rank[w];
        for b in &p[w * 8..slot / 8] {
            r += b.count_ones();
        }
        r += (p[slot / 8] & ((1u8 << (slot % 8)) - 1)).count_ones();
        Some(r as u64)
    }

    /// Stored hash of the block in `slot`.
    pub fn block_hash(&self, slot: usize) -> Result<Option<Hash32>> {
        match self.block_index(slot) {
            Some(i) => Ok(Some(record_block_hash(&self.blocks.record(i)?)?)),
            None => Ok(None),
        }
    }

    /// Raw (encoded) block record of a slot.
    pub fn block_raw(&self, slot: usize) -> Result<Option<Vec<u8>>> {
        match self.block_index(slot) {
            Some(i) => Ok(Some(self.blocks.record(i)?)),
            None => Ok(None),
        }
    }

    pub fn block_at(&self, slot: usize) -> Result<Option<BlockRecord>> {
        let Some(raw) = self.block_raw(slot)? else {
            return Ok(None);
        };
        let resolve = |c: u8, h: u64| -> Option<Hash32> {
            let s = self.slot(c, u32::try_from(h).ok()?)?;
            self.block_hash(s).ok().flatten()
        };
        Ok(Some(decode_block_with(&raw, &resolve)?))
    }

    /// Tx record at a TxNum relative to the range start.
    pub fn tx_rel(&self, rel: u64) -> Result<TxRecord> {
        Ok(decode_tx(&self.txs.record(rel)?)?)
    }

    /// TxKey of a relative TxNum (from `keys.ef`).
    pub fn txkey_rel(&self, rel: u64) -> Option<TxKey> {
        let s = self.keys.slot_of(rel)?;
        let pos = rel - self.keys.first(s)?;
        let (c, h) = self.slot_pos(s);
        Some(TxKey::new(h, c, u16::try_from(pos).ok()?))
    }

    /// Relative TxNum of a TxKey.
    pub fn rel_of(&self, k: TxKey) -> Option<u64> {
        let s = self.slot(k.chain(), k.height())?;
        let pos = k.pos() as u64;
        (pos < self.keys.count(s)).then(|| self.keys.first(s).map(|f| f + pos))?
    }

    /// Relative TxNum of a request key (confirmed against the record).
    pub fn rk_rel(&self, rk: &Hash32) -> Result<Option<u64>> {
        let mut c = Vec::new();
        self.rk.candidates(rk, &mut c);
        c.sort_unstable_by(|a, b| b.cmp(a));
        for o in c {
            if o as u64 >= self.info.tx_count {
                continue;
            }
            if self.tx_rel(o as u64)?.request_key.as_ref() == Some(rk) {
                return Ok(Some(o as u64));
            }
        }
        Ok(None)
    }

    /// Slot of a block hash (confirmed against the record).
    pub fn bh_slot(&self, h: &Hash32) -> Result<Option<usize>> {
        let mut c = Vec::new();
        self.bh.candidates(h, &mut c);
        for s in c {
            if self.block_hash(s as usize)?.as_ref() == Some(h) {
                return Ok(Some(s as usize));
            }
        }
        Ok(None)
    }

    pub fn postings(&self, f: Family, entity: u64) -> Option<PostingIter> {
        self.family(f)?.list(entity)
    }

    /// Postings of `(f, entity)` with relative TxNum `<= max_rel` (None = all), newest first.
    pub fn postings_le(
        &self,
        f: Family,
        entity: u64,
        max_rel: Option<u32>,
    ) -> Result<Option<PostingIter>> {
        match self.family(f) {
            Some(p) => p.list_le(entity, max_rel),
            None => Ok(None),
        }
    }

    /// `postings_le` through a per-request memo; `range` is this reader's index in its
    /// `Segments`.
    pub fn postings_le_memo(
        &self,
        f: Family,
        entity: u64,
        max_rel: Option<u32>,
        memo: &ListMemo,
        range: u32,
    ) -> Result<Option<PostingIter>> {
        match self.family(f) {
            Some(p) => p.list_le_memo(entity, max_rel, Some((memo, range))),
            None => Ok(None),
        }
    }

    fn key(&self) -> (RangeKind, u32, u32, u64) {
        (
            self.info.kind,
            self.info.start,
            self.info.end,
            self.info.first_txnum,
        )
    }
}

/// All frozen ranges of a segments dir.
pub struct Segments {
    pub dir: PathBuf,
    pub manifest: Manifest,
    /// Shared so a refreshed `Segments` reuses unchanged readers (and an old one keeps its
    /// mmaps alive while a reader still holds it, even after a merge deleted the files).
    pub ranges: Vec<Arc<RangeReader>>,
    /// Dictionary the records' ids refer to (rendering is the caller's job).
    pub dict: Arc<dyn Dict + Send + Sync>,
    /// Whether the ranges load their key filters (only then is `kdx_key_filter_bytes` set).
    filters: bool,
}

impl Segments {
    /// Open every range listed in `dir/manifest.json` (an empty store when there is none).
    pub fn open(dir: &Path, dict: Arc<dyn Dict + Send + Sync>) -> Result<Segments> {
        Self::open_opts(dir, dict, true)
    }

    /// [`Self::open`] without the key filters: for readers that never look a
    /// request key or block hash up, or can afford to probe (code search, nft-fill, seed,
    /// inspect, verify). The API store holds the process's one copy (~0.4 GB on mainnet).
    pub fn open_without_filters(dir: &Path, dict: Arc<dyn Dict + Send + Sync>) -> Result<Segments> {
        Self::open_opts(dir, dict, false)
    }

    fn open_opts(dir: &Path, dict: Arc<dyn Dict + Send + Sync>, filters: bool) -> Result<Segments> {
        let manifest = Manifest::load(dir)?.unwrap_or_else(|| Manifest::new(""));
        let mut ranges = Vec::new();
        for e in &manifest.entries {
            ranges.push(Arc::new(
                RangeReader::open_opts(dir, e, &manifest.network, filters)
                    .with_context(|| format!("open range {}..{}", e.start, e.end))?,
            ));
        }
        let s = Segments {
            dir: dir.to_path_buf(),
            manifest,
            ranges,
            dict,
            filters,
        };
        s.publish_filter_bytes();
        Ok(s)
    }

    /// Ranges whose `range.toml` on disk is no longer the one their reader opened: swapped by
    /// `rebuild-range` or rewritten by `segments add-index` after this process opened them.
    /// Such a reader still serves the old files, possibly paired with new ones opened
    /// later, so the process should be restarted. One `stat` per range.
    pub fn swapped_ranges(&self) -> Vec<(u32, u32)> {
        self.ranges
            .iter()
            .filter(|r| {
                let name = file_name(
                    &self.manifest.network,
                    FileKind::Range,
                    r.info.start,
                    r.info.end,
                );
                let now = file_id(&crate::swap::resolve(&self.dir, &name));
                now.is_none() || now != r.toml_id
            })
            .map(|r| (r.info.start, r.info.end))
            .collect()
    }

    /// Reload `manifest.json`; `None` when it is unchanged. Readers whose
    /// `(kind, start, end, first_txnum)` is unchanged are reused, new ones are opened.
    pub fn refresh(&self) -> Result<Option<Segments>> {
        let manifest = Manifest::load(&self.dir)?.unwrap_or_else(|| Manifest::new(""));
        if manifest == self.manifest {
            return Ok(None);
        }
        let mut ranges = Vec::with_capacity(manifest.entries.len());
        for e in &manifest.entries {
            let k = (e.kind, e.start, e.end, e.first_txnum);
            match self.ranges.iter().find(|r| r.key() == k) {
                Some(r) => ranges.push(r.clone()),
                None => ranges.push(Arc::new(
                    RangeReader::open_opts(&self.dir, e, &manifest.network, self.filters)
                        .with_context(|| format!("open range {}..{}", e.start, e.end))?,
                )),
            }
        }
        let s = Segments {
            dir: self.dir.clone(),
            manifest,
            ranges,
            dict: self.dict.clone(),
            filters: self.filters,
        };
        s.publish_filter_bytes();
        Ok(Some(s))
    }

    /// True when every range has its `sndr` postings, so the sender view can be served from
    /// the segments (an empty store is ready).
    pub fn sender_ready(&self) -> bool {
        self.ranges.iter().all(|r| r.sndr.is_some())
    }

    /// True when every range has its `ptok` postings (an empty store is ready).
    pub fn ptok_ready(&self) -> bool {
        self.ranges.iter().all(|r| r.ptok.is_some())
    }

    /// Bytes of key filters these ranges hold in memory.
    pub fn key_filter_bytes(&self) -> u64 {
        self.ranges
            .iter()
            .filter_map(|r| r.filter.as_ref())
            .map(|f| f.bytes() as u64)
            .sum()
    }

    fn publish_filter_bytes(&self) {
        if !self.filters {
            return;
        }
        kdx_metrics::get()
            .key_filter_bytes
            .set(i64::try_from(self.key_filter_bytes()).unwrap_or(i64::MAX));
    }

    /// Height below which every block is frozen.
    pub fn frontier(&self) -> u32 {
        self.manifest.frontier
    }

    /// Largest TxNum at a height below `h` (None when there is none in the segments).
    pub fn last_txnum_below_height(&self, h: u32) -> Option<u64> {
        let first = self.manifest.entries.first()?;
        if h <= first.start {
            return None;
        }
        let end = if h >= self.manifest.frontier {
            self.manifest.next_txnum
        } else {
            let r = self.range_of_height(h)?;
            r.info.first_txnum + r.keys.first(r.slot(0, h)?)?
        };
        end.checked_sub(1).filter(|&t| t >= first.first_txnum)
    }

    /// TxNums of `(f, entity)` that are `<= max_txnum` (None = all), newest first across
    /// ranges. Stops with an error item when a list does not decode.
    pub fn postings_from(
        &self,
        f: Family,
        entity: u64,
        max_txnum: Option<u64>,
    ) -> impl Iterator<Item = Result<u64>> + '_ {
        self.postings_from_memo(f, entity, max_txnum, None)
    }

    /// `postings_from` with a per-request memo of parsed Roaring directories.
    pub fn postings_from_memo<'a>(
        &'a self,
        f: Family,
        entity: u64,
        max_txnum: Option<u64>,
        memo: Option<&'a ListMemo>,
    ) -> impl Iterator<Item = Result<u64>> + 'a {
        self.ranges
            .iter()
            .enumerate()
            .rev()
            .filter(move |(_, r)| max_txnum.is_none_or(|m| r.info.first_txnum <= m))
            .flat_map(move |(ri, r)| {
                let max_rel = max_txnum.and_then(|m| {
                    let rel = m - r.info.first_txnum;
                    (rel < r.info.tx_count).then(|| u32::try_from(rel).unwrap_or(u32::MAX))
                });
                let res: Box<dyn Iterator<Item = Result<u64>>> = match match memo {
                    Some(m) => r.postings_le_memo(f, entity, max_rel, m, ri as u32),
                    None => r.postings_le(f, entity, max_rel),
                } {
                    Ok(Some(it)) => Box::new(it.map(Ok)),
                    Ok(None) => Box::new(std::iter::empty()),
                    Err(e) => Box::new(std::iter::once(Err(e.context(format!(
                        "postings of range {}..{}",
                        r.info.start, r.info.end
                    ))))),
                };
                res
            })
    }

    /// TxNums of `(f, entity)` at `min_height` or above, **oldest first** across ranges.
    /// The range holding `min_height` is entered at its first TxNum of that height (a seek,
    /// not a walk of the entries below it), and each list is walked lazily. Each
    /// range's list is opened only when the walk gets to it. Stops with an error item when a
    /// list does not decode.
    pub fn postings_oldest_memo<'a>(
        &'a self,
        f: Family,
        entity: u64,
        min_height: u32,
        memo: Option<&'a ListMemo>,
    ) -> impl Iterator<Item = Result<u64>> + 'a {
        // TxNums grow with height: every TxNum below `first` is at a lower height.
        let first = self
            .last_txnum_below_height(min_height)
            .map_or(0, |t| t + 1);
        self.postings_oldest_from_txnum_memo(f, entity, first, memo)
    }

    /// TxNums of `(f, entity)` at or above `first`, **oldest first** across ranges: the
    /// ascending seek ("first entry >= `first`"). Ranges that end at or below `first` are
    /// skipped without opening their lists, the range holding `first` is entered at it (a
    /// Roaring list seeks its container, a decoded list is cut), and each list is walked
    /// lazily. The descending seek ("first entry <= `max`") is [`Self::postings_from_memo`].
    pub fn postings_oldest_from_txnum_memo<'a>(
        &'a self,
        f: Family,
        entity: u64,
        first: u64,
        memo: Option<&'a ListMemo>,
    ) -> impl Iterator<Item = Result<u64>> + 'a {
        self.ranges
            .iter()
            .enumerate()
            .filter(move |(_, r)| r.info.first_txnum.saturating_add(r.info.tx_count) > first)
            .flat_map(move |(ri, r)| {
                let min_rel = first
                    .checked_sub(r.info.first_txnum)
                    .filter(|&d| d > 0)
                    .map(|d| u32::try_from(d).unwrap_or(u32::MAX));
                let res: Box<dyn Iterator<Item = Result<u64>>> = match match memo {
                    Some(m) => r.postings_le_memo(f, entity, None, m, ri as u32),
                    None => r.postings_le(f, entity, None),
                } {
                    Ok(Some(it)) => Box::new(it.oldest_from(min_rel).map(Ok)),
                    Ok(None) => Box::new(std::iter::empty()),
                    Err(e) => Box::new(std::iter::once(Err(e.context(format!(
                        "postings of range {}..{}",
                        r.info.start, r.info.end
                    ))))),
                };
                res
            })
    }

    /// The entities of `f` in `[lo, hi]` with a list in any range, ascending, each once, or
    /// `None` when there are more than `max`. Reads the ranges' entity directories only.
    pub fn entities_in(&self, f: Family, lo: u64, hi: u64, max: usize) -> Option<BTreeSet<u64>> {
        let mut out = BTreeSet::new();
        for p in self.ranges.iter().filter_map(|r| r.family(f)) {
            for e in p.entities_in(lo, hi) {
                out.insert(e);
                if out.len() > max {
                    return None;
                }
            }
        }
        Some(out)
    }

    /// The bulk intersection of one range ([`crate::postings::and_any`]): the TxNums of
    /// range `ri` with relative value in `[lo, hi]` that `(a)` lists and at least one of
    /// `bs` lists, appended to `out` in walk order (newest first when `desc`), reading at
    /// most `max_steps` values of the shorter side. Lists are read through the request's
    /// memo. Returns `(steps, resume)` as `and_any` does; a range without `a`'s list or
    /// any of `bs`'s has nothing to give.
    #[allow(clippy::too_many_arguments)]
    pub fn and_any_chunk(
        &self,
        ri: usize,
        a: (Family, u64),
        bs: &[(Family, u64)],
        (lo, hi): (u32, u32),
        desc: bool,
        max_steps: usize,
        memo: &ListMemo,
        out: &mut Vec<u64>,
    ) -> Result<(usize, Option<u32>)> {
        let r = &self.ranges[ri];
        let list = |(f, e): (Family, u64)| -> Result<Option<ListRef>> {
            match r.family(f) {
                Some(p) => p
                    .list_ref_memo(e, Some((memo, ri as u32)))
                    .with_context(|| format!("postings of range {}..{}", r.info.start, r.info.end)),
                None => Ok(None),
            }
        };
        let Some(la) = list(a)? else {
            return Ok((0, None));
        };
        let mut lb = Vec::with_capacity(bs.len());
        for b in bs {
            if let Some(l) = list(*b)? {
                lb.push(l);
            }
        }
        let mut rel = Vec::new();
        let res = and_any(&la, &lb, lo, hi, desc, max_steps, &mut rel)?;
        let base = r.info.first_txnum;
        out.extend(rel.into_iter().map(|v| base + u64::from(v)));
        Ok(res)
    }

    fn range_of_txnum(&self, t: u64) -> Option<&RangeReader> {
        self.manifest.entry_of_txnum(t).map(|i| &*self.ranges[i])
    }

    fn range_of_height(&self, h: u32) -> Option<&RangeReader> {
        self.manifest.entry_of_height(h).map(|i| &*self.ranges[i])
    }

    /// The tx records of `keys`, in order, read ahead of a walk that decodes them one by
    /// one: the records of one compressed row (consecutive keys of one range) decompress it
    /// once. `None` for a key outside the frozen ranges or not stored, a record that fails
    /// to read or decode (the walk's own read gives its error), and every key from the one
    /// where `stop` (asked before each row) answers true. Returns the rows decompressed.
    pub fn txs_ahead(
        &self,
        keys: &[TxKey],
        mut stop: impl FnMut() -> bool,
    ) -> (Vec<Option<TxRecord>>, u64) {
        let mut out: Vec<Option<TxRecord>> = Vec::with_capacity(keys.len());
        out.resize_with(keys.len(), || None);
        let mut rows = 0;
        let mut stopped = false;
        let mut run: Option<(usize, Vec<usize>, Vec<u64>)> = None;
        let mut flush = |run: &mut Option<(usize, Vec<usize>, Vec<u64>)>,
                         out: &mut Vec<Option<TxRecord>>,
                         stopped: &mut bool| {
            let Some((i, at, rels)) = run.take() else {
                return;
            };
            if *stopped {
                return;
            }
            let (recs, n) = self.ranges[i].txs.records_ahead(&rels, || {
                *stopped = *stopped || stop();
                *stopped
            });
            rows += n;
            for (j, r) in at.into_iter().zip(recs) {
                out[j] = r.and_then(|r| r.ok()).and_then(|b| decode_tx(&b).ok());
            }
        };
        for (j, k) in keys.iter().enumerate() {
            let Some(i) = self.manifest.entry_of_height(k.height()) else {
                continue;
            };
            let Some(rel) = self.ranges[i].rel_of(*k) else {
                continue;
            };
            if run.as_ref().is_some_and(|(x, _, _)| *x != i) {
                flush(&mut run, &mut out, &mut stopped);
            }
            let e = run.get_or_insert_with(|| (i, Vec::new(), Vec::new()));
            e.1.push(j);
            e.2.push(rel);
        }
        flush(&mut run, &mut out, &mut stopped);
        (out, rows)
    }

    pub fn tx(&self, txnum: u64) -> Result<Option<TxRecord>> {
        match self.range_of_txnum(txnum) {
            Some(r) => Ok(Some(r.tx_rel(txnum - r.info.first_txnum)?)),
            None => Ok(None),
        }
    }

    pub fn txkey(&self, txnum: u64) -> Option<TxKey> {
        let r = self.range_of_txnum(txnum)?;
        r.txkey_rel(txnum - r.info.first_txnum)
    }

    /// Read-ahead for the tx and block records of `keys` (see [`BlockFile::prefetch`]),
    /// grouped per range. Keys outside the frozen ranges are skipped. Returns the bytes
    /// advised.
    pub fn prefetch(&self, keys: impl IntoIterator<Item = TxKey>) -> Result<u64> {
        self.prefetch_with(keys, true)
    }

    /// [`Self::prefetch`] of the tx records alone (a walk that reads each record before it
    /// knows whether it needs the block).
    pub fn prefetch_txs(&self, keys: impl IntoIterator<Item = TxKey>) -> Result<u64> {
        self.prefetch_with(keys, false)
    }

    fn prefetch_with(
        &self,
        keys: impl IntoIterator<Item = TxKey>,
        with_blocks: bool,
    ) -> Result<u64> {
        let mut per: std::collections::BTreeMap<usize, (Vec<u64>, Vec<u64>)> =
            std::collections::BTreeMap::new();
        for k in keys {
            let Some(i) = self.manifest.entry_of_height(k.height()) else {
                continue;
            };
            let r = &self.ranges[i];
            let e = per.entry(i).or_default();
            if let Some(rel) = r.rel_of(k) {
                e.0.push(rel);
            }
            if !with_blocks {
                continue;
            }
            if let Some(b) = r.slot(k.chain(), k.height()).and_then(|s| r.block_index(s)) {
                e.1.push(b);
            }
        }
        let mut bytes = 0;
        for (i, (txs, blocks)) in per {
            let r = &self.ranges[i];
            bytes += r.txs.prefetch(txs)? + r.blocks.prefetch(blocks)?;
        }
        Ok(bytes)
    }

    pub fn txnum_of(&self, k: TxKey) -> Option<u64> {
        let r = self.range_of_height(k.height())?;
        r.rel_of(k).map(|x| x + r.info.first_txnum)
    }

    pub fn block(&self, chain: u8, height: u32) -> Result<Option<BlockRecord>> {
        let Some(r) = self.range_of_height(height) else {
            return Ok(None);
        };
        match r.slot(chain, height) {
            Some(s) => r.block_at(s),
            None => Ok(None),
        }
    }

    /// TxNums of the txs of block (chain, height), in position order.
    pub fn block_txnums(&self, chain: u8, height: u32) -> Option<std::ops::Range<u64>> {
        let r = self.range_of_height(height)?;
        let s = r.slot(chain, height)?;
        let a = r.keys.first(s)?;
        Some(r.info.first_txnum + a..r.info.first_txnum + a + r.keys.count(s))
    }

    /// Stored hash of block (chain, height).
    pub fn block_hash(&self, chain: u8, height: u32) -> Result<Option<Hash32>> {
        let Some(r) = self.range_of_height(height) else {
            return Ok(None);
        };
        match r.slot(chain, height) {
            Some(s) => r.block_hash(s),
            None => Ok(None),
        }
    }

    /// TxNum of a request key, ranges newest first. A range whose key filter rules the key
    /// out is skipped (no false negatives, so the answer is the same as probing it).
    pub fn by_rk(&self, rk: &Hash32) -> Result<Option<u64>> {
        for r in self.ranges.iter().rev() {
            if !r.may_have_rk(rk) {
                continue;
            }
            if let Some(x) = r.rk_rel(rk)? {
                return Ok(Some(x + r.info.first_txnum));
            }
        }
        Ok(None)
    }

    /// (chain, height) of a block hash, ranges newest first; filtered like [`Self::by_rk`].
    pub fn by_block_hash(&self, h: &Hash32) -> Result<Option<(u8, u32)>> {
        for r in self.ranges.iter().rev() {
            if !r.may_have_bh(h) {
                continue;
            }
            if let Some(s) = r.bh_slot(h)? {
                return Ok(Some(r.slot_pos(s)));
            }
        }
        Ok(None)
    }

    /// TxNums of `(family, entity)`, newest first across ranges.
    pub fn postings(&self, f: Family, entity: u64) -> impl Iterator<Item = u64> + '_ {
        self.ranges
            .iter()
            .rev()
            .flat_map(move |r| r.postings(f, entity).into_iter().flatten())
    }
}
