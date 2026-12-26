//! `Store` and `View`: consistent reads over the hot store and the segments while ingest
//! writes (spec §4.4–§4.5; `docs/format.md` "Readers").
//!
//! A `View` is one MDBX read txn plus one `Segments` snapshot, opened **txn first, then the
//! manifest stat** (refresh when it changed). Split rule: heights `< seg_frontier` come from
//! segments, heights `>= max(hot_frontier, seg_frontier)` from hot rows; hot rows below
//! `seg_frontier` are skipped. Safe because the freezer commits the manifest before it
//! deletes the hot rows: a txn that no longer sees the rows was opened after the manifest
//! changed, and the stat that follows sees the new manifest. Backfill commits MDBX (names,
//! `frozen_frontier`) before the manifest and writes no hot rows, so a just-built range is
//! briefly invisible, never doubled. Deleted step files stay readable through the mmaps of
//! the readers a `View` holds.
//!
//! A `View` lives for one request at most: it pins MDBX pages while the tail writes.

use std::collections::HashMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use arc_swap::ArcSwap;
use kdx_decode::index::pact_entity;
use kdx_decode::Family;
use kdx_hot::tables::{block_key, parse_block_key, parse_txkey, posting_key};
use kdx_hot::{dict as hdict, HotStore, RoTxn, Stage, Table, Txn};
use kdx_segment::manifest::MANIFEST;
pub use kdx_segment::ListMemo;
use kdx_segment::Segments;
use kdx_types::record::{decode_block, decode_tx, BlockRecord, TxRecord};
use kdx_types::{DictKind, Hash32, MemDict, TxKey};

use crate::dict::ViewDict;
use crate::{ApiError, ApiResult};

/// Identity of `manifest.json` (it is replaced by rename, so the inode changes on commit).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManifestId {
    dev: u64,
    ino: u64,
    mtime_ns: i128,
    len: u64,
}

fn manifest_id(dir: &Path) -> anyhow::Result<Option<ManifestId>> {
    match std::fs::metadata(dir.join(MANIFEST)) {
        Ok(m) => Ok(Some(ManifestId {
            dev: m.dev(),
            ino: m.ino(),
            mtime_ns: m.mtime() as i128 * 1_000_000_000 + m.mtime_nsec() as i128,
            len: m.size(),
        })),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).context("stat manifest.json"),
    }
}

/// The dictionary snapshot reloads when MDBX holds this many more names than it.
pub const DICT_RELOAD_NAMES: u64 = 10_000;
/// ... or at this age when MDBX holds any name it lacks.
pub const DICT_RELOAD_AGE: Duration = Duration::from_secs(60);
/// Rows per short read txn when loading dictionary names.
const DICT_CHUNK: usize = 4096;

struct DictSnap {
    mem: Arc<MemDict>,
    at: Instant,
}

/// Shared read side of one data dir. Cheap to share (`Arc<Store>`); every request takes a
/// [`View`].
pub struct Store {
    pub hot: Arc<HotStore>,
    pub segdir: PathBuf,
    seg: ArcSwap<Segments>,
    seg_id: Mutex<Option<ManifestId>>,
    dict: ArcSwap<DictSnap>,
    dict_reloading: AtomicBool,
    /// When the last dictionary reload failed (retried after `DICT_RELOAD_RETRY`).
    dict_reload_failed: std::sync::Mutex<Option<Instant>>,
    /// Network and genesis heights from `Meta` (empty until ingest writes the chain graph).
    genesis: ArcSwap<Genesis>,
    /// `[graphql] sender_index`: serve sender lists from the `sndr` postings when
    /// the view is sender-ready. `false` forces the old path (the on-host equivalence check).
    sender_index: AtomicBool,
}

/// Network id and the genesis height of every chain, from the hot store's `network` and
/// `chain_graph` meta (no mainnet constants in the API).
#[derive(Debug, Clone, Default)]
pub struct Genesis {
    pub network: String,
    /// Indexed by chain id.
    heights: Vec<Option<u32>>,
    /// Request keys that occur in more than one genesis block, with every location (the
    /// request-key index keeps one location per key, but genesis txs repeat their request
    /// key across chains). Built on first use once every genesis block is stored.
    shared_rks: OnceLock<HashMap<Hash32, Vec<TxKey>>>,
}

impl Genesis {
    /// From the meta values; `graph` is the JSON `[[height, [chain, ...]], ...]` ingest stores.
    pub fn from_meta(network: Option<&[u8]>, graph: Option<&[u8]>) -> Genesis {
        let network = network
            .map(|n| String::from_utf8_lossy(n).into_owned())
            .unwrap_or_default();
        let mut hist: Vec<(u64, Vec<u8>)> = graph
            .and_then(|g| serde_json::from_slice(g).ok())
            .unwrap_or_default();
        hist.sort_by_key(|(h, _)| *h);
        let mut heights: Vec<Option<u32>> = Vec::new();
        for (h, chains) in hist {
            for c in chains {
                let c = usize::from(c);
                if heights.len() <= c {
                    heights.resize(c + 1, None);
                }
                if heights[c].is_none() {
                    heights[c] = u32::try_from(h).ok();
                }
            }
        }
        Genesis {
            network,
            heights,
            shared_rks: OnceLock::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.heights.is_empty()
    }

    /// True for a tx of a chain's genesis block.
    pub fn is_genesis(&self, k: TxKey) -> bool {
        self.heights.get(usize::from(k.chain())).copied().flatten() == Some(k.height())
    }

    /// `(chain, genesis height)` of every known chain.
    pub fn chains(&self) -> impl Iterator<Item = (u8, u32)> + '_ {
        self.heights
            .iter()
            .enumerate()
            .filter_map(|(c, h)| Some((u8::try_from(c).ok()?, (*h)?)))
    }
}

fn load_genesis(txn: &RoTxn) -> anyhow::Result<Genesis> {
    let n = txn.meta(kdx_hot::env::meta::NETWORK)?;
    let g = txn.meta(kdx_hot::env::meta::CHAIN_GRAPH)?;
    Ok(Genesis::from_meta(n.as_deref(), g.as_deref()))
}

impl Store {
    /// Open the read side over an opened hot store (`open_ro` in `serve`, the shared writer
    /// env in `run`) and `<data_dir>/segments`.
    pub fn open(hot: Arc<HotStore>, data_dir: &Path) -> anyhow::Result<Store> {
        let segdir = data_dir.join("segments");
        let mem = Arc::new(load_names(&hot, None)?);
        let id = manifest_id(&segdir)?;
        let seg = Segments::open(&segdir, mem.clone())?;
        let genesis = load_genesis(&hot.ro()?)?;
        let st = Store {
            hot,
            segdir,
            seg: ArcSwap::from_pointee(seg),
            seg_id: Mutex::new(id),
            dict: ArcSwap::from_pointee(DictSnap {
                mem,
                at: Instant::now(),
            }),
            dict_reloading: AtomicBool::new(false),
            dict_reload_failed: std::sync::Mutex::new(None),
            genesis: ArcSwap::from_pointee(genesis),
            sender_index: AtomicBool::new(true),
        };
        st.publish_sender_ready()?;
        Ok(st)
    }

    /// Set `kdx_sender_index_ready` from the current segments and the hot store: at open and
    /// after every segment refresh, so the gauge is right before the first sender list runs.
    /// The hot side only changes offline (add-index, drop-family).
    fn publish_sender_ready(&self) -> anyhow::Result<()> {
        let ready = self.seg.load().sender_ready() && kdx_hot::sndr::hot_ready(&self.hot.ro()?)?;
        kdx_metrics::get().sender_index_ready.set(i64::from(ready));
        Ok(())
    }

    /// `[graphql] sender_index`: `false` makes every view answer sender lists by the old
    /// path (the account's postings filtered on `meta.sender`), whatever the store holds.
    pub fn set_sender_index(&self, on: bool) {
        self.sender_index.store(on, Ordering::Relaxed);
    }

    /// The hot store (tests write fixtures through it).
    #[cfg(test)]
    pub fn hot_for_tests(&self) -> &HotStore {
        &self.hot
    }

    /// Names in the current dictionary snapshot (all kinds).
    pub fn dict_names(&self) -> usize {
        let snap = self.dict.load();
        DictKind::ALL.iter().map(|&k| snap.mem.len(k)).sum()
    }

    /// Current segments snapshot (may lag the manifest until the next `view`).
    pub fn segments(&self) -> Arc<Segments> {
        self.seg.load_full()
    }

    /// Reload the segments when `manifest.json` changed since the last look. Retries once:
    /// a merge can delete step files between our manifest load and their open.
    fn refresh_segments(&self) -> anyhow::Result<()> {
        let id = manifest_id(&self.segdir)?;
        let mut cur = self.seg_id.lock().unwrap_or_else(|e| e.into_inner());
        if *cur == id {
            return Ok(());
        }
        let mut last = None;
        for _ in 0..3 {
            match self.seg.load().refresh() {
                Ok(Some(s)) => {
                    self.seg.store(Arc::new(s));
                    *cur = id;
                    return self.publish_sender_ready();
                }
                Ok(None) => {
                    *cur = id;
                    return Ok(());
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last
            .expect("three attempts")
            .context("reloading the segments"))
    }

    /// One consistent snapshot for one request. See the module docs for the order.
    pub fn view(self: &Arc<Self>, deadline: Instant) -> ApiResult<View> {
        let opened = Instant::now();
        let mut attempt = 0;
        loop {
            let txn = self.hot.ro().map_err(ApiError::Internal)?;
            self.refresh_segments().map_err(ApiError::Internal)?;
            let seg = self.seg.load_full();
            let hot_frontier = txn.frozen_frontier().map_err(ApiError::Internal)?;
            let seg_frontier = seg.frontier();
            // Backfill commits the range's names to MDBX before the manifest. A txn opened
            // before that commit with a stat after the manifest commit would hold segments
            // whose names it cannot see: `dict_lens@F` is written in that same MDBX commit,
            // so its absence means "maybe"; reopen the txn (cheap). After a freeze the key is
            // also absent until the hot delete, which is harmless (names came with the tail).
            if seg_frontier > hot_frontier
                && attempt < 2
                && txn
                    .meta(&hdict::lens_key(seg_frontier))
                    .map_err(ApiError::Internal)?
                    .is_none()
            {
                attempt += 1;
                continue;
            }
            self.maybe_reload_dict(&txn);
            if self.genesis.load().is_empty() {
                // A fresh store: ingest writes the chain graph after the API opened.
                let g = load_genesis(&txn).map_err(ApiError::Internal)?;
                if !g.is_empty() {
                    self.genesis.store(Arc::new(g));
                }
            }
            kdx_metrics::get().read_view("open", opened.elapsed().as_secs_f64());
            return Ok(View {
                genesis: self.genesis.load_full(),
                txn,
                seg,
                hot_frontier,
                seg_frontier,
                deadline,
                dict: self.dict.load().mem.clone(),
                born: Instant::now(),
                memo: ListMemo::new(),
                sender_index: self.sender_index.load(Ordering::Relaxed),
            });
        }
    }

    /// Start a background reload of the dictionary snapshot when it is far behind MDBX, old,
    /// or ahead of it (a backfill resume truncated names). Loads in short read txns.
    fn maybe_reload_dict(self: &Arc<Self>, txn: &RoTxn) {
        let snap = self.dict.load();
        let mut behind = 0u64;
        let mut ahead = false;
        for k in DictKind::ALL {
            let n = txn.count(Table::DictRev(k)).unwrap_or(0) as u64;
            let m = snap.mem.len(k) as u64;
            behind += n.saturating_sub(m);
            ahead |= n < m;
        }
        let due = ahead
            || behind >= DICT_RELOAD_NAMES
            || (behind > 0 && snap.at.elapsed() >= DICT_RELOAD_AGE);
        if !due {
            return;
        }
        let failed_at = *self
            .dict_reload_failed
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if reload_paused(failed_at, Instant::now())
            || self.dict_reloading.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let me = self.clone();
        let base = (!ahead).then(|| snap.mem.clone());
        std::thread::spawn(move || {
            // Cleared however the worker ends, a panic included.
            let _running = crate::ClearOnDrop(&me.dict_reloading);
            let t = Instant::now();
            match load_names(&me.hot, base.as_deref()) {
                Ok(m) => {
                    tracing::debug!(
                        ms = t.elapsed().as_millis() as u64,
                        "api: dictionary snapshot reloaded"
                    );
                    me.dict.store(Arc::new(DictSnap {
                        mem: Arc::new(m),
                        at: Instant::now(),
                    }));
                }
                Err(e) => {
                    tracing::warn!(error = %e, "api: dictionary reload failed");
                    *me.dict_reload_failed
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                }
            }
        });
    }
}

/// Pause before a failed dictionary reload is tried again.
const DICT_RELOAD_RETRY: Duration = Duration::from_secs(5);

/// True while a reload that failed at `failed_at` is still in its pause.
fn reload_paused(failed_at: Option<Instant>, now: Instant) -> bool {
    failed_at.is_some_and(|t| now.saturating_duration_since(t) < DICT_RELOAD_RETRY)
}

/// Every name in `DictRev`, read in chunks of short txns, appended to a copy of `base`
/// (names are append-only, ids dense from 0).
fn load_names(hot: &HotStore, base: Option<&MemDict>) -> anyhow::Result<MemDict> {
    use kdx_types::{Dict, DictMut};
    let mut d = base.cloned().unwrap_or_default();
    for k in DictKind::ALL {
        loop {
            let next = d.len(k) as u32;
            let rows = {
                let txn = hot.ro()?;
                txn.scan_limit(Table::DictRev(k), &next.to_be_bytes(), DICT_CHUNK, |_| true)?
            };
            for (key, v) in &rows {
                let id = u32::from_be_bytes(key[..].try_into().context("DictRev key")?);
                let want = d.len(k) as u32;
                anyhow::ensure!(id == want, "{k:?} dictionary ids are not dense at {want}");
                let name = std::str::from_utf8(v).context("dictionary name is not utf-8")?;
                // `intern` of an existing name would not add an id: names are unique per kind.
                anyhow::ensure!(d.find(k, name).is_none(), "{k:?} name {id} repeats");
                d.intern(k, name);
            }
            if rows.len() < DICT_CHUNK {
                break;
            }
        }
    }
    Ok(d)
}

/// Filters of a posting walk. Heights are inclusive.
#[derive(Debug, Clone, Copy, Default)]
pub struct PostingQuery {
    pub min_height: Option<u32>,
    pub max_height: Option<u32>,
    pub chain: Option<u8>,
    /// Only keys strictly below this one (a page cursor).
    pub before: Option<TxKey>,
}

/// Deadline check interval of long walks.
const CHECK_EVERY: u32 = 64;

/// One stored tx of a defpact ([`View::pact_steps`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PactStep {
    pub key: TxKey,
    /// A `cont` step (false: the exec that started the pact).
    pub cont: bool,
    /// The tx succeeded.
    pub ok: bool,
}

/// One consistent read snapshot (see the module docs). Never keep it past the request.
pub struct View {
    pub txn: RoTxn,
    pub seg: Arc<Segments>,
    /// `frozen_frontier` as this txn sees it.
    pub hot_frontier: u32,
    /// The manifest frontier of `seg`.
    pub seg_frontier: u32,
    pub deadline: Instant,
    /// Network and genesis heights.
    pub genesis: Arc<Genesis>,
    dict: Arc<MemDict>,
    born: Instant,
    /// Per-request memo of parsed Roaring directories: walks that re-seek a list within this
    /// view (k-way merges of event-name lists, the token then coin pass of `/v1/txs`, a
    /// resume inside a page) parse its header once. Capped at 64 MB.
    memo: ListMemo,
    /// The store's `sender_index` switch when the view opened.
    sender_index: bool,
}

impl Drop for View {
    fn drop(&mut self) {
        kdx_metrics::get().read_view("held", self.born.elapsed().as_secs_f64());
    }
}

impl View {
    /// Heights served from segments.
    pub fn frozen(&self, h: u32) -> bool {
        h < self.seg_frontier
    }
    /// Lowest height served from hot rows.
    pub fn hot_floor(&self) -> u32 {
        self.hot_frontier.max(self.seg_frontier)
    }
    fn hot(&self, h: u32) -> bool {
        h >= self.hot_floor()
    }

    /// Whether the compat `param` seek may read the `ptok` postings: every open range has
    /// its `ptok.pst` and every hot tx carries its `ptok` postings (`Meta ptok_hot = 1`, the
    /// store's opt-in: set only by `add-index --only ptok`).
    /// Otherwise `param` stays a row filter over the old candidates.
    pub fn ptok_ready(&self) -> ApiResult<bool> {
        Ok(self.seg.ptok_ready() && kdx_hot::sndr::ptok_hot_ready(&self.txn)?)
    }

    /// The distinct `ptok` entities in `lo..=hi` that the open ranges and the hot table hold,
    /// ascending (the token dictionary: entities are order-preserving, `kdx_decode::ptok`).
    /// `None` when there are more than `cap`. A superset is harmless: an entity without
    /// postings in the request's window reads as an empty list.
    pub fn ptok_entities(&self, lo: u64, hi: u64, cap: usize) -> ApiResult<Option<Vec<u64>>> {
        if lo == hi {
            return Ok(Some(vec![lo]));
        }
        let mut set = std::collections::BTreeSet::new();
        for r in &self.seg.ranges {
            let Some(p) = &r.ptok else { continue };
            let n = p.entities();
            // Entities are stored ascending.
            let (mut a, mut b) = (0, n);
            while a < b {
                let m = (a + b) / 2;
                if p.entity_at(m) < lo {
                    a = m + 1;
                } else {
                    b = m;
                }
            }
            for i in a..n {
                let e = p.entity_at(i);
                if e > hi {
                    break;
                }
                set.insert(e);
                if set.len() > cap {
                    return Ok(None);
                }
            }
        }
        // Hot: one seek per distinct entity (the next key above the last entity's rows).
        let f = Family::Ptok as u8;
        let mut after = match lo.checked_sub(1) {
            Some(e) => posting_key(f, e, TxKey(u64::MAX)).to_vec(),
            None => vec![f],
        };
        loop {
            let rows = self
                .txn
                .scan_chunk(Table::TailPostings, Some(&after), 1, |_| true)?;
            let Some((k, _)) = rows.first() else { break };
            if k.first() != Some(&f) || k.len() < 9 {
                break;
            }
            let e = u64::from_be_bytes(k[1..9].try_into().context("posting key")?);
            if e > hi {
                break;
            }
            set.insert(e);
            if set.len() > cap {
                return Ok(None);
            }
            if e == u64::MAX {
                break;
            }
            after = posting_key(f, e, TxKey(u64::MAX)).to_vec();
        }
        Ok(Some(set.into_iter().collect()))
    }

    /// Whether sender lists can read the `sndr` postings: the switch is on, every
    /// open range has its `sndr.pst` and every hot tx carries its `sndr` posting
    /// (`Meta sndr_hot = 1`). Otherwise a sender list is the account's `acct` (or `xfer`)
    /// postings filtered on the record's `meta.sender`. Sets `kdx_sender_index_ready`.
    pub fn sender_ready(&self) -> ApiResult<bool> {
        let ready = self.seg.sender_ready() && kdx_hot::sndr::hot_ready(&self.txn)?;
        kdx_metrics::get().sender_index_ready.set(i64::from(ready));
        Ok(ready && self.sender_index)
    }

    /// `(user, coinbase)` rows stored for `(kind, entity)` on `chain` or all chains, or `None`
    /// when the stored counts are not ready (`kdx_hot::rowcount`).
    pub fn row_count(
        &self,
        kind: kdx_decode::rowcount::CountKind,
        entity: u64,
        chain: Option<u8>,
    ) -> ApiResult<Option<(u64, u64)>> {
        if !kdx_hot::rowcount::ready(&self.txn)? {
            return Ok(None);
        }
        Ok(Some(kdx_hot::rowcount::sum(
            &self.txn, kind, entity, chain,
        )?))
    }

    /// `(user, coinbase)` rows stored for every entity of `kind` (on `chain`, or over all
    /// chains), or `None` while the stored counts are not ready. The rows are summed from a
    /// cursor (one per entity and chain); past the request deadline the sum ends with
    /// [`ApiError::Deadline`] (`COUNT_TIMEOUT`), never a partial number.
    pub fn row_count_kind(
        &self,
        kind: kdx_decode::rowcount::CountKind,
        chain: Option<u8>,
    ) -> ApiResult<Option<(u64, u64)>> {
        if !kdx_hot::rowcount::ready(&self.txn)? {
            return Ok(None);
        }
        let deadline = self.deadline;
        match kdx_hot::rowcount::sum_kind(&self.txn, kind, chain, || Instant::now() >= deadline)? {
            Some(n) => Ok(Some(n)),
            None => Err(ApiError::Deadline),
        }
    }

    pub fn check_deadline(&self) -> ApiResult<()> {
        if Instant::now() >= self.deadline {
            Err(ApiError::Deadline)
        } else {
            Ok(())
        }
    }

    /// Names for rendering this view's records.
    pub fn dict(&self) -> ViewDict<'_> {
        ViewDict::new(&self.txn, self.dict.clone())
    }

    /// Read-ahead for the frozen tx and block records of `keys` before a loop decodes them
    /// one by one (a cold `/v1/txs` page otherwise faults its rows in serially). Advisory.
    pub fn prefetch(&self, keys: impl IntoIterator<Item = TxKey>) -> ApiResult<u64> {
        Ok(self
            .seg
            .prefetch(keys.into_iter().filter(|k| self.frozen(k.height())))?)
    }

    /// [`Self::prefetch`] of the frozen tx records alone, not their blocks.
    pub fn prefetch_txs(&self, keys: impl IntoIterator<Item = TxKey>) -> ApiResult<u64> {
        Ok(self
            .seg
            .prefetch_txs(keys.into_iter().filter(|k| self.frozen(k.height())))?)
    }

    /// The frozen tx records of `keys`, in order, read ahead of a walk that then decodes
    /// them one by one: the records of one compressed row decompress it once. Best effort:
    /// `None` for a hot or missing key, a record that fails to read (the walk's own
    /// [`Self::tx`] then gives the answer and the error), and every key once `until` has
    /// passed (looked at before each row). A `Some` is what [`Self::tx`] answers.
    pub fn txs_ahead(&self, keys: &[TxKey], until: Instant) -> Vec<Option<TxRecord>> {
        let frozen: Vec<TxKey> = keys
            .iter()
            .copied()
            .filter(|k| self.frozen(k.height()))
            .collect();
        let (recs, _rows) = self.seg.txs_ahead(&frozen, || Instant::now() >= until);
        #[cfg(feature = "test-hooks")]
        test_hooks::TX_ROWS.fetch_add(_rows, Ordering::Relaxed);
        let mut recs = recs.into_iter();
        keys.iter()
            .map(|k| {
                if self.frozen(k.height()) {
                    recs.next().flatten()
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn tx(&self, k: TxKey) -> ApiResult<Option<TxRecord>> {
        let h = k.height();
        if self.frozen(h) {
            return match self.seg.txnum_of(k) {
                Some(t) => {
                    #[cfg(feature = "test-hooks")]
                    test_hooks::TX_ROWS.fetch_add(1, Ordering::Relaxed);
                    Ok(self.seg.tx(t)?)
                }
                None => Ok(None),
            };
        }
        if !self.hot(h) {
            return Ok(None);
        }
        match self.txn.get(Table::TailTxs, &k.to_be_bytes())? {
            Some(v) => Ok(Some(decode_tx(&v)?)),
            None => Ok(None),
        }
    }

    /// Every stored location of a request key, in key order. The request-key index holds one
    /// location per key; only genesis txs share a request key across chains (chainweb-data
    /// lists each copy on `/txs/txs`), so their other copies come from the genesis blocks.
    pub fn txs_by_rk(&self, rk: &Hash32) -> ApiResult<Vec<(TxKey, TxRecord)>> {
        let mut out: Vec<(TxKey, TxRecord)> = self.tx_by_rk(rk)?.into_iter().collect();
        // Copies exist only of a genesis tx, and the index holds one of its locations: any
        // other lookup skips the genesis scan (uncached while genesis is incomplete).
        if !out.iter().any(|(k, _)| self.genesis.is_genesis(*k)) {
            return Ok(out);
        }
        for k in self.genesis_copies(rk)? {
            if out.iter().any(|(x, _)| *x == k) {
                continue;
            }
            if let Some(r) = self.tx(k)? {
                out.push((k, r));
            }
        }
        out.sort_by_key(|(k, _)| *k);
        Ok(out)
    }

    /// Genesis-block locations of `rk` when it occurs in more than one genesis block.
    fn genesis_copies(&self, rk: &Hash32) -> ApiResult<Vec<TxKey>> {
        if let Some(m) = self.genesis.shared_rks.get() {
            return Ok(m.get(rk).cloned().unwrap_or_default());
        }
        let mut all: HashMap<Hash32, Vec<TxKey>> = HashMap::new();
        let mut complete = true;
        for (c, h) in self.genesis.chains() {
            self.check_deadline()?;
            if self.block_hash(c, h)?.is_none() {
                complete = false;
                continue;
            }
            for r in self.block_txs(c, h)? {
                if let Some(x) = r.request_key {
                    all.entry(x).or_default().push(r.key);
                }
            }
        }
        all.retain(|_, ks| ks.len() > 1);
        let found = all.get(rk).cloned().unwrap_or_default();
        // A store still ingesting its genesis blocks is scanned again on the next lookup.
        if complete && !self.genesis.is_empty() {
            let _ = self.genesis.shared_rks.set(all);
        }
        Ok(found)
    }

    /// Tx by request key: the hot store first (newest), then the segments.
    pub fn tx_by_rk(&self, rk: &Hash32) -> ApiResult<Option<(TxKey, TxRecord)>> {
        if let Some(v) = self.txn.get(Table::TailRk, &rk.0)? {
            let k = parse_txkey(&v).context("TailRk value")?;
            if self.hot(k.height()) {
                if let Some(r) = self.tx(k)? {
                    return Ok(Some((k, r)));
                }
            }
        }
        if let Some(t) = self.seg.by_rk(rk)? {
            let k = self.seg.txkey(t).context("segment TxNum without a key")?;
            if self.frozen(k.height()) {
                if let Some(r) = self.seg.tx(t)? {
                    return Ok(Some((k, r)));
                }
            }
        }
        Ok(None)
    }

    pub fn block(&self, chain: u8, height: u32) -> ApiResult<Option<BlockRecord>> {
        if self.frozen(height) {
            return Ok(self.seg.block(chain, height)?);
        }
        if !self.hot(height) {
            return Ok(None);
        }
        match self.txn.get(Table::Headers, &block_key(chain, height))? {
            Some(v) => Ok(Some(decode_block(&v)?)),
            None => Ok(None),
        }
    }

    /// Hash of block (chain, height) without decoding the frozen record's adjacents.
    pub fn block_hash(&self, chain: u8, height: u32) -> ApiResult<Option<Hash32>> {
        if self.frozen(height) {
            return Ok(self.seg.block_hash(chain, height)?);
        }
        Ok(self.block(chain, height)?.map(|b| b.hash))
    }

    /// Block by hash: (chain, height, record).
    pub fn block_by_hash(&self, h: &Hash32) -> ApiResult<Option<(u8, u32, BlockRecord)>> {
        if let Some(v) = self.txn.get(Table::HeaderByHash, &h.0)? {
            let (c, ht) = parse_block_key(&v).context("HeaderByHash value")?;
            if self.hot(ht) {
                if let Some(b) = self.block(c, ht)? {
                    return Ok(Some((c, ht, b)));
                }
            }
        }
        if let Some((c, ht)) = self.seg.by_block_hash(h)? {
            if self.frozen(ht) {
                if let Some(b) = self.seg.block(c, ht)? {
                    return Ok(Some((c, ht, b)));
                }
            }
        }
        Ok(None)
    }

    /// Txs of block (chain, height), coinbase first.
    pub fn block_txs(&self, chain: u8, height: u32) -> ApiResult<Vec<TxRecord>> {
        if self.frozen(height) {
            let Some(r) = self.seg.block_txnums(chain, height) else {
                return Ok(Vec::new());
            };
            let mut out = Vec::with_capacity(r.end.saturating_sub(r.start) as usize);
            for t in r {
                out.push(self.seg.tx(t)?.context("segment tx missing")?);
            }
            return Ok(out);
        }
        if !self.hot(height) {
            return Ok(Vec::new());
        }
        let lo = TxKey::new(height, chain, 0).to_be_bytes();
        let hi = match chain.checked_add(1) {
            Some(c) => TxKey::new(height, c, 0).to_be_bytes(),
            None => TxKey::new(height.saturating_add(1), 0, 0).to_be_bytes(),
        };
        let rows = self.txn.scan(Table::TailTxs, &lo, |k| k < &hi[..])?;
        rows.iter()
            .map(|(_, v)| Ok(decode_tx(v)?))
            .collect::<ApiResult<_>>()
    }

    /// Per chain: (chain, height, hash) of the stored tip (`Tail` checkpoint, else the
    /// `Headers` checkpoint a backfill leaves).
    pub fn chain_tips(&self) -> ApiResult<Vec<(u8, u32, Hash32)>> {
        let mut out = Vec::new();
        for c in 0..kdx_segment::SLOT_WIDTH as u8 {
            let cp = match kdx_hot::checkpoint(&self.txn, Stage::Tail, c)? {
                Some(x) => Some(x),
                None => kdx_hot::checkpoint(&self.txn, Stage::Headers, c)?,
            };
            if let Some((h, hash)) = cp {
                out.push((c, h, hash));
            }
        }
        Ok(out)
    }

    /// Highest stored height over all chains (None: empty store).
    pub fn max_indexed_height(&self) -> ApiResult<Option<u32>> {
        let tips = self.chain_tips()?.into_iter().map(|(_, h, _)| h).max();
        Ok(tips.or_else(|| self.seg_frontier.checked_sub(1)))
    }

    /// Highest height whose txs are committed: the tail checkpoints, else the segment
    /// frontier. During backfill the `Headers` checkpoint runs far above the data, so walks
    /// that start from `max_indexed_height` spend their budget on empty heights.
    pub fn max_data_height(&self) -> ApiResult<Option<u32>> {
        let mut tail: Option<u32> = None;
        for c in 0..kdx_segment::SLOT_WIDTH as u8 {
            if let Some((h, _)) = kdx_hot::checkpoint(&self.txn, Stage::Tail, c)? {
                tail = Some(tail.map_or(h, |t| t.max(h)));
            }
        }
        let seg = self.seg_frontier.checked_sub(1);
        Ok(match (tail, seg) {
            (Some(t), Some(s)) => Some(t.max(s)),
            (t, s) => t.or(s),
        })
    }

    /// Stored txs of the defpact `pact`, ascending by TxKey (hot and frozen): the exec that
    /// started it (`cont` false) and each `cont` step (`cont` true). Candidates come from the
    /// `pact` postings (an 8-byte entity); each record is checked to hold this exact pactId,
    /// as the cmd's `payload.cont.pactId` or the output's `continuation.pactId`. At most `max`
    /// txs, the newest ones; the flag is true when the walk stopped there.
    pub fn pact_txs(&self, pact: &Hash32, max: usize) -> ApiResult<(Vec<(TxKey, bool)>, bool)> {
        let (steps, capped) = self.pact_steps(pact, max)?;
        Ok((steps.into_iter().map(|s| (s.key, s.cont)).collect(), capped))
    }

    /// [`View::pact_txs`] with each step's stored success flag, read from the record the walk
    /// decodes anyway (a caller can skip failed steps without another read).
    pub fn pact_steps(&self, pact: &Hash32, max: usize) -> ApiResult<(Vec<PactStep>, bool)> {
        let mut out = Vec::new();
        let mut capped = false;
        for k in self.postings(Family::Pact, pact_entity(pact), PostingQuery::default())? {
            let k = k?;
            if let Some(r) = self.tx(k)? {
                let cont = cmd_pact_id(&r) == Some(*pact);
                if cont || record_pact_id(&r, &self.dict())? == Some(*pact) {
                    if out.len() == max {
                        capped = true;
                        break;
                    }
                    out.push(PactStep {
                        key: k,
                        cont,
                        ok: r.status_ok,
                    });
                }
            }
        }
        out.reverse();
        Ok((out, capped))
    }

    /// The steps of the defpact `pact` at `min_height` or above (the start tx's height),
    /// **oldest first**, read lazily: each item costs one posting and one record read, so a
    /// caller that stops at the first succeeded `cont` reads only up to it, however many
    /// failed retries follow. Same records and checks as [`View::pact_steps`].
    pub fn pact_steps_oldest<'v>(
        &'v self,
        pact: &Hash32,
        min_height: u32,
    ) -> ApiResult<impl Iterator<Item = ApiResult<PactStep>> + 'v> {
        let pact = *pact;
        let keys = self.postings_oldest(Family::Pact, pact_entity(&pact), min_height)?;
        Ok(keys.filter_map(move |k| {
            let step = || -> ApiResult<Option<PactStep>> {
                let k = k?;
                let Some(r) = self.tx(k)? else {
                    return Ok(None);
                };
                let cont = cmd_pact_id(&r) == Some(pact);
                if cont || record_pact_id(&r, &self.dict())? == Some(pact) {
                    return Ok(Some(PactStep {
                        key: k,
                        cont,
                        ok: r.status_ok,
                    }));
                }
                Ok(None)
            };
            step().transpose()
        }))
    }

    /// First height of the upper expansion window for code-search hits: every height above
    /// `rebuilt_through` (the last rebuild's census frontier − 1: docs are never updated, so
    /// `last_h` is exact only up to there; `None` = 0, expand from `first_h`), and the hot part.
    pub fn code_upper_from(&self, rebuilt_through: Option<u32>) -> u32 {
        rebuilt_through
            .map_or(0, |b| b.saturating_add(1))
            .min(self.hot_floor())
    }

    /// TxKeys of the exec txs whose code may be one of `hits` (code search),
    /// newest first, deduplicated, with the query's filters. Per hit, only the `code`
    /// postings in `first_h..=last_h` plus every height from [`View::code_upper_from`].
    ///
    /// The posting entity is an 8-byte prefix of the hash: the caller checks each record
    /// with [`code_hit`] on the record it decodes anyway (one decode per row).
    ///
    /// Each walk is started (its first key read) here, in `hits` order (highest reach
    /// first), until `prime_until`; the rest are dropped (a truncated answer rather than a 504
    /// when many hits walk long windows) and the returned height says from where up the walks
    /// started are still every walk that can list a key: the highest height a dropped walk
    /// could reach (`None`: none was dropped). The deadline is checked every 64 items after
    /// that.
    pub fn code_txs(
        &self,
        hits: &[CodeHit],
        rebuilt_through: Option<u32>,
        q: PostingQuery,
        prime_until: Instant,
    ) -> ApiResult<(KeyIter<'_>, Option<u32>)> {
        // Hits sharing an entity walk its postings once, at the first hit's place.
        let mut order: Vec<(u64, u32, u32)> = Vec::new();
        let mut at: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
        for h in hits {
            let e = kdx_decode::index::code_entity(&h.hash);
            match at.get(&e) {
                Some(&i) => {
                    order[i].1 = order[i].1.min(h.first_h);
                    order[i].2 = order[i].2.max(h.last_h);
                }
                None => {
                    at.insert(e, order.len());
                    order.push((e, h.first_h, h.last_h));
                }
            }
        }
        let upper_from = self.code_upper_from(rebuilt_through);
        let q_min = q.min_height.unwrap_or(0);
        let q_max = q.max_height.unwrap_or(u32::MAX);
        let mut its: Vec<Box<dyn Iterator<Item = ApiResult<TxKey>> + '_>> = Vec::new();
        let mut cut: Option<u32> = None;
        for (i, &(entity, first_h, last_h)) in order.iter().enumerate() {
            if Instant::now() >= prime_until {
                // The highest height a walk not started could list.
                cut = order[i..]
                    .iter()
                    .map(|&(_, f, l)| {
                        if q_max >= upper_from || f >= upper_from {
                            q_max
                        } else {
                            l.min(q_max)
                        }
                    })
                    .max();
                break;
            }
            let mut windows = Vec::with_capacity(2);
            if first_h >= upper_from {
                windows.push((first_h.max(q_min), q_max));
            } else {
                windows.push((upper_from.max(q_min), q_max));
                windows.push((first_h.max(q_min), last_h.min(upper_from - 1).min(q_max)));
            }
            let mut walks: Vec<Box<dyn Iterator<Item = ApiResult<TxKey>> + '_>> = Vec::new();
            for (lo, hi) in windows {
                if lo > hi {
                    continue;
                }
                let wq = PostingQuery {
                    min_height: Some(lo),
                    max_height: Some(hi),
                    ..q
                };
                walks.push(self.postings(Family::Code, entity, wq)?);
            }
            // Windows are disjoint and the first is the higher one: chained, still newest first.
            let mut walk = walks.into_iter().flatten().peekable();
            walk.peek();
            its.push(Box::new(walk));
        }
        Ok((Box::new(MergeDesc::new(its, self.deadline)), cut))
    }

    /// TxKeys of `(f, entity)`, newest first: the hot part, then the frozen part, with the
    /// query's filters. The deadline is checked every 64 items.
    pub fn postings(
        &self,
        f: Family,
        entity: u64,
        q: PostingQuery,
    ) -> ApiResult<Box<dyn Iterator<Item = ApiResult<TxKey>> + '_>> {
        // Exclusive upper key from `before` and `max_height`.
        let mut upper: Option<TxKey> = q.before;
        if let Some(mh) = q.max_height {
            if let Some(h1) = mh.checked_add(1) {
                let k = TxKey::new(h1, 0, 0);
                upper = Some(upper.map_or(k, |u| u.min(k)));
            }
        }
        let min_h = q.min_height.unwrap_or(0);
        let chain = q.chain;
        let keep = move |k: &TxKey| chain.is_none_or(|c| k.chain() == c);

        // Hot part: keys >= hot_floor.
        let floor = self.hot_floor();
        let hot: Box<dyn Iterator<Item = ApiResult<TxKey>> + '_> = if upper
            .is_some_and(|u| u.height() < floor)
        {
            Box::new(std::iter::empty())
        } else {
            let prefix = posting_key(f as u8, entity, TxKey::new(0, 0, 0));
            let up = upper
                .map(|u| posting_key(f as u8, entity, u).to_vec())
                .unwrap_or_default();
            let scan = self
                .txn
                .scan_rev_prefix(Table::TailPostings, &prefix[..9], &up)?;
            let read = scan
                .map(|r| -> ApiResult<TxKey> {
                    let (k, _) = r?;
                    Ok(parse_txkey(&k[9..]).context("posting key")?)
                })
                .take_while(move |r| r.as_ref().map_or(true, |k| k.height() >= floor.max(min_h)));
            Box::new(
                with_deadline(read, self.deadline).filter(move |r| r.as_ref().map_or(true, keep)),
            )
        };

        // Frozen part: TxNums below the bound, mapped to keys.
        let seg = &self.seg;
        let memo = &self.memo;
        let frozen: Box<dyn Iterator<Item = ApiResult<TxKey>> + '_> =
            if self.seg_frontier == 0 || self.seg_frontier <= min_h {
                Box::new(std::iter::empty())
            } else {
                let max_txnum = self.frozen_max_txnum(upper);
                match max_txnum {
                    None => Box::new(std::iter::empty()),
                    Some(m) => Box::new(
                        seg.postings_from_memo(f, entity, Some(m), Some(memo))
                            .map(move |r| -> ApiResult<TxKey> {
                                let t = r?;
                                Ok(seg.txkey(t).context("posting TxNum without a key")?)
                            })
                            .take_while(move |r| r.as_ref().map_or(true, |k| k.height() >= min_h)),
                    ),
                }
            };
        // The deadline counts keys read, not keys kept: a `keep` that drops most keys
        // must not walk past it.
        let frozen = with_deadline(frozen, self.deadline).filter(move |r| {
            r.as_ref()
                .map_or(true, |k| keep(k) && upper.is_none_or(|u| *k < u))
        });

        Ok(with_deadline(hot.chain(frozen), self.deadline))
    }

    /// The largest frozen TxNum below the exclusive key bound `upper` (None = the whole
    /// frozen part), for a newest-first walk of the frozen ranges.
    fn frozen_max_txnum(&self, upper: Option<TxKey>) -> Option<u64> {
        let seg = &self.seg;
        match upper {
            Some(u) if u.height() < self.seg_frontier => {
                // `txnum_of` reads only a key's (height, chain, position). A bound
                // between two tx keys (above the tx at its position, such as a page
                // cursor + 1) keeps that tx; a tx's own key stops below it.
                let at = TxKey::new(u.height(), u.chain(), u.pos());
                match seg.txnum_of(at) {
                    Some(t) if at == u => t.checked_sub(1),
                    Some(t) => Some(t),
                    // Not a stored key: bound by its height, the key filter below is
                    // exact.
                    None => seg.last_txnum_below_height(u.height().saturating_add(1)),
                }
            }
            _ => seg.last_txnum_below_height(self.seg_frontier),
        }
    }

    /// The **frozen** keys that `a`'s postings and at least one of `bs`'s hold, newest
    /// first, with `q`'s filters: the frozen part of [`View::postings`] of `a` intersected
    /// with the union of the frozen parts of `bs`'s, the same keys in the same order. Each
    /// range is intersected in bulk ([`Segments::and_any_chunk`]): the shorter side's
    /// entries are probed in the other list in place, so the cost is the shorter side's
    /// entries in the walked ranges, not a seek per alternation of the two lists. The
    /// clock is read every 4,096 probes (`AND_CHUNK`) (against the view's deadline, or `until`
    /// when sooner) and every key given. The hot part is the caller's (keys at
    /// [`View::hot_floor`] and above).
    pub fn frozen_and_any(
        &self,
        a: (Family, u64),
        bs: Vec<(Family, u64)>,
        q: PostingQuery,
        until: Option<Instant>,
    ) -> ApiResult<KeyIter<'_>> {
        let mut upper: Option<TxKey> = q.before;
        if let Some(mh) = q.max_height {
            if let Some(h1) = mh.checked_add(1) {
                let k = TxKey::new(h1, 0, 0);
                upper = Some(upper.map_or(k, |u| u.min(k)));
            }
        }
        let min_h = q.min_height.unwrap_or(0);
        let chain = q.chain;
        if self.seg_frontier == 0 || self.seg_frontier <= min_h {
            return Ok(Box::new(std::iter::empty()));
        }
        let Some(max_t) = self.frozen_max_txnum(upper) else {
            return Ok(Box::new(std::iter::empty()));
        };
        let seg = &self.seg;
        // TxNums grow with height: every TxNum below `min_t` is below `min_h`.
        let min_t = seg.last_txnum_below_height(min_h).map_or(0, |t| t + 1);
        let mut ri = seg.ranges.len();
        let windows = std::iter::from_fn(move || {
            while ri > 0 {
                ri -= 1;
                let info = &seg.ranges[ri].info;
                let end = info.first_txnum + info.tx_count;
                if info.first_txnum > max_t || info.tx_count == 0 {
                    continue;
                }
                if end <= min_t {
                    ri = 0;
                    return None;
                }
                let rel = |t: u64| u32::try_from(t - info.first_txnum).unwrap_or(u32::MAX);
                let hi = rel(max_t.min(end - 1));
                let lo = rel(min_t.max(info.first_txnum));
                return Some((ri, lo, hi));
            }
            None
        });
        let frozen = self
            .and_any_walk(a, bs, windows, true, until)
            .take_while(move |r| r.as_ref().map_or(true, |k| k.height() >= min_h));
        Ok(Box::new(with_deadline(frozen, self.deadline).filter(
            move |r| {
                r.as_ref().map_or(true, |k| {
                    chain.is_none_or(|c| k.chain() == c) && upper.is_none_or(|u| *k < u)
                })
            },
        )))
    }

    /// [`View::frozen_and_any`] **oldest first** from `from` (inclusive): the frozen part
    /// of [`View::postings_oldest_from`] of `a` intersected with the union of `bs`'s, the
    /// same keys in the same order.
    pub fn frozen_and_any_oldest_from(
        &self,
        a: (Family, u64),
        bs: Vec<(Family, u64)>,
        from: TxKey,
        until: Option<Instant>,
    ) -> ApiResult<KeyIter<'_>> {
        let min_height = from.height();
        if self.seg_frontier == 0 || self.seg_frontier <= min_height {
            return Ok(Box::new(std::iter::empty()));
        }
        let frontier = self.seg_frontier;
        let seg = &self.seg;
        let first = seg
            .txnum_of(TxKey::new(from.height(), from.chain(), from.pos()))
            .or_else(|| seg.last_txnum_below_height(min_height).map(|t| t + 1))
            .unwrap_or(0);
        let mut ri = 0usize;
        let windows = std::iter::from_fn(move || {
            while ri < seg.ranges.len() {
                let i = ri;
                ri += 1;
                let info = &seg.ranges[i].info;
                let end = info.first_txnum + info.tx_count;
                if end <= first || info.tx_count == 0 {
                    continue;
                }
                let rel = |t: u64| u32::try_from(t - info.first_txnum).unwrap_or(u32::MAX);
                return Some((i, rel(first.max(info.first_txnum)), rel(end - 1)));
            }
            None
        });
        let frozen = self
            .and_any_walk(a, bs, windows, false, until)
            .take_while(move |r| r.as_ref().map_or(true, |k| k.height() < frontier));
        Ok(Box::new(
            with_deadline(frozen, self.deadline)
                .filter(move |r| r.as_ref().map_or(true, |k| *k >= from)),
        ))
    }

    /// The keys of [`Segments::and_any_chunk`] over `windows` (`(range, lo, hi)` in walk
    /// order), lazily: a window is intersected 4,096 probes (`AND_CHUNK`) at a time, and the
    /// clock (the view's deadline, or `until` when sooner) is read before each chunk, so a window with no match cannot run past the
    /// deadline inside one `next()`. The first error ends it.
    fn and_any_walk<'v>(
        &'v self,
        a: (Family, u64),
        bs: Vec<(Family, u64)>,
        mut windows: impl Iterator<Item = (usize, u32, u32)> + 'v,
        desc: bool,
        until: Option<Instant>,
    ) -> impl Iterator<Item = ApiResult<TxKey>> + 'v {
        let seg = &self.seg;
        let memo = &self.memo;
        let deadline = until.map_or(self.deadline, |u| u.min(self.deadline));
        let mut win: Option<(usize, u32, u32)> = None;
        let mut buf = std::collections::VecDeque::new();
        let mut done = false;
        std::iter::from_fn(move || -> Option<ApiResult<TxKey>> {
            loop {
                if let Some(t) = buf.pop_front() {
                    return Some(match seg.txkey(t) {
                        Some(k) => Ok(k),
                        None => {
                            done = true;
                            buf.clear();
                            Err(anyhow::anyhow!("posting TxNum without a key").into())
                        }
                    });
                }
                if done {
                    return None;
                }
                let Some((r, lo, hi)) = win.take().or_else(|| windows.next()) else {
                    done = true;
                    return None;
                };
                if Instant::now() >= deadline {
                    done = true;
                    return Some(Err(ApiError::Deadline));
                }
                let mut out = Vec::new();
                match seg.and_any_chunk(r, a, &bs, (lo, hi), desc, and_chunk(), memo, &mut out) {
                    Ok((_steps, resume)) => {
                        #[cfg(feature = "test-hooks")]
                        test_hooks::AND_PROBES.fetch_add(_steps as u64, Ordering::Relaxed);
                        win = resume.map(|x| if desc { (r, lo, x) } else { (r, x, hi) });
                    }
                    Err(e) => {
                        done = true;
                        return Some(Err(e.into()));
                    }
                }
                buf.extend(out);
            }
        })
    }

    /// The entities of `f` in `[lo, hi]` with a posting in this view, ascending, or `None`
    /// when there are more than `max`: the frozen ranges' entity directories, and in the hot
    /// table one seek per entity. No posting list is read.
    pub fn entities_in(
        &self,
        f: Family,
        lo: u64,
        hi: u64,
        max: usize,
    ) -> ApiResult<Option<Vec<u64>>> {
        let Some(mut out) = self.seg.entities_in(f, lo, hi, max) else {
            return Ok(None);
        };
        let mut next = Some(lo);
        while let Some(e) = next.filter(|e| *e <= hi) {
            self.check_deadline()?;
            let from = posting_key(f as u8, e, TxKey::new(0, 0, 0));
            let rows = self
                .txn
                .scan_limit(Table::TailPostings, &from, 1, |k| k[0] == f as u8)?;
            let Some((k, _)) = rows.first() else {
                break;
            };
            let found = u64::from_be_bytes(
                k.get(1..9)
                    .and_then(|b| b.try_into().ok())
                    .context("posting key")?,
            );
            if found > hi {
                break;
            }
            out.insert(found);
            if out.len() > max {
                return Ok(None);
            }
            next = found.checked_add(1);
        }
        Ok(Some(out.into_iter().collect()))
    }

    /// The `(f, entity)` postings at `min_height` or above, **oldest first** (frozen, then
    /// hot), read lazily: the frozen ranges one list at a time, the hot part in chunks of
    /// [`HOT_CHUNK`] keys. Same keys as [`View::postings`] with that `min_height`, reversed;
    /// the deadline is checked the same way.
    pub fn postings_oldest(
        &self,
        f: Family,
        entity: u64,
        min_height: u32,
    ) -> ApiResult<KeyIter<'_>> {
        self.postings_oldest_from(f, entity, TxKey::new(min_height, 0, 0))
    }

    /// The posting seek, descending: the `(f, entity)` postings of `q` at or below `at`,
    /// newest first. [`View::postings`] with `before` lowered to just above `at` (an
    /// existing `before` below it is kept), so both halves start at the seek point: the hot
    /// table with one B-tree seek, the frozen ranges with a TxNum lookup and a per-list
    /// seek (a Roaring list enters its container, through the request's list memo). No key
    /// above `at` is read.
    pub fn postings_at_or_below(
        &self,
        f: Family,
        entity: u64,
        q: PostingQuery,
        at: TxKey,
    ) -> ApiResult<KeyIter<'_>> {
        let bound = TxKey(at.0.saturating_add(1));
        let q = PostingQuery {
            before: Some(q.before.map_or(bound, |b| b.min(bound))),
            ..q
        };
        self.postings(f, entity, q)
    }

    /// The posting seek, ascending: the `(f, entity)` postings at or above `from`, **oldest
    /// first**, read as [`View::postings_oldest`] reads them. The frozen part starts at the
    /// TxNum of `from` (its tx when stored, else the first TxNum of its height), the hot
    /// part at `from`'s posting key; no key below `from` is kept, and only the keys of
    /// `from`'s own height below it can be read.
    pub fn postings_oldest_from(
        &self,
        f: Family,
        entity: u64,
        from: TxKey,
    ) -> ApiResult<KeyIter<'_>> {
        let min_height = from.height();
        let floor = self.hot_floor();
        let seg = &self.seg;
        let frozen: KeyIter<'_> = if self.seg_frontier == 0 || self.seg_frontier <= min_height {
            Box::new(std::iter::empty())
        } else {
            let frontier = self.seg_frontier;
            // `txnum_of` reads only a key's (height, chain, position): a key inside a stored
            // tx starts at that tx, and the filter below drops it when it is below `from`.
            let first = seg
                .txnum_of(TxKey::new(from.height(), from.chain(), from.pos()))
                .or_else(|| seg.last_txnum_below_height(min_height).map(|t| t + 1))
                .unwrap_or(0);
            Box::new(
                seg.postings_oldest_from_txnum_memo(f, entity, first, Some(&self.memo))
                    .map(move |r| -> ApiResult<TxKey> {
                        let t = r?;
                        Ok(seg.txkey(t).context("posting TxNum without a key")?)
                    })
                    .take_while(move |r| r.as_ref().map_or(true, |k| k.height() < frontier)),
            )
        };
        // The deadline is checked on every key read, before any filter: the segment
        // walk seeks to `from`, and this filter only guards that seek.
        let frozen = with_deadline(frozen, self.deadline)
            .filter(move |r| r.as_ref().map_or(true, |k| *k >= from));

        // Hot part: keys at `max(from, hot_floor)` and above, ascending.
        let p9 = posting_key(f as u8, entity, TxKey::new(0, 0, 0))[..9].to_vec();
        let mut from = posting_key(f as u8, entity, from.max(TxKey::new(floor, 0, 0))).to_vec();
        let mut buf = std::collections::VecDeque::new();
        let mut done = false;
        let hot = std::iter::from_fn(move || -> Option<ApiResult<TxKey>> {
            loop {
                if let Some(k) = buf.pop_front() {
                    return Some(Ok(k));
                }
                if done {
                    return None;
                }
                let rows = match self
                    .txn
                    .scan_limit(Table::TailPostings, &from, HOT_CHUNK, |k| {
                        k.starts_with(&p9)
                    }) {
                    Ok(r) => r,
                    Err(e) => {
                        done = true;
                        return Some(Err(e.into()));
                    }
                };
                done = rows.len() < HOT_CHUNK;
                if let Some((last, _)) = rows.last() {
                    // The smallest key above `last`.
                    from.clone_from(last);
                    from.push(0);
                }
                for (k, _) in rows {
                    match parse_txkey(&k[9..]).context("posting key") {
                        Ok(t) => buf.push_back(t),
                        Err(e) => {
                            done = true;
                            buf.clear();
                            return Some(Err(e.into()));
                        }
                    }
                }
            }
        });
        Ok(with_deadline(frozen.chain(hot), self.deadline))
    }
}

/// Hot posting keys [`View::postings_oldest`] reads per cursor scan.
const HOT_CHUNK: usize = 256;

/// Values of the shorter list [`View::frozen_and_any`] probes between two looks at the
/// clock. Tests lower it (`test_hooks::set_and_chunk`) so that short lists cross chunks.
const AND_CHUNK: usize = 4096;

/// The chunk of [`View::frozen_and_any`]: [`AND_CHUNK`], or the `test-hooks` setting.
fn and_chunk() -> usize {
    #[cfg(feature = "test-hooks")]
    {
        test_hooks::AND_CHUNK.load(Ordering::Relaxed)
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        AND_CHUNK
    }
}

/// Test seams of the `test-hooks` feature (enabled only by tests, through kdx-graphql's
/// `test-hooks`; never in a release build): the chunk of the bulk intersection, a count
/// of its probes and a count of the tx rows decompressed. All three are process-wide: a test
/// using them holds its own lock.
#[cfg(feature = "test-hooks")]
pub mod test_hooks {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    pub(super) static AND_CHUNK: AtomicUsize = AtomicUsize::new(super::AND_CHUNK);
    pub(super) static AND_PROBES: AtomicU64 = AtomicU64::new(0);
    pub(super) static TX_ROWS: AtomicU64 = AtomicU64::new(0);

    /// Compressed tx rows the view's frozen tx reads have decompressed so far in this
    /// process: one per [`super::View::tx`], one per row of a [`super::View::txs_ahead`].
    pub fn tx_rows() -> u64 {
        TX_ROWS.load(Ordering::Relaxed)
    }

    /// Sets the values [`super::View::frozen_and_any`] probes between two looks at the
    /// clock (at least 1; the default is 4,096).
    pub fn set_and_chunk(n: usize) {
        AND_CHUNK.store(n.max(1), Ordering::Relaxed);
    }

    /// The default chunk.
    pub fn reset_and_chunk() {
        set_and_chunk(super::AND_CHUNK);
    }

    /// Values the bulk intersections have probed so far in this process (the driving
    /// side's entries read).
    pub fn and_probes() -> u64 {
        AND_PROBES.load(Ordering::Relaxed)
    }
}

/// `it` with the request deadline checked every [`CHECK_EVERY`] items; the first error (a
/// passed deadline or the walk's own) ends it.
fn with_deadline<'v>(
    it: impl Iterator<Item = ApiResult<TxKey>> + 'v,
    deadline: Instant,
) -> KeyIter<'v> {
    let mut n = 0u32;
    let mut failed = false;
    Box::new(it.map_while(move |r| {
        if failed {
            return None;
        }
        n += 1;
        if n.is_multiple_of(CHECK_EVERY) && Instant::now() >= deadline {
            failed = true;
            return Some(Err(ApiError::Deadline));
        }
        if r.is_err() {
            failed = true;
        }
        Some(r)
    }))
}

/// A boxed newest-first TxKey stream.
pub type KeyIter<'v> = Box<dyn Iterator<Item = ApiResult<TxKey>> + 'v>;

/// The record's exec code hashes to one of `hashes` (code search: posting entities are
/// 8-byte prefixes).
pub fn code_hit(r: &TxRecord, hashes: &std::collections::HashSet<[u8; 16]>) -> bool {
    kdx_search::exec_code(r).is_some_and(|c| hashes.contains(&kdx_types::blake2b_128(c.as_bytes())))
}

/// A verified code-search body: its CodeHash and the heights its txs are known to lie in
/// (`first_h`/`last_h` of the search doc).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeHit {
    pub hash: [u8; 16],
    pub first_h: u32,
    pub last_h: u32,
}

/// Newest-first merge of newest-first TxKey streams, duplicates dropped (a binary heap, so
/// thousands of streams stay cheap). The first error ends it; the deadline is checked every
/// 64 items.
pub struct MergeDesc<'v> {
    its: Vec<Box<dyn Iterator<Item = ApiResult<TxKey>> + 'v>>,
    heap: std::collections::BinaryHeap<(TxKey, usize)>,
    started: bool,
    last: Option<TxKey>,
    deadline: Instant,
    n: u32,
    done: bool,
}

impl<'v> MergeDesc<'v> {
    pub fn new(
        its: Vec<Box<dyn Iterator<Item = ApiResult<TxKey>> + 'v>>,
        deadline: Instant,
    ) -> Self {
        MergeDesc {
            heap: std::collections::BinaryHeap::with_capacity(its.len()),
            its,
            started: false,
            last: None,
            deadline,
            n: 0,
            done: false,
        }
    }

    /// Pull the next key of stream `i` into the heap.
    fn refill(&mut self, i: usize) -> ApiResult<()> {
        match self.its[i].next() {
            Some(Ok(k)) => {
                self.heap.push((k, i));
                Ok(())
            }
            Some(Err(e)) => Err(e),
            None => Ok(()),
        }
    }
}

impl Iterator for MergeDesc<'_> {
    type Item = ApiResult<TxKey>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if !self.started {
            self.started = true;
            for i in 0..self.its.len() {
                if i % 64 == 63 && Instant::now() >= self.deadline {
                    self.done = true;
                    return Some(Err(ApiError::Deadline));
                }
                if let Err(e) = self.refill(i) {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
        loop {
            self.n += 1;
            if self.n.is_multiple_of(CHECK_EVERY) && Instant::now() >= self.deadline {
                self.done = true;
                return Some(Err(ApiError::Deadline));
            }
            let (k, i) = self.heap.pop()?;
            if let Err(e) = self.refill(i) {
                self.done = true;
                return Some(Err(e));
            }
            if self.last == Some(k) {
                continue;
            }
            self.last = Some(k);
            return Some(Ok(k));
        }
    }
}

/// `payload.cont.pactId` of a user tx's cmd.
fn cmd_pact_id(r: &TxRecord) -> Option<Hash32> {
    if r.cmd_unparsed {
        return None;
    }
    let cmd = kdx_decode::json::parse_untrusted(r.cmd.as_deref()?).ok()?;
    cmd.pointer("/payload/cont/pactId")
        .and_then(serde_json::Value::as_str)
        .and_then(|s| Hash32::from_b64url(s).ok())
}

/// `continuation.pactId` of a tx's output.
fn record_pact_id(r: &TxRecord, dict: &dyn kdx_types::Dict) -> ApiResult<Option<Hash32>> {
    if r.raw_output.is_none() && r.continuation.is_none() {
        return Ok(None);
    }
    let out = kdx_decode::render_output(r, dict).map_err(|e| ApiError::Internal(e.into()))?;
    Ok(out
        .pointer("/continuation/pactId")
        .and_then(serde_json::Value::as_str)
        .and_then(|s| Hash32::from_b64url(s).ok()))
}

#[cfg(test)]
mod data_height_tests {
    use std::time::{Duration, Instant};

    use kdx_hot::Stage;
    use kdx_types::Hash32;

    /// A Headers checkpoint far above the data does not move the data tip.
    #[test]
    fn headers_checkpoint_is_not_data() {
        let (_d, store) = crate::testutil::store();
        let mut w = store.hot_for_tests().rw().unwrap();
        kdx_hot::set_checkpoint(&mut w, Stage::Headers, 0, 5_000, Hash32([1; 32])).unwrap();
        w.commit().unwrap();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        assert_eq!(view.max_indexed_height().unwrap(), Some(5_000));
        assert_eq!(view.max_data_height().unwrap(), None);
        drop(view);
        let mut w = store.hot_for_tests().rw().unwrap();
        kdx_hot::set_checkpoint(&mut w, Stage::Tail, 1, 4_000, Hash32([2; 32])).unwrap();
        w.commit().unwrap();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        assert_eq!(view.max_data_height().unwrap(), Some(4_000));
    }
}

#[cfg(test)]
mod genesis_rk_tests {
    use std::time::{Duration, Instant};

    use kdx_decode::{IndexedBlock, TxIndex};
    use kdx_hot::HotDict;
    use kdx_types::record::{BlockRecord, TxRecord};
    use kdx_types::{Hash32, TxKey};

    fn block(chain: u8, height: u32, rks: &[u8]) -> IndexedBlock {
        let txs: Vec<TxRecord> = rks
            .iter()
            .enumerate()
            .map(|(i, &x)| TxRecord {
                key: TxKey::new(height, chain, i as u16 + 1),
                request_key: Some(Hash32([x; 32])),
                ..TxRecord::default()
            })
            .collect();
        let idx = txs
            .iter()
            .map(|r| TxIndex {
                key: r.key,
                postings: Vec::new(),
                pact_id: None,
                code_hash: None,
                d3: Default::default(),
                holders: Vec::new(),
            })
            .collect();
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32([100 + chain; 32]),
                chain,
                height: u64::from(height),
                ..BlockRecord::default()
            },
            txs,
            idx,
            cmd_reencoded: 0,
            unindexed_accounts: 0,
        }
    }

    /// A genesis request key stored on several chains yields every location; the
    /// request-key index alone holds one.
    #[test]
    fn genesis_request_key_on_several_chains() {
        let (_d, store) = crate::testutil::store();
        let hot = store.hot_for_tests();
        let mut w = hot.rw().unwrap();
        w.set_meta(kdx_hot::env::meta::NETWORK, b"testnet").unwrap();
        w.set_meta(kdx_hot::env::meta::CHAIN_GRAPH, b"[[0,[0,1]],[5,[0,1,2]]]")
            .unwrap();
        let mut dict = HotDict::load(&w).unwrap();
        // Key 1 in every genesis block (chains 0 and 1 at 0, chain 2 at 5); key 2 only on
        // chain 1; key 3 in a later, non-genesis block.
        for b in [
            block(0, 0, &[1]),
            block(1, 0, &[2, 1]),
            block(2, 5, &[1]),
            block(0, 6, &[3]),
        ] {
            kdx_hot::tail::apply(&mut w, &b, &mut dict).unwrap();
        }
        w.commit().unwrap();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        // The index keeps one location for key 1 (the first block stored).
        let (k, _) = view.tx_by_rk(&Hash32([1; 32])).unwrap().unwrap();
        assert_eq!(k, TxKey::new(0, 0, 1));
        let keys = |x: u8| -> Vec<TxKey> {
            view.txs_by_rk(&Hash32([x; 32]))
                .unwrap()
                .into_iter()
                .map(|(k, r)| {
                    assert_eq!(r.key, k);
                    k
                })
                .collect()
        };
        assert_eq!(
            keys(1),
            vec![
                TxKey::new(0, 0, 1),
                TxKey::new(0, 1, 2),
                TxKey::new(5, 2, 1)
            ]
        );
        assert_eq!(keys(2), vec![TxKey::new(0, 1, 1)]);
        assert_eq!(keys(3), vec![TxKey::new(6, 0, 1)]);
        assert!(keys(4).is_empty());
        // Cached after the first complete scan.
        assert!(view.genesis.shared_rks.get().is_some());
    }

    /// While the genesis blocks are incomplete, a lookup of a non-genesis tx does not
    /// scan them, and a genesis lookup's scan honours the deadline.
    #[test]
    fn incomplete_genesis_is_scanned_only_for_genesis_txs() {
        let (_d, store) = crate::testutil::store();
        let hot = store.hot_for_tests();
        let mut w = hot.rw().unwrap();
        w.set_meta(kdx_hot::env::meta::NETWORK, b"testnet").unwrap();
        w.set_meta(kdx_hot::env::meta::CHAIN_GRAPH, b"[[0,[0,1]],[5,[0,1,2]]]")
            .unwrap();
        let mut dict = HotDict::load(&w).unwrap();
        // Chain 2's genesis block (height 5) is not stored yet.
        for b in [block(0, 0, &[1]), block(1, 0, &[2, 1]), block(0, 6, &[3])] {
            kdx_hot::tail::apply(&mut w, &b, &mut dict).unwrap();
        }
        w.commit().unwrap();
        let late = store.view(Instant::now() - Duration::from_secs(1)).unwrap();
        let got = late.txs_by_rk(&Hash32([3; 32])).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, TxKey::new(6, 0, 1));
        assert!(late.txs_by_rk(&Hash32([4; 32])).unwrap().is_empty());
        assert!(matches!(
            late.txs_by_rk(&Hash32([1; 32])),
            Err(crate::ApiError::Deadline)
        ));
        assert!(late.genesis.shared_rks.get().is_none());
    }
}

#[cfg(test)]
mod code_search_tests {
    use std::time::{Duration, Instant};

    use kdx_decode::{Family, IndexedBlock, TxIndex};
    use kdx_hot::HotDict;
    use kdx_types::record::{BlockRecord, TxRecord};
    use kdx_types::{blake2b_128, Hash32, TxKey};

    use super::{code_hit, CodeHit, PostingQuery};

    fn block(height: u32, code: &str) -> IndexedBlock {
        let r = TxRecord {
            key: TxKey::new(height, 0, 1),
            request_key: Some(Hash32([height as u8; 32])),
            cmd: Some(
                serde_json::to_vec(&serde_json::json!({"payload": {"exec": {"code": code}}}))
                    .unwrap(),
            ),
            ..TxRecord::default()
        };
        let h = blake2b_128(code.as_bytes());
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32([height as u8; 32]),
                chain: 0,
                height: u64::from(height),
                ..BlockRecord::default()
            },
            idx: vec![TxIndex {
                key: r.key,
                postings: vec![(Family::Code, kdx_decode::index::code_entity(&h))],
                pact_id: None,
                code_hash: Some(h),
                d3: Default::default(),
                holders: Vec::new(),
            }],
            txs: vec![r],
            cmd_reencoded: 0,
            unindexed_accounts: 0,
        }
    }

    fn hit(code: &str, first_h: u32, last_h: u32) -> CodeHit {
        CodeHit {
            hash: blake2b_128(code.as_bytes()),
            first_h,
            last_h,
        }
    }

    /// Walks start in hit order until their budget, the rest are dropped
    /// (a truncated answer, not a deadline error); keys come newest first and are verified
    /// on the record the route decodes.
    #[test]
    fn code_walks_start_within_their_budget() {
        let (_d, store) = crate::testutil::store();
        let hot = store.hot_for_tests();
        let mut w = hot.rw().unwrap();
        let mut dict = HotDict::load(&w).unwrap();
        let (a, b) = ("(free.a.call 1)", "(free.b.call 2)");
        for h in 10..=20u32 {
            let code = if h % 2 == 0 { a } else { b };
            kdx_hot::tail::apply(&mut w, &block(h, code), &mut dict).unwrap();
        }
        w.commit().unwrap();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        let hits = [hit(a, 10, 20), hit(b, 11, 19)];
        let q = PostingQuery {
            min_height: None,
            max_height: None,
            chain: None,
            before: None,
        };
        let far = Instant::now() + Duration::from_secs(30);
        let (keys, cut) = view.code_txs(&hits, Some(5), q, far).unwrap();
        let hs: Vec<u32> = keys.map(|k| k.unwrap().height()).collect();
        assert!(cut.is_none());
        assert_eq!(hs, (10..=20).rev().collect::<Vec<_>>());
        // A spent budget starts no walk: an empty, truncated answer.
        let past = Instant::now() - Duration::from_millis(1);
        let (keys, cut) = view.code_txs(&hits, Some(5), q, past).unwrap();
        assert_eq!(cut, Some(u32::MAX));
        assert_eq!(keys.count(), 0);
        // ±2 heights near the tip.
        let near = PostingQuery {
            min_height: Some(18),
            max_height: Some(20),
            ..q
        };
        let (keys, _) = view.code_txs(&hits, Some(5), near, far).unwrap();
        let hs: Vec<u32> = keys.map(|k| k.unwrap().height()).collect();
        assert_eq!(hs, vec![20, 19, 18]);
        // Rows are verified on the decoded record.
        let only_a: std::collections::HashSet<[u8; 16]> = [hits[0].hash].into();
        let r20 = view.tx(TxKey::new(20, 0, 1)).unwrap().unwrap();
        let r19 = view.tx(TxKey::new(19, 0, 1)).unwrap().unwrap();
        assert!(code_hit(&r20, &only_a) && !code_hit(&r19, &only_a));
    }
}

#[cfg(test)]
mod pact_steps_tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use kdx_decode::index::pact_entity;
    use kdx_decode::{Family, IndexedBlock, TxIndex};
    use kdx_hot::HotDict;
    use kdx_segment::{Manifest, RangeKind, RangeWriter, WriteOpts};
    use kdx_types::record::{BlockRecord, TxRecord};
    use kdx_types::{Hash32, TxKey};

    use super::{PactStep, Store};

    const PACT: Hash32 = Hash32([77; 32]);
    /// Heights below this are frozen (in segments), the rest hot.
    const FRONTIER: u32 = 10;

    /// Block (chain 0, `height`): its coinbase (position 0, as every block has one; a
    /// segment numbers txs by their place in the block), then one `cont` step of `PACT` per
    /// flag, in that order.
    fn block(height: u32, oks: &[bool]) -> IndexedBlock {
        let cmd = serde_json::json!({"payload": {"cont": {"pactId": PACT.to_b64url(), "step": 1}}});
        let coinbase = TxRecord {
            key: TxKey::new(height, 0, 0),
            status_ok: true,
            ..TxRecord::default()
        };
        let txs: Vec<TxRecord> = std::iter::once(coinbase)
            .chain(oks.iter().enumerate().map(|(i, &ok)| TxRecord {
                key: TxKey::new(height, 0, i as u16 + 1),
                request_key: Some(Hash32({
                    let mut rk = [height as u8; 32];
                    rk[1..3].copy_from_slice(&(i as u16).to_be_bytes());
                    rk
                })),
                cmd: Some(serde_json::to_vec(&cmd).unwrap()),
                status_ok: ok,
                ..TxRecord::default()
            }))
            .collect();
        let idx = txs
            .iter()
            .map(|r| TxIndex {
                key: r.key,
                postings: if r.key.is_coinbase() {
                    Vec::new()
                } else {
                    vec![(Family::Pact, pact_entity(&PACT))]
                },
                pact_id: None,
                code_hash: None,
                d3: Default::default(),
                holders: Vec::new(),
            })
            .collect();
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32([height as u8; 32]),
                chain: 0,
                height: u64::from(height),
                ..BlockRecord::default()
            },
            txs,
            idx,
            cmd_reencoded: 0,
            unindexed_accounts: 0,
        }
    }

    /// Block 5 frozen (in one step range below `FRONTIER`, as the freezer writes it) and block
    /// 12 hot: the steps of `PACT` at positions 1 and 2 of each.
    fn frozen_and_hot() -> (tempfile::TempDir, Arc<Store>) {
        frozen_with(&[true, false])
    }

    /// `frozen_and_hot` with one frozen `PACT` step per flag at height 5.
    fn frozen_with(oks: &[bool]) -> (tempfile::TempDir, Arc<Store>) {
        let d = tempfile::tempdir().unwrap();
        let g = kdx_hot::Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
        // Frozen: heights [0, FRONTIER) in one step range, as the freezer writes it.
        let segdir = d.path().join("segments");
        let mut w = RangeWriter::create(
            &segdir,
            &d.path().join("etl"),
            "mainnet01",
            RangeKind::Step,
            0,
            FRONTIER,
            0,
            WriteOpts::new(1, 0),
        )
        .unwrap();
        w.push(&block(5, oks)).unwrap();
        let entry = w.finish().unwrap();
        let mut m = Manifest::new("mainnet01");
        m.push(entry.clone()).unwrap();
        m.commit(&segdir).unwrap();
        // Hot: above the frontier.
        let mut t = hot.rw().unwrap();
        t.set_frozen_frontier(FRONTIER).unwrap();
        t.set_next_txnum(entry.end_txnum()).unwrap();
        let mut dict = HotDict::load(&t).unwrap();
        kdx_hot::tail::apply(&mut t, &block(12, &[false, true]), &mut dict).unwrap();
        t.commit().unwrap();

        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        (d, store)
    }

    /// The posting walks count the request deadline on every key read, before a
    /// filter drops it: a chain filter that keeps nothing ends in a deadline error, not in a
    /// silent walk of the whole list past the deadline. The oldest-first walk seeks to its
    /// minimum height and lists the same keys as the newest-first one, reversed.
    #[test]
    fn posting_walks_check_the_deadline_before_filters() {
        use super::PostingQuery;
        let (_d, store) = frozen_with(&[true; 300]);
        let ent = pact_entity(&PACT);
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        let newest: Vec<TxKey> = view
            .postings(Family::Pact, ent, PostingQuery::default())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(newest.len(), 302);
        let mut oldest: Vec<TxKey> = view
            .postings_oldest(Family::Pact, ent, 0)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        oldest.reverse();
        assert_eq!(oldest, newest);
        let above: Vec<TxKey> = view
            .postings_oldest(Family::Pact, ent, 6)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(above, vec![TxKey::new(12, 0, 1), TxKey::new(12, 0, 2)]);

        let view = store
            .view(Instant::now() + Duration::from_millis(30))
            .unwrap();
        std::thread::sleep(Duration::from_millis(40));
        let q = PostingQuery {
            chain: Some(1),
            ..PostingQuery::default()
        };
        let got: Vec<_> = view.postings(Family::Pact, ent, q).unwrap().collect();
        assert!(
            matches!(got.last(), Some(Err(crate::ApiError::Deadline))),
            "a filter that keeps nothing still hits the deadline: {got:?}"
        );
    }

    /// `pact_steps` carries each step's stored success flag, from a frozen
    /// record (segments) and from a hot one, so `crossChainTransfer` can skip failed steps
    /// before any decode.
    #[test]
    fn pact_steps_carry_the_ok_flag_hot_and_frozen() {
        let (_d, store) = frozen_and_hot();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        assert!(view.frozen(5) && !view.frozen(12));
        let step = |h: u32, pos: u16, ok: bool| PactStep {
            key: TxKey::new(h, 0, pos),
            cont: true,
            ok,
        };
        let (steps, capped) = view.pact_steps(&PACT, 16).unwrap();
        assert!(!capped);
        assert_eq!(
            steps,
            vec![
                step(5, 1, true),
                step(5, 2, false),
                step(12, 1, false),
                step(12, 2, true),
            ]
        );
        // `pact_txs` maps the same walk (native and compat unchanged).
        let (keys, _) = view.pact_txs(&PACT, 16).unwrap();
        assert_eq!(
            keys,
            steps.iter().map(|s| (s.key, s.cont)).collect::<Vec<_>>()
        );
        // The newest `max` only, and the flag.
        let (steps, capped) = view.pact_steps(&PACT, 3).unwrap();
        assert!(capped);
        assert_eq!(steps[0], step(5, 2, false));
    }

    /// `pact_steps_oldest` walks the same steps oldest first, frozen then hot,
    /// lazily, from `min_height` on.
    #[test]
    fn pact_steps_oldest_walks_oldest_first_from_a_height() {
        let (_d, store) = frozen_and_hot();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        let step = |h: u32, pos: u16, ok: bool| PactStep {
            key: TxKey::new(h, 0, pos),
            cont: true,
            ok,
        };
        let all: Vec<PactStep> = view
            .pact_steps_oldest(&PACT, 0)
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            all,
            vec![
                step(5, 1, true),
                step(5, 2, false),
                step(12, 1, false),
                step(12, 2, true),
            ]
        );
        // The same steps as the newest-first walk.
        assert_eq!(all, view.pact_steps(&PACT, 16).unwrap().0);
        let from = |h: u32| -> Vec<TxKey> {
            view.pact_steps_oldest(&PACT, h)
                .unwrap()
                .map(|s| s.unwrap().key)
                .collect()
        };
        assert_eq!(from(5).len(), 4);
        assert_eq!(from(6), vec![TxKey::new(12, 0, 1), TxKey::new(12, 0, 2)]);
        assert_eq!(from(12).len(), 2);
        assert!(from(13).is_empty());
        // Lazy: taking the first step reads no further.
        let first = view.pact_steps_oldest(&PACT, 0).unwrap().next();
        assert_eq!(first.unwrap().unwrap(), step(5, 1, true));
        assert!(view
            .pact_steps_oldest(&Hash32([78; 32]), 0)
            .unwrap()
            .next()
            .is_none());
    }

    /// The hot part is read in chunks: more steps than one chunk, in one block and across
    /// blocks, come back complete and in order.
    #[test]
    fn pact_steps_oldest_reads_the_hot_part_across_chunks() {
        let d = tempfile::tempdir().unwrap();
        let g = kdx_hot::Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
        let mut t = hot.rw().unwrap();
        let mut dict = HotDict::load(&t).unwrap();
        let mut oks = vec![false; 600];
        oks[299] = true;
        kdx_hot::tail::apply(&mut t, &block(20, &oks), &mut dict).unwrap();
        kdx_hot::tail::apply(&mut t, &block(21, &[false; 5]), &mut dict).unwrap();
        t.commit().unwrap();
        let store = Arc::new(Store::open(hot, d.path()).unwrap());
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        let keys: Vec<TxKey> = view
            .pact_steps_oldest(&PACT, 0)
            .unwrap()
            .map(|s| s.unwrap().key)
            .collect();
        let want: Vec<TxKey> = (1..=600u16)
            .map(|p| TxKey::new(20, 0, p))
            .chain((1..=5u16).map(|p| TxKey::new(21, 0, p)))
            .collect();
        assert_eq!(keys, want);
        let first_ok = view
            .pact_steps_oldest(&PACT, 0)
            .unwrap()
            .map(Result::unwrap)
            .find(|s| s.ok);
        assert_eq!(first_ok.map(|s| s.key), Some(TxKey::new(20, 0, 300)));
    }

    /// `before` keeps only keys strictly below it, frozen and hot alike, also when
    /// it is not a tx key (a page cursor + 1 keeps the cursor's tx, which may have rows left).
    #[test]
    fn postings_before_is_exact_between_tx_keys() {
        let (_d, store) = frozen_and_hot();
        let view = store
            .view(Instant::now() + Duration::from_secs(60))
            .unwrap();
        let k = |h: u32, pos: u16| TxKey::new(h, 0, pos);
        let walk = |before: TxKey| -> Vec<TxKey> {
            let q = super::PostingQuery {
                min_height: None,
                max_height: None,
                chain: None,
                before: Some(before),
            };
            view.postings(Family::Pact, pact_entity(&PACT), q)
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        let plus_one = |t: TxKey| TxKey(t.0 + 1);
        // Frozen: between tx keys, at a tx key, at a position past the block's last tx.
        assert_eq!(walk(plus_one(k(5, 2))), [k(5, 2), k(5, 1)]);
        assert_eq!(walk(plus_one(k(5, 1))), [k(5, 1)]);
        assert_eq!(walk(k(5, 2)), [k(5, 1)]);
        assert_eq!(walk(k(5, 3)), [k(5, 2), k(5, 1)]);
        // Hot, and the walk on into the frozen part.
        assert_eq!(walk(plus_one(k(12, 1))), [k(12, 1), k(5, 2), k(5, 1)]);
        assert_eq!(walk(k(12, 1)), [k(5, 2), k(5, 1)]);
    }
}

#[cfg(test)]
mod reload_pause_tests {
    use std::time::{Duration, Instant};

    use super::{reload_paused, DICT_RELOAD_RETRY};

    /// A failed dictionary reload is not retried for `DICT_RELOAD_RETRY`.
    #[test]
    fn a_failed_reload_pauses_retries() {
        let now = Instant::now() + Duration::from_secs(60);
        assert_eq!(DICT_RELOAD_RETRY, Duration::from_secs(5));
        assert!(!reload_paused(None, now));
        assert!(reload_paused(Some(now - Duration::from_secs(1)), now));
        assert!(!reload_paused(Some(now - DICT_RELOAD_RETRY), now));
    }
}
