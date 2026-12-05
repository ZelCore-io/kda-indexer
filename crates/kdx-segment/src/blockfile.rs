//! `txs.seg` / `blocks.seg`: nippy-jar container, one column, one row = one zstd frame
//! holding up to `block_records` (64) records. The range's trained dictionary and the
//! counts live in the jar's user header (`.conf`).
//!
//! Decompressed row: `u32 LE n`, `n + 1` × `u32 LE` record offsets relative to the end of
//! the offset table, then the record bytes back to back (record i = `[off[i], off[i+1])`).

use std::path::Path;

use anyhow::{bail, Context, Result};
use rayon::prelude::*;
use reth_nippy_jar::{DataReader, NippyJar, NippyJarWriter};
use serde::{Deserialize, Serialize};
use zstd::dict::{DecoderDictionary, EncoderDictionary};

/// Rows compressed in parallel per batch.
const BATCH_ROWS: usize = 256;

/// Id of a zstd dictionary (magic `0xEC30A437`, then the id, both LE); 0 = none/raw.
pub fn dict_id(d: &[u8]) -> u32 {
    if d.len() >= 8 && d[..4] == 0xEC30_A437u32.to_le_bytes() {
        u32::from_le_bytes(d[4..8].try_into().expect("4"))
    } else {
        0
    }
}

/// User header of a segment jar.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SegHeader {
    /// `txs` or `blocks`.
    pub kind: String,
    pub records: u64,
    pub block_records: u32,
    pub level: i32,
    /// zstd dictionary (empty = compressed without a dictionary).
    pub dict: Vec<u8>,
    /// zstd dictionary id (0 when none).
    pub dict_id: u32,
    /// Largest decompressed row, bytes.
    pub max_raw_row: u64,
    /// `blocks` only: one bit per BlockOrd slot of the range (LSB first), set when the block
    /// exists; record i is the i-th set slot.
    pub present: Vec<u8>,
    /// `blocks` only: number of slots (`(end - start) × slot_width`).
    pub slots: u64,
}

pub struct BlockFileWriter {
    w: NippyJarWriter<SegHeader>,
    cdict: Option<EncoderDictionary<'static>>,
    level: i32,
    block_records: usize,
    cur: Vec<Vec<u8>>,
    pending: Vec<Vec<u8>>,
    records: u64,
    max_raw_row: u64,
    compressed: u64,
}

fn pack_row(recs: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = recs.iter().map(|r| r.len()).sum();
    let mut out = Vec::with_capacity(4 + 4 * (recs.len() + 1) + total);
    out.extend_from_slice(&(recs.len() as u32).to_le_bytes());
    let mut off = 0u32;
    out.extend_from_slice(&off.to_le_bytes());
    for r in recs {
        off += r.len() as u32;
        out.extend_from_slice(&off.to_le_bytes());
    }
    for r in recs {
        out.extend_from_slice(r);
    }
    out
}

/// Record `i` of a decompressed row.
pub fn row_record(row: &[u8], i: usize) -> Result<&[u8]> {
    let n = u32::from_le_bytes(row.get(..4).context("short row")?.try_into()?) as usize;
    if i >= n {
        bail!("record {i} past row length {n}");
    }
    let tab = 4 + 4 * (n + 1);
    let at = |k: usize| -> Result<usize> {
        Ok(u32::from_le_bytes(
            row.get(4 + 4 * k..8 + 4 * k)
                .context("short row")?
                .try_into()?,
        ) as usize)
    };
    let (a, b) = (at(i)?, at(i + 1)?);
    row.get(tab + a..tab + b).context("record past row end")
}

/// Number of records in a decompressed row.
pub fn row_len(row: &[u8]) -> Result<usize> {
    Ok(u32::from_le_bytes(row.get(..4).context("short row")?.try_into()?) as usize)
}

impl BlockFileWriter {
    pub fn create(
        path: &Path,
        kind: &str,
        dict: Vec<u8>,
        level: i32,
        block_records: u32,
    ) -> Result<Self> {
        let dict_id = dict_id(&dict);
        let cdict = (!dict.is_empty()).then(|| EncoderDictionary::copy(&dict, level));
        let header = SegHeader {
            kind: kind.to_string(),
            block_records,
            level,
            dict,
            dict_id,
            ..Default::default()
        };
        let jar = NippyJar::new(1, path, header);
        let w = NippyJarWriter::new(jar)
            .with_context(|| format!("nippy-jar create {}", path.display()))?;
        Ok(BlockFileWriter {
            w,
            cdict,
            level,
            block_records: block_records as usize,
            cur: Vec::with_capacity(block_records as usize),
            pending: Vec::new(),
            records: 0,
            max_raw_row: 0,
            compressed: 0,
        })
    }

    pub fn push(&mut self, rec: Vec<u8>) -> Result<()> {
        self.cur.push(rec);
        self.records += 1;
        if self.cur.len() == self.block_records {
            let row = pack_row(&self.cur);
            self.cur.clear();
            self.pending.push(row);
            if self.pending.len() >= BATCH_ROWS {
                self.flush_batch()?;
            }
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending);
        let level = self.level;
        let cdict = self.cdict.as_ref();
        let out: Vec<std::io::Result<Vec<u8>>> = rows
            .par_iter()
            .map_init(
                || match cdict {
                    Some(d) => zstd::bulk::Compressor::with_prepared_dictionary(d),
                    None => zstd::bulk::Compressor::new(level),
                },
                |c, raw| match c {
                    Ok(c) => c.compress(raw),
                    Err(e) => Err(std::io::Error::other(e.to_string())),
                },
            )
            .collect();
        for (raw, z) in rows.iter().zip(out) {
            let z = z.context("zstd compress")?;
            self.max_raw_row = self.max_raw_row.max(raw.len() as u64);
            self.compressed += z.len() as u64;
            self.w
                .append_column(Some(Ok::<_, Box<dyn std::error::Error + Send + Sync>>(&z)))?;
        }
        kdx_types::heartbeat::beat(kdx_types::heartbeat::Component::Ingest);
        Ok(())
    }

    /// Flush the last partial row, write header and offsets, fsync (nippy-jar commit).
    /// `present`/`slots` are set for `blocks`. Returns (records, compressed bytes).
    pub fn finish(mut self, present: Vec<u8>, slots: u64) -> Result<(u64, u64)> {
        if !self.cur.is_empty() {
            let row = pack_row(&self.cur);
            self.cur.clear();
            self.pending.push(row);
        }
        self.flush_batch()?;
        let h = self.w.user_header_mut();
        h.records = self.records;
        h.max_raw_row = self.max_raw_row;
        h.present = present;
        h.slots = slots;
        self.w.commit()?;
        Ok((self.records, self.compressed))
    }
}

thread_local! {
    /// One decompression context per read thread: creating a context per row (and building
    /// its tables) was ~6% of warm `/v1/txs` CPU. Each call is a one-shot decompression that
    /// takes the file's dictionary by reference, so the context holds no file state.
    static DCTX: std::cell::RefCell<zstd::zstd_safe::DCtx<'static>> =
        std::cell::RefCell::new(zstd::zstd_safe::DCtx::create());
}

/// The VM page size (madvise needs a page-aligned start).
fn page_size() -> usize {
    static PAGE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PAGE.get_or_init(|| {
        // SAFETY: sysconf has no preconditions.
        let n = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(n)
            .ok()
            .filter(|n| n.is_power_of_two())
            .unwrap_or(4096)
    })
}

/// Largest `max_raw_row` a block file may declare (far above any real row: a row is at most
/// `block_records` records).
pub const MAX_RAW_ROW: u64 = 256 << 20;

/// Read side: mmapped data + offsets, prepared decoder dictionary.
pub struct BlockFile {
    data: DataReader,
    pub header: SegHeader,
    ddict: Option<DecoderDictionary<'static>>,
    rows: usize,
}

impl BlockFile {
    pub fn open(path: &Path) -> Result<BlockFile> {
        let jar = NippyJar::<SegHeader>::load(path)
            .with_context(|| format!("nippy-jar load {}", path.display()))?;
        let header = jar.user_header().clone();
        let rows = jar.rows();
        let data = DataReader::new(path).with_context(|| format!("mmap {}", path.display()))?;
        let ddict = (!header.dict.is_empty()).then(|| DecoderDictionary::copy(&header.dict));
        if header.block_records == 0 {
            bail!("{}: block_records 0", path.display());
        }
        // Checked once here so `row()` and `record_spans` need no checks of their own.
        // Every `row()` reserves `max_raw_row` bytes; a damaged header must not ask for more
        // than any real row holds.
        if header.max_raw_row > MAX_RAW_ROW {
            bail!(
                "{}: max_raw_row {} over the {MAX_RAW_ROW}-byte cap",
                path.display(),
                header.max_raw_row
            );
        }
        // Every record must sit in a stored row (`record_spans` maps record i to row
        // i / block_records).
        let room = (rows as u64).checked_mul(u64::from(header.block_records));
        if room.is_none_or(|room| header.records > room) {
            bail!(
                "{}: {} records do not fit {rows} rows of {}",
                path.display(),
                header.records,
                header.block_records
            );
        }
        Ok(BlockFile {
            data,
            header,
            ddict,
            rows,
        })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn records(&self) -> u64 {
        self.header.records
    }

    /// Decompressed row `r`.
    pub fn row(&self, r: usize) -> Result<Vec<u8>> {
        if r >= self.rows {
            bail!("row {r} past {}", self.rows);
        }
        let a = usize::try_from(self.data.offset(r)?).context("row offset")?;
        let b = usize::try_from(self.data.offset(r + 1)?).context("row offset")?;
        // A damaged offsets file must be an error here, not a slice panic in the mmap.
        if a > b || b > self.data.size() {
            bail!(
                "row {r}: offsets {a}..{b} outside the {}-byte data file",
                self.data.size()
            );
        }
        let z = self.data.data(a..b);
        let mut out = Vec::with_capacity(self.header.max_raw_row as usize);
        DCTX.with_borrow_mut(|dctx| {
            match &self.ddict {
                Some(dd) => dctx.decompress_using_ddict(&mut out, z, dd.as_ddict()),
                None => dctx.decompress(&mut out, z),
            }
            .map_err(|code| {
                anyhow::anyhow!("zstd decompress: {}", zstd::zstd_safe::get_error_name(code))
            })
        })?;
        Ok(out)
    }

    /// Byte spans `(offset, len)` of the compressed rows holding `records` in the data file,
    /// ascending, adjacent rows merged. Records past the end are skipped.
    pub fn record_spans(&self, records: impl IntoIterator<Item = u64>) -> Result<Vec<(u64, u64)>> {
        let br = u64::from(self.header.block_records);
        let mut rows: Vec<usize> = records
            .into_iter()
            .filter(|&i| i < self.header.records)
            .map(|i| (i / br) as usize)
            .collect();
        rows.sort_unstable();
        rows.dedup();
        let mut spans: Vec<(u64, u64)> = Vec::new();
        for r in rows {
            let (a, b) = (self.data.offset(r)?, self.data.offset(r + 1)?);
            if a > b || b > self.data.size() as u64 {
                bail!("row {r}: offsets {a}..{b} outside the data file");
            }
            match spans.last_mut() {
                Some((s, l)) if *s + *l == a => *l += b - a,
                _ => spans.push((a, b - a)),
            }
        }
        Ok(spans)
    }

    /// Asks the kernel to read the compressed rows of `records` ahead (`MADV_WILLNEED` on
    /// their spans of the mapping), so a cold read of many records faults them in parallel
    /// rather than one page fault at a time. Advisory: errors are ignored. Returns the bytes
    /// advised.
    pub fn prefetch(&self, records: impl IntoIterator<Item = u64>) -> Result<u64> {
        let spans = self.record_spans(records)?;
        let page = page_size();
        let mut bytes = 0;
        for (off, len) in spans {
            let (off, len) = (off as usize, len as usize);
            if len == 0 {
                continue;
            }
            let p = self.data.data(off..off + len).as_ptr() as usize;
            let start = p & !(page - 1);
            // SAFETY: `start..p + len` lies inside the read-only mapping of the data file
            // (the mapping begins page-aligned at file offset 0, and `p..p + len` was just
            // bounds-checked by `record_spans`); MADV_WILLNEED only schedules readahead and
            // changes no memory contents.
            unsafe {
                libc::madvise(
                    start as *mut libc::c_void,
                    p + len - start,
                    libc::MADV_WILLNEED,
                );
            }
            bytes += len as u64;
        }
        Ok(bytes)
    }

    /// Records `idx` (copies) in the order given, for a read-ahead: a run of records in one
    /// compressed row decompresses it once (a sorted batch reads each row once). `stop` is
    /// asked before each row is decompressed; once it answers true, that record and every
    /// later one is `None` (not read). Returns the records and the rows decompressed.
    pub fn records_ahead(
        &self,
        idx: &[u64],
        mut stop: impl FnMut() -> bool,
    ) -> (Vec<Option<Result<Vec<u8>>>>, u64) {
        let br = u64::from(self.header.block_records);
        let mut out = Vec::with_capacity(idx.len());
        let mut row: Option<(u64, Result<Vec<u8>>)> = None;
        let mut rows = 0;
        for &i in idx {
            if i >= self.header.records {
                out.push(Some(Err(anyhow::anyhow!(
                    "record {i} past {}",
                    self.header.records
                ))));
                continue;
            }
            let r = i / br;
            if row.as_ref().is_none_or(|(x, _)| *x != r) {
                if stop() {
                    out.resize_with(idx.len(), || None);
                    break;
                }
                rows += 1;
                row = Some((r, self.row(r as usize)));
            }
            let rec = match row.as_ref().map(|(_, b)| b) {
                Some(Ok(b)) => row_record(b, (i % br) as usize).map(<[u8]>::to_vec),
                Some(Err(e)) => Err(anyhow::anyhow!("{e:#}")),
                None => unreachable!("the row was just read"),
            };
            out.push(Some(rec));
        }
        (out, rows)
    }

    /// Record `i` (copy).
    pub fn record(&self, i: u64) -> Result<Vec<u8>> {
        if i >= self.header.records {
            bail!("record {i} past {}", self.header.records);
        }
        let br = self.header.block_records as u64;
        let row = self.row((i / br) as usize)?;
        Ok(row_record(&row, (i % br) as usize)?.to_vec())
    }
}
