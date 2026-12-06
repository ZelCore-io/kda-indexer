//! Freezer (spec §4.4): moves hot tail heights into step files once every chain's stored tip
//! is `F` above them, and merges ten aligned steps into one range.
//!
//! Commit order of a step: write the step (`RangeWriter`, temp dir + renames) → commit the
//! manifest → **then** one MDBX txn deleting the step's hot rows (Headers, HeaderByHash,
//! TailTxs, TailRk, TailPostings, Undo) and advancing `frozen_frontier`, `next_txnum`, the
//! `Headers` checkpoints and `dict_lens@{end}`. A crash between the manifest and the MDBX txn
//! is repaired by [`reconcile`] on the next start (the hot rows at or below the manifest
//! frontier are deleted). A merge rewrites the steps' records at the range level, commits the
//! manifest replacing the ten entries, then deletes the step files; TxNums do not change.

use std::collections::BTreeMap;

use anyhow::{bail, ensure, Context, Result};
use kdx_decode::index::indexed_sender;
use kdx_decode::{Family, IndexedBlock, TxIndex};
use kdx_hot::checkpoint::set_checkpoint;
use kdx_hot::tables::{block_key, parse_txkey};
use kdx_hot::{dict, Stage, Table, Txn};
use kdx_segment::files::{fsync_dir, optional_file_names, range_file_names};
use kdx_segment::{Manifest, RangeEntry, RangeKind, RangeReader, RangeWriter};
use kdx_types::record::{decode_block, decode_tx, TxRecord};
use kdx_types::{Dict, DictKind, TxKey};

use crate::ctx::Ctx;
use crate::{backfill, disk, etl};

/// Meta key: the first height of a store started with `run --start-height` (dev).
pub const META_PARTIAL_FROM: &str = kdx_hot::env::meta::PARTIAL_FROM;

pub(crate) fn crash_at(point: &str) {
    if std::env::var("KDX_CRASH_AT").ok().as_deref() == Some(point) {
        eprintln!("KDX_CRASH_AT={point}: aborting");
        std::process::abort();
    }
    sleep_at(point);
}

/// Debug hook `KDX_DEBUG_SLEEP_AT=<point>:<secs>`: sleep at a commit point (readers racing
/// the freezer). Same points as `KDX_CRASH_AT`.
fn sleep_at(point: &str) {
    let Ok(v) = std::env::var("KDX_DEBUG_SLEEP_AT") else {
        return;
    };
    if let Some((p, secs)) = v.split_once(':') {
        if p == point {
            let secs: u64 = secs.parse().unwrap_or(5);
            tracing::warn!(point, secs, "KDX_DEBUG_SLEEP_AT: sleeping");
            eprintln!("KDX_DEBUG_SLEEP_AT={point}: sleeping {secs}s");
            std::thread::sleep(std::time::Duration::from_secs(secs));
        }
    }
}

fn load_manifest(ctx: &Ctx) -> Result<Manifest> {
    Ok(Manifest::load(&ctx.segdir)?.unwrap_or_else(|| Manifest::new(&ctx.opts.network)))
}

/// Lowest stored tail tip over the chains present at `h` (None if a chain has none).
fn min_tail_tip(txn: &impl Txn, ctx: &Ctx, h: u32) -> Result<Option<u32>> {
    let mut m: Option<u32> = None;
    for &c in ctx.graph.chains_at(u64::from(h)) {
        match kdx_hot::checkpoint(txn, Stage::Tail, c)? {
            Some((t, _)) => m = Some(m.map_or(t, |x| x.min(t))),
            None => return Ok(None),
        }
    }
    Ok(m)
}

/// Rows per chunk when walking `TailTxs` / `TailPostings` (bounds the freezer's memory).
const CHUNK: usize = 4096;

/// Delete the hot rows of every block below `end` and move the frontier there, in `txn`.
/// Sets the `Headers` checkpoints at `end − 1`; returns the number of blocks deleted. Walks
/// the tables in bounded chunks.
fn drop_hot_below(txn: &mut kdx_hot::RwTxn<'_>, end: u32) -> Result<u64> {
    let mut n = 0u64;
    // Txs (and the request keys they own) by TxKey order: height-major. Every row of a chunk
    // is deleted, so the next chunk starts at the table's first row again.
    let end_key = TxKey::new(end, 0, 0).to_be_bytes();
    loop {
        crate::heartbeat::beat(crate::heartbeat::Component::Ingest);
        let txs = txn.scan_limit(Table::TailTxs, &[], CHUNK, |k| k < &end_key[..])?;
        for (k, v) in &txs {
            let r = decode_tx(v).context("hot tx")?;
            if let Some(rk) = &r.request_key {
                if txn.get(Table::TailRk, &rk.0)?.as_deref() == Some(&k[..]) {
                    txn.del(Table::TailRk, &rk.0)?;
                }
            }
            txn.del(Table::TailTxs, k)?;
        }
        if txs.len() < CHUNK {
            break;
        }
    }
    let mut after: Option<Vec<u8>> = None;
    loop {
        crate::heartbeat::beat(crate::heartbeat::Component::Ingest);
        let posts = txn.scan_chunk(Table::TailPostings, after.as_deref(), CHUNK, |_| true)?;
        for (k, _) in &posts {
            let key = parse_txkey(&k[9..]).context("posting key")?;
            if key.height() < end {
                txn.del(Table::TailPostings, k)?;
            }
        }
        if posts.len() < CHUNK {
            break;
        }
        after = posts.last().map(|r| r.0.clone());
    }
    for c in 0..kdx_segment::SLOT_WIDTH as u8 {
        let rows = txn.scan(Table::Headers, &block_key(c, 0), |k| {
            k.first() == Some(&c) && k[1..5] < end.to_be_bytes()[..]
        })?;
        for (k, v) in &rows {
            let b = decode_block(v).context("hot header")?;
            if b.height + 1 == u64::from(end) {
                set_checkpoint(txn, Stage::Headers, c, end - 1, b.hash)?;
            }
            txn.del(Table::HeaderByHash, &b.hash.0)?;
            txn.del(Table::Headers, k)?;
            txn.del(Table::Undo, k)?;
            txn.del(
                Table::Meta,
                kdx_hot::balances::d3_undo_key(c, b.height as u32).as_bytes(),
            )?;
            txn.del(
                Table::Meta,
                kdx_hot::prices::undo_key(c, b.height as u32).as_bytes(),
            )?;
            n += 1;
        }
    }
    txn.set_frozen_frontier(end)?;
    Ok(n)
}

/// Move `next_txnum` to `n` for a freeze: the stored counts do not change (the records only
/// move), so their TxNum stamps follow it in this txn. A stamp an older build left behind is
/// not stamped over: the guards run first and clear such a marker.
fn move_txnum(txn: &mut kdx_hot::RwTxn<'_>, n: u64) -> Result<()> {
    kdx_hot::rowcount::guard(txn)?;
    kdx_hot::chaincount::guard(txn)?;
    kdx_hot::holders::guard(txn)?;
    txn.set_next_txnum(n)?;
    kdx_hot::rowcount::stamp_txnum(txn)?;
    kdx_hot::chaincount::stamp_txnum(txn)?;
    kdx_hot::holders::stamp_txnum(txn)
}

/// On start: clear `etl/`, delete segment files the manifest does not list, and finish a
/// freeze that reached the manifest but not the hot store.
pub fn reconcile(ctx: &Ctx) -> Result<()> {
    etl::clear_dir(&ctx.etl)?;
    for l in kdx_segment::swap::recover(&ctx.segdir)? {
        tracing::warn!("freezer: {l}");
    }
    let m = load_manifest(ctx)?;
    let removed = backfill::remove_unlisted(ctx, &m)?;
    if !removed.is_empty() {
        tracing::warn!(files = ?removed, "freezer: removed files the manifest does not list");
    }
    if m.entries.is_empty() {
        return Ok(());
    }
    let hot_f = ctx.hot.ro()?.frozen_frontier()?;
    if m.frontier > hot_f {
        let _d = ctx.dict.lock().unwrap_or_else(|e| e.into_inner());
        let mut txn = ctx.hot.rw()?;
        let n = drop_hot_below(&mut txn, m.frontier)?;
        move_txnum(&mut txn, m.next_txnum)?;
        // Only when absent: the current sizes may include names interned after the
        // interrupted freeze.
        if txn.meta(&dict::lens_key(m.frontier))?.is_none() {
            txn.set_meta(&dict::lens_key(m.frontier), &dict::encode_lens(&_d))?;
        }
        txn.commit()?;
        tracing::warn!(from = hot_f, to = m.frontier, blocks = n, "freezer: finished an interrupted freeze (hot rows below the manifest frontier deleted)");
    } else if m.frontier < hot_f {
        bail!(
            "hot frozen_frontier {hot_f} is ahead of the manifest frontier {} with tail data present",
            m.frontier
        );
    }
    Ok(())
}

/// Push the step's blocks from the hot store to `w`, in (height, chain) order, one block at
/// a time (only the step's posting keys are held in memory). Returns the number
/// of blocks.
/// The `sndr` posting of a stored record, derived from the record as `extract` derives it
/// (`indexed_sender`, then the sender's AccountId). Every frozen step takes its `sndr`
/// postings from here, never from the hot family-6 rows: a gap in those rows
/// (a tail written by an older binary after a rollback without `hot drop-family sndr`) would
/// otherwise become a permanent, silent omission from the step's sender lists.
fn sender_posting(ctx: &Ctx, r: &TxRecord) -> Result<Option<(Family, u64)>> {
    let Some(s) = indexed_sender(r).map_err(|e| anyhow::anyhow!("cmd of {:?}: {e:?}", r.key))?
    else {
        return Ok(None);
    };
    let dict = ctx.dict.lock().unwrap_or_else(|e| e.into_inner());
    let id = dict
        .find(DictKind::Account, &s)
        .with_context(|| format!("sender of {:?} is not in the dictionary", r.key))?;
    Ok(Some((Family::Sndr, u64::from(id))))
}

/// The `ptok` postings of a stored record, derived from its rendered output as `extract`
/// derives them from the node's (`kdx_hot::sndr::ptok_entities`). Like `sndr`, every frozen
/// step takes them from here, never from the hot family-7 rows, so a `ptok.pst` is complete
/// whatever binary wrote the tail.
fn ptok_postings(ctx: &Ctx, r: &TxRecord) -> Result<Vec<(Family, u64)>> {
    let dict = ctx.dict.lock().unwrap_or_else(|e| e.into_inner());
    Ok(kdx_hot::sndr::ptok_entities(r, dict.mem())?
        .into_iter()
        .map(|e| (Family::Ptok, e))
        .collect())
}

fn write_hot_step(ctx: &Ctx, start: u32, end: u32, w: &mut RangeWriter) -> Result<u64> {
    let txn = ctx.hot.ro()?;
    // The step's `sndr` postings always come from the records (see `sender_posting`); the
    // hot family-6 rows serve queries of the tail only.
    let mut posts: BTreeMap<TxKey, Vec<(Family, u64)>> = BTreeMap::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let rows = txn.scan_chunk(Table::TailPostings, after.as_deref(), CHUNK, |_| true)?;
        for (k, _) in &rows {
            let key = parse_txkey(&k[9..]).context("posting key")?;
            if key.height() >= start && key.height() < end {
                let f = Family::from_u8(k[0]).context("posting family")?;
                if matches!(f, Family::Sndr | Family::Ptok) {
                    continue;
                }
                let e = u64::from_be_bytes(k[1..9].try_into()?);
                posts.entry(key).or_default().push((f, e));
            }
        }
        if rows.len() < CHUNK {
            break;
        }
        after = rows.last().map(|r| r.0.clone());
    }
    let (mut blocks, mut ntx) = (0u64, 0u64);
    for h in start..end {
        for &c in ctx.graph.chains_at(u64::from(h)) {
            let v = txn
                .get(Table::Headers, &block_key(c, h))?
                .with_context(|| format!("freezer: hot block chain {c} height {h} missing"))?;
            let block = decode_block(&v)?;
            let lo = TxKey::new(h, c, 0).to_be_bytes();
            let hi = TxKey::new(h, c + 1, 0).to_be_bytes();
            let t: Vec<kdx_types::record::TxRecord> = txn
                .scan(Table::TailTxs, &lo, |k| k < &hi[..])?
                .iter()
                .map(|(_, v)| decode_tx(v).context("hot tx"))
                .collect::<Result<_>>()?;
            let idx = t
                .iter()
                .map(|r| {
                    let mut p = posts.remove(&r.key).unwrap_or_default();
                    p.extend(sender_posting(ctx, r)?);
                    p.extend(ptok_postings(ctx, r)?);
                    p.sort_unstable_by_key(|&(f, e)| (f as u8, e));
                    Ok(TxIndex {
                        key: r.key,
                        postings: p,
                        pact_id: None,
                        code_hash: None,
                        d3: Default::default(),
                        holders: Vec::new(),
                    })
                })
                .collect::<Result<_>>()?;
            ntx += t.len() as u64;
            let cmd_reencoded = t.iter().filter(|r| r.cmd_reencoded).count() as u32;
            w.push(&IndexedBlock {
                block,
                txs: t,
                idx,
                cmd_reencoded,
                unindexed_accounts: 0,
            })?;
            blocks += 1;
        }
    }
    // Every hot tx of the step belongs to a stored block.
    let lo = TxKey::new(start, 0, 0).to_be_bytes();
    let hi = TxKey::new(end, 0, 0).to_be_bytes();
    let mut all = 0u64;
    let mut after: Option<Vec<u8>> = None;
    loop {
        let rows = match &after {
            None => txn.scan_limit(Table::TailTxs, &lo, CHUNK, |k| k < &hi[..])?,
            Some(a) => txn.scan_chunk(Table::TailTxs, Some(a), CHUNK, |k| k < &hi[..])?,
        };
        all += rows.len() as u64;
        if rows.len() < CHUNK {
            break;
        }
        after = rows.last().map(|r| r.0.clone());
    }
    ensure!(
        all == ntx && posts.is_empty(),
        "freezer: hot txs or postings without a block in {start}..{end}"
    );
    Ok(blocks)
}

/// One freezer step: freeze the next step if it is final, else merge if ten aligned steps
/// exist. Returns the new manifest entry, `None` when there was nothing to do.
pub fn tick(ctx: &Ctx) -> Result<Option<RangeEntry>> {
    if let Some(e) = freeze_step(ctx)? {
        return Ok(Some(e));
    }
    merge(ctx)
}

fn freeze_step(ctx: &Ctx) -> Result<Option<RangeEntry>> {
    let o = &ctx.opts;
    let step = u32::try_from(o.step_heights)?;
    let f = u32::try_from(o.finality_depth)?;
    let (start, first_txnum) = {
        let txn = ctx.hot.ro()?;
        let start = txn.frozen_frontier()?;
        let Some(min_tip) = min_tail_tip(&txn, ctx, start + step - 1)? else {
            return Ok(None);
        };
        if u64::from(start) + u64::from(step) > u64::from(min_tip.saturating_sub(f)) {
            return Ok(None);
        }
        (start, txn.next_txnum()?)
    };
    let end = start + step;
    let mut m = load_manifest(ctx)?;
    ensure!(
        m.entries.is_empty() || (m.frontier == start && m.next_txnum == first_txnum),
        "freezer: manifest {}/{} differs from hot frontier {start}/{first_txnum}",
        m.frontier,
        m.next_txnum
    );
    disk::ensure_free(&ctx.segdir, o.min_free_gb)?;
    let t0 = std::time::Instant::now();
    let mut w = RangeWriter::create(
        &ctx.segdir,
        &ctx.etl,
        &o.network,
        RangeKind::Step,
        start,
        end,
        first_txnum,
        o.write_opts(o.step_level),
    )?;
    let blocks = write_hot_step(ctx, start, end, &mut w)?;
    let entry = w.finish()?;
    m.push(entry.clone())?;
    m.commit(&ctx.segdir)?;
    crash_at("freeze-after-manifest");
    {
        let d = ctx.dict.lock().unwrap_or_else(|e| e.into_inner());
        let mut txn = ctx.hot.rw()?;
        let n = drop_hot_below(&mut txn, end)?;
        ensure!(
            n == blocks,
            "freezer: deleted {n} hot blocks, froze {blocks}"
        );
        move_txnum(&mut txn, entry.end_txnum())?;
        txn.set_meta(&dict::lens_key(end), &dict::encode_lens(&d))?;
        txn.commit()?;
    }
    kdx_metrics::get().freezer("freeze", t0.elapsed().as_secs_f64());
    tracing::info!(
        start,
        end,
        blocks = entry.block_count,
        txs = entry.tx_count,
        secs = t0.elapsed().as_secs_f64(),
        "freezer: step frozen"
    );
    Ok(Some(entry))
}

/// Merge the first ten (range/step) consecutive aligned steps into one range.
pub fn merge(ctx: &Ctx) -> Result<Option<RangeEntry>> {
    let o = &ctx.opts;
    let range = u32::try_from(o.range_heights)?;
    let mut m = load_manifest(ctx)?;
    let Some(i) = m
        .entries
        .iter()
        .position(|e| e.kind == RangeKind::Step && e.start % range == 0)
    else {
        return Ok(None);
    };
    let start = m.entries[i].start;
    let end = start + range;
    let Some(j) = m.entries.iter().position(|e| e.end == end) else {
        return Ok(None);
    };
    if m.entries[i..=j].iter().any(|e| e.kind != RangeKind::Step) {
        return Ok(None);
    }
    // One step that already spans the range (`range_heights == step_heights`, which the
    // config allows): its files have the range's names, so a merge would write over them
    // and then delete them as the replaced step's files, leaving the manifest pointing at
    // nothing. The step is kept as it is.
    if i == j {
        return Ok(None);
    }
    disk::ensure_free(&ctx.segdir, o.min_free_gb)?;
    let t0 = std::time::Instant::now();
    let olds: Vec<RangeEntry> = m.entries[i..=j].to_vec();
    let mut w = RangeWriter::create(
        &ctx.segdir,
        &ctx.etl,
        &o.network,
        RangeKind::Range,
        start,
        end,
        olds[0].first_txnum,
        o.write_opts(o.range_level),
    )?;
    for e in &olds {
        let r = RangeReader::open(&ctx.segdir, e, &o.network)?;
        // Postings per relative TxNum, from the step's posting files.
        let mut posts: Vec<Vec<(Family, u64)>> = vec![Vec::new(); e.tx_count as usize];
        // A step without `sndr.pst` (written before the sender index) gets its sender postings from the
        // records, so the merged range never drops or lacks them.
        let derive_sndr = r.sndr.is_none();
        // Likewise `ptok.pst` (written before the param-token index).
        let derive_ptok = r.ptok.is_none();
        for f in Family::ALL {
            let Some(p) = r.family(f) else {
                continue;
            };
            for k in 0..p.entities() {
                let ent = p.entity_at(k);
                for rel in p.list_at(k)? {
                    posts
                        .get_mut(rel as usize)
                        .context("posting beyond the step's txs")?
                        .push((f, ent));
                }
            }
        }
        for slot in 0..r.slots() {
            let Some(block) = r.block_at(slot)? else {
                continue;
            };
            let first = r.keys.first(slot).context("keys first")?;
            let n = r.keys.count(slot);
            let mut txs = Vec::with_capacity(n as usize);
            let mut idx = Vec::with_capacity(n as usize);
            for rel in first..first + n {
                let t = r.tx_rel(rel)?;
                let mut p = std::mem::take(&mut posts[rel as usize]);
                if derive_sndr {
                    p.extend(sender_posting(ctx, &t)?);
                }
                if derive_ptok {
                    p.extend(ptok_postings(ctx, &t)?);
                }
                p.sort_unstable_by_key(|&(f, e)| (f as u8, e));
                idx.push(TxIndex {
                    key: t.key,
                    postings: p,
                    pact_id: None,
                    code_hash: None,
                    d3: Default::default(),
                    holders: Vec::new(),
                });
                txs.push(t);
            }
            let cmd_reencoded = txs.iter().filter(|r| r.cmd_reencoded).count() as u32;
            w.push(&IndexedBlock {
                block,
                txs,
                idx,
                cmd_reencoded,
                unindexed_accounts: 0,
            })?;
        }
    }
    let entry = w.finish()?;
    let replaced = m.replace_span(entry.clone())?;
    m.commit(&ctx.segdir)?;
    crash_at("merge-after-manifest");
    for e in &replaced {
        let mut names = range_file_names(&o.network, e.start, e.end);
        names.extend(optional_file_names(&o.network, e.start, e.end));
        for name in names {
            let p = ctx.segdir.join(&name);
            if p.exists() {
                std::fs::remove_file(&p).with_context(|| format!("remove {}", p.display()))?;
            }
        }
    }
    fsync_dir(&ctx.segdir)?;
    kdx_metrics::get().freezer("merge", t0.elapsed().as_secs_f64());
    tracing::info!(
        start,
        end,
        steps = replaced.len(),
        txs = entry.tx_count,
        secs = t0.elapsed().as_secs_f64(),
        "freezer: steps merged into a range"
    );
    Ok(Some(entry))
}
