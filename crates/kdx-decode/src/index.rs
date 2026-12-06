//! Index extraction (spec §3.6): posting entities, defpact ids and code hashes per tx.
//! Shared by backfill and the live tail; called right after `build_records` with the same
//! dictionary, so interning stays in first-seen order.
//!
//! Acct sources: meta sender, signer `addr`, the coinbase miner (on the coinbase tx) and each
//! event's account strings (`build::event_accounts`: TRANSFER / poly-fungible TRANSFER /
//! TRANSFER_XCHAIN sides and every Pact principal in the params, at any depth). All of them
//! are interned by `build::intern_block` before encoding, so the postings are a pure function
//! of the block: identical across backfill, tail, replay and rebuild, whatever the dictionary
//! held before. Non-principal names that appear only in other event params get no posting.
//! Strings longer than `MAX_ACCOUNT_LEN` are never accounts.
//! Pk: signer `pubKey` (interned here). Code: blake2b-128 of `exec.code`.
//! Pact (format v2): `pact_entity` of the tx's defpact id, so an exec that starts a pact and
//! every `cont` step of it share one posting list.
//! Sndr: the AccountId of `meta.sender` ([`sender_of`]), pushed exactly where the
//! sender's `acct` posting is (same `account_ok`), so `sndr(A) ⊆ acct(A)` for every account.
//! Ptok: the entity (`crate::ptok::ptok_entity`) of every token in each event's params
//! text, the coinbase's included; a pure function of the output, so stored records give the
//! same set (`ptok::output_entities` of the rendered output; past `MAX_PLACES_PER_TX` places
//! or `MAX_ENTITIES_PER_TX` entities, or for an unrepresentable output, only `OVERFLOW_ENTITY`,
//! which every seek reads). The hot tail writes them only once the store opted in
//! (`Meta ptok_hot`, set by `add-index --only ptok`).
//! Txs with `cmd_unparsed` get only output-derived postings (events, transfers, defpact).

use kdx_types::record::{BlockRecord, TxRecord};
use kdx_types::{blake2b_128, DictKind, DictMut, Hash32, TxKey};
use serde_json::Value;

use crate::build::{
    account_ok, encode_records, event_accounts, intern_block, parse_event, transfer_accounts,
    BuildError,
};
use crate::json::{parse_untrusted, Unrepresentable};
use crate::payload::DecodedBlock;
use crate::verify::VerifyReport;

/// Posting family (spec §3.6). The value is the on-disk family byte.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Family {
    Xfer = 0,
    Acct = 1,
    Pk = 2,
    Evt = 3,
    Code = 4,
    /// Defpact history (store format v2): the pact's starting exec and every `cont` step.
    Pact = 5,
    /// Txs sent by the account (`meta.sender`). Always a subset of `acct`.
    Sndr = 6,
    /// Param tokens (`crate::ptok`): every principal-prefixed token in an event's params
    /// text, under its order-preserving entity. Optional like `sndr`.
    Ptok = 7,
}

impl Family {
    pub const ALL: [Family; 8] = [
        Family::Xfer,
        Family::Acct,
        Family::Pk,
        Family::Evt,
        Family::Code,
        Family::Pact,
        Family::Sndr,
        Family::Ptok,
    ];
    /// The families every format-v2 range stores as a required posting file (`sndr.pst` is
    /// optional and listed in `range.toml` when present).
    pub const REQUIRED: [Family; 6] = [
        Family::Xfer,
        Family::Acct,
        Family::Pk,
        Family::Evt,
        Family::Code,
        Family::Pact,
    ];
    pub fn from_u8(b: u8) -> Option<Family> {
        Family::ALL.get(b as usize).copied()
    }
    pub fn name(self) -> &'static str {
        match self {
            Family::Xfer => "xfer",
            Family::Acct => "acct",
            Family::Pk => "pk",
            Family::Evt => "evt",
            Family::Code => "code",
            Family::Pact => "pact",
            Family::Sndr => "sndr",
            Family::Ptok => "ptok",
        }
    }
}

/// The `meta.sender` string of a parsed cmd. The one definition of "sender" shared by
/// `extract` (new data), the add-index pass over stored records and the query fallbacks.
pub fn sender_of(cmd: &Value) -> Option<&str> {
    cmd.pointer("/meta/sender").and_then(Value::as_str)
}

/// The sender a stored record is posted under in the `sndr` family: `Some` exactly when
/// `extract` gives the tx a `(Sndr, id)` posting (a user tx whose cmd parses, a string
/// `meta.sender`, `account_ok`). The cmd bytes are parsed as `decode_block` parses them; a
/// record not marked `cmd_unparsed` whose cmd does not parse is an error.
pub fn indexed_sender(r: &TxRecord) -> Result<Option<String>, Unrepresentable> {
    let Some(cmd) = &r.cmd else {
        return Ok(None);
    };
    if r.key.pos() == 0 || r.cmd_unparsed {
        return Ok(None);
    }
    let v = parse_untrusted(cmd)?;
    Ok(sender_of(&v).filter(|s| account_ok(s)).map(str::to_owned))
}

/// Entity of the `xfer` family: `(AccountId << 32) | ModuleId`.
pub fn xfer_entity(account: u32, module: u32) -> u64 {
    (account as u64) << 32 | module as u64
}

/// Entity of the `evt` family for the module wildcard (`name = *`): `(1 << 32) | ModuleId`.
pub fn evt_module_entity(module: u32) -> u64 {
    1u64 << 32 | module as u64
}

/// Entity of the `code` family: the first 8 bytes of the CodeHash, big-endian.
pub fn code_entity(code_hash: &[u8; 16]) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&code_hash[..8]);
    u64::from_be_bytes(a)
}

/// Entity of the `pact` family: the first 8 bytes of the pactId, big-endian. Readers verify
/// the full pactId on the record (`cont.pactId` of the cmd or `continuation.pactId` of the
/// output).
pub fn pact_entity(pact_id: &Hash32) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&pact_id.0[..8]);
    u64::from_be_bytes(a)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxIndex {
    pub key: TxKey,
    /// Sorted, deduplicated `(family, entity)` pairs.
    pub postings: Vec<(Family, u64)>,
    /// Defpact id: `cont.pactId` for a `cont` tx, `continuation.pactId` of the output for an
    /// `exec` that starts a pact.
    pub pact_id: Option<Hash32>,
    /// blake2b-128 of `exec.code`.
    pub code_hash: Option<[u8; 16]>,
    /// D3 raw candidates (receivers no TRANSFER names), for the tail's marks; empty
    /// for the coinbase and wherever the tail does not apply the block.
    pub d3: crate::receivers::D3Candidates,
    /// Sorted, deduplicated `(AccountId, ModuleId)` sides this tx adds to the module holders
    /// lists (`build::holder_sides`; coinbase miners included). Not stored: the tail and
    /// backfill feed `kdx_hot::holders` from it; empty where nothing reads it.
    pub holders: Vec<(u32, u32)>,
}

/// One block ready for storage: records plus their index entries.
#[derive(Debug, Clone)]
pub struct IndexedBlock {
    pub block: BlockRecord,
    pub txs: Vec<TxRecord>,
    /// Same order and length as `txs`.
    pub idx: Vec<TxIndex>,
    /// User txs with `cmd_reencoded` set.
    pub cmd_reencoded: u32,
    /// Account strings longer than `MAX_ACCOUNT_LEN` (not indexed).
    pub unindexed_accounts: u32,
}

/// `build_records` + `extract` with one dictionary: the whole per-block decode step.
pub fn index_block(
    b: &DecodedBlock,
    report: &VerifyReport,
    dict: &mut impl DictMut,
) -> Result<IndexedBlock, BuildError> {
    let unindexed_accounts = intern_block(b, dict);
    let (block, txs) = encode_records(b, report, &*dict)?;
    let idx = extract(b, &txs, dict);
    let cmd_reencoded = txs.iter().filter(|t| t.cmd_reencoded).count() as u32;
    Ok(IndexedBlock {
        block,
        txs,
        idx,
        cmd_reencoded,
        unindexed_accounts,
    })
}

fn pact_id_of(v: Option<&Value>) -> Option<Hash32> {
    v.and_then(Value::as_str)
        .and_then(|s| Hash32::from_b64url(s).ok())
}

/// Postings from a CommandResult: events (Evt, module wildcard), fungible transfers (Xfer)
/// and every event's account strings (Acct).
fn output_postings(out: &Value, dict: &mut impl DictMut, p: &mut Vec<(Family, u64)>) {
    p.extend(
        crate::ptok::output_entities(out)
            .into_iter()
            .map(|e| (Family::Ptok, e)),
    );
    let Some(evs) = out.get("events").and_then(Value::as_array) else {
        return;
    };
    for e in evs {
        if let Some(ev) = parse_event(e) {
            let module = dict.intern(DictKind::Module, &ev.module);
            let name = dict.intern(DictKind::EventName, &ev.event_name);
            p.push((Family::Evt, name as u64));
            p.push((Family::Evt, evt_module_entity(module)));
            if let Some((from, to)) = transfer_accounts(&ev) {
                for a in [from, to] {
                    if account_ok(a) {
                        let id = dict.intern(DictKind::Account, a);
                        p.push((Family::Xfer, xfer_entity(id, module)));
                    }
                }
            }
        }
        let mut acc = Vec::new();
        event_accounts(e, &mut acc);
        for a in acc {
            account_posting(a, dict, p);
        }
    }
}

/// The holder sides of an output's events (`TxIndex::holders`), interned.
fn holder_postings(out: &Value, dict: &mut impl DictMut, h: &mut Vec<(u32, u32)>) {
    let Some(evs) = out.get("events").and_then(Value::as_array) else {
        return;
    };
    let mut accts = Vec::new();
    for e in evs {
        let Some(ev) = parse_event(e) else { continue };
        accts.clear();
        crate::build::holder_sides(&ev, &mut accts);
        if accts.is_empty() {
            continue;
        }
        let module = dict.intern(DictKind::Module, &ev.module);
        for a in &accts {
            if crate::build::holder_account_ok(a) {
                h.push((dict.intern(DictKind::Account, a), module));
            }
        }
    }
    h.sort_unstable();
    h.dedup();
}

/// Acct posting for `a` (already interned by `intern_block` when `account_ok`).
fn account_posting(a: &str, dict: &mut impl DictMut, p: &mut Vec<(Family, u64)>) {
    if account_ok(a) {
        p.push((Family::Acct, dict.intern(DictKind::Account, a) as u64));
    }
}

/// Names the tail's D3 marks need that no posting interns: a cross-chain defpact's module and
/// account, the accounts a tx creates with `coin.create-account` (rule 2c, exact), and the
/// modules a tx may put forward as tokens (at most
/// [`crate::receivers::MAX_DISCOVERED_PER_TX`]). Interned here, at decode time, so backfill and
/// tail build the same dictionary; event params and emitters are interned already.
fn intern_d3(d3: &crate::receivers::D3Candidates, dict: &mut impl DictMut) {
    use crate::receivers::{account_like, d3_filter, readable_module};
    if let Some((m, a)) = &d3.xchain {
        if m != "coin" && readable_module(m) {
            dict.intern(DictKind::Module, m);
        }
        if let Some(a) = a.as_deref().filter(|a| account_like(a)) {
            dict.intern(DictKind::Account, a);
        }
    }
    // Rule 2c exact (gap Q): the accounts `coin.create-account` creates, read exactly from
    // the code (at most `MAX_COIN_CREATE_PER_TX`), so the tail marks their coin rows live.
    if let Some(x) = &d3.exec {
        for a in &x.coin_created {
            dict.intern(DictKind::Account, a);
        }
    }
    if !d3.events.is_empty() {
        for m in d3_filter(d3, &|_| false).discovered {
            dict.intern(DictKind::Module, &m);
        }
    }
}

/// An output with no JSON value form (`Null` here, an `Unrepresentable` render from the
/// record) has no readable events, but is posted under `ptok::OVERFLOW_ENTITY` so the seek
/// treats it as the walk does (a candidate whenever the walk's lists hold it). The record
/// side does the same (`kdx_hot::sndr::ptok_entities`).
fn unrepresentable_ptok(unrepresentable: bool, p: &mut Vec<(Family, u64)>) {
    if unrepresentable {
        p.push((Family::Ptok, crate::ptok::OVERFLOW_ENTITY));
    }
}

/// Index entries for every record of the block (`txs` from `build_records(b, ..)`).
pub fn extract(b: &DecodedBlock, txs: &[TxRecord], dict: &mut impl DictMut) -> Vec<TxIndex> {
    let mut out = Vec::with_capacity(txs.len());
    for r in txs {
        let pos = r.key.pos() as usize;
        let mut p = Vec::new();
        let mut pact_id = None;
        let mut code_hash = None;
        let mut d3 = crate::receivers::D3Candidates::default();
        let mut holders = Vec::new();
        if pos == 0 {
            if let Some(a) = b.miner.get("account").and_then(Value::as_str) {
                account_posting(a, dict, &mut p);
            }
            output_postings(&b.coinbase, dict, &mut p);
            unrepresentable_ptok(b.coinbase_unrepresentable, &mut p);
            // Miners hold coin, so they are holders (stock omits them).
            holder_postings(&b.coinbase, dict, &mut holders);
        } else if let Some(t) = b.txs.get(pos - 1) {
            output_postings(&t.output, dict, &mut p);
            unrepresentable_ptok(t.flags.output_unrepresentable, &mut p);
            holder_postings(&t.output, dict, &mut holders);
            // Fork heights: mainnet01's on every network (like the seed pass's fallback; on a
            // network with earlier forks this only adds candidates).
            let cmd = t.cmd_parsed.as_ref().filter(|_| !r.cmd_unparsed);
            d3 = crate::receivers::d3_candidates(
                cmd,
                &t.output,
                r.key.height(),
                crate::receivers::MAINNET01,
            );
            intern_d3(&d3, dict);
            let out_pact = t.output.get("continuation").and_then(|c| c.get("pactId"));
            if let (Some(c), false) = (&t.cmd_parsed, r.cmd_unparsed) {
                if let Some(s) = sender_of(c) {
                    if account_ok(s) {
                        let id = dict.intern(DictKind::Account, s) as u64;
                        p.push((Family::Acct, id));
                        p.push((Family::Sndr, id));
                    }
                }
                for s in c
                    .get("signers")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if let Some(pk) = s.get("pubKey").and_then(Value::as_str) {
                        let id = dict.intern(DictKind::PubKey, pk);
                        p.push((Family::Pk, id as u64));
                    }
                    if let Some(a) = s.get("addr").and_then(Value::as_str) {
                        account_posting(a, dict, &mut p);
                    }
                }
                if let Some(code) = c.pointer("/payload/exec/code").and_then(Value::as_str) {
                    let h = blake2b_128(code.as_bytes());
                    p.push((Family::Code, code_entity(&h)));
                    code_hash = Some(h);
                    pact_id = pact_id_of(out_pact);
                } else if let Some(cont) = c.pointer("/payload/cont") {
                    pact_id = pact_id_of(cont.get("pactId")).or_else(|| pact_id_of(out_pact));
                }
            } else {
                pact_id = pact_id_of(out_pact);
            }
        }
        if let Some(id) = &pact_id {
            p.push((Family::Pact, pact_entity(id)));
        }
        p.sort_unstable();
        p.dedup();
        out.push(TxIndex {
            key: r.key,
            postings: p,
            pact_id,
            code_hash,
            d3,
            holders,
        });
    }
    out
}
