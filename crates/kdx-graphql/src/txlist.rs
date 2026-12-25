//! Tx-keyed lists: transactions, events and transfers.
//!
//! - A list is a [`ListSpec`]: a key source (one posting list, a request key, a block, or the
//!   heights walked down from the tip), key-level filters (chain, heights, `minimumDepth`)
//!   and a row rule that turns each tx into zero or more items.
//! - List order is TxKey descending (height, then chain, then position in the block) and,
//!   inside one tx, descending by event position (the oracle's order: order
//!   index 1 before 0). `transactions(isCoinbase: true)` puts each block's coinbase before
//!   the block's user txs, as stock orders it ([`coinbase_first`]). Cursors are
//!   `kdx_api::Cursor` (TxKey +
//!   position + block fingerprint), so they are portable across instances and refused after
//!   a reorg of their block.
//! - A cursor names a row: its tx and the row's position in the tx (`sub`: the event
//!   position of an event or transfer, 0 for a tx row). The next page resumes at the row after
//!   it, inside the same tx when the tx has more rows (`through_tx`). The cursor
//!   format (version 1) did not change with that fix, only the resume: a cursor issued before
//!   it decodes as before and now resumes at its row (before, a frozen tx's remaining rows were
//!   skipped); a damaged cursor or a block-list cursor is refused with `invalid cursor`, one
//!   whose block was reorged away with `cursor invalidated by reorg`.
//! - One page is one store read: the records, their blocks, outputs and, when the
//!   operation selects it, the other half of each cross-chain transfer are loaded in that
//!   read; nested fields then answer from owned data. No `View` crosses an `.await`. A list
//!   is a heavy read (`ApiState::read_heavy`), except a list of one block
//!   ([`block_list`]): nested in the block or a root list with `blockHash`,
//!   which reads that block by key on a plain read slot.
//! - `first`/`after` walks newest first. `last`/`before` on a plain posting list (an account,
//!   an account's transfers of one module, an event name, a public key, a sender) reads the
//!   postings oldest first from the cursor (or the oldest row) and stops at the page, so
//!   `last: N` costs N rows plus the rows the filters drop. Other sources (a sender
//!   intersection, `isCoinbase: true`, the height walk) first collect the keys between the
//!   cursor and the newest end (keys only, at most [`BACK_KEYS`], else `LIMIT`), then load
//!   from the cursor outward. Both check the request deadline every 64 keys.
//! - `totalCount` is exact, as stock's: a count walk of every item, run only when the
//!   field is selected, bounded only by the request deadline. A walk the deadline cuts answers
//!   a `COUNT_TIMEOUT` error at `totalCount`, never a partial number ([`count`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use async_graphql::Context;
use kdx_api::compat::shapes::{self, Ev};
use kdx_api::store::{KeyIter, PactStep};
use kdx_api::{ApiError, ApiResult, Cursor, PostingQuery, View};
use kdx_decode::index::xfer_entity;
use kdx_decode::Family;
use kdx_types::record::{BlockRecord, TxRecord};
use kdx_types::{Dict, DictKind, Hash32, TxKey};
use serde_json::Value;

use crate::connection::{finish, Dir, Page, PageArgs, PageCursor, PageInfo, Total};
use crate::error::{bad_input, err, from_api, Code};
use crate::types::Block;
use crate::{deadline, gql};

/// Keys a backward page of a source with no oldest-first walk ([`oldest_keys`]) may collect
/// between its cursor and the newest end (`GraphqlSettings::back_keys`).
pub const BACK_KEYS: usize = 200_000;
/// Heights a list without a selective argument walks down from the tip (as `/txs/recent`).
pub const MAX_HEIGHTS: u32 = 20_000;
/// Longest name (account, module, event, public key) a list argument may carry.
pub const MAX_NAME: usize = 512;

const CHECK_EVERY: usize = 64;
/// How long one page read may scan: a sparse or empty match stops here and releases
/// its heavy slot instead of holding it to the request deadline.
pub const SCAN_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);

// ---------------------------------------------------------------------------------------
// One loaded tx

/// A tx with everything its GraphQL fields read: the record, its block, the rendered output,
/// the parsed command, events and transfers (chainweb-data rules, as compat).
#[derive(Debug, Clone)]
pub struct TxData {
    pub rec: TxRecord,
    pub block: Arc<BlockRecord>,
    pub out: Value,
    pub cmd: Option<Value>,
    pub evs: Vec<Ev>,
    pub trs: Vec<shapes::Transfer>,
    /// NFT transfers (ZelCore extension `transfers(isNFT: true)`): the four-parameter
    /// `TRANSFER (id sender receiver amount)` events of NFT ledgers, with the token id.
    pub nfts: Vec<NftTransfer>,
}

/// One NFT transfer of a tx: the transfer (amount from the fourth parameter) and its token.
#[derive(Debug, Clone)]
pub struct NftTransfer {
    pub tr: shapes::Transfer,
    pub token_id: String,
}

/// The NFT transfers of a tx's events (ledgers per `kdx_hot::nft::is_ledger`).
pub fn nft_transfers(evs: &[Ev]) -> Vec<NftTransfer> {
    evs.iter()
        .filter_map(|e| {
            if !kdx_hot::nft::is_ledger(&e.module)
                || e.qual_name != format!("{}.TRANSFER", e.module)
            {
                return None;
            }
            let p = e.params.as_array().filter(|p| p.len() == 4)?;
            let amount = match &p[3] {
                Value::Number(n) => n.to_string(),
                Value::Object(o) => match o.get("decimal").or_else(|| o.get("int"))? {
                    Value::String(s) => s.clone(),
                    v => v.to_string(),
                },
                _ => return None,
            };
            Some(NftTransfer {
                tr: shapes::Transfer {
                    pos: e.pos,
                    token: e.module.clone(),
                    from: p[1].as_str()?.to_owned(),
                    to: p[2].as_str()?.to_owned(),
                    amount,
                },
                token_id: p[0].as_str()?.to_owned(),
            })
        })
        .collect()
}

impl TxData {
    pub fn key(&self) -> TxKey {
        self.rec.key
    }
    /// Request key text. A coinbase has the node's coinbase `reqKey` from its stored output,
    /// as the oracle sends it; compat's `<coinbase>` only when the output has
    /// none.
    pub fn rk(&self) -> String {
        if self.is_coinbase() {
            if let Some(rk) = self.out.get("reqKey").and_then(Value::as_str) {
                return rk.to_owned();
            }
        }
        shapes::rk_text(&self.rec)
    }
    /// The command's `meta.creationTime` (`None` for a coinbase or a command without one).
    pub fn meta_creation_time(&self) -> Option<crate::scalars::DateTime> {
        creation_time(self.cmd.as_ref()?)
    }
    pub fn block_hash(&self) -> String {
        self.block.hash.to_b64url()
    }
    pub fn is_coinbase(&self) -> bool {
        self.rec.key.is_coinbase()
    }
    /// The page cursor of the row at `sub` inside this tx.
    pub fn cursor(&self, sub: u16) -> Cursor {
        let h = &self.block.hash.0;
        Cursor {
            key: self.rec.key,
            sub,
            fp: u32::from_be_bytes([h[0], h[1], h[2], h[3]]),
        }
    }
    pub fn sender(&self) -> Option<&str> {
        self.cmd.as_ref()?.pointer("/meta/sender")?.as_str()
    }
}

/// Block records of one read.
#[derive(Default)]
pub struct Blocks(HashMap<(u8, u32), Option<Arc<BlockRecord>>>);

impl Blocks {
    pub fn get(&mut self, view: &View, c: u8, h: u32) -> ApiResult<Option<Arc<BlockRecord>>> {
        if self.0.len() > 512 {
            self.0.clear();
        }
        if let Some(b) = self.0.get(&(c, h)) {
            return Ok(b.clone());
        }
        let b = view.block(c, h)?.map(Arc::new);
        self.0.insert((c, h), b.clone());
        Ok(b)
    }
}

/// A command's `meta.creationTime` as the oracle sends it: the sender's value (a number, a
/// numeric string or `{"int": n}`) in milliseconds, a fraction kept to three digits and cut,
/// not rounded (`1761087150.882` → `…30.882Z`, a whole second → `.000Z`). REST shows Pact's
/// whole seconds instead (`shapes::parsed_integer`). One parser for `Transfer.creationTime`,
/// `TransactionMeta.creationTime` and the summary's, so they never disagree on a tx.
pub fn creation_time(cmd: &Value) -> Option<crate::scalars::DateTime> {
    let ms = kdx_decode::rows::creation_time_millis(cmd.pointer("/meta/creationTime")?)?;
    Some(crate::scalars::DateTime(ms.checked_mul(1_000)?))
}

/// Load the tx at `k` (or the record already read).
pub fn load(
    view: &View,
    k: TxKey,
    rec: Option<TxRecord>,
    blocks: &mut Blocks,
) -> ApiResult<Option<Arc<TxData>>> {
    #[cfg(feature = "test-hooks")]
    test_hooks::LOADS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let rec = match rec {
        Some(r) => r,
        None => match view.tx(k)? {
            Some(r) => r,
            None => return Ok(None),
        },
    };
    let Some(block) = blocks.get(view, k.chain(), k.height())? else {
        return Ok(None);
    };
    let out = shapes::output(view, &rec)?;
    let cmd = if k.is_coinbase() {
        None
    } else {
        shapes::cmd_value(&rec)
    };
    let evs = shapes::events(&out);
    let trs = shapes::transfers(&evs);
    let nfts = nft_transfers(&evs);
    Ok(Some(Arc::new(TxData {
        rec,
        block,
        out,
        cmd,
        evs,
        trs,
        nfts,
    })))
}

/// The `Block` node of a stored block. `types/block.rs` gives `Block` its fields;
/// this is the one place tx, event and transfer nodes build it.
pub fn block_node(b: &Arc<BlockRecord>) -> Block {
    Block::new(b.clone())
}

// ---------------------------------------------------------------------------------------
// List specs

/// Where the candidate keys come from (names are resolved inside the read).
#[derive(Debug, Clone)]
pub enum SourceSpec {
    /// Txs touching an account (`acct` postings).
    Acct(String),
    /// Txs with a transfer of `module` on the account's side (`xfer` postings).
    Xfer { account: String, module: String },
    /// Txs the account sent (`meta.sender`): its `sndr` postings when the view is
    /// sender-ready, else its `acct` postings (the rows keep the sender filter).
    Sndr(String),
    /// Txs the account sent with a transfer of `module` on its side: the intersection of its
    /// `sndr` and `xfer` postings when the view is sender-ready, else the `xfer` postings.
    SndrXfer { account: String, module: String },
    /// Txs emitting a qualified event (`evt` postings of the event name).
    EvtName(String),
    /// Txs signed by a public key (`pk` postings).
    Pk(String),
    /// `acct` postings of the account when the dictionary has it, else the `evt` postings
    /// of the event name (an `events.parametersFilter` whose first value is a string).
    AcctOrEvt { account: String, qual: String },
    /// Every stored copy of a request key; with `block`, only the copy in that block (stock
    /// ANDs `requestKey` and `blockHash`). `rk` is `None` for a key that is no
    /// hash: no copies ([`rk_arg`]).
    Rk {
        rk: Option<Hash32>,
        block: Option<Hash32>,
    },
    /// The txs of one block.
    Block(Hash32),
    /// Every user tx, heights walked down from the tip (an exception to the selective-argument rule).
    Heights,
}

/// Key-level filters (no record decode).
#[derive(Debug, Clone, Copy, Default)]
pub struct KeyFilter {
    pub chain: Option<u8>,
    pub min_h: Option<u32>,
    pub max_h: Option<u32>,
    /// Only keys at least this deep below their chain's tip.
    pub depth: Option<u32>,
    /// Drop coinbase txs (transaction lists).
    pub user_only: bool,
}

/// `events.parametersFilter`. Stock documents a Prisma JSON filter here and then
/// never reads the argument: every value, malformed included, answers the unfiltered events.
/// We serve the Prisma JSON filter forms on the params array (each a row predicate, so the
/// list costs what the unfiltered list costs), ANDed when several keys are given:
///
/// - `array_starts_with`, `array_ends_with`: a value, or an array of values in order;
/// - `array_contains`: a value, or an array whose every value is a member;
/// - `equals`, `not`: the whole (or `path`ed) value equal / not equal;
/// - `string_contains`, `string_starts_with`, `string_ends_with`: a string target;
/// - `path`: an array of keys or indexes (`["0"]` is the first parameter) the other keys
///   apply to.
///
/// Any other value (unknown key, wrong shape, not JSON, over 8 KB) is ignored as stock
/// ignores it: the unfiltered events, with `extensions.parametersFilterIgnored: true`.
#[derive(Debug, Clone, PartialEq)]
pub struct ParamFilter {
    path: Vec<String>,
    preds: Vec<ParamPred>,
    /// `mode: "insensitive"`: `equals` on a string and `string_*` compare lowercased (Unicode
    /// lowercase of both sides; the operands are lowered once at parse). `not` and `array_*`
    /// stay exact.
    insensitive: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum ParamPred {
    StartsWith(Vec<Value>),
    EndsWith(Vec<Value>),
    Contains(Vec<Value>),
    Equals(Value),
    Not(Value),
    StrContains(String),
    StrStarts(String),
    StrEnds(String),
}

/// The values of an `array_*` operand: an array as its values (at most 16, at least one),
/// any other value as itself.
fn operand(v: &Value) -> Option<Vec<Value>> {
    match v {
        Value::Array(a) if !a.is_empty() && a.len() <= 16 => Some(a.clone()),
        Value::Array(_) => None,
        x => Some(vec![x.clone()]),
    }
}

impl ParamFilter {
    /// The filter `s` serves, or `None` when stock's answer (no filter) applies.
    pub fn parse(s: &str) -> Option<ParamFilter> {
        if s.len() > 8 * 1024 {
            return None;
        }
        let v: Value = serde_json::from_str(s).ok()?;
        let o = v.as_object()?;
        let mut f = ParamFilter {
            path: Vec::new(),
            preds: Vec::new(),
            insensitive: false,
        };
        for (k, x) in o {
            let text = || x.as_str().map(str::to_owned);
            let p = match k.as_str() {
                "path" => {
                    let a = x.as_array().filter(|a| a.len() <= 16)?;
                    f.path = a
                        .iter()
                        .map(|e| match e {
                            Value::String(s) => Some(s.clone()),
                            Value::Number(n) => n.as_u64().map(|n| n.to_string()),
                            _ => None,
                        })
                        .collect::<Option<_>>()?;
                    continue;
                }
                "mode" => {
                    f.insensitive = match x.as_str()? {
                        "insensitive" => true,
                        "default" => false,
                        _ => return None,
                    };
                    continue;
                }
                "array_starts_with" => ParamPred::StartsWith(operand(x)?),
                "array_ends_with" => ParamPred::EndsWith(operand(x)?),
                "array_contains" => ParamPred::Contains(operand(x)?),
                "equals" => ParamPred::Equals(x.clone()),
                "not" => ParamPred::Not(x.clone()),
                "string_contains" => ParamPred::StrContains(text()?),
                "string_starts_with" => ParamPred::StrStarts(text()?),
                "string_ends_with" => ParamPred::StrEnds(text()?),
                _ => return None,
            };
            f.preds.push(p);
        }
        if f.insensitive {
            for p in &mut f.preds {
                match p {
                    ParamPred::StrContains(x) | ParamPred::StrStarts(x) | ParamPred::StrEnds(x) => {
                        *x = x.to_lowercase();
                    }
                    ParamPred::Equals(Value::String(x)) => *x = x.to_lowercase(),
                    _ => {}
                }
            }
        }
        (!f.preds.is_empty()).then_some(f)
    }

    /// [`ParamFilter::parse`] of an optional argument, marking the request when the argument
    /// is ignored (`parametersFilterIgnored`).
    pub fn arg(ctx: &async_graphql::Context<'_>, s: Option<&str>) -> Option<ParamFilter> {
        let s = s?;
        let f = ParamFilter::parse(s);
        if f.is_none() {
            crate::flags::mark(ctx, crate::flags::Flag::ParametersFilterIgnored);
        }
        f
    }

    pub fn matches(&self, params: &Value) -> bool {
        let mut t = params;
        for k in &self.path {
            let next = match t {
                Value::Array(a) => k.parse::<usize>().ok().and_then(|i| a.get(i)),
                Value::Object(o) => o.get(k),
                _ => None,
            };
            match next {
                Some(n) => t = n,
                None => return false,
            }
        }
        let folded = if self.insensitive {
            t.as_str().map(str::to_lowercase)
        } else {
            None
        };
        let text = folded.as_deref().or_else(|| t.as_str());
        self.preds.iter().all(|p| match p {
            ParamPred::StartsWith(x) => t
                .as_array()
                .is_some_and(|a| a.len() >= x.len() && x.iter().zip(a).all(|(x, y)| x == y)),
            ParamPred::EndsWith(x) => t.as_array().is_some_and(|a| {
                a.len() >= x.len() && x.iter().rev().zip(a.iter().rev()).all(|(x, y)| x == y)
            }),
            ParamPred::Contains(x) => t
                .as_array()
                .is_some_and(|a| x.iter().all(|x| a.contains(x))),
            ParamPred::Equals(Value::String(x)) if self.insensitive => text == Some(x.as_str()),
            ParamPred::Equals(x) => t == x,
            ParamPred::Not(x) => t != x,
            ParamPred::StrContains(x) => text.is_some_and(|s| s.contains(x.as_str())),
            ParamPred::StrStarts(x) => text.is_some_and(|s| s.starts_with(x.as_str())),
            ParamPred::StrEnds(x) => text.is_some_and(|s| s.ends_with(x.as_str())),
        })
    }

    /// The first parameter every match has when it is a string (an account reference
    /// candidate): `array_starts_with` at the root, or `equals` on `path: ["0"]`.
    pub fn first_str(&self) -> Option<&str> {
        self.preds
            .iter()
            .find_map(|p| match (p, self.path.as_slice()) {
                (ParamPred::StartsWith(x), []) => x.first().and_then(Value::as_str),
                // Insensitive: the stored name's case is unknown, so no exact posting source.
                (ParamPred::Equals(x), [z]) if z == "0" && !self.insensitive => x.as_str(),
                _ => None,
            })
    }
}

/// How one tx turns into list items.
#[derive(Debug, Clone)]
pub enum Rows {
    /// The tx itself; `sender` keeps only txs whose `meta.sender` is it; `nft` keeps only txs
    /// with an event of an NFT ledger; `module` keeps only txs with an event of that module
    /// (stock's `fungibleName` rule beside `requestKey` or `blockHash`).
    Txs {
        sender: Option<String>,
        nft: bool,
        module: Option<String>,
        /// Keep coinbase txs too (`transactions(isCoinbase: true)`, as stock: its
        /// `t.sender != 'coinbase'` condition is dropped, nothing else changes).
        coinbase: bool,
    },
    /// Its events (named `qual` when given: `Block.events` lists them all; of `module` when
    /// given, the ZelCore `events(moduleName)` extension), with the optional `orderIndex` and
    /// parameter filters.
    Events {
        qual: Option<String>,
        module: Option<String>,
        order_index: Option<i64>,
        params: Option<ParamFilter>,
    },
    /// Its transfers, of `module` and with `account` on a side when given; its NFT
    /// transfers instead with `nft` (ZelCore `transfers(isNFT: true)`).
    Transfers {
        module: Option<String>,
        account: Option<String>,
        nft: bool,
    },
}

/// One list item: a tx, or the event or transfer at index `i` of it.
#[derive(Debug, Clone)]
pub enum Item {
    Tx(Arc<TxData>),
    Event(Arc<TxData>, usize),
    /// The transfer and, when preloaded, the other half of a cross-chain transfer.
    Transfer(Arc<TxData>, usize, Option<XHalf>),
    /// The NFT transfer at index `i` of `nfts`.
    Nft(Arc<TxData>, usize),
}

/// A preloaded `crossChainTransfer`: `None` when there is no other half (yet).
pub type XHalf = Option<(Arc<TxData>, usize)>;

fn sub_of(pos: usize) -> u16 {
    u16::try_from(pos).unwrap_or(u16::MAX)
}

impl Rows {
    /// Whether a count must decode records (one key is not one item).
    fn needs_record(&self) -> bool {
        !matches!(
            self,
            Rows::Txs {
                sender: None,
                nft: false,
                module: None,
                coinbase: _,
            }
        )
    }

    pub fn rows(&self, d: &Arc<TxData>) -> Vec<(u16, Item)> {
        match self {
            Rows::Txs {
                sender,
                nft,
                module,
                coinbase,
            } => {
                if d.is_coinbase() && !coinbase {
                    return vec![];
                }
                if sender.as_deref().is_some_and(|s| d.sender() != Some(s)) {
                    return vec![];
                }
                if *nft && !d.evs.iter().any(|e| kdx_hot::nft::is_ledger(&e.module)) {
                    return vec![];
                }
                if module
                    .as_deref()
                    .is_some_and(|m| !d.evs.iter().any(|e| e.module == m))
                {
                    return vec![];
                }
                vec![(0, Item::Tx(d.clone()))]
            }
            Rows::Events {
                qual,
                module,
                order_index,
                params,
            } => d
                .evs
                .iter()
                .enumerate()
                .filter(|(_, e)| {
                    qual.as_deref().is_none_or(|q| e.qual_name == q)
                        && module.as_deref().is_none_or(|m| e.module == m)
                        && order_index.is_none_or(|o| shapes::ev_idx(d.key(), e.pos) == o)
                        && params.as_ref().is_none_or(|p| p.matches(&e.params))
                })
                .map(|(i, e)| (sub_of(e.pos), Item::Event(d.clone(), i)))
                .collect(),
            Rows::Transfers {
                module,
                account,
                nft: true,
            } => d
                .nfts
                .iter()
                .enumerate()
                .filter(|(_, n)| {
                    let t = &n.tr;
                    module.as_deref().is_none_or(|m| t.token == m)
                        && account.as_deref().is_none_or(|a| t.from == a || t.to == a)
                })
                .map(|(i, n)| (sub_of(n.tr.pos), Item::Nft(d.clone(), i)))
                .collect(),
            Rows::Transfers {
                module,
                account,
                nft: false,
            } => d
                .trs
                .iter()
                .enumerate()
                .filter(|(_, t)| {
                    module.as_deref().is_none_or(|m| t.token == m)
                        && account.as_deref().is_none_or(|a| t.from == a || t.to == a)
                })
                .map(|(i, t)| (sub_of(t.pos), Item::Transfer(d.clone(), i, None)))
                .collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ListSpec {
    pub source: SourceSpec,
    pub filter: KeyFilter,
    pub rows: Rows,
}

// ---------------------------------------------------------------------------------------
// Key sources

enum Src {
    Post(Family, u64),
    /// Keys in both posting lists (a merge-intersection of two newest-first walks).
    And((Family, u64), (Family, u64)),
    /// Keys in the first posting list and in any of the others (an intersection with a
    /// union, newest first; the others are never empty).
    AndAny((Family, u64), Vec<(Family, u64)>),
    /// The copies of a request key, only the one at `(chain, height)` when given.
    Rk(Hash32, Option<(u8, u32)>),
    Block(u8, u32),
    Heights,
    Empty,
}

/// The key source and row rule of `spec` in `view`. A sender source on a sender-ready view
/// reads the `sndr` postings, which hold exactly the txs a sender filter keeps, so its rows
/// drop that filter (a count is then a key-only walk). Otherwise it is the old path: the
/// account's `acct` (or `xfer`) postings with the rows' sender filter.
fn plan(view: &View, spec: &ListSpec) -> ApiResult<(Src, Rows)> {
    let sender = matches!(
        spec.source,
        SourceSpec::Sndr(_) | SourceSpec::SndrXfer { .. }
    );
    if sender && view.sender_ready()? {
        let rows = match &spec.rows {
            Rows::Txs {
                sender: _,
                nft,
                module,
                coinbase,
            } => Rows::Txs {
                sender: None,
                nft: *nft,
                module: module.clone(),
                coinbase: *coinbase,
            },
            r => r.clone(),
        };
        return Ok((resolve_sndr(view, &spec.source), rows));
    }
    let src = resolve(view, &spec.source)?;
    Ok((nft_narrowed(view, src, &spec.rows), spec.rows.clone()))
}

/// An account's NFT transfers (`transfers(accountName, isNFT: true)`) read only the account's
/// txs that also hold a ledger `TRANSFER` event: the account postings intersected with the
/// event-name postings of each trusted ledger's `TRANSFER`. Every NFT row is such an event in
/// a tx the account postings hold, so the keys that give rows, their order and their
/// cursors are the same; the txs without one are skipped before any is loaded. A store
/// without a ledger `TRANSFER` event answers empty at once.
fn nft_narrowed(view: &View, src: Src, rows: &Rows) -> Src {
    let (Rows::Transfers { nft: true, .. }, Src::Post(Family::Acct, a)) = (rows, &src) else {
        return src;
    };
    #[cfg(feature = "test-hooks")]
    if !test_hooks::NARROWING.load(std::sync::atomic::Ordering::Relaxed) {
        return src;
    }
    let d = view.dict();
    let evs: Vec<(Family, u64)> = kdx_hot::nft::ledgers()
        .iter()
        .filter_map(|l| d.find(DictKind::EventName, &format!("{l}.TRANSFER")))
        .map(|id| (Family::Evt, u64::from(id)))
        .collect();
    if evs.is_empty() {
        return Src::Empty;
    }
    Src::AndAny((Family::Acct, *a), evs)
}

/// Tokens of one account whose transfer postings a walk merges ([`xfer_narrowed`]).
pub const MAX_XFER_LISTS: usize = 64;

/// An account's fungible transfers of every token (`transfers(accountName)` without
/// `fungibleName`) read only the account's txs that also hold a transfer of the account's:
/// the account postings intersected with its `xfer` postings of each token it has any of.
/// Every row of such a tx is one of those transfers, so the keys that give rows, their order
/// and their cursors are the same. The txs without one are skipped before any is loaded: a
/// miner's coinbases without events (mainnet01 has them long after the events fork) sit
/// below its oldest transfer in the hundreds of thousands, and `last: 1`, or the
/// `first`/`after` page that reaches that transfer, loaded each of them. An account with
/// transfers of more than [`MAX_XFER_LISTS`] tokens keeps its account postings.
fn xfer_narrowed(view: &View, src: Src, rows: &Rows) -> ApiResult<Src> {
    let (
        Rows::Transfers {
            nft: false,
            module: None,
            account: Some(_),
        },
        &Src::Post(Family::Acct, a),
    ) = (rows, &src)
    else {
        return Ok(src);
    };
    #[cfg(feature = "test-hooks")]
    if !test_hooks::XFER_NARROWING.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(src);
    }
    let Ok(acct) = u32::try_from(a) else {
        return Ok(src);
    };
    let (lo, hi) = (xfer_entity(acct, 0), xfer_entity(acct, u32::MAX));
    let Some(lists) = view.entities_in(Family::Xfer, lo, hi, MAX_XFER_LISTS)? else {
        return Ok(src);
    };
    if lists.is_empty() {
        return Ok(Src::Empty);
    }
    let lists = lists.into_iter().map(|e| (Family::Xfer, e)).collect();
    Ok(Src::AndAny((Family::Acct, a), lists))
}

/// The record pre-check of an account's narrowed NFT walk ([`nft_narrowed`]): a key of the
/// intersection is a tx where the account is named somewhere and a trusted ledger's
/// `TRANSFER` is emitted, but most such txs move another account's NFT (a busy account that
/// pays or receives coin in a marketplace's txs). Loading each one (its block, its `cmd`,
/// its whole output) to find no row is the cost of an empty page; the pre-check reads the tx
/// record alone and skips the tx when none of its events can give a row.
struct NftCheck {
    account: String,
    /// The event-name ids of the trusted ledgers' `TRANSFER` (the plan's `evt` lists).
    names: Vec<u32>,
}

impl NftCheck {
    /// The pre-check of `src` and `rows`: an account's NFT transfers on the narrowed plan.
    fn of(src: &Src, rows: &Rows) -> Option<NftCheck> {
        #[cfg(feature = "test-hooks")]
        if !test_hooks::PRECHECK.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let (
            Rows::Transfers {
                nft: true,
                account: Some(a),
                ..
            },
            Src::AndAny((Family::Acct, _), evs),
        ) = (rows, src)
        else {
            return None;
        };
        let names = evs
            .iter()
            .map(|(f, e)| {
                (*f == Family::Evt)
                    .then(|| u32::try_from(*e).ok())
                    .flatten()
            })
            .collect::<Option<Vec<u32>>>()?;
        Some(NftCheck {
            account: a.clone(),
            names,
        })
    }

    /// The record of `k` when the tx may give a row (`load` then reads it from here, not
    /// again), `None` when it gives none. A row is a 4-parameter trusted-ledger `TRANSFER`
    /// event of the rendered output whose `from` or `to` is the account ([`nft_transfers`],
    /// [`Rows::rows`]). The rendered events are the typed ones, in order, unless the record
    /// keeps its raw output or an `extra` map (those keep the full load). A rendered event's
    /// qualified name is its event-name dict string, so an event outside `names` is not a
    /// trusted ledger's `TRANSFER`. An event whose dict names do not resolve or a candidate
    /// whose params do not decode keeps the full load (and its error); a missing record
    /// gives no row either way.
    ///
    /// A corrupt record whose non-ledger event params do not decode (one the full load would
    /// have failed on) is now skipped, as those params are never read here. That happens
    /// only on a corrupt store.
    fn screen(&self, view: &View, k: TxKey, rec: Option<TxRecord>) -> ApiResult<Option<TxRecord>> {
        let rec = match rec {
            Some(r) => r,
            None => match view.tx(k)? {
                Some(r) => r,
                None => return Ok(None),
            },
        };
        if rec.raw_output.is_some() || rec.extra.is_some() {
            return Ok(Some(rec));
        }
        let d = view.dict();
        let may = rec.events.iter().any(|e| {
            if d.name(DictKind::Module, e.module).is_none()
                || d.name(DictKind::EventName, e.name).is_none()
                || d.name(DictKind::ModuleHash, e.module_hash).is_none()
            {
                return true;
            }
            if !self.names.contains(&e.name) {
                return false;
            }
            match kdx_types::value::from_slice(&e.params, &d) {
                Ok(Value::Array(p)) => {
                    p.len() == 4
                        && [&p[1], &p[2]]
                            .iter()
                            .any(|s| s.as_str() == Some(self.account.as_str()))
                }
                Ok(_) => false,
                Err(_) => true,
            }
        });
        #[cfg(feature = "test-hooks")]
        if !may {
            test_hooks::SKIPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(may.then_some(rec))
    }
}

/// The most keys the narrowed NFT page walks read ahead at once ([`Ahead`]), as the count
/// walk ([`COUNT_PREFETCH`]).
const NFT_READ_AHEAD: usize = COUNT_PREFETCH;
/// The first read-ahead batch of a page walk: a page the first candidates fill reads few
/// records it does not need.
const NFT_READ_AHEAD_FIRST: usize = 8;

/// The keys of a narrowed NFT page walk ([`NftCheck`]) with their frozen tx records read
/// ahead in batches, so that the cold reads of a sparse page overlap (one advisory
/// read-ahead of the batch's compressed rows) and the records sharing a compressed row
/// decompress it once, instead of one cold read and one decompress per key.
///
/// It yields what the key walk yields, in its order (an error in its place): only the
/// records change from `None` to the record [`View::tx`] reads, which [`NftCheck::screen`]
/// would read itself. A record the batch did not read (hot, missing, unreadable, or past
/// `until`) stays `None` and the walk reads it as before, with its error. The batch grows
/// from [`NFT_READ_AHEAD_FIRST`] keys, doubling up to [`NFT_READ_AHEAD`]: at most twice
/// the keys walked plus the first batch are read ahead, and a page the first candidates
/// fill reads little more than before. `on: false` passes the keys through one by one.
/// The key walk is fused: a batch that ended it is not polled again.
struct Ahead<'v, I> {
    view: &'v View,
    it: std::iter::Fuse<I>,
    buf: std::collections::VecDeque<ApiResult<(TxKey, Option<TxRecord>)>>,
    size: usize,
    on: bool,
    until: Instant,
}

impl<'v, I: Iterator<Item = ApiResult<(TxKey, Option<TxRecord>)>>> Ahead<'v, I> {
    fn new(view: &'v View, it: I, on: bool, until: Instant) -> Self {
        #[cfg(feature = "test-hooks")]
        let on = on && test_hooks::READ_AHEAD.load(Ordering::Relaxed);
        Ahead {
            view,
            it: it.fuse(),
            buf: std::collections::VecDeque::new(),
            size: NFT_READ_AHEAD_FIRST,
            on,
            until,
        }
    }

    /// The next batch of keys (one key when off), with the records read ahead.
    fn fill(&mut self) {
        let n = if self.on { self.size } else { 1 };
        while self.buf.len() < n {
            match self.it.next() {
                None => break,
                Some(r) => {
                    let failed = r.is_err();
                    self.buf.push_back(r);
                    if failed {
                        break;
                    }
                }
            }
        }
        if !self.on {
            return;
        }
        self.size = (self.size * 2).min(NFT_READ_AHEAD);
        let want: Vec<TxKey> = self
            .buf
            .iter()
            .filter_map(|r| match r {
                Ok((k, None)) => Some(*k),
                _ => None,
            })
            .collect();
        if want.is_empty() {
            return;
        }
        // Advisory: a failed read-ahead leaves the reads to the walk.
        let _ = self.view.prefetch_txs(want.iter().copied());
        let mut recs = self.view.txs_ahead(&want, self.until).into_iter();
        for r in self.buf.iter_mut() {
            if let Ok((_, rec @ None)) = r {
                *rec = recs.next().flatten();
            }
        }
    }
}

impl<I: Iterator<Item = ApiResult<(TxKey, Option<TxRecord>)>>> Iterator for Ahead<'_, I> {
    type Item = ApiResult<(TxKey, Option<TxRecord>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            self.fill();
        }
        self.buf.pop_front()
    }
}

/// The `sndr` source of a sender spec (the view is sender-ready).
fn resolve_sndr(view: &View, s: &SourceSpec) -> Src {
    let d = view.dict();
    match s {
        SourceSpec::Sndr(a) => match d.find(DictKind::Account, a) {
            Some(id) => Src::Post(Family::Sndr, u64::from(id)),
            None => Src::Empty,
        },
        SourceSpec::SndrXfer { account, module } => match (
            d.find(DictKind::Account, account),
            d.find(DictKind::Module, module),
        ) {
            (Some(a), Some(m)) => Src::And(
                (Family::Sndr, u64::from(a)),
                (Family::Xfer, xfer_entity(a, m)),
            ),
            _ => Src::Empty,
        },
        _ => Src::Empty,
    }
}

fn resolve(view: &View, s: &SourceSpec) -> ApiResult<Src> {
    let d = view.dict();
    Ok(match s {
        SourceSpec::Acct(a) | SourceSpec::Sndr(a) => match d.find(DictKind::Account, a) {
            Some(id) => Src::Post(Family::Acct, u64::from(id)),
            None => Src::Empty,
        },
        SourceSpec::Xfer { account, module } | SourceSpec::SndrXfer { account, module } => {
            match (
                d.find(DictKind::Account, account),
                d.find(DictKind::Module, module),
            ) {
                (Some(a), Some(m)) => Src::Post(Family::Xfer, xfer_entity(a, m)),
                _ => Src::Empty,
            }
        }
        SourceSpec::EvtName(q) => match d.find(DictKind::EventName, q) {
            Some(id) => Src::Post(Family::Evt, u64::from(id)),
            None => Src::Empty,
        },
        SourceSpec::Pk(pk) => match d.find(DictKind::PubKey, pk) {
            Some(id) => Src::Post(Family::Pk, u64::from(id)),
            None => Src::Empty,
        },
        SourceSpec::AcctOrEvt { account, qual } => match d.find(DictKind::Account, account) {
            Some(id) => Src::Post(Family::Acct, u64::from(id)),
            None => match d.find(DictKind::EventName, qual) {
                Some(id) => Src::Post(Family::Evt, u64::from(id)),
                None => Src::Empty,
            },
        },
        SourceSpec::Rk { rk: None, .. } => Src::Empty,
        SourceSpec::Rk {
            rk: Some(rk),
            block: None,
        } => Src::Rk(*rk, None),
        // The store keeps the canonical chain only: a hash names one (chain, height).
        SourceSpec::Rk {
            rk: Some(rk),
            block: Some(h),
        } => match view.block_by_hash(h)? {
            Some((c, height, _)) => Src::Rk(*rk, Some((c, height))),
            None => Src::Empty,
        },
        SourceSpec::Block(h) => match view.block_by_hash(h)? {
            Some((c, height, _)) => Src::Block(c, height),
            None => Src::Empty,
        },
        SourceSpec::Heights => Src::Heights,
    })
}

/// Highest height allowed per chain by `minimumDepth` (chains without a tip allow none).
struct Caps(Option<HashMap<u8, Option<u32>>>);

impl Caps {
    fn of(view: &View, f: &KeyFilter) -> ApiResult<Caps> {
        let Some(depth) = f.depth else {
            return Ok(Caps(None));
        };
        let mut m = HashMap::new();
        for (c, h, _) in view.chain_tips()? {
            m.insert(c, h.checked_sub(depth));
        }
        Ok(Caps(Some(m)))
    }
    fn allows(&self, k: TxKey) -> bool {
        match &self.0 {
            None => true,
            Some(m) => m
                .get(&k.chain())
                .copied()
                .flatten()
                .is_some_and(|max| k.height() <= max),
        }
    }
    fn max(&self) -> Option<u32> {
        self.0
            .as_ref()
            .map(|m| m.values().filter_map(|x| *x).max().unwrap_or(0))
    }
}

/// Bounds of one walk: keys at or below `upto`, heights at or above `min_h`.
#[derive(Debug, Clone, Copy, Default)]
struct Bounds {
    upto: Option<TxKey>,
    min_h: Option<u32>,
    /// When a walk that skips keys internally (the `sndr` ∩ `xfer` intersection) must give
    /// up with [`ApiError::Deadline`]: the page's scan window or the count's budget.
    until: Option<Instant>,
    /// The coinbase is the first row of its block ([`coinbase_first`]): keys compare by
    /// [`rank`] and the walk yields each block's coinbase before its user txs.
    cb_first: bool,
}

/// Whether `spec`'s newest-first walk puts each block's coinbase before its user txs:
/// `transactions(isCoinbase: true)`, as stock orders by creation time and the coinbase has the
/// block's. A list of one block is already in node order, the
/// coinbase first ([`run_page`]), and lists without the flag have no coinbase rows, so both keep
/// the TxKey order and their cursors.
fn coinbase_first(spec: &ListSpec) -> bool {
    matches!(spec.rows, Rows::Txs { coinbase: true, .. })
        && !matches!(spec.source, SourceSpec::Block(_))
}

/// Position a coinbase row takes in a [`coinbase_first`] walk: above every user tx of its block
/// (no block holds `u16::MAX` txs). Its page cursor carries this key, so `after` and `before`
/// compare it in the walk's order; the cursor's block fingerprint reads only height and chain.
/// User txs keep their own key, so their cursors are the ones the list without the flag gives.
fn rank(k: TxKey, cb_first: bool) -> TxKey {
    if cb_first && k.is_coinbase() {
        TxKey::new(k.height(), k.chain(), u16::MAX)
    } else {
        k
    }
}

/// A newest-first key walk with each block's coinbase moved before the block's user txs. The
/// source yields a block's keys together and its coinbase (position 0) last, so this holds back
/// at most one block's user keys. An error passes through after the keys held back.
struct CoinbaseFirst<'v> {
    inner: KeySource<'v>,
    held: Vec<(TxKey, Option<TxRecord>)>,
    out: std::collections::VecDeque<ApiResult<(TxKey, Option<TxRecord>)>>,
}

impl Iterator for CoinbaseFirst<'_> {
    type Item = ApiResult<(TxKey, Option<TxRecord>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let block = |k: TxKey| (k.height(), k.chain());
        while self.out.is_empty() {
            match self.inner.next() {
                None => {
                    self.out.extend(self.held.drain(..).map(Ok));
                    break;
                }
                Some(Err(e)) => {
                    self.out.extend(self.held.drain(..).map(Ok));
                    self.out.push_back(Err(e));
                }
                Some(Ok((k, r))) => {
                    if self
                        .held
                        .first()
                        .is_some_and(|(h, _)| block(*h) != block(k))
                    {
                        self.out.extend(self.held.drain(..).map(Ok));
                    }
                    if k.is_coinbase() {
                        self.out.push_back(Ok((k, r)));
                        self.out.extend(self.held.drain(..).map(Ok));
                    } else {
                        self.held.push((k, r));
                    }
                }
            }
        }
        self.out.pop_front()
    }
}

type KeySource<'v> = Box<dyn Iterator<Item = ApiResult<(TxKey, Option<TxRecord>)>> + 'v>;

fn opt_max(a: Option<u32>, b: Option<u32>) -> Option<u32> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (x, y) => x.or(y),
    }
}

fn opt_min(a: Option<u32>, b: Option<u32>) -> Option<u32> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, y) => x.or(y),
    }
}

/// The exclusive posting bound of a walk that lists keys up to and including `upto`: the next
/// tx position after it (a TxKey keeps the position in bits 8..24), as the native walk bounds
/// a cursor (`kdx_api::native`). A page that ended inside a tx resumes at that tx's next row,
/// so the tx itself must stay in the walk. The bound was `upto + 1`, which is not a
/// tx key: the frozen half of `View::postings` looked it up by its (height, chain, position),
/// found the cursor's own tx and stopped below it, so the rest of a frozen tx was dropped and
/// the page resumed at the next tx. `View::postings` now keeps that tx for such a bound too.
fn through_tx(upto: TxKey) -> TxKey {
    TxKey(upto.0.saturating_add(1 << 8))
}

/// The height bounds of a walk (`f`'s, the walk's and the depth caps') and the key-level
/// filter every walk applies: [`keys`] newest first and [`oldest_keys`] oldest first.
fn key_rule<'v>(
    f: KeyFilter,
    caps: &'v Caps,
    b: Bounds,
) -> (Option<u32>, Option<u32>, impl Fn(TxKey) -> bool + Copy + 'v) {
    let min_h = opt_max(f.min_h, b.min_h);
    let max_h = opt_min(f.max_h, caps.max());
    let keep = move |k: TxKey| {
        (!f.user_only || !k.is_coinbase())
            && f.chain.is_none_or(|c| k.chain() == c)
            && min_h.is_none_or(|m| k.height() >= m)
            && max_h.is_none_or(|m| k.height() <= m)
            && b.upto.is_none_or(|u| rank(k, b.cb_first) <= u)
            && caps.allows(k)
    };
    (min_h, max_h, keep)
}

/// Candidate keys of a plain posting source, **oldest first**, from `from` (inclusive) on,
/// with the same key-level filters as [`keys`]: the keys [`keys`] lists at or above `from`,
/// in reverse. `None` for a source with no oldest-first walk: a sender intersection, a
/// [`coinbase_first`] walk (its order is not TxKey order) and the listed or height sources,
/// which keep the newest-first collection.
fn oldest_keys<'v>(
    view: &'v View,
    src: &Src,
    f: KeyFilter,
    caps: &'v Caps,
    from: Option<TxKey>,
    cb_first: bool,
    until: Option<Instant>,
) -> ApiResult<Option<Box<dyn Iterator<Item = ApiResult<TxKey>> + 'v>>> {
    if cb_first || !matches!(src, Src::Post(..) | Src::AndAny(..)) {
        return Ok(None);
    }
    let b = Bounds {
        min_h: from.map(|k| k.height()),
        ..Bounds::default()
    };
    let (min_h, max_h, keep) = key_rule(f, caps, b);
    let start = TxKey::new(min_h.unwrap_or(0), 0, 0).max(from.unwrap_or_default());
    let walk: KeyIter<'v> = match src {
        // An account's NFT or fungible transfers: the same narrowed source as the
        // newest-first walk (the account's keys that a trusted ledger's `TRANSFER` postings,
        // or the account's own transfer postings, also hold), intersected oldest first (the frozen ranges in bulk, the hot part with seeks), so
        // the txs without one are neither read one by one nor loaded.
        Src::AndAny((fa, ea), others) => {
            // The frozen ranges in bulk, then the hot part from its floor with seeks.
            let (frozen, hot_from): (KeyIter<'v>, TxKey) = if bulk() {
                (
                    view.frozen_and_any_oldest_from((*fa, *ea), others.clone(), start, until)?,
                    start.max(TxKey::new(view.hot_floor(), 0, 0)),
                )
            } else {
                (Box::new(std::iter::empty()), start)
            };
            let mut any = Vec::with_capacity(others.len());
            for (fb, eb) in others {
                any.push(PostWalk::asc(view, *fb, *eb, hot_from)?);
            }
            Box::new(fuse_err(frozen.chain(Intersect::with_until(
                PostWalk::asc(view, *fa, *ea, hot_from)?,
                Union::new(any, Order::Asc),
                Order::Asc,
                until,
            ))))
        }
        Src::Post(fam, entity) => view.postings_oldest(*fam, *entity, min_h.unwrap_or(0))?,
        _ => return Ok(None),
    };
    let walk = walk
        // Ascending: past `max_h` no key can be kept.
        .take_while(move |r| {
            r.as_ref()
                .map_or(true, |k| max_h.is_none_or(|m| k.height() <= m))
        })
        .filter(move |r| {
            r.as_ref()
                .map_or(true, |k| from.is_none_or(|c| *k >= c) && keep(*k))
        });
    Ok(Some(Box::new(walk)))
}

/// Candidate keys, newest first, with every key-level filter applied.
fn keys<'v>(
    view: &'v View,
    src: &Src,
    f: KeyFilter,
    caps: &'v Caps,
    b: Bounds,
) -> ApiResult<KeySource<'v>> {
    let (min_h, max_h, keep) = key_rule(f, caps, b);
    let listed = |mut v: Vec<(TxKey, TxRecord)>| -> KeySource<'v> {
        v.retain(|(k, _)| keep(*k));
        v.sort_by_key(|(k, _)| std::cmp::Reverse(*k));
        Box::new(v.into_iter().map(|(k, r)| Ok((k, Some(r)))))
    };
    let walk: KeySource<'v> = match src {
        Src::Empty => Box::new(std::iter::empty()),
        Src::Post(fam, entity) => {
            let q = PostingQuery {
                min_height: min_h,
                max_height: max_h,
                chain: f.chain,
                before: b.upto.map(through_tx),
            };
            Box::new(
                view.postings(*fam, *entity, q)?
                    .filter(move |r| r.as_ref().map_or(true, |k| keep(*k)))
                    .map(|r| r.map(|k| (k, None))),
            )
        }
        Src::And((fa, ea), (fb, eb)) => {
            // No chain in the walks' own filters: a list's keys of other chains would be
            // stepped inside one `next()`, past the seeks. `keep` drops them after the
            // intersection, before any is loaded.
            let q = PostingQuery {
                min_height: min_h,
                max_height: max_h,
                chain: None,
                before: b.upto.map(through_tx),
            };
            Box::new(
                Intersect::with_until(
                    PostWalk::desc(view, *fa, *ea, q)?,
                    PostWalk::desc(view, *fb, *eb, q)?,
                    Order::Desc,
                    b.until,
                )
                .filter(move |r| r.as_ref().map_or(true, |k| keep(*k)))
                .map(|r| r.map(|k| (k, None))),
            )
        }
        Src::AndAny((fa, ea), others) => {
            // No chain in the walks' own filters: a list's keys of other chains would be
            // stepped inside one `next()`, past the seeks. `keep` drops them after the
            // intersection, before any is loaded.
            let q = PostingQuery {
                min_height: min_h,
                max_height: max_h,
                chain: None,
                before: b.upto.map(through_tx),
            };
            // The hot part from its floor with seeks, then the frozen ranges in bulk.
            let (hq, frozen): (PostingQuery, KeyIter<'v>) = if bulk() {
                (
                    PostingQuery {
                        min_height: Some(min_h.unwrap_or(0).max(view.hot_floor())),
                        ..q
                    },
                    view.frozen_and_any((*fa, *ea), others.clone(), q, b.until)?,
                )
            } else {
                (q, Box::new(std::iter::empty()))
            };
            let mut any = Vec::with_capacity(others.len());
            for (fb, eb) in others {
                any.push(PostWalk::desc(view, *fb, *eb, hq)?);
            }
            Box::new(
                fuse_err(
                    Intersect::with_until(
                        PostWalk::desc(view, *fa, *ea, hq)?,
                        Union::new(any, Order::Desc),
                        Order::Desc,
                        b.until,
                    )
                    .chain(frozen),
                )
                .filter(move |r| r.as_ref().map_or(true, |k| keep(*k)))
                .map(|r| r.map(|k| (k, None))),
            )
        }
        Src::Rk(rk, at) => listed(
            view.txs_by_rk(rk)?
                .into_iter()
                .filter(|(k, _)| at.is_none_or(|(c, h)| k.chain() == c && k.height() == h))
                .collect(),
        ),
        Src::Block(c, h) => listed(
            view.block_txs(*c, *h)?
                .into_iter()
                .map(|r| (r.key, r))
                .collect(),
        ),
        Src::Heights => {
            let Some(top) = view.max_data_height()? else {
                return Ok(Box::new(std::iter::empty()));
            };
            let top = opt_min(Some(top), opt_min(max_h, b.upto.map(|u| u.height())));
            let top = top.unwrap_or(0);
            let floor = kdx_api::compat::store_floor(view).max(min_h.unwrap_or(0));
            let chains: Vec<u8> = match f.chain {
                Some(c) => vec![c],
                None => view.chain_tips()?.into_iter().map(|(c, _, _)| c).collect(),
            };
            let mut h = Some(top);
            let mut steps = 0u32;
            let mut buf: std::vec::IntoIter<(TxKey, TxRecord)> = Vec::new().into_iter();
            Box::new(std::iter::from_fn(move || loop {
                if let Some((k, r)) = buf.next() {
                    return Some(Ok((k, Some(r))));
                }
                let cur = h.filter(|x| *x >= floor && steps < MAX_HEIGHTS)?;
                h = cur.checked_sub(1);
                steps += 1;
                if let Err(e) = view.check_deadline() {
                    h = None;
                    return Some(Err(e));
                }
                let mut v = Vec::new();
                for &c in &chains {
                    match view.block_txs(c, cur) {
                        Ok(txs) => v.extend(txs.into_iter().map(|r| (r.key, r))),
                        Err(e) => {
                            h = None;
                            return Some(Err(e));
                        }
                    }
                }
                v.retain(|(k, _)| keep(*k));
                v.sort_by_key(|(k, _)| std::cmp::Reverse(*k));
                buf = v.into_iter();
            }))
        }
    };
    Ok(if b.cb_first {
        Box::new(CoinbaseFirst {
            inner: walk,
            held: Vec::new(),
            out: Default::default(),
        })
    } else {
        walk
    })
}

/// `it` up to and including its first error: a walk of two parts ends at an error of
/// the first instead of going on to the second.
fn fuse_err<'v>(
    it: impl Iterator<Item = ApiResult<TxKey>> + 'v,
) -> impl Iterator<Item = ApiResult<TxKey>> + 'v {
    let mut failed = false;
    it.map_while(move |r| {
        if failed {
            return None;
        }
        failed = r.is_err();
        Some(r)
    })
}

/// Whether the narrowed NFT plan intersects the frozen ranges in bulk
/// ([`View::frozen_and_any`]); always, but for the `test-hooks` switch that compares it
/// with the plan that seeks through them.
fn bulk() -> bool {
    #[cfg(feature = "test-hooks")]
    if !test_hooks::BULK.load(std::sync::atomic::Ordering::Relaxed) {
        return false;
    }
    true
}

/// Input keys the intersection walk reads between two looks at the clock.
const INTERSECT_CHECK: usize = 1024;

/// Keys a side of an intersection steps through before it seeks: a key a few entries on is
/// cheaper to step to than to seek, a far one is one seek.
const GALLOP: usize = 8;

/// Walk order of a key stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    /// Newest first (descending).
    Desc,
    /// Oldest first (ascending).
    Asc,
}

impl Order {
    /// Whether the walk reaches `a` before `b`.
    fn before(self, a: TxKey, b: TxKey) -> bool {
        match self {
            Order::Desc => a > b,
            Order::Asc => a < b,
        }
    }
}

/// A strictly monotonic key stream in one [`Order`] that can skip ahead.
trait SeekKeys: Iterator<Item = ApiResult<TxKey>> {
    /// Moves the stream so that its next key is the first one at `k` or after it in the
    /// walk order (`<= k` newest first, `>= k` oldest first); the keys between are not read.
    /// Called only with a `k` after every key the stream gave. `Ok(false)` when the stream
    /// cannot seek: the caller steps through it.
    fn seek(&mut self, k: TxKey) -> ApiResult<bool>;
}

/// One posting list read through the view, seekable: a seek reopens the walk at the key
/// ([`View::postings_at_or_below`] newest first, [`View::postings_oldest_from`] oldest
/// first), so the keys between are never read.
struct PostWalk<'v> {
    view: &'v View,
    fam: Family,
    entity: u64,
    q: PostingQuery,
    order: Order,
    it: KeyIter<'v>,
}

impl<'v> PostWalk<'v> {
    /// Newest first, with `q`'s filters.
    fn desc(view: &'v View, fam: Family, entity: u64, q: PostingQuery) -> ApiResult<Self> {
        Ok(PostWalk {
            it: view.postings(fam, entity, q)?,
            view,
            fam,
            entity,
            q,
            order: Order::Desc,
        })
    }

    /// Oldest first, from `from` (inclusive).
    fn asc(view: &'v View, fam: Family, entity: u64, from: TxKey) -> ApiResult<Self> {
        Ok(PostWalk {
            it: view.postings_oldest_from(fam, entity, from)?,
            view,
            fam,
            entity,
            q: PostingQuery::default(),
            order: Order::Asc,
        })
    }
}

impl Iterator for PostWalk<'_> {
    type Item = ApiResult<TxKey>;

    fn next(&mut self) -> Option<Self::Item> {
        #[cfg(feature = "test-hooks")]
        test_hooks::KEY_STEPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.it.next()
    }
}

impl SeekKeys for PostWalk<'_> {
    fn seek(&mut self, k: TxKey) -> ApiResult<bool> {
        #[cfg(feature = "test-hooks")]
        test_hooks::KEY_STEPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.it = match self.order {
            Order::Desc => self
                .view
                .postings_at_or_below(self.fam, self.entity, self.q, k)?,
            Order::Asc => self.view.postings_oldest_from(self.fam, self.entity, k)?,
        };
        Ok(true)
    }
}

/// A stream without a seek: an intersection steps through it.
#[cfg(test)]
struct Stepped<I>(I);

#[cfg(test)]
impl<I: Iterator<Item = ApiResult<TxKey>>> Iterator for Stepped<I> {
    type Item = ApiResult<TxKey>;
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }
}

#[cfg(test)]
impl<I: Iterator<Item = ApiResult<TxKey>>> SeekKeys for Stepped<I> {
    fn seek(&mut self, _: TxKey) -> ApiResult<bool> {
        Ok(false)
    }
}

/// The keys two key streams of one [`Order`] share, in that order. The first error ends it.
/// The side that is behind moves to the other side's key: it steps up to [`GALLOP`] keys,
/// then seeks, so the walk reads about the keys around the matches and the seeks between
/// them, not every key of the longer list. With `until`, the walk reads the clock every
/// [`INTERSECT_CHECK`] steps and ends with [`ApiError::Deadline`] once it has passed: a long
/// list that cannot seek is stepped inside one `next()`, so the caller's per-output-key
/// checks cannot bound it.
struct Intersect<A, B> {
    a: A,
    b: B,
    order: Order,
    done: bool,
    until: Option<Instant>,
    steps: usize,
}

/// Keys in any of several streams of one [`Order`], in that order, each once. An error
/// passes through and ends the walk. A seek moves every walk whose head is behind the key.
struct Union<I> {
    heads: Vec<(Option<TxKey>, I)>,
    order: Order,
    done: bool,
}

impl<I: Iterator<Item = ApiResult<TxKey>>> Union<I> {
    fn new(walks: Vec<I>, order: Order) -> Self {
        Union {
            heads: walks.into_iter().map(|w| (None, w)).collect(),
            order,
            done: false,
        }
    }
}

impl<I: Iterator<Item = ApiResult<TxKey>>> Iterator for Union<I> {
    type Item = ApiResult<TxKey>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let mut top: Option<TxKey> = None;
        for (head, walk) in &mut self.heads {
            if head.is_none() {
                match walk.next() {
                    Some(Ok(k)) => *head = Some(k),
                    Some(Err(e)) => {
                        self.done = true;
                        return Some(Err(e));
                    }
                    None => {}
                }
            }
            if let Some(k) = *head {
                top = Some(top.map_or(k, |t| if self.order.before(k, t) { k } else { t }));
            }
        }
        let Some(top) = top else {
            self.done = true;
            return None;
        };
        for (head, _) in &mut self.heads {
            if *head == Some(top) {
                *head = None;
            }
        }
        Some(Ok(top))
    }
}

impl<I: SeekKeys> SeekKeys for Union<I> {
    fn seek(&mut self, k: TxKey) -> ApiResult<bool> {
        if self.done {
            return Ok(true);
        }
        let mut all = true;
        for (head, walk) in &mut self.heads {
            // A head at `k` or after it is already the walk's next key.
            if head.is_some_and(|h| !self.order.before(h, k)) {
                continue;
            }
            *head = None;
            match walk.seek(k) {
                Ok(s) => all &= s,
                Err(e) => {
                    self.done = true;
                    return Err(e);
                }
            }
        }
        Ok(all)
    }
}

impl<A, B> Intersect<A, B> {
    #[cfg(test)]
    fn new(a: A, b: B) -> Self {
        Self::with_until(a, b, Order::Desc, None)
    }
    fn with_until(a: A, b: B, order: Order, until: Option<Instant>) -> Self {
        Intersect {
            a,
            b,
            order,
            done: false,
            until,
            steps: 0,
        }
    }
}

impl<A: SeekKeys, B: SeekKeys> Iterator for Intersect<A, B> {
    type Item = ApiResult<TxKey>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let r = intersect_next(
            &mut self.a,
            &mut self.b,
            self.order,
            self.until,
            &mut self.steps,
        );
        if !matches!(r, Some(Ok(_))) {
            self.done = true;
        }
        r
    }
}

/// The next key both streams hold (in `order`), an error, or `None` when one is exhausted.
/// Each step of either side counts towards the clock check; a seek is one step.
fn intersect_next(
    a: &mut impl SeekKeys,
    b: &mut impl SeekKeys,
    order: Order,
    until: Option<Instant>,
    steps: &mut usize,
) -> Option<ApiResult<TxKey>> {
    let mut tick = || {
        *steps += 1;
        (*steps).is_multiple_of(INTERSECT_CHECK) && until.is_some_and(|u| Instant::now() >= u)
    };
    if tick() {
        return Some(Err(ApiError::Deadline));
    }
    let mut x = match a.next()? {
        Ok(k) => k,
        Err(e) => return Some(Err(e)),
    };
    let mut y = match b.next()? {
        Ok(k) => k,
        Err(e) => return Some(Err(e)),
    };
    loop {
        if x == y {
            return Some(Ok(x));
        }
        // The side the walk reaches first cannot hold the other's key before it: it moves
        // to that key (the other side's key is never passed over).
        let a_behind = order.before(x, y);
        let r = if a_behind {
            advance(a, y, order, &mut tick)
        } else {
            advance(b, x, order, &mut tick)
        };
        let k = match r? {
            Ok(k) => k,
            Err(e) => return Some(Err(e)),
        };
        if a_behind {
            x = k;
        } else {
            y = k;
        }
    }
}

/// The first key of `s` at `to` or after it in `order`: up to [`GALLOP`] steps, then a seek
/// to `to` (a stream that cannot seek is stepped on). `tick` is read before each step and
/// ends the walk with [`ApiError::Deadline`] when it says so.
fn advance(
    s: &mut impl SeekKeys,
    to: TxKey,
    order: Order,
    tick: &mut impl FnMut() -> bool,
) -> Option<ApiResult<TxKey>> {
    let mut n = 0usize;
    loop {
        if tick() {
            return Some(Err(ApiError::Deadline));
        }
        if n == GALLOP {
            if let Err(e) = s.seek(to) {
                return Some(Err(e));
            }
        }
        n += 1;
        match s.next()? {
            Ok(k) if order.before(k, to) => {}
            r => return Some(r),
        }
    }
}

// ---------------------------------------------------------------------------------------
// Pages and counts

fn tx_cursor(view: &View, page: &Page<PageCursor>) -> ApiResult<Option<Cursor>> {
    match &page.cursor {
        None => Ok(None),
        Some(PageCursor::Tx(c)) => {
            c.check(view)?;
            Ok(Some(*c))
        }
        Some(PageCursor::Block(_)) => Err(ApiError::BadRequest("invalid cursor".into())),
    }
}

fn past(deadline: Instant, i: usize) -> ApiResult<()> {
    if i % CHECK_EVERY == CHECK_EVERY - 1 && Instant::now() >= deadline {
        return Err(ApiError::Deadline);
    }
    Ok(())
}

/// One page of `spec`, as `(cursor, item)` edges in list order.
///
/// A list of one block (`Block.events`, `Block.transactions`, a root list with `blockHash`)
/// is in the node's order: the coinbase first (the first leaf of the
/// payload's `outputsHash`, executed before the user txs), then the user txs in payload
/// order, each tx's rows by ascending position. That is the newest-first walk read from
/// the other end: a forward page is the backward page of the walk, reversed, with
/// `hasNextPage` and `hasPreviousPage` swapped (and the other way round). Cursors are the
/// same tokens. Every other list stays newest first ([`coinbase_first`] for the coinbase).
pub fn run_page(
    view: &View,
    spec: &ListSpec,
    page: &Page<PageCursor>,
    deadline: Instant,
    back_keys: usize,
) -> ApiResult<(Vec<(String, Item)>, PageInfo)> {
    if !matches!(spec.source, SourceSpec::Block(_)) {
        return run_page_desc(view, spec, page, deadline, back_keys);
    }
    let flipped = Page {
        dir: match page.dir {
            Dir::Forward => Dir::Backward,
            Dir::Backward => Dir::Forward,
        },
        ..page.clone()
    };
    let (mut edges, info) = run_page_desc(view, spec, &flipped, deadline, back_keys)?;
    edges.reverse();
    Ok((
        edges,
        PageInfo {
            start_cursor: info.end_cursor,
            end_cursor: info.start_cursor,
            has_next_page: info.has_previous_page,
            has_previous_page: info.has_next_page,
        },
    ))
}

/// `f` with its lowest height raised to the network's events fork when the rows are
/// transfers. A transfer row (fungible or NFT) is a `TRANSFER` event of the tx output, and
/// chainweb emits no events below that fork, so no tx there gives a row: the walk skips
/// those keys before loading any, and answers the same rows, order and cursors. An account
/// with a long pre-events history (a miner's coinbase txs, gas-only txs) no longer loads
/// each of them for nothing (`last: 1` read them all before its first row). A network this
/// build has no fork heights for keeps `f`.
fn events_floor(view: &View, rows: &Rows, f: KeyFilter) -> KeyFilter {
    if !matches!(rows, Rows::Transfers { .. }) {
        return f;
    }
    let Some(forks) = kdx_decode::receivers::network_forks(&view.genesis.network) else {
        return f;
    };
    KeyFilter {
        min_h: opt_max(f.min_h, Some(forks.events)),
        ..f
    }
}

/// One page of `spec` in the newest-first walk.
fn run_page_desc(
    view: &View,
    spec: &ListSpec,
    page: &Page<PageCursor>,
    deadline: Instant,
    back_keys: usize,
) -> ApiResult<(Vec<(String, Item)>, PageInfo)> {
    let cur = tx_cursor(view, page)?;
    let cb_first = coinbase_first(spec);
    let cursor = |d: &TxData, sub: u16| {
        let mut c = d.cursor(sub);
        c.key = rank(c.key, cb_first);
        c.encode()
    };
    let (src, rows) = plan(view, spec)?;
    let src = xfer_narrowed(view, src, &rows)?;
    let caps = Caps::of(view, &spec.filter)?;
    let filter = events_floor(view, &rows, spec.filter);
    let nft = NftCheck::of(&src, &rows);
    let mut blocks = Blocks::default();
    let mut walked: Vec<(String, Item)> = Vec::new();
    match page.dir {
        Dir::Forward => {
            let b = Bounds {
                upto: cur.map(|c| c.key),
                min_h: None,
                until: Some(deadline),
                cb_first,
            };
            let ks = keys(view, &src, filter, &caps, b)?;
            'k: for (i, kr) in Ahead::new(view, ks, nft.is_some(), deadline).enumerate() {
                past(deadline, i)?;
                let (k, rec) = kr?;
                let rec = match &nft {
                    Some(c) => match c.screen(view, k, rec)? {
                        Some(r) => Some(r),
                        None => continue,
                    },
                    None => rec,
                };
                let Some(d) = load(view, k, rec, &mut blocks)? else {
                    continue;
                };
                let mut rs = rows.rows(&d);
                rs.reverse();
                for (sub, it) in rs {
                    if cur.is_some_and(|c| c.key == rank(k, cb_first) && sub >= c.sub) {
                        continue;
                    }
                    walked.push((cursor(&d, sub), it));
                    if walked.len() > page.n {
                        break 'k;
                    }
                }
            }
        }
        Dir::Backward => {
            // A plain posting list reads from the cursor (or its oldest row) towards the
            // newest end and stops at the page: `last: N` costs N rows plus the rows the
            // filters drop, however far the newest row is (gql.transfers:1000551).
            let from = cur.map(|c| c.key);
            if let Some(asc) =
                oldest_keys(view, &src, filter, &caps, from, cb_first, Some(deadline))?
            {
                let asc = asc.map(|kr| kr.map(|k| (k, None)));
                'a: for (i, kr) in Ahead::new(view, asc, nft.is_some(), deadline).enumerate() {
                    past(deadline, i)?;
                    let (k, rec) = kr?;
                    let rec = match &nft {
                        Some(c) => match c.screen(view, k, rec)? {
                            Some(r) => Some(r),
                            None => continue,
                        },
                        None => None,
                    };
                    let Some(d) = load(view, k, rec, &mut blocks)? else {
                        continue;
                    };
                    for (sub, it) in rows.rows(&d) {
                        if cur.is_some_and(|c| c.key == k && sub <= c.sub) {
                            continue;
                        }
                        walked.push((cursor(&d, sub), it));
                        if walked.len() > page.n {
                            break 'a;
                        }
                    }
                }
                let (edges, info) = finish(walked, page, |e| e.0.clone());
                return Ok((edges.into_iter().map(|(_, e)| e).collect(), info));
            }
            // Other sources collect the keys between the cursor and the newest end first.
            let b = Bounds {
                upto: None,
                min_h: cur.map(|c| c.key.height()),
                until: Some(deadline),
                cb_first,
            };
            let mut ks = Vec::new();
            for (i, kr) in keys(view, &src, filter, &caps, b)?.enumerate() {
                past(deadline, i)?;
                let (k, _) = kr?;
                if cur.is_some_and(|c| rank(k, cb_first) < c.key) {
                    break;
                }
                ks.push(k);
                if ks.len() > back_keys {
                    return Err(ApiError::Unavailable(format!(
                        "last/before reaches more than {back_keys} txs: page with first/after"
                    )));
                }
            }
            'b: for (i, k) in ks.into_iter().rev().enumerate() {
                past(deadline, i)?;
                let Some(d) = load(view, k, None, &mut blocks)? else {
                    continue;
                };
                for (sub, it) in rows.rows(&d) {
                    if cur.is_some_and(|c| c.key == rank(k, cb_first) && sub <= c.sub) {
                        continue;
                    }
                    walked.push((cursor(&d, sub), it));
                    if walked.len() > page.n {
                        break 'b;
                    }
                }
            }
        }
    }
    let (edges, info) = finish(walked, page, |e| e.0.clone());
    Ok((edges.into_iter().map(|(_, e)| e).collect(), info))
}

/// How long a count walk the stored counts cannot answer runs at most: under the request
/// deadline, and long enough for the counts of a few seconds that stock answers.
pub const COUNT_SCAN_WINDOW: std::time::Duration = std::time::Duration::from_secs(4);

/// How long an unbounded decoding count waits for a [`CountWalks`] slot before it answers
/// `COUNT_TIMEOUT`.
pub const COUNT_SLOT_WAIT: std::time::Duration = std::time::Duration::from_millis(250);

/// The end of a count walk the stored counts cannot answer: the request deadline, or
/// `window` from `now` when that comes first.
pub fn count_until(until: Instant, now: Instant, window: std::time::Duration) -> Instant {
    until.min(now + window)
}

/// The gate of unbounded `totalCount` walks that decode records (the heavy path): at most
/// one per client, and `cap` in the process. A walk scoped to one block or one request key
/// never takes it.
#[derive(Debug)]
pub struct CountWalks {
    cap: usize,
    held: std::sync::Mutex<(usize, std::collections::HashSet<std::net::IpAddr>)>,
    freed: tokio::sync::Notify,
}

/// One taken [`CountWalks`] slot, given back on drop.
#[derive(Debug)]
pub struct CountWalk {
    walks: Arc<CountWalks>,
    client: Option<std::net::IpAddr>,
}

impl CountWalks {
    pub fn new(cap: usize) -> CountWalks {
        CountWalks {
            cap: cap.max(1),
            held: std::sync::Mutex::default(),
            freed: tokio::sync::Notify::new(),
        }
    }

    /// The default cap for `read_threads` read threads: half the heavy slots, at least two.
    pub fn default_slots(read_threads: usize) -> usize {
        ((read_threads / 2).max(1) / 2).max(2)
    }

    /// A slot for `client` now, or `None` when the client already runs a walk or every
    /// slot is taken. A walk with no known client is held to the process cap only.
    pub fn try_take(self: &Arc<Self>, client: Option<std::net::IpAddr>) -> Option<CountWalk> {
        let mut h = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if h.0 >= self.cap || client.is_some_and(|c| h.1.contains(&c)) {
            return None;
        }
        h.0 += 1;
        if let Some(c) = client {
            h.1.insert(c);
        }
        Some(CountWalk {
            walks: self.clone(),
            client,
        })
    }

    /// [`CountWalks::try_take`], waiting up to `wait` for a slot to free.
    pub async fn take(
        self: &Arc<Self>,
        client: Option<std::net::IpAddr>,
        wait: std::time::Duration,
    ) -> Option<CountWalk> {
        let until = tokio::time::Instant::now() + wait;
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if let Some(w) = self.try_take(client) {
                return Some(w);
            }
            tokio::time::timeout_at(until, freed).await.ok()?;
        }
    }
}

impl Drop for CountWalk {
    fn drop(&mut self) {
        let mut h = self.walks.held.lock().unwrap_or_else(|e| e.into_inner());
        h.0 -= 1;
        if let Some(c) = self.client {
            h.1.remove(&c);
        }
        drop(h);
        self.walks.freed.notify_waiters();
    }
}

/// Items of `spec`, exactly: every item the full walk lists. A walk the stored counts cannot
/// answer runs at most `window` ([`count_until`]); one still running then ends with
/// [`ApiError::Deadline`] (`COUNT_TIMEOUT`), never with a partial count. An unbounded walk
/// that decodes records runs only when `slotted` (the caller holds a [`CountWalks`] slot):
/// without one the count answers `None` and walks nothing. Bounded callers (one block, one
/// request key) pass `slotted = true`: their walks are never gated.
pub fn count(
    view: &View,
    spec: &ListSpec,
    until: Instant,
    window: std::time::Duration,
    slotted: bool,
) -> ApiResult<Option<u64>> {
    let (src, rows) = plan(view, spec)?;
    if let Some(n) = stored_count(view, spec, &src, &rows)? {
        return Ok(Some(n));
    }
    let decode = rows.needs_record();
    if decode && !slotted {
        return Ok(None);
    }
    let until = count_until(until, Instant::now(), window);
    let src = xfer_narrowed(view, src, &rows)?;
    let caps = Caps::of(view, &spec.filter)?;
    // The stored counts above read the request's own filter; the walk starts at the
    // events fork like the page walks (exact for the same reason: no row below it).
    let filter = events_floor(view, &rows, spec.filter);
    let nft = NftCheck::of(&src, &rows);
    let mut blocks = Blocks::default();
    let mut n = 0u64;
    // The key walk reads the clock every `CHECK_EVERY` keys; a decoding walk also reads it
    // before each record it decodes.
    let every = CHECK_EVERY;
    let b = Bounds {
        until: Some(until),
        ..Bounds::default()
    };
    // A decoding walk reads its frozen records ahead in batches of `COUNT_PREFETCH` keys:
    // the cold record reads overlap instead of faulting in one by one.
    let mut batch: Vec<(TxKey, Option<TxRecord>)> = Vec::new();
    let flush =
        |batch: &mut Vec<(TxKey, Option<TxRecord>)>, blocks: &mut Blocks| -> ApiResult<u64> {
            view.prefetch(batch.iter().filter(|(_, r)| r.is_none()).map(|(k, _)| *k))?;
            let mut m = 0u64;
            for (k, rec) in batch.drain(..) {
                if Instant::now() >= until {
                    return Err(ApiError::Deadline);
                }
                let rec = match &nft {
                    Some(c) => match c.screen(view, k, rec)? {
                        Some(r) => Some(r),
                        None => continue,
                    },
                    None => rec,
                };
                if let Some(d) = load(view, k, rec, blocks)? {
                    m += rows.rows(&d).len() as u64;
                }
            }
            Ok(m)
        };
    for (i, kr) in keys(view, &src, filter, &caps, b)?.enumerate() {
        if i % every == every - 1 && Instant::now() >= until {
            return Err(ApiError::Deadline);
        }
        let (k, rec) = kr?;
        if decode {
            batch.push((k, rec));
            if batch.len() == COUNT_PREFETCH {
                n += flush(&mut batch, &mut blocks)?;
            }
        } else {
            n += 1;
        }
    }
    n += flush(&mut batch, &mut blocks)?;
    Ok(Some(n))
}

/// The count of `spec` from the stored per-key row counts (PR #48 part 2), or `None` when
/// they cannot answer it: the counts are not ready, or the list has a filter they do not
/// hold. They hold rows per (list kind, key, chain) split into user and coinbase rows, so
/// they answer the plain lists below with no filter, a `chainId`, or `isCoinbase`. Heights,
/// `minimumDepth`, a sender filter on a view that is not sender-ready, `fungibleName` on an
/// account's transactions, NFT transfers and event `parametersFilter` / `orderIndex` /
/// `moduleName` keep the walk.
fn stored_count(view: &View, spec: &ListSpec, src: &Src, rows: &Rows) -> ApiResult<Option<u64>> {
    use kdx_decode::rowcount::CountKind as K;
    let f = &spec.filter;
    if f.min_h.is_some() || f.max_h.is_some() || f.depth.is_some() {
        return Ok(None);
    }
    if let Src::Heights = src {
        return all_history_count(view, f, rows);
    }
    let &Src::Post(fam, e) = src else {
        return Ok(None);
    };
    let d = view.dict();
    let evt = |q: &str| d.find(DictKind::EventName, q).map(u64::from);
    let acct = |a: &str| d.find(DictKind::Account, a);
    let plain_txs = |r: &Rows| {
        matches!(
            r,
            Rows::Txs {
                sender: None,
                nft: false,
                module: None,
                ..
            }
        )
    };
    let kind = match (fam, rows) {
        (Family::Sndr, r) if plain_txs(r) => K::Sndr,
        (Family::Pk, r) if plain_txs(r) => K::Pk,
        (Family::Evt, r) if plain_txs(r) && e < 1 << 32 => K::EvtTxs,
        (
            Family::Acct,
            Rows::Transfers {
                module: None,
                account: Some(a),
                nft: false,
            },
        ) if acct(a).map(u64::from) == Some(e) => K::AcctXfer,
        (
            Family::Xfer,
            Rows::Transfers {
                module: Some(m),
                account: Some(a),
                nft: false,
            },
        ) if acct(a)
            .zip(d.find(DictKind::Module, m))
            .map(|(a, m)| xfer_entity(a, m))
            == Some(e) =>
        {
            K::Xfer
        }
        (
            Family::Evt,
            Rows::Transfers {
                module: Some(m),
                account: None,
                nft: false,
            },
        ) if evt(&format!("{m}.TRANSFER")) == Some(e) => K::TokenXfer,
        (
            Family::Evt,
            Rows::Events {
                qual: Some(q),
                module: None,
                order_index: None,
                params: None,
            },
        ) if evt(q) == Some(e) => K::EvtRows,
        _ => return Ok(None),
    };
    let Some((user, cb)) = view.row_count(kind, e, f.chain)? else {
        return Ok(None);
    };
    // Coinbase rows are listed unless the keys drop them (`user_only`) or a tx list keeps
    // only user txs (`isCoinbase` absent).
    let with_cb = !f.user_only
        && match rows {
            Rows::Txs { coinbase, .. } => *coinbase,
            _ => true,
        };
    Ok(Some(user.saturating_add(if with_cb { cb } else { 0 })))
}

/// The `totalCount` of a list with no selective argument (the height walk) and no height or
/// depth filter, as stock counts it: over the whole history, not the 20,000 heights the walk
/// lists ([`MAX_HEIGHTS`]). When the stored counters cannot answer, the walk serves the count
/// only on a store whose history fits its window ([`walk_covers_history`]); on a taller store
/// the count is [`ApiError::Deadline`] (`COUNT_TIMEOUT`), never the window's partial number.
/// A partial store ([`partial_store`]: `run --start-height`, `backfill --from H` into a new
/// data dir) has no all-time count at all: `NOT_AVAILABLE` ([`partial_store_error`]), as its
/// `countersOfEachChain` and holders.
///
/// - `transactions`: the user txs of the per-chain counters (`kdx_hot::chaincount`, the
///   `countersOfEachChain.transactionCount` numbers), plus one coinbase per block with
///   `isCoinbase: true`; stock sums its `Counters.canonicalTransactions` (and
///   `canonicalBlocks`) the same way.
/// - `transfers` (fungible): the sum over every token of the stored
///   `transfers(fungibleName)` counts (`TokenXfer`), coinbase transfers included. Stock
///   answers the last value of its `Transfers` id sequence, an all-history estimate.
fn all_history_count(view: &View, f: &KeyFilter, rows: &Rows) -> ApiResult<Option<u64>> {
    match rows {
        Rows::Txs {
            sender: None,
            nft: false,
            module: None,
            coinbase,
        } => {
            if !kdx_hot::chaincount::ready(&view.txn)? {
                return walk_covers_history(view);
            }
            let counts = kdx_hot::chaincount::read_all(&view.txn)?;
            let mut n = 0u64;
            for (c, genesis, tip) in crate::types::block::tips_and_genesis(view)? {
                if f.chain.is_some_and(|x| x != c) {
                    continue;
                }
                // A chain without a row (or a damaged one) is not served as 0.
                let Some(Some(k)) = counts.get(&c) else {
                    return walk_covers_history(view);
                };
                n = n.saturating_add(k.user_txs);
                if *coinbase && !f.user_only {
                    n = n.saturating_add((tip + 1).saturating_sub(genesis));
                }
            }
            Ok(Some(n))
        }
        Rows::Transfers {
            module: None,
            account: None,
            nft: false,
        } => {
            // `row_counts::reconcile` marks the token transfer counts ready on a partial
            // store too: per token they equal what its lists hold (its own history), which
            // the per-token `totalCount`s serve. Their sum is not an all-history count there.
            if partial_store(view)? {
                return Err(partial_store_error());
            }
            let Some((user, cb)) =
                view.row_count_kind(kdx_decode::rowcount::CountKind::TokenXfer, f.chain)?
            else {
                return walk_covers_history(view);
            };
            Ok(Some(user.saturating_add(if f.user_only { 0 } else { cb })))
        }
        _ => Ok(None),
    }
}

/// `Ok(None)` (the caller walks) when the height walk lists the store's whole history: the
/// store is not partial ([`partial_store`]) and its span, the highest height with data down
/// to the store's floor, is at most [`MAX_HEIGHTS`] - 1 heights. On a taller store the walk
/// would count the newest [`MAX_HEIGHTS`] heights only, a partial number for a count that
/// means all history: [`ApiError::Deadline`] (`COUNT_TIMEOUT`) instead. On a partial store
/// it would count the store's own history only: [`partial_store_error`] (`NOT_AVAILABLE`).
fn walk_covers_history(view: &View) -> ApiResult<Option<u64>> {
    if partial_store(view)? {
        return Err(partial_store_error());
    }
    let Some(top) = view.max_data_height()? else {
        return Ok(None);
    };
    if top.saturating_sub(kdx_api::compat::store_floor(view)) >= MAX_HEIGHTS {
        return Err(ApiError::Deadline);
    }
    Ok(None)
}

/// Whether the store misses history below its floor: it was started at a height above 0
/// (`run --start-height`, `META_PARTIAL_FROM`), or its lowest height is above 0 (`backfill
/// --from H` into a new data dir). The lowest height is the first range's start, else (no
/// manifest, or an empty one) the hot floor. `row_counts::reconcile` and `holders_fill`
/// withhold their all-time markers on the marker or a first range above 0 only, so with no
/// range and a hot floor above 0 this test is stricter than theirs: the chain counters may
/// be ready there, and this still refuses the all-history count.
fn partial_store(view: &View) -> ApiResult<bool> {
    use kdx_hot::Txn as _;
    if view
        .txn
        .meta(kdx_hot::env::meta::PARTIAL_FROM)
        .map_err(ApiError::Internal)?
        .is_some()
    {
        return Ok(true);
    }
    Ok(kdx_api::compat::store_floor(view) > 0)
}

/// The text of the error an all-history count answers on a partial store; [`count_error`]
/// gives it the `NOT_AVAILABLE` code (the count path carries only [`ApiError`]s).
const PARTIAL_STORE_COUNT: &str =
    "totalCount: this store holds no history below its start height, so it has no all-history count";

fn partial_store_error() -> ApiError {
    ApiError::Unavailable(PARTIAL_STORE_COUNT.into())
}

/// Keys a decoding count walk reads ahead at once ([`count`]).
const COUNT_PREFETCH: usize = 256;

/// The error of a count the deadline cut (`COUNT_TIMEOUT`), or of an all-history count on a
/// partial store (`NOT_AVAILABLE`): `totalCount` is exact or absent.
pub fn count_error(e: ApiError) -> async_graphql::Error {
    match e {
        ApiError::Deadline => err(
            Code::CountTimeout,
            "totalCount could not be counted exactly before the request deadline",
        ),
        ApiError::Unavailable(t) if t == PARTIAL_STORE_COUNT => err(Code::NotAvailable, t),
        e => from_api(e),
    }
}

/// Steps of a pact one outgoing `crossChainTransfer` lookup lists at most, oldest first
/// (the native defpact cap). The walk stops at the step that succeeded, which a pact holds at
/// most once per step and which comes before its failed retries ("Already used"), so this
/// binds only on a pact with that many failed steps before the success (the newest-first
/// walk it replaces missed the success behind more than 1,000 later retries).
const XCHAIN_STEPS_MAX: usize = 1_000;
/// Heights below the start tx an outgoing lookup still reads. A continuation's SPV proof is
/// checked on a later block than the start (the target chain must have the source block in
/// its past), so none should be needed; the margin only costs opening a few more posting
/// lists, never a record read (the pact's postings hold only its own txs).
const XCHAIN_HEIGHT_SLACK: u32 = 1_000;
/// Pact-step reads one request may spend on `crossChainTransfer` lookups, shared by every
/// edge and field of the request (a page of transfers whose pacts carry many retries
/// cannot multiply the per-item bound). Past it a lookup answers "no other half", as one
/// that found none.
pub const XCHAIN_BUDGET: usize = 2_000;

/// The request's budget of pact-step reads for `crossChainTransfer` ([`XCHAIN_BUDGET`]).
#[derive(Debug)]
pub struct XchainBudget(AtomicUsize);

impl Default for XchainBudget {
    fn default() -> Self {
        XchainBudget(AtomicUsize::new(XCHAIN_BUDGET))
    }
}

impl XchainBudget {
    /// Take up to `want` reads; the number granted (0 when spent).
    pub fn take(&self, want: usize) -> usize {
        let mut got = 0;
        let _ = self
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                got = left.min(want);
                Some(left - got)
            });
        got
    }
    /// Give back reads granted but not used.
    pub fn refund(&self, n: usize) {
        self.0.fetch_add(n, Ordering::Relaxed);
    }
    pub fn left(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

/// The budget of the request being resolved (one per request, installed with the response
/// flags); a fresh one outside a request.
pub fn xchain_budget(ctx: &Context<'_>) -> Arc<XchainBudget> {
    ctx.data_opt::<Arc<XchainBudget>>()
        .cloned()
        .unwrap_or_default()
}

/// The first succeeded continuation step of a pact, other than `me`, that `matches`.
/// `steps` lists the pact's steps oldest first, lazily. Every listed step is paid from
/// `budget` before it is read (at most [`XCHAIN_STEPS_MAX`] per lookup), and so is every
/// full decode; `check` (the request deadline) runs before each decode. Start and failed
/// steps are skipped on their stored flags, with no decode. A spent budget answers `None`.
fn find_step<T>(
    mut steps: impl Iterator<Item = ApiResult<PactStep>>,
    me: TxKey,
    budget: &XchainBudget,
    mut check: impl FnMut() -> ApiResult<()>,
    mut matches: impl FnMut(TxKey) -> ApiResult<Option<T>>,
) -> ApiResult<Option<T>> {
    for _ in 0..XCHAIN_STEPS_MAX {
        if budget.take(1) == 0 {
            return Ok(None);
        }
        let Some(st) = steps.next() else {
            budget.refund(1);
            return Ok(None);
        };
        let st = st?;
        if !st.cont || !st.ok || st.key == me {
            continue;
        }
        check()?;
        if budget.take(1) == 0 {
            return Ok(None);
        }
        if let Some(t) = matches(st.key)? {
            return Ok(Some(t));
        }
    }
    Ok(None)
}

/// The continuation step of the pact `pact` (started by `me`) that `matches`, for the
/// outgoing half of a cross-chain transfer: the pact's steps from `me`'s height on, oldest
/// first, stopping at the first succeeded `cont` that matches. On a normal pact that is the
/// start and its one continuation: two listed steps and one decode.
fn outgoing_cont<T>(
    view: &View,
    pact: &Hash32,
    me: TxKey,
    budget: &XchainBudget,
    check: impl FnMut() -> ApiResult<()>,
    matches: impl FnMut(TxKey) -> ApiResult<Option<T>>,
) -> ApiResult<Option<T>> {
    let steps = view.pact_steps_oldest(pact, me.height().saturating_sub(XCHAIN_HEIGHT_SLACK))?;
    find_step(steps, me, budget, check, matches)
}

/// The other half of the cross-chain transfer at `trs[i]` of `d`: for an outgoing half
/// (empty receiver) the `cont` step of the pact this tx started, for an incoming half (empty
/// sender, a `cont` tx) the tx that started the pact. `None` when it is not (yet) indexed.
pub fn xchain_of(
    view: &View,
    d: &TxData,
    i: usize,
    blocks: &mut Blocks,
    budget: &XchainBudget,
) -> ApiResult<Option<(Arc<TxData>, usize)>> {
    let Some(t) = d.trs.get(i) else {
        return Ok(None);
    };
    if d.is_coinbase() {
        return Ok(None);
    }
    if t.to.is_empty() && !t.from.is_empty() {
        let Some(rk) = d.rec.request_key else {
            return Ok(None);
        };
        return outgoing_cont(
            view,
            &rk,
            d.key(),
            budget,
            || view.check_deadline(),
            |k| {
                let Some(o) = load(view, k, None, blocks)? else {
                    return Ok(None);
                };
                Ok(o.trs
                    .iter()
                    .position(|x| x.from.is_empty() && !x.to.is_empty() && x.token == t.token)
                    .map(|j| (o.clone(), j)))
            },
        );
    }
    if t.from.is_empty() && !t.to.is_empty() {
        let Some(pact) = d.cmd.as_ref().and_then(shapes::pact_id) else {
            return Ok(None);
        };
        let Some((k, r)) = view.tx_by_rk(&pact)? else {
            return Ok(None);
        };
        if let Some(o) = load(view, k, Some(r), blocks)? {
            if let Some(j) = o
                .trs
                .iter()
                .position(|x| x.to.is_empty() && !x.from.is_empty() && x.token == t.token)
            {
                return Ok(Some((o, j)));
            }
        }
    }
    Ok(None)
}

/// Whether the field being resolved selects `name` anywhere below it.
pub fn selects(ctx: &Context<'_>, name: &str) -> bool {
    fn walk(f: async_graphql::SelectionField<'_>, name: &str, depth: usize) -> bool {
        depth < 16
            && f.selection_set()
                .any(|s| s.name() == name || walk(s, name, depth + 1))
    }
    walk(ctx.field(), name, 0)
}

/// Whether the field being resolved selects one of `names` directly (aliases resolved).
pub fn selects_direct(ctx: &Context<'_>, names: &[&str]) -> bool {
    ctx.field()
        .selection_set()
        .any(|s| names.contains(&s.name()))
}

/// A page of a tx-keyed list and its lazy `totalCount`.
pub struct ListPage {
    pub edges: Vec<(String, Item)>,
    pub info: PageInfo,
    pub total: Total,
}

/// Run one list page for the field being resolved, as a heavy read (per-client share).
pub async fn list(
    ctx: &Context<'_>,
    spec: ListSpec,
    args: PageArgs,
) -> async_graphql::Result<ListPage> {
    list_as(ctx, spec, args, false).await
}

/// `list` for a list of one block: a connection nested in it (`Block.transactions`,
/// `Block.events`) or a root list with `blockHash` and no `requestKey`
/// (`transactions`, `events`, `transfers`). A plain read, not a per-client
/// heavy one, so one request over many blocks gets every block's page. Such a page reads only
/// its own block, by key: the block's location by hash, the block's txs (`block_txs` at that
/// chain and height; `chainId`, `minHeight` and `maxHeight` only filter those keys in memory),
/// the cursor's block fingerprint, and each tx's block record and output; its `totalCount`
/// walks the same txs. Anything that could read past the block stays a heavy read: another
/// source (an account, a posting, a height walk, a request key, which a `blockHash` beside
/// it only filters), a `minimumDepth` filter (it reads the chain tips), and, for transfers,
/// a selected `crossChainTransfer` (it reads the pact's other chain).
pub async fn block_list(
    ctx: &Context<'_>,
    spec: ListSpec,
    args: PageArgs,
) -> async_graphql::Result<ListPage> {
    let one_block = matches!(spec.source, SourceSpec::Block(_)) && spec.filter.depth.is_none();
    list_as(ctx, spec, args, one_block).await
}

/// One store read of `state`: plain when `one_block` ([`block_list`]), else heavy.
async fn read_list<T, F>(state: &Arc<kdx_api::ApiState>, one_block: bool, f: F) -> ApiResult<T>
where
    T: Send + 'static,
    F: FnOnce(&View) -> ApiResult<T> + Send + 'static,
{
    if one_block {
        state.read(f).await
    } else {
        state.read_heavy(f).await
    }
}

async fn list_as(
    ctx: &Context<'_>,
    spec: ListSpec,
    args: PageArgs,
    one_block: bool,
) -> async_graphql::Result<ListPage> {
    let g = gql(ctx);
    let state = g.state()?.clone();
    let page = args.parse(&g.settings)?;
    let back_keys = g.settings.back_keys;
    let dl = deadline(ctx);
    let xchain = matches!(spec.rows, Rows::Transfers { nft: false, .. })
        && selects(ctx, "crossChainTransfer");
    let budget = xchain_budget(ctx);
    // A `crossChainTransfer` lookup reads the pact's other chain: past one block.
    let one_block = one_block && !xchain;
    // The page is read only when its items or page info are selected.
    let reads = selects_direct(ctx, &["edges", "pageInfo"]);
    // A block's or a request key's rows are few: counted with the page, exactly.
    let bounded = matches!(spec.source, SourceSpec::Block(_) | SourceSpec::Rk { .. })
        && selects_direct(ctx, &["totalCount"]);
    let sp = spec.clone();
    let window = g.settings.count_window;
    let (edges, info, exact) = read_list(&state, one_block, move |view| {
        // The count runs to the request deadline; a cut one is an error, not a number.
        // It is carried out of the read so the page is still served. A bounded
        // count is never gated (`slotted`), so it always walks.
        let exact = bounded.then(|| {
            count(view, &sp, dl, window, true)
                .and_then(|n| n.ok_or_else(|| ApiError::Internal(anyhow::anyhow!("ungated count"))))
        });
        if !reads {
            return Ok((Vec::new(), PageInfo::default(), exact));
        }
        let dl = dl.min(Instant::now() + SCAN_WINDOW);
        let (mut edges, info) = run_page(view, &sp, &page, dl, back_keys)?;
        if xchain {
            let mut blocks = Blocks::default();
            for (_, it) in edges.iter_mut() {
                if let Item::Transfer(d, i, x) = it {
                    view.check_deadline()?;
                    *x = Some(xchain_of(view, d, *i, &mut blocks, &budget)?);
                }
            }
        }
        Ok((edges, info, exact))
    })
    .await
    .map_err(from_api)?;
    if let Some(n) = exact {
        let total = match n {
            Ok(n) => Total::Exact(n),
            Err(e) => Total::Failed(count_error(e)),
        };
        return Ok(ListPage { edges, info, total });
    }
    let walks = g.count_walks.clone();
    let client = crate::client_ip(ctx);
    let total = Total::Deferred(Arc::new(move || {
        let state = state.clone();
        let spec = spec.clone();
        let walks = walks.clone();
        Box::pin(async move {
            let sp = spec.clone();
            let first = read_list(&state, one_block, move |view| {
                count(view, &sp, dl, window, false)
            })
            .await
            .map_err(count_error)?;
            if let Some(n) = first {
                return Ok(n);
            }
            // An unbounded walk that decodes: one per client, `walks` in the process.
            let Some(_slot) = walks.take(client, COUNT_SLOT_WAIT).await else {
                kdx_metrics::get().graphql_rejected("count_walks");
                return Err(count_error(ApiError::Deadline));
            };
            read_list(&state, one_block, move |view| {
                count(view, &spec, dl, window, true)?
                    .ok_or_else(|| ApiError::Internal(anyhow::anyhow!("ungated count")))
            })
            .await
            .map_err(count_error)
        })
    }));
    Ok(ListPage { edges, info, total })
}

/// The rows of one tx a page walks, up to `take`: `rows` come ascending by position; the list
/// is descending (the oracle's order), so a forward page starts at the highest position
/// below the cursor and a backward one at the lowest above it.
fn in_tx_walk<T>(rows: Vec<(u16, T)>, dir: Dir, cur: Option<u16>, take: usize) -> Vec<(u16, T)> {
    match dir {
        Dir::Forward => rows
            .into_iter()
            .rev()
            .filter(|(s, _)| cur.is_none_or(|c| *s < c))
            .take(take)
            .collect(),
        Dir::Backward => rows
            .into_iter()
            .filter(|(s, _)| cur.is_none_or(|c| *s > c))
            .take(take)
            .collect(),
    }
}

/// Page over the rows of one tx (`TransactionResult.events`/`transfers`): `subs` are the
/// rows' positions (the rows come ascending; the page lists them descending).
pub fn page_in_tx<T: Clone>(
    d: &TxData,
    rows: Vec<(u16, T)>,
    page: &Page<PageCursor>,
) -> async_graphql::Result<(Vec<(String, T)>, PageInfo)> {
    let cur = match &page.cursor {
        None => None,
        Some(PageCursor::Tx(c)) if c.key == d.key() => Some(c.sub),
        Some(_) => return Err(bad_input("invalid cursor")),
    };
    let walked: Vec<(String, T)> = in_tx_walk(rows, page.dir, cur, page.n + 1)
        .into_iter()
        .map(|(s, t)| (d.cursor(s).encode(), t))
        .collect();
    let (edges, info) = finish(walked, page, |e| e.0.clone());
    Ok((edges.into_iter().map(|(_, e)| e).collect(), info))
}

// ---------------------------------------------------------------------------------------
// Argument parsing

/// A `chainId` argument (`"0"`..`"99"`).
pub fn chain_arg(s: &str) -> async_graphql::Result<u8> {
    match s.parse::<u8>() {
        Ok(c) if s.len() <= 2 && c < 100 => Ok(c),
        _ => Err(bad_input("chainId must be a chain number such as \"0\"")),
    }
}

/// A non-negative height or depth argument.
pub fn height_arg(name: &str, v: Option<i32>) -> async_graphql::Result<Option<u32>> {
    match v {
        None => Ok(None),
        Some(x) if x >= 0 => Ok(Some(x as u32)),
        Some(_) => Err(bad_input(format!("{name} must not be negative"))),
    }
}

/// A request key argument used as a lookup: `None` when it is no hash, which finds nothing.
/// Stock compares the text with its stored keys, so such a key (a base64-wrapped coinbase key
/// from its own lists, any other text) answers `null` or no rows, never an error.
pub fn rk_arg(s: &str) -> Option<Hash32> {
    hash_arg("requestKey", s).ok()
}

/// A request key or block hash argument (43-char base64url).
pub fn hash_arg(name: &str, s: &str) -> async_graphql::Result<Hash32> {
    if s.len() > 64 {
        return Err(bad_input(format!("{name} is not a hash")));
    }
    Hash32::from_b64url(s).map_err(|_| bad_input(format!("{name} is not a hash")))
}

/// A `fungibleName` argument: trimmed first, as stock reads it (`"coin "` is
/// `coin`); a name of spaces alone is refused as an empty one.
pub fn fungible_arg(s: &str) -> async_graphql::Result<&str> {
    name_arg("fungibleName", s.trim())
}

/// A name argument (account, module, event name, public key).
pub fn name_arg<'a>(name: &str, s: &'a str) -> async_graphql::Result<&'a str> {
    if s.is_empty() || s.len() > MAX_NAME {
        return Err(bad_input(format!("{name} must be 1..={MAX_NAME} bytes")));
    }
    Ok(s)
}

/// Test seams of the `test-hooks` feature (enabled for this crate's own tests only, never in
/// a release build): a count of the txs [`load`] reads, and a switch that turns the
/// `isNFT` narrowing off so a test can compare both plans on one store. Both are
/// process-wide: a test using them holds its own lock.
#[cfg(feature = "test-hooks")]
pub mod test_hooks {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    pub(super) static LOADS: AtomicU64 = AtomicU64::new(0);
    pub(super) static NARROWING: AtomicBool = AtomicBool::new(true);
    pub(super) static XFER_NARROWING: AtomicBool = AtomicBool::new(true);
    pub(super) static KEY_STEPS: AtomicU64 = AtomicU64::new(0);
    pub(super) static BULK: AtomicBool = AtomicBool::new(true);
    pub(super) static PRECHECK: AtomicBool = AtomicBool::new(true);
    pub(super) static SKIPS: AtomicU64 = AtomicU64::new(0);
    pub(super) static READ_AHEAD: AtomicBool = AtomicBool::new(true);

    /// Whether the narrowed NFT page walks read their candidates' records ahead in batches
    /// (the default); off, each record is read when the walk reaches its key.
    pub fn set_nft_read_ahead(on: bool) {
        READ_AHEAD.store(on, Ordering::Relaxed);
    }

    /// Whether the narrowed NFT walk pre-checks each tx record before it loads the tx (the
    /// default); off, it loads every key of the intersection (the plan before the check).
    pub fn set_nft_precheck(on: bool) {
        PRECHECK.store(on, Ordering::Relaxed);
    }

    /// Txs the NFT pre-check skipped (not loaded) so far in this process.
    pub fn nft_skips() -> u64 {
        SKIPS.load(Ordering::Relaxed)
    }

    /// Txs loaded (decoded for their rows) so far in this process.
    pub fn tx_loads() -> u64 {
        LOADS.load(Ordering::Relaxed)
    }

    /// Posting keys the seekable intersection walks have read so far in this process: each
    /// key one of their posting lists gave, and each seek.
    pub fn key_steps() -> u64 {
        KEY_STEPS.load(Ordering::Relaxed)
    }

    /// Whether `transfers(accountName, isNFT: true)` reads the narrowed plan (the default).
    pub fn set_nft_narrowing(on: bool) {
        NARROWING.store(on, Ordering::Relaxed);
    }

    /// Whether `transfers(accountName)` reads the narrowed plan (the default).
    pub fn set_xfer_narrowing(on: bool) {
        XFER_NARROWING.store(on, Ordering::Relaxed);
    }

    /// Whether the narrowed plan intersects the frozen ranges in bulk (the default); off,
    /// it seeks through them like the hot part (the plan before the bulk intersection).
    pub fn set_nft_bulk(on: bool) {
        BULK.store(on, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {

    /// An unindexed count walk ends one count window from its start at the latest, whatever
    /// the request deadline; a nearer deadline still ends it first. The window is under the
    /// request deadline and long enough for counts of a few seconds.
    #[test]
    fn a_count_walk_is_bounded_by_the_scan_window() {
        let now = Instant::now();
        let w = COUNT_SCAN_WINDOW;
        assert_eq!(w, std::time::Duration::from_secs(4));
        let far = now + std::time::Duration::from_secs(5);
        assert_eq!(count_until(far, now, w), now + w);
        assert!(w < far - now);
        let near = now + std::time::Duration::from_millis(10);
        assert_eq!(count_until(near, now, w), near);
    }

    fn ip(n: u8) -> Option<std::net::IpAddr> {
        Some(std::net::IpAddr::from([10, 0, 0, n]))
    }

    /// One unbounded decoding count per client: a second one from the same client is
    /// refused (after the short wait) while the first runs; another client still gets a
    /// slot; a finished walk gives its slot back.
    #[tokio::test]
    async fn count_walks_are_one_per_client() {
        let w = Arc::new(CountWalks::new(4));
        let a = w.take(ip(1), COUNT_SLOT_WAIT).await.unwrap();
        let t = Instant::now();
        assert!(w.take(ip(1), COUNT_SLOT_WAIT).await.is_none());
        assert!(t.elapsed() >= COUNT_SLOT_WAIT - std::time::Duration::from_millis(5));
        assert!(w.take(ip(2), COUNT_SLOT_WAIT).await.is_some());
        drop(a);
        assert!(w.try_take(ip(1)).is_some());
    }

    /// The process cap holds across clients; a walk waiting for a slot gets it when one
    /// frees within the wait, and is refused when none does.
    #[tokio::test]
    async fn count_walks_wait_briefly_for_the_process_cap() {
        let w = Arc::new(CountWalks::new(2));
        let a = w.try_take(ip(1)).unwrap();
        let _b = w.try_take(None).unwrap();
        assert!(w.try_take(ip(3)).is_none(), "the process cap is full");
        assert!(w
            .take(ip(3), std::time::Duration::from_millis(30))
            .await
            .is_none());
        let w2 = w.clone();
        let waiter = tokio::spawn(async move { w2.take(ip(3), COUNT_SLOT_WAIT).await.is_some() });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        drop(a);
        assert!(waiter.await.unwrap(), "the freed slot went to the waiter");
    }

    /// The default cap: half the heavy slots (half the read threads), at least two.
    #[test]
    fn count_walk_default_slots() {
        assert_eq!(CountWalks::default_slots(1), 2);
        assert_eq!(CountWalks::default_slots(4), 2);
        assert_eq!(CountWalks::default_slots(16), 4);
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn params_filter_forms() {
        let f = ParamFilter::parse(r#"{"array_starts_with":"k:abc"}"#).unwrap();
        assert_eq!(f.first_str(), Some("k:abc"));
        assert!(f.matches(&json!(["k:abc", "k:def", 1.5])));
        assert!(!f.matches(&json!(["k:def", "k:abc"])));
        assert!(!f.matches(&json!([])));
        let f = ParamFilter::parse(r#"{"array_starts_with":["k:a","k:b"]}"#).unwrap();
        assert!(f.matches(&json!(["k:a", "k:b", {"decimal": "1.0"}])));
        assert!(!f.matches(&json!(["k:a"])));
        let f = ParamFilter::parse(r#"{"array_ends_with":1.5}"#).unwrap();
        assert_eq!(f.first_str(), None);
        assert!(f.matches(&json!(["k:a", "k:b", 1.5])));
        assert!(!f.matches(&json!([1.5, "k:a"])));
        let f = ParamFilter::parse(r#"{"array_contains":["k:b","k:a"]}"#).unwrap();
        assert!(f.matches(&json!(["k:a", "k:b", 1.5])));
        assert!(!f.matches(&json!(["k:a", 1.5])));
        let f = ParamFilter::parse(r#"{"path":["0"],"equals":"k:a"}"#).unwrap();
        assert_eq!(f.first_str(), Some("k:a"));
        assert!(f.matches(&json!(["k:a", "k:b"])));
        assert!(!f.matches(&json!(["k:b", "k:a"])));
        let f = ParamFilter::parse(r#"{"path":[1],"string_starts_with":"k:"}"#).unwrap();
        assert!(f.matches(&json!(["", "k:b", 1])));
        assert!(!f.matches(&json!(["k:a", "w:b", 1])));
        assert!(!f.matches(&json!(["k:a"])));
        let f = ParamFilter::parse(r#"{"array_starts_with":"k:a","array_ends_with":2}"#).unwrap();
        assert!(f.matches(&json!(["k:a", "k:b", 2])));
        assert!(!f.matches(&json!(["k:a", "k:b", 1])));
        let f = ParamFilter::parse(r#"{"not":[]}"#).unwrap();
        assert!(f.matches(&json!(["x"])) && !f.matches(&json!([])));
        // `mode: "insensitive"`: string_* and equals on a string compare lowercased; `not`
        // and array_* stay exact; equals no longer names an exact posting source.
        let f = ParamFilter::parse(
            r#"{"path":["0"],"string_starts_with":"K:Ab","mode":"insensitive"}"#,
        )
        .unwrap();
        assert!(f.matches(&json!(["k:aBc"])) && !f.matches(&json!([1])));
        let f =
            ParamFilter::parse(r#"{"path":["0"],"equals":"K:ΑΒ","mode":"insensitive"}"#).unwrap();
        assert!(f.matches(&json!(["k:αβ"])) && !f.matches(&json!(["k:αβγ"])));
        assert_eq!(f.first_str(), None);
        let f = ParamFilter::parse(r#"{"path":["0"],"equals":"K:a","mode":"default"}"#).unwrap();
        assert!(!f.matches(&json!(["k:a"])) && f.first_str() == Some("K:a"));
        let f = ParamFilter::parse(r#"{"array_contains":"K:a","mode":"insensitive"}"#).unwrap();
        assert!(!f.matches(&json!(["k:a"])));
        // Stock ignores the argument: what we cannot serve is ignored too (no filter).
        for ignored in [
            r#"{"string_contains":"a","mode":"insensitive","gt":1}"#,
            r#"{"string_contains":"a","mode":"loose"}"#,
            r#"{"mode":"insensitive"}"#,
            r#"{"array_starts_with":"a","x":1}"#,
            r#"{"array_starts_with":[]}"#,
            r#"{"path":["0"]}"#,
            r#"{"string_contains":1}"#,
            r#"{}"#,
            "[1]",
            "not json",
        ] {
            assert_eq!(ParamFilter::parse(ignored), None, "{ignored}");
        }
        assert_eq!(
            ParamFilter::parse(&format!("\"{}\"", "a".repeat(9000))),
            None
        );
    }

    #[test]
    fn rows_inside_one_tx_list_descending() {
        let rows = || vec![(0u16, "a"), (1, "b"), (2, "c")];
        // Forward: 2, 1, 0; after the cursor at 1 only 0 is left.
        let f = in_tx_walk(rows(), Dir::Forward, None, 10);
        assert_eq!(f.iter().map(|r| r.0).collect::<Vec<_>>(), [2, 1, 0]);
        let f = in_tx_walk(rows(), Dir::Forward, Some(1), 10);
        assert_eq!(f.iter().map(|r| r.0).collect::<Vec<_>>(), [0]);
        // Backward (`last`/`before`): walks away from the cursor towards the newest end.
        let b = in_tx_walk(rows(), Dir::Backward, Some(0), 10);
        assert_eq!(b.iter().map(|r| r.0).collect::<Vec<_>>(), [1, 2]);
    }

    #[test]
    fn argument_bounds() {
        assert_eq!(chain_arg("19").unwrap(), 19);
        assert!(chain_arg("x").is_err() && chain_arg("100").is_err() && chain_arg("-1").is_err());
        assert!(height_arg("minHeight", Some(-1)).is_err());
        assert_eq!(height_arg("minHeight", Some(5)).unwrap(), Some(5));
        assert!(name_arg("accountName", "").is_err());
        assert!(name_arg("accountName", &"a".repeat(513)).is_err());
        assert!(hash_arg("requestKey", "short").is_err());
    }
}

#[cfg(test)]
mod intersect_tests {
    use super::*;

    fn keys(v: &[u64]) -> Vec<ApiResult<TxKey>> {
        v.iter().map(|&k| Ok(TxKey(k))).collect()
    }

    fn run(a: Vec<ApiResult<TxKey>>, b: Vec<ApiResult<TxKey>>) -> Vec<Result<u64, String>> {
        Intersect::new(Stepped(a.into_iter()), Stepped(b.into_iter()))
            .map(|r| r.map(|k| k.0).map_err(|e| e.to_string()))
            .collect()
    }

    /// The `sndr` ∩ `xfer` walk keeps the shared keys, newest first, and stops at the
    /// end of either stream or at the first error.
    #[test]
    fn intersection_of_descending_streams() {
        let ok = |v: &[u64]| v.iter().map(|&k| Ok(k)).collect::<Vec<_>>();
        assert_eq!(run(keys(&[9, 7, 5, 3]), keys(&[8, 7, 3, 1])), ok(&[7, 3]));
        assert_eq!(run(keys(&[9, 7]), keys(&[6, 5])), ok(&[]));
        assert_eq!(run(keys(&[]), keys(&[6, 5])), ok(&[]));
        assert_eq!(run(keys(&[4, 3, 2]), keys(&[4, 3, 2])), ok(&[4, 3, 2]));
        let mut b = keys(&[9]);
        b.push(Err(ApiError::Deadline));
        b.extend(keys(&[5]));
        let r = run(keys(&[9, 5]), b);
        assert_eq!(r.len(), 2);
        assert_eq!(r[0], Ok(9));
        assert!(r[1].is_err());
    }

    /// An account with a huge `xfer` list and few sends (a pool's account) must
    /// not walk the whole list inside one `next()`: the walk reads the clock every
    /// [`INTERSECT_CHECK`] input keys and ends with `Deadline` once `until` has passed.
    #[test]
    fn intersection_walk_stops_at_the_deadline() {
        use std::cell::Cell;
        use std::rc::Rc;
        let pulled = Rc::new(Cell::new(0u64));
        let p = pulled.clone();
        // 50 M transfer keys, none of them a send; one old send below them all.
        let xfer = (0..50_000_000u64).rev().map(move |k| {
            p.set(p.get() + 1);
            Ok(TxKey(k + 10))
        });
        let sndr = Stepped(keys(&[5]).into_iter());
        let t0 = Instant::now();
        let mut it = Intersect::with_until(sndr, Stepped(xfer), Order::Desc, Some(Instant::now()));
        assert!(matches!(it.next(), Some(Err(ApiError::Deadline))));
        assert!(it.next().is_none());
        assert!(
            pulled.get() <= 2 * INTERSECT_CHECK as u64,
            "pulled {}",
            pulled.get()
        );
        assert!(t0.elapsed() < std::time::Duration::from_secs(1));
        // With no deadline the same walk is exact.
        let a = (0..1_000u64).rev().map(|k| Ok(TxKey(k + 10)));
        let got: Vec<_> = Intersect::new(Stepped(keys(&[500, 5]).into_iter()), Stepped(a))
            .map(|r| r.map(|k| k.0).map_err(|e| e.to_string()))
            .collect();
        assert_eq!(got, vec![Ok(500)]);
    }

    /// A key list in memory in one walk order, with a seek; `touched` counts the keys it
    /// gave and its seeks.
    struct Seekable {
        v: Vec<TxKey>,
        i: usize,
        order: Order,
        touched: std::rc::Rc<std::cell::Cell<u64>>,
    }

    impl Seekable {
        fn new(keys: impl IntoIterator<Item = u64>, order: Order) -> Self {
            let mut v: Vec<TxKey> = keys.into_iter().map(TxKey).collect();
            v.sort_unstable();
            if order == Order::Desc {
                v.reverse();
            }
            Seekable {
                v,
                i: 0,
                order,
                touched: Default::default(),
            }
        }
    }

    impl Iterator for Seekable {
        type Item = ApiResult<TxKey>;
        fn next(&mut self) -> Option<Self::Item> {
            self.touched.set(self.touched.get() + 1);
            let k = *self.v.get(self.i)?;
            self.i += 1;
            Some(Ok(k))
        }
    }

    impl SeekKeys for Seekable {
        fn seek(&mut self, k: TxKey) -> ApiResult<bool> {
            self.touched.set(self.touched.get() + 1);
            let order = self.order;
            self.i = self.i.max(self.v.partition_point(|x| order.before(*x, k)));
            Ok(true)
        }
    }

    /// The leapfrog gives exactly the shared keys, in either order, with or without a
    /// union on the right, for lists of every overlap shape (empty, disjoint, nested,
    /// interleaved, matches at the first and the last key).
    #[test]
    fn leapfrog_matches_the_set_intersection() {
        let shapes: Vec<(Vec<u64>, Vec<Vec<u64>>)> = vec![
            ((0..200).collect(), vec![vec![0, 199], vec![]]),
            ((0..200).collect(), vec![vec![]]),
            (
                (0..200).step_by(3).collect(),
                vec![(0..200).step_by(5).collect()],
            ),
            (vec![1, 2, 3], vec![(100..300).collect(), vec![2]]),
            ((50..60).collect(), vec![(0..1000).collect()]),
            (vec![], vec![(0..10).collect()]),
            (
                (0..1000).step_by(7).collect(),
                vec![
                    (0..1000).step_by(11).collect(),
                    (0..1000).step_by(13).collect(),
                ],
            ),
        ];
        for (a, bs) in shapes {
            let any: std::collections::BTreeSet<u64> = bs.iter().flatten().copied().collect();
            let asc: Vec<u64> = a.iter().copied().filter(|k| any.contains(k)).collect();
            for order in [Order::Desc, Order::Asc] {
                let mut want = asc.clone();
                if order == Order::Desc {
                    want.reverse();
                }
                let u = Union::new(
                    bs.iter().map(|b| Seekable::new(b.clone(), order)).collect(),
                    order,
                );
                let got: Vec<u64> =
                    Intersect::with_until(Seekable::new(a.clone(), order), u, order, None)
                        .map(|r| r.unwrap().0)
                        .collect();
                assert_eq!(got, want, "{order:?} {a:?} {bs:?}");
            }
        }
    }

    /// An account list of a million keys against a list of three: the leapfrog touches a few
    /// keys per match (steps up to [`GALLOP`], then one seek), in either order, however long
    /// the account list is.
    #[test]
    fn leapfrog_touches_a_bounded_number_of_keys() {
        for order in [Order::Desc, Order::Asc] {
            let a = Seekable::new(0..1_000_000, order);
            let b = Seekable::new([3, 500_000, 999_990], order);
            let (ta, tb) = (a.touched.clone(), b.touched.clone());
            let mut got: Vec<u64> = Intersect::with_until(a, b, order, None)
                .map(|r| r.unwrap().0)
                .collect();
            got.sort_unstable();
            assert_eq!(got, vec![3, 500_000, 999_990], "{order:?}");
            let touched = ta.get() + tb.get();
            assert!(touched <= 60, "{order:?}: touched {touched} keys");
            // Without the seek the walk steps through the whole account list.
            let a = Stepped(Seekable::new(0..1_000_000, order));
            let b = Seekable::new([3, 500_000, 999_990], order);
            let n = Intersect::with_until(a, b, order, None).count();
            assert_eq!(n, 3);
        }
    }

    /// A seek through a union reaches its long walk: a union of a million keys (and an
    /// empty walk) against three keys touches a few keys per match, in either order.
    #[test]
    fn leapfrog_seeks_through_a_union() {
        for order in [Order::Desc, Order::Asc] {
            let a = Seekable::new([3, 500_000, 999_990], order);
            let long = Seekable::new(0..1_000_000, order);
            let ta = (a.touched.clone(), long.touched.clone());
            let u = Union::new(vec![long, Seekable::new([], order)], order);
            let n = Intersect::with_until(a, u, order, None).count();
            assert_eq!(n, 3, "{order:?}");
            let touched = ta.0.get() + ta.1.get();
            assert!(touched <= 60, "{order:?}: touched {touched} keys");
        }
    }

    fn union(walks: Vec<Vec<ApiResult<TxKey>>>) -> Vec<Result<u64, String>> {
        Union::new(walks.into_iter().map(Vec::into_iter).collect(), Order::Desc)
            .map(|r| r.map(|k| k.0).map_err(|e| e.to_string()))
            .collect()
    }

    /// The union of newest-first walks is newest first with each key once, however many
    /// walks hold it (a tx with `TRANSFER` events of two or three trusted ledgers); empty
    /// walks are skipped, and an error ends the walk.
    #[test]
    fn union_of_descending_streams() {
        let ok = |v: &[u64]| v.iter().map(|&k| Ok(k)).collect::<Vec<_>>();
        assert_eq!(union(vec![]), ok(&[]));
        assert_eq!(union(vec![keys(&[]), keys(&[])]), ok(&[]));
        assert_eq!(union(vec![keys(&[9, 4, 1])]), ok(&[9, 4, 1]));
        assert_eq!(
            union(vec![keys(&[9, 7, 3]), keys(&[]), keys(&[8, 7, 2])]),
            ok(&[9, 8, 7, 3, 2])
        );
        assert_eq!(
            union(vec![keys(&[6, 5]), keys(&[6, 4]), keys(&[6, 5, 4])]),
            ok(&[6, 5, 4])
        );
        let mut b = keys(&[8]);
        b.push(Err(ApiError::Deadline));
        b.extend(keys(&[1]));
        let r = union(vec![keys(&[9, 7, 5]), b]);
        assert_eq!(&r[..2], &ok(&[9, 8])[..]);
        assert!(r[2].is_err());
        assert_eq!(r.len(), 3);
    }

    /// Intersected with an account list, the union keeps the account's keys held by any
    /// walk, each once.
    #[test]
    fn intersection_with_a_union() {
        let any = Union::new(
            vec![
                Stepped(keys(&[9, 6, 3]).into_iter()),
                Stepped(keys(&[9, 5, 3]).into_iter()),
            ],
            Order::Desc,
        );
        let got: Vec<_> = Intersect::new(Stepped(keys(&[9, 8, 5, 3, 2]).into_iter()), any)
            .map(|r| r.map(|k| k.0).map_err(|e| e.to_string()))
            .collect();
        assert_eq!(got, vec![Ok(9), Ok(5), Ok(3)]);
    }
}

#[cfg(test)]
mod nft_tests {
    use super::*;
    use serde_json::json;

    fn ev(pos: usize, module: &str, name: &str, params: Value) -> Ev {
        Ev {
            pos,
            qual_name: format!("{module}.{name}"),
            module: module.to_owned(),
            module_hash: String::new(),
            params,
        }
    }

    #[test]
    fn nft_transfers_are_four_parameter_ledger_transfers() {
        let evs = vec![
            ev(0, "coin", "TRANSFER", json!(["a", "b", 1.5])),
            ev(
                1,
                "marmalade-v2.ledger",
                "TRANSFER",
                json!(["t:x", "a", "b", 1.0]),
            ),
            ev(
                2,
                "marmalade-v2.ledger",
                "TRANSFER",
                json!(["t:y", "a", "b", {"decimal": "2.5"}]),
            ),
            ev(3, "free.ledger", "TRANSFER", json!(["t:z", "a", "b", 1.0])),
            ev(
                4,
                "marmalade-v2.ledger",
                "RECONCILE",
                json!(["t:x", 1.0, {}, {}]),
            ),
            ev(
                5,
                "marmalade-v2.ledger",
                "TRANSFER",
                json!(["t:w", "a", "b"]),
            ),
        ];
        let n = nft_transfers(&evs);
        let got: Vec<_> = n
            .iter()
            .map(|t| {
                (
                    t.token_id.as_str(),
                    t.tr.pos,
                    t.tr.from.as_str(),
                    t.tr.amount.as_str(),
                )
            })
            .collect();
        assert_eq!(got, vec![("t:x", 1, "a", "1.0"), ("t:y", 2, "a", "2.5")]);
        // The fungible rule is unchanged: only the coin transfer.
        assert_eq!(shapes::transfers(&evs).len(), 1);
    }
}

#[cfg(test)]
mod xchain_tests {
    use std::cell::Cell;

    use super::*;

    fn step(key: TxKey, cont: bool, ok: bool) -> PactStep {
        PactStep { key, cont, ok }
    }

    /// `all` (oldest first) as `pact_steps_oldest` streams it, counting the steps read.
    fn stream<'a>(
        all: &'a [PactStep],
        read: &'a Cell<usize>,
    ) -> impl Iterator<Item = ApiResult<PactStep>> + 'a {
        all.iter().map(move |s| {
            read.set(read.get() + 1);
            Ok(*s)
        })
    }

    /// The step that succeeded is found however many later retries of the
    /// continuation follow it, and the walk stops there; failed retries are never decoded.
    #[test]
    fn successful_step_before_many_retries_is_found() {
        let me = TxKey::new(3_115_490, 2, 1);
        let ok = TxKey::new(3_115_507, 1, 1);
        let mut all = vec![step(me, false, true), step(ok, true, true)];
        all.extend((0..1_200u32).map(|i| step(TxKey::new(3_115_509 + i, 1, 2), true, false)));
        let budget = XchainBudget::default();
        let read = Cell::new(0);
        let decoded = Cell::new(0);
        let got = find_step(
            stream(&all, &read),
            me,
            &budget,
            || Ok(()),
            |k| {
                decoded.set(decoded.get() + 1);
                Ok((k == ok).then_some(k))
            },
        )
        .unwrap();
        assert_eq!(got, Some(ok));
        assert_eq!((read.get(), decoded.get()), (2, 1));
        // Charged: the 2 listed, one decode.
        assert_eq!(XCHAIN_BUDGET - budget.left(), 2 + 1);
    }

    /// The honest case: a short pact costs its steps and one decode; the start itself never
    /// matches, and an exhausted stream refunds its last grant.
    #[test]
    fn short_pact_costs_its_steps() {
        let me = TxKey::new(10, 0, 1);
        let ok = TxKey::new(12, 1, 1);
        let all = vec![step(me, false, true), step(ok, true, true)];
        let budget = XchainBudget::default();
        let read = Cell::new(0);
        let got = find_step(stream(&all, &read), me, &budget, || Ok(()), |k| Ok(Some(k)));
        assert_eq!(got.unwrap(), Some(ok));
        assert_eq!(XCHAIN_BUDGET - budget.left(), 2 + 1);
        let budget = XchainBudget::default();
        let only_me = [step(me, true, true)];
        let none = find_step(
            stream(&only_me, &read),
            me,
            &budget,
            || Ok(()),
            |k| Ok(Some(k)),
        );
        assert_eq!(none.unwrap(), None);
        assert_eq!(XCHAIN_BUDGET - budget.left(), 1);
    }

    /// A non-matching success does not stop the walk (a later step of a longer pact may
    /// carry the transfer); one lookup lists at most `XCHAIN_STEPS_MAX` steps.
    #[test]
    fn the_walk_is_bounded_per_lookup() {
        let me = TxKey::new(10, 0, 1);
        let all: Vec<PactStep> = (0..1_500u32)
            .map(|i| step(TxKey::new(11 + i, 1, 1), true, i == 3 || i == 1_200))
            .collect();
        let budget = XchainBudget::default();
        let read = Cell::new(0);
        let decoded = Cell::new(0);
        let got = find_step(
            stream(&all, &read),
            me,
            &budget,
            || Ok(()),
            |k| {
                decoded.set(decoded.get() + 1);
                Ok((k == all[1_200].key).then_some(k))
            },
        );
        assert_eq!(
            got.unwrap(),
            None,
            "the match lies past the per-lookup bound"
        );
        assert_eq!((read.get(), decoded.get()), (XCHAIN_STEPS_MAX, 1));
        assert_eq!(XCHAIN_BUDGET - budget.left(), XCHAIN_STEPS_MAX + 1);
    }

    /// A page of N edges whose pacts each carry many failed
    /// retries (and no success) spends at most the request budget in total, and reads no
    /// step it has not paid for; past it every lookup answers `None`, not an error.
    #[test]
    fn a_page_of_retry_heavy_pacts_stays_within_the_request_budget() {
        const N: usize = 100;
        let budget = XchainBudget::default();
        let read = Cell::new(0usize);
        let decoded = Cell::new(0usize);
        let mut answers = Vec::new();
        for e in 0..N as u32 {
            let me = TxKey::new(1_000 + e, 2, 1);
            let mut all = vec![step(me, false, true)];
            all.extend(
                (0..900u32).map(|i| step(TxKey::new(2_000 + i, 1, 1 + e as u16), true, false)),
            );
            let got = find_step(
                stream(&all, &read),
                me,
                &budget,
                || Ok(()),
                |k| {
                    decoded.set(decoded.get() + 1);
                    Ok(Some(k))
                },
            );
            answers.push(got.expect("a spent budget is not an error"));
        }
        assert!(answers.iter().all(Option::is_none));
        assert_eq!(decoded.get(), 0, "failed retries are never decoded");
        assert_eq!(read.get(), XCHAIN_BUDGET, "read {}", read.get());
        assert_eq!(budget.left(), 0);
        // An honest pact after the budget is spent answers "no other half", reading nothing.
        let me = TxKey::new(5, 0, 1);
        let ok = TxKey::new(6, 1, 1);
        let all = [step(me, false, true), step(ok, true, true)];
        let got = find_step(stream(&all, &read), me, &budget, || Ok(()), |k| Ok(Some(k)));
        assert_eq!(got.unwrap(), None);
        assert_eq!(read.get(), XCHAIN_BUDGET);
    }

    /// The request deadline stops the walk before a decode.
    #[test]
    fn the_deadline_stops_the_walk() {
        let me = TxKey::new(10, 0, 1);
        let all = [
            step(me, false, true),
            step(TxKey::new(12, 1, 1), true, true),
        ];
        let budget = XchainBudget::default();
        let decoded = Cell::new(0);
        let read = Cell::new(0);
        let got = find_step(
            stream(&all, &read),
            me,
            &budget,
            || Err(ApiError::Deadline),
            |k| {
                decoded.set(decoded.get() + 1);
                Ok(Some(k))
            },
        );
        assert!(matches!(got, Err(ApiError::Deadline)));
        assert_eq!(decoded.get(), 0);
    }
}

/// The outgoing half of a cross-chain transfer, read from a real store.
#[cfg(test)]
mod xchain_store_tests {
    use std::cell::Cell;

    use kdx_decode::index::pact_entity;
    use kdx_decode::{IndexedBlock, TxIndex};
    use kdx_types::record::BlockRecord;

    use super::*;
    use crate::testutil::{self, Fixture};

    /// The start tx of every pact here (chain 2); it is not stored, the walk skips it.
    fn start(n: u32) -> TxKey {
        TxKey::new(100 + n, 2, 1)
    }

    /// A synthetic pact id (never a real request key).
    fn pact(n: u8) -> Hash32 {
        Hash32([0xA0 + n; 32])
    }

    /// Block (chain 0, `height`): its coinbase, then one `cont` step of `p` per flag.
    fn block(height: u32, p: &Hash32, oks: &[bool]) -> IndexedBlock {
        let cmd = serde_json::json!({"payload": {"cont": {"pactId": p.to_b64url(), "step": 1}}});
        let coinbase = TxRecord {
            key: TxKey::new(height, 0, 0),
            status_ok: true,
            ..TxRecord::default()
        };
        let txs: Vec<TxRecord> = std::iter::once(coinbase)
            .chain(oks.iter().enumerate().map(|(i, &ok)| {
                let mut rk = [0u8; 32];
                rk[..4].copy_from_slice(&height.to_be_bytes());
                rk[4..6].copy_from_slice(&(i as u16).to_be_bytes());
                rk[6] = p.0[0];
                TxRecord {
                    key: TxKey::new(height, 0, i as u16 + 1),
                    request_key: Some(Hash32(rk)),
                    cmd: Some(serde_json::to_vec(&cmd).unwrap()),
                    status_ok: ok,
                    ..TxRecord::default()
                }
            }))
            .collect();
        let idx = txs
            .iter()
            .map(|r| TxIndex {
                key: r.key,
                postings: if r.key.is_coinbase() {
                    Vec::new()
                } else {
                    vec![(Family::Pact, pact_entity(p))]
                },
                pact_id: None,
                code_hash: None,
                d3: Default::default(),
                holders: Vec::new(),
            })
            .collect();
        let mut h = [0u8; 32];
        h[..4].copy_from_slice(&height.to_be_bytes());
        IndexedBlock {
            block: BlockRecord {
                hash: Hash32(h),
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

    /// Store `blocks` of pact `p` from `height` on (one block per entry), returning the next
    /// free height.
    fn put(f: &Fixture, mut height: u32, p: &Hash32, blocks: &[Vec<bool>]) -> u32 {
        for oks in blocks {
            f.apply_block(&block(height, p, oks));
            height += 1;
        }
        height
    }

    fn view(f: &Fixture) -> View {
        f.st.store
            .view(Instant::now() + std::time::Duration::from_secs(60))
            .unwrap()
    }

    /// The lookup with a matcher that accepts every step it is asked about, counting decodes.
    fn lookup(
        v: &View,
        n: u8,
        budget: &XchainBudget,
        decoded: &Cell<usize>,
    ) -> ApiResult<Option<TxKey>> {
        outgoing_cont(
            v,
            &pact(n),
            start(u32::from(n)),
            budget,
            || v.check_deadline(),
            |k| {
                decoded.set(decoded.get() + 1);
                Ok(Some(k))
            },
        )
    }

    /// One successful continuation, then 1,200 failed retries (more than the old
    /// 1,000-step newest-first cap): the link is found, and cheaply.
    #[test]
    fn success_then_1200_failed_retries_is_found() {
        let f = testutil::store();
        let p = pact(1);
        let mut h = put(&f, 200, &p, &[vec![true]]);
        h = put(&f, h, &p, &vec![vec![false; 100]; 12]);
        assert_eq!(h, 213);
        let v = view(&f);
        let budget = XchainBudget::default();
        let decoded = Cell::new(0);
        let got = lookup(&v, 1, &budget, &decoded).unwrap();
        assert_eq!(got, Some(TxKey::new(200, 0, 1)));
        assert_eq!(decoded.get(), 1);
        let spent = XCHAIN_BUDGET - budget.left();
        assert!(spent < 20, "spent {spent} reads");
    }

    /// The success is not the first step: failed retries before and after it.
    #[test]
    fn success_between_failed_retries_is_found() {
        let f = testutil::store();
        let p = pact(2);
        let mut h = put(&f, 300, &p, &[vec![false, false, false]]);
        h = put(&f, h, &p, &[vec![false, true, false]]);
        put(&f, h, &p, &vec![vec![false; 100]; 11]);
        let v = view(&f);
        let budget = XchainBudget::default();
        let decoded = Cell::new(0);
        let got = lookup(&v, 2, &budget, &decoded).unwrap();
        assert_eq!(got, Some(TxKey::new(301, 0, 2)));
        assert_eq!(decoded.get(), 1, "failed steps are never decoded");
        assert!(XCHAIN_BUDGET - budget.left() < 20);
    }

    /// No step succeeded: no other half, and no error.
    #[test]
    fn no_success_is_none() {
        let f = testutil::store();
        let p = pact(3);
        put(&f, 400, &p, &[vec![false; 5], vec![false; 3]]);
        let v = view(&f);
        let budget = XchainBudget::default();
        let decoded = Cell::new(0);
        assert_eq!(lookup(&v, 3, &budget, &decoded).unwrap(), None);
        assert_eq!(decoded.get(), 0);
        // A pact with no stored step at all.
        assert_eq!(lookup(&v, 9, &budget, &decoded).unwrap(), None);
    }

    /// A full page of lookups whose pacts hold only failed retries spends at most the
    /// request budget, then every lookup (an honest one too) answers `None`, not an error.
    #[test]
    fn a_page_exhausting_the_budget_degrades_to_none() {
        let f = testutil::store();
        let mut h = 500;
        for n in 1..=3u8 {
            h = put(&f, h, &pact(n), &vec![vec![false; 100]; 9]);
        }
        put(&f, h, &pact(4), &[vec![true]]);
        let v = view(&f);
        let budget = XchainBudget::default();
        let decoded = Cell::new(0);
        for n in 1..=3u8 {
            assert_eq!(lookup(&v, n, &budget, &decoded).unwrap(), None);
        }
        assert_eq!(budget.left(), 0, "the budget is spent");
        assert_eq!(decoded.get(), 0);
        assert_eq!(lookup(&v, 4, &budget, &decoded).unwrap(), None);
        assert_eq!(budget.left(), 0);
    }
}

#[cfg(test)]
mod nft_screen_tests {
    use kdx_types::record::EventRec;
    use kdx_types::MemDict;
    use serde_json::json;

    use super::*;
    use crate::testutil::{self, Fixture};

    const ACCOUNT: &str = "k:acct";

    /// A store whose dictionary holds a trusted ledger's `TRANSFER` (module, name, hash) and
    /// a lookalike event outside the allowlist, and a check for [`ACCOUNT`] on the first.
    struct Rig {
        f: Fixture,
        check: NftCheck,
        ledger: EventRec,
        other: EventRec,
    }

    fn rig() -> Rig {
        let f = testutil::store();
        let hash = f.intern(DictKind::ModuleHash, "hash-a");
        let mk = |module: &str, name: &str| EventRec {
            module: f.intern(DictKind::Module, module),
            name: f.intern(DictKind::EventName, name),
            module_hash: hash,
            params: Vec::new(),
        };
        let ledger = mk("marmalade.ledger", "marmalade.ledger.TRANSFER");
        let other = mk("free.other", "free.other.TRANSFER");
        let check = NftCheck {
            account: ACCOUNT.to_owned(),
            names: vec![ledger.name],
        };
        Rig {
            f,
            check,
            ledger,
            other,
        }
    }

    fn params(v: &Value) -> Vec<u8> {
        kdx_types::value::to_vec(v, &MemDict::default())
    }

    fn with(e: &EventRec, p: Vec<u8>) -> EventRec {
        EventRec {
            params: p,
            ..e.clone()
        }
    }

    fn rec(events: Vec<EventRec>) -> TxRecord {
        TxRecord {
            key: TxKey::new(10, 0, 1),
            status_ok: true,
            events,
            ..TxRecord::default()
        }
    }

    /// Whether the pre-check keeps `r` (hands it back for the full load).
    fn kept(r: &Rig, rec: TxRecord) -> bool {
        let v =
            r.f.st
                .store
                .view(Instant::now() + std::time::Duration::from_secs(60))
                .unwrap();
        r.check
            .screen(&v, rec.key, Some(rec.clone()))
            .unwrap()
            .map(|got| assert_eq!(got, rec))
            .is_some()
    }

    fn transfer(from: &str, to: &str) -> Vec<u8> {
        params(&json!(["t:1", from, to, 1.0]))
    }

    /// The predicate both ways: the account as `from` or as `to` of a 4-parameter trusted
    /// ledger `TRANSFER` keeps the tx; another account's transfer, a 3-parameter one, a
    /// lookalike outside the allowlist, a non-array parameter list and a tx without events
    /// skip it.
    #[test]
    fn the_predicate_keeps_the_account_and_skips_the_rest() {
        let r = rig();
        let ev = |p| rec(vec![with(&r.ledger, p)]);
        assert!(kept(&r, ev(transfer(ACCOUNT, "k:x"))));
        assert!(kept(&r, ev(transfer("k:x", ACCOUNT))));
        assert!(!kept(&r, ev(transfer("k:x", "k:y"))));
        assert!(!kept(&r, ev(params(&json!(["t:1", ACCOUNT, "k:x"])))));
        assert!(!kept(&r, ev(params(&json!({"from": ACCOUNT})))));
        assert!(!kept(
            &r,
            rec(vec![with(&r.other, transfer(ACCOUNT, "k:x"))])
        ));
        assert!(!kept(&r, rec(Vec::new())));
        // One matching event among others keeps the tx.
        let both = rec(vec![
            with(&r.other, transfer(ACCOUNT, "k:x")),
            with(&r.ledger, transfer("k:x", ACCOUNT)),
        ]);
        assert!(kept(&r, both));
    }

    /// A record that keeps its raw output or an `extra` map is not rendered from its typed
    /// events, so it falls back to the full load even when no event could give a row.
    #[test]
    fn raw_output_or_extra_fall_back_to_the_full_load() {
        let r = rig();
        let mut raw = rec(vec![with(&r.ledger, transfer("k:x", "k:y"))]);
        assert!(!kept(&r, raw.clone()));
        raw.raw_output = Some(vec![0x80]);
        assert!(kept(&r, raw));
        let mut extra = rec(Vec::new());
        extra.extra = Some(vec![0x80]);
        assert!(kept(&r, extra));
    }

    /// A trusted-ledger `TRANSFER` whose params do not decode falls back to the full load
    /// (which reports what it reports), while the same bytes on an event outside the
    /// allowlist are never read.
    #[test]
    fn undecodable_candidate_params_fall_back_to_the_full_load() {
        let r = rig();
        let bad = vec![0xc1];
        assert!(kept(&r, rec(vec![with(&r.ledger, bad.clone())])));
        assert!(!kept(&r, rec(vec![with(&r.other, bad)])));
    }

    /// An event whose module, name or module-hash id is not in the dictionary falls back to
    /// the full load, whatever its params.
    #[test]
    fn unresolved_dict_names_fall_back_to_the_full_load() {
        let r = rig();
        let p = transfer("k:x", "k:y");
        let ok = with(&r.other, p);
        assert!(!kept(&r, rec(vec![ok.clone()])));
        for broken in [
            EventRec {
                module: 9_999,
                ..ok.clone()
            },
            EventRec {
                name: 9_999,
                ..ok.clone()
            },
            EventRec {
                module_hash: 9_999,
                ..ok
            },
        ] {
            assert!(kept(&r, rec(vec![broken])));
        }
    }
}
