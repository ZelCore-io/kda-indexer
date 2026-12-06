//! Stock rows from orphaned blocks, settled on the node: the `blocksFromHeight` page shift
//! (allowlist `graphql-orphan-page-shift`) and the `/txs/recent` block hash (allowlist
//! `cwd-recent-orphan-block`).
//!
//! Both classes accept a difference only when ours is shown right on the node. Canonicity is
//! always read on the branch of the node's current cut (`POST header/branch` with the cut's
//! hash as `upper`, through [`Ctx::canonical_reread`]: one cut read per compare, re-read once
//! when a height is above it). The plain `GET header?minheight=&maxheight=` range lists forks
//! too, so it is never used to prove a block canonical. Every node read goes through the node
//! client and its limiter and counts against the compare's node read cap and the run's node
//! budget; each proof step (a canonical-header lookup or a `/poll`) first takes one step from
//! this module's own run cap ([`ORPHAN_CLASS_RUN_READS`]). A read error, a 5xx, a timeout or a
//! spent cap refuses: the answers are left exactly as they were.
//!
//! **The page shift (`blocksFromHeight`).** A request for one height `H` on a set of chains
//! (`chainIds`, or every chain of the graph at `H` when it has none), on its first page.
//! The stock GraphQL indexer can list an orphan beside the canonical block of a chain; the
//! extra row pushes a canonical block of another chain to its next page, and its rows are in
//! no stable order. Accepted only when:
//! - ours lists exactly one block per requested chain, all at `H`, and says no next page;
//! - each of ours' blocks is the node's canonical header at `(chain, H)` on the cut's
//!   branch, so ours' set of (chain, hash) is the node's canonical set; ours' `canonical`, when
//!   selected, is `true`;
//! - every stock row ours lacks is not canonical on the node: the canonical header at its own
//!   (chain, height) is another block (stock's own `canonical: false` is not enough);
//! - stock lists no (chain, hash) twice, and the blocks ours lists that stock's page lacks
//!   (the shifted rows) are no more than stock's extra rows; with any shifted row, stock's page
//!   says it has a next page (when `hasNextPage` is selected) and, when `first` is given, is
//!   exactly `first` rows long;
//! - every field a shifted row of ours selects is proven by the node's canonical header
//!   ([`crate::graphql_window::block_fields`]: hash, height, chainId, creationTime, epoch,
//!   parent, payloadHash, nonce, target, weight, difficulty, powHash, id, `__typename`; plus
//!   `canonical: true`). A shifted row that selects anything the header cannot prove
//!   (`transactions`, `coinbase`, `minerAccount`, `events`, `neighbors`, ...) needs stock's
//!   own copy of that block: in the live compare the harness asks stock the same document for
//!   that one chain (`chainIds: ["<chain>"]`, the request's other arguments kept), and its
//!   answer must be exactly one row, the same (chain, height, hash). That copy joins stock's
//!   page and ours' row stays, so every field of it is compared as usual. The row's header
//!   fields are still checked against the node's header first, except `parent`, which is
//!   compared with stock's copy only (the node proved that copy's hash). Each copy takes one
//!   read from the run's stock-copy cap ([`SHIFT_COPY_RUN_READS`]); spent, it refuses. Without a live
//!   stock (`kda-compare referee`), a failed or other answer, or a field of ours that differs
//!   from the header, it refuses. The harness never fetches stock's next page (a replayed
//!   document need not declare `$after`).
//!
//! The node part of the proof is on one cut: when the cut is read again partway (a height
//! above it), the headers read on the earlier cut are dropped and the proof starts over once;
//! a second re-read refuses.
//!
//! Then stock's extra rows leave its page, ours' header-proven shifted rows leave ours, stock's
//! copies read for the other shifted rows join its page, stock's rows take ours' order (so the
//! page compares as a set keyed by (chain, height, hash): block order within one height is not
//! a contract) and stock's `hasNextPage` takes ours'. The rows both sides list stay in the
//! compare and every field of theirs, nested lists included, is compared as usual.
//!
//! **The block hash (`/txs/recent`).** chainweb-data can serve a recent tx in an orphaned
//! block, at ours' height or another one (seen live 2026-12-04: one height lower), and can
//! list the tx twice: once in ours' block and once in the orphan. For a request key ours lists
//! exactly once, and stock once or twice (then one copy in ours' block), a stock copy in
//! another block on the same chain is accepted as an orphan copy only when the node's `/poll`
//! puts the request key in ours' block (and at ours' height when it reports one), ours' block
//! is the canonical header at ours' (chain, height), and, when stock's copy is at another
//! height, stock's block is not the canonical header at its own height (both reads on one
//! cut). Stock's copy is the orphan's
//! execution, so the fields that depend on the block are proven on the node, not against it:
//! ours' `result` is the `/poll` outcome (`success` = `TxSucceeded`, `failure` = `TxFailed`),
//! ours' `continuation` is the `/poll` one (strict JSON equality), and ours' `blockTime` is
//! the canonical header's `creationTime` to the microsecond, also when it equals stock's. Then
//! a single stock row takes ours' `blockHash`, `height` (and `blockTime` when it differs),
//! and every other field still compares: a row that differs anywhere else stays a diff. A
//! duplicate orphan copy leaves stock's answer, and stock's copy in ours' block compares
//! with ours' row on every field. Stock's other copies (three or more), ours listing the key
//! twice, a copy on another chain, or no node all stay diffs. `/txs/events` orphan copies
//! are `oracle-orphan-rows`' (`run/orphan_rows.rs`), which proves ours' event row against the
//! canonical block's payload.

use std::collections::BTreeMap;

use serde_json::Map;

use super::*;
use crate::graphql::{Answer, GqlOp};
use crate::graphql_window::{block_fields, root_args, root_selection, text, var_default, Reads};

/// Visible hit of a `blocksFromHeight` page the stock orphan shift explains.
pub(crate) const ORPHAN_PAGE_SHIFT_PATH: &str = "/~graphql-orphan-page-shift";
/// Visible hit of `/txs/recent` rows whose stock block is an orphan.
pub(crate) const RECENT_ORPHAN_BLOCK_PATH: &str = "/~cwd-recent-orphan-block";
/// Visible hit of a short chainweb-data `/txs/recent` explained by its orphan duplicate copies
/// (allowlist `cwd-recent-orphan-short`).
pub(crate) const RECENT_ORPHAN_SHORT_PATH: &str = "/~cwd-recent-orphan-short";
/// Visible hit of a chainweb-data 404 or empty `/txs/tx`, `/txs/txs` whose rows of ours the
/// node proves (allowlist `cwd-tx-gap-node`).
pub(crate) const TX_GAP_NODE_PATH: &str = "/~cwd-tx-gap-node";
/// Most of ours' rows proven for one stock `/txs/tx` or `/txs/txs` gap.
const TX_GAP_MAX_ROWS: usize = 10;
/// Proof steps the two classes may start in one run: one per canonical-header lookup (up to
/// four node reads: the cut, the branch, a re-read cut and the branch again; none when the
/// compare already holds the answer) and one per `/poll`. The node reads themselves are bounded
/// by the compare's node read cap and the run's node budget.
pub(crate) const ORPHAN_CLASS_RUN_READS: usize = 2_000;
/// Stock copies of shifted blocks the page shift may read in one run (each is one GraphQL
/// read of stock, paced like the compare's own; at most [`SHIFT_MAX_CHAINS`] per compare).
pub(crate) const SHIFT_COPY_RUN_READS: usize = 200;
/// Chains one page-shift compare reads (the graph has 20).
const SHIFT_MAX_CHAINS: usize = 20;
/// Stock rows ours lacks that one page-shift compare reads on the node.
const SHIFT_MAX_EXTRAS: usize = 5;
/// `/txs/recent` rows one compare tries (its page holds 10).
const RECENT_MAX_ROWS: usize = 10;

/// A block row of a `blocksFromHeight` page: (chain, height, hash).
fn block_key(edge: &Value) -> Option<(u8, u64, String)> {
    let n = edge.get("node")?;
    let c = text(n.get("chainId")?)?.parse::<u8>().ok()?;
    let h = text(n.get("height")?)?.parse::<u64>().ok()?;
    let hash = n.get("hash")?.as_str()?.to_string();
    Some((c, h, hash))
}

/// The page's root connection when the answer is exactly `{"data": {"blocksFromHeight":
/// {edges, pageInfo?}}}` with no errors.
fn shift_conn(a: &Answer) -> Option<&Map<String, Value>> {
    if a.status != 200 || a.body.get("errors").is_some() {
        return None;
    }
    let d = a.body.get("data")?.as_object()?;
    if d.len() != 1 {
        return None;
    }
    let c = d.get("blocksFromHeight")?.as_object()?;
    c.get("edges")?.as_array()?;
    c.keys()
        .all(|k| k == "edges" || k == "pageInfo")
        .then_some(c)
}

fn has_next(c: &Map<String, Value>) -> Option<bool> {
    c.get("pageInfo")?.get("hasNextPage")?.as_bool()
}

/// The request's height and chains (`chainIds`, else `all` at the height) and its `first`:
/// `None` unless the root is `blocksFromHeight` with `startHeight` = `endHeight`, no other
/// filter and no paging argument but `first`.
pub(crate) fn shift_request(
    query: &str,
    vars: &Map<String, Value>,
    all: impl Fn(u64) -> Vec<u8>,
) -> Option<(u64, Vec<u8>, Option<u64>)> {
    let (field, _) = root_selection(query, "blocksFromHeight")?;
    if field != "blocksFromHeight" {
        return None;
    }
    let mut got: BTreeMap<String, Value> = BTreeMap::new();
    for (name, value) in root_args(query, "blocksFromHeight")? {
        let v = match value.strip_prefix('$') {
            Some(var) => match vars.get(var) {
                Some(v) => v.clone(),
                // A default the harness does not read refuses.
                None if var_default(query, var) => return None,
                None => Value::Null,
            },
            None => serde_json::from_str(&value).ok()?,
        };
        if !["startHeight", "endHeight", "chainIds", "first"].contains(&name.as_str()) {
            return None;
        }
        if got.insert(name, v).is_some() {
            return None;
        }
    }
    let h = got.get("startHeight")?.as_u64()?;
    if got.get("endHeight")?.as_u64()? != h {
        return None;
    }
    let first = match got.get("first") {
        None | Some(Value::Null) => None,
        Some(f) => Some(f.as_u64()?),
    };
    let mut chains: Vec<u8> = match got.get("chainIds") {
        None | Some(Value::Null) => all(h),
        Some(Value::Array(xs)) => xs
            .iter()
            .map(|x| text(x)?.parse::<u8>().ok())
            .collect::<Option<Vec<u8>>>()?,
        Some(_) => return None,
    };
    chains.sort_unstable();
    chains.dedup();
    (!chains.is_empty()).then_some((h, chains, first))
}

/// The fields of a block row the node's header can prove ([`block_fields`]); the rest left out.
fn header_part(n: &Value) -> Value {
    const HEADER: &[&str] = &[
        "__typename",
        "id",
        "hash",
        "height",
        "chainId",
        "nonce",
        "payloadHash",
        "target",
        "weight",
        "creationTime",
        "epoch",
        "difficulty",
        "powHash",
    ];
    let m = n
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(f, _)| HEADER.contains(&f.as_str()))
        .map(|(f, v)| (f.clone(), v.clone()))
        .collect();
    Value::Object(m)
}

/// Ours' shifted row `n` (`canonical` removed) on chain `c` against the node's canonical
/// header `hd`: `Ok(false)` when the header proves every field, `Ok(true)` when the row also
/// selects fields the header cannot prove (stock's own copy is then needed), or why not.
pub(super) fn shifted_row_proof(c: u8, n: &Value, hd: &Value) -> Result<bool, String> {
    use crate::graphql_window::Field;
    match block_fields(n, hd, false) {
        Ok(()) => Ok(false),
        Err(Field::Differs(f)) => Err(format!(
            "ours' shifted block on chain {c} differs from the node's header at {f}"
        )),
        // The fields the header proves must still be its own: only those.
        Err(Field::Unchecked(_)) => match block_fields(&header_part(n), hd, false) {
            Ok(()) => Ok(true),
            Err(Field::Differs(f)) => Err(format!(
                "ours' shifted block on chain {c} differs from the node's header at {f}"
            )),
            // A header field the node's header does not carry (no `powHash` in it, say).
            Err(Field::Unchecked(f)) => Err(format!(
                "ours' shifted block on chain {c} selects {f}, which the node's header does \
                 not carry"
            )),
        },
    }
}

/// The document and variables of a one-height `blocksFromHeight` request ([`shift_request`])
/// asked for chain `c` alone: `chainIds` becomes `["c"]` (its variable's value, when it is
/// one), every other argument and the selection kept. `None` when the root's argument list
/// does not read or the root is named more than once.
pub(crate) fn one_chain_request(
    query: &str,
    vars: &Map<String, Value>,
    c: u8,
) -> Option<(String, Map<String, Value>)> {
    const ROOT: &str = "blocksFromHeight";
    let args = root_args(query, ROOT)?;
    if query.matches(ROOT).count() != 1 {
        return None;
    }
    let at = query.find(ROOT)? + ROOT.len();
    let open = at + query[at..].find(|ch: char| !ch.is_whitespace())?;
    if !query[open..].starts_with('(') {
        return None;
    }
    // The matching `)`, strings skipped.
    let b = query.as_bytes();
    let (mut i, mut depth, mut close) = (open, 0i32, None);
    while i < b.len() {
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    close = Some(i);
                    break;
                }
            }
            _ => {}
        }
        i += 1;
    }
    let close = close?;
    let mut vars = vars.clone();
    let mut out = Vec::new();
    let mut named = false;
    for (name, value) in args {
        if name == "chainIds" {
            named = true;
            match value.strip_prefix('$') {
                Some(var) => {
                    vars.insert(var.to_string(), json!([c.to_string()]));
                    out.push(format!("{name}: {value}"));
                }
                None => out.push(format!("{name}: [\"{c}\"]")),
            }
        } else {
            out.push(format!("{name}: {value}"));
        }
    }
    if !named {
        out.push(format!("chainIds: [\"{c}\"]"));
    }
    let q = format!(
        "{}({}){}",
        &query[..open],
        out.join(", "),
        &query[close + 1..]
    );
    Some((q, vars))
}

impl Ctx {
    /// Takes one read from the two classes' run cap; false once it is spent.
    pub(super) fn take_orph_read(&self) -> bool {
        self.orph_reads
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
    }

    /// Takes one stock-copy read from the page shift's run cap; false once it is spent.
    pub(super) fn take_shift_copy_read(&self) -> bool {
        self.shift_copy_reads
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(1),
            )
            .is_ok()
    }

    /// The node's canonical header at `(c, h)` on the current cut's branch, within the caps.
    pub(super) async fn orph_canonical(
        &self,
        c: u8,
        h: u64,
        st: &mut Reads,
    ) -> Result<Value, String> {
        if !self.take_orph_read() {
            return Err("the orphan classes' run cap is reached".into());
        }
        self.canonical_reread(c, h, st).await.ok_or_else(|| {
            format!(
                "{}canonical header at chain {c} height {h}: none (read failed, cap or above \
                 the cut)",
                super::orphan_rows::NODE_READ
            )
        })
    }

    /// The page-shift class on an oracle pair's answers (module docs). Returns its visible hit
    /// when it settled the page, after rewriting both answers; `None` (answers untouched) when
    /// the shape does not apply or a proof fails.
    pub(crate) async fn gql_orphan_page_shift(
        &self,
        tb: Option<&crate::target::Target>,
        op: &GqlOp,
        vars: &Map<String, Value>,
        a: &mut Answer,
        b: &mut Answer,
        st: &mut Reads,
    ) -> Option<DiffEntry> {
        let (ca, cb) = (shift_conn(a)?, shift_conn(b)?);
        let edges = |c: &Map<String, Value>| c["edges"].as_array().cloned().unwrap_or_default();
        let (ea, eb) = (edges(ca), edges(cb));
        // Only a stock row ours lacks starts the class (no reads otherwise).
        let ours: Vec<(u8, u64, String)> = ea.iter().filter_map(block_key).collect();
        let theirs: Vec<(u8, u64, String)> = eb.iter().filter_map(block_key).collect();
        if theirs.iter().all(|k| ours.contains(k)) {
            return None;
        }
        let graph = &self.graph;
        let (h, chains, first) = shift_request(&op.query, vars, |h| graph.chains_at(h).to_vec())?;
        let (na, nb) = (has_next(ca), has_next(cb));
        let proof = match self
            .shift_proof(&ea, &eb, (h, &chains, first), (na, nb), st)
            .await
        {
            Ok((extras, shifted, unproven)) => {
                // Stock's own copy of each shifted block the header cannot prove.
                let mut copies = Vec::new();
                let mut why = None;
                for k in &unproven {
                    match self.shift_stock_copy(tb, op, vars, k).await {
                        Ok(e) => copies.push(e),
                        Err(w) => {
                            why = Some(w);
                            break;
                        }
                    }
                }
                match why {
                    Some(w) => Err(w),
                    None => Ok((extras, shifted, copies)),
                }
            }
            Err(why) => Err(why),
        };
        match proof {
            Ok((extras, shifted, copies)) => {
                let key = |e: &Value| block_key(e).expect("checked");
                let order: Vec<_> = ea
                    .iter()
                    .filter(|e| !shifted.contains(&key(e)))
                    .map(key)
                    .collect();
                let mut kept: Vec<Value> = eb
                    .iter()
                    .filter(|e| !extras.contains(&key(e)))
                    .cloned()
                    .chain(copies.iter().cloned())
                    .collect();
                kept.sort_by_key(|e| order.iter().position(|k| *k == key(e)));
                let ca = a.body.pointer_mut("/data/blocksFromHeight")?;
                if let Some(Value::Array(x)) = ca.get_mut("edges") {
                    x.retain(|e| !shifted.contains(&key(e)));
                }
                let cb = b.body.pointer_mut("/data/blocksFromHeight")?;
                cb["edges"] = Value::Array(kept);
                if let (Some(x), Some(_)) = (na, nb) {
                    cb["pageInfo"]["hasNextPage"] = Value::Bool(x);
                }
                let k = |v: &[(u8, u64, String)]| -> Vec<Value> {
                    v.iter().map(|(c, h, x)| json!([c, h, x])).collect()
                };
                Some(DiffEntry {
                    path: ORPHAN_PAGE_SHIFT_PATH.into(),
                    kind: DiffKind::Changed,
                    a: Some(
                        json!({"height": h, "chains": chains.len(), "shifted": k(&shifted),
                        "readFromStock": k(&copies.iter().map(key).collect::<Vec<_>>())}),
                    ),
                    b: Some(json!({"orphans": k(&extras), "hasNextPage": nb})),
                })
            }
            Err(why) => {
                tracing::debug!(%why, "graphql orphan page shift refused");
                None
            }
        }
    }

    /// The page-shift proof: `Ok((stock's extra rows, ours' shifted rows))`, or why not.
    #[allow(clippy::type_complexity)]
    async fn shift_proof(
        &self,
        ea: &[Value],
        eb: &[Value],
        (h, chains, first): (u64, &[u8], Option<u64>),
        (next_a, next_b): (Option<bool>, Option<bool>),
        st: &mut Reads,
    ) -> Result<
        (
            Vec<(u8, u64, String)>,
            Vec<(u8, u64, String)>,
            Vec<(u8, u64, String)>,
        ),
        String,
    > {
        if chains.len() > SHIFT_MAX_CHAINS {
            return Err(format!("{} chains, above the cap", chains.len()));
        }
        let ours: Vec<(u8, u64, String)> = ea
            .iter()
            .map(|e| block_key(e).ok_or("a row of ours without chainId, height or hash"))
            .collect::<Result<_, _>>()?;
        let theirs: Vec<(u8, u64, String)> = eb
            .iter()
            .map(|e| block_key(e).ok_or("a stock row without chainId, height or hash"))
            .collect::<Result<_, _>>()?;
        // Ours: exactly one block per requested chain, all at the height, no next page.
        let mut ours_chains: Vec<u8> = ours.iter().map(|k| k.0).collect();
        ours_chains.sort_unstable();
        if ours_chains != chains {
            return Err(format!(
                "ours lists chains {ours_chains:?}, not one block on each of {chains:?}"
            ));
        }
        if let Some(k) = ours.iter().find(|k| k.1 != h) {
            return Err(format!("ours lists a block at height {}, not {h}", k.1));
        }
        if next_a == Some(true) {
            return Err("ours says it has a next page".into());
        }
        for e in ea {
            if let Some(c) = e.pointer("/node/canonical") {
                if c != &Value::Bool(true) {
                    return Err(format!("ours' row says canonical {c}"));
                }
            }
        }
        // Stock: no (chain, hash) twice; its extra rows and ours' shifted rows.
        for (i, k) in theirs.iter().enumerate() {
            if theirs[..i].contains(k) {
                return Err(format!("stock lists {k:?} twice"));
            }
        }
        let extras: Vec<(u8, u64, String)> = theirs
            .iter()
            .filter(|k| !ours.contains(k))
            .cloned()
            .collect();
        let shifted: Vec<(u8, u64, String)> = ours
            .iter()
            .filter(|k| !theirs.contains(k))
            .cloned()
            .collect();
        if extras.len() > SHIFT_MAX_EXTRAS {
            return Err(format!(
                "{} stock rows ours lacks, above the cap",
                extras.len()
            ));
        }
        if shifted.len() > extras.len() {
            return Err(format!(
                "stock's page lacks {} of ours' blocks but lists only {} rows ours lacks",
                shifted.len(),
                extras.len()
            ));
        }
        if !shifted.is_empty() {
            if next_b == Some(false) {
                return Err("stock's page lacks blocks of ours yet says no next page".into());
            }
            if first.is_some_and(|f| f != theirs.len() as u64) {
                return Err("stock's page lacks blocks of ours yet is not full".into());
            }
        }
        // One cut for the whole proof: when the cut is read again partway (a height above
        // it), the headers read on the earlier cut are dropped and the proof starts over, once.
        for _ in 0..2 {
            let before = st.cut_rereads();
            let r = self
                .shift_node_proof(ea, &ours, &extras, &shifted, st)
                .await;
            if st.cut_rereads() == before {
                // Ours' shifted rows the header proves leave ours; the others stay, for
                // stock's own copy.
                return r.map(|unproven| {
                    let proven = shifted
                        .iter()
                        .filter(|k| !unproven.contains(k))
                        .cloned()
                        .collect();
                    (extras, proven, unproven)
                });
            }
            st.clear_canonical();
        }
        Err("the node's cut moved during the proof, twice".into())
    }

    /// The node part of [`Self::shift_proof`]: ours' blocks canonical, stock's extra rows
    /// not, and every field of ours' shifted rows the canonical header's. Returns the shifted
    /// rows that select a field the header cannot prove (none of the fields it proves differs:
    /// they are checked apart first), for stock's own copy.
    async fn shift_node_proof(
        &self,
        ea: &[Value],
        ours: &[(u8, u64, String)],
        extras: &[(u8, u64, String)],
        shifted: &[(u8, u64, String)],
        st: &mut Reads,
    ) -> Result<Vec<(u8, u64, String)>, String> {
        // Ours on the node: each block the canonical header at (chain, height).
        let mut canon: HashMap<(u8, u64), Value> = HashMap::new();
        for (c, hh, hash) in ours {
            let hd = self.orph_canonical(*c, *hh, st).await?;
            if hd.get("hash").and_then(Value::as_str) != Some(hash.as_str()) {
                return Err(format!(
                    "ours' block {hash} on chain {c} is not the canonical one at {hh}"
                ));
            }
            canon.insert((*c, *hh), hd);
        }
        // Every stock row ours lacks: not canonical at its own (chain, height).
        for (c, hh, hash) in extras {
            let hd = match canon.get(&(*c, *hh)) {
                Some(hd) => hd.clone(),
                None => self.orph_canonical(*c, *hh, st).await?,
            };
            if hd.get("hash").and_then(Value::as_str) == Some(hash.as_str()) {
                return Err(format!(
                    "stock's row {hash} on chain {c} at {hh} is canonical on the node"
                ));
            }
        }
        // Every field a shifted row of ours selects, against the canonical header.
        let mut unproven = Vec::new();
        for k in shifted {
            let e = ea
                .iter()
                .find(|e| block_key(e).as_ref() == Some(k))
                .ok_or("a shifted row vanished")?;
            let mut n = e.get("node").cloned().unwrap_or_default();
            if let Some(m) = n.as_object_mut() {
                // Checked `true` above, against the node's branch read.
                m.remove("canonical");
            }
            if shifted_row_proof(k.0, &n, &canon[&(k.0, k.1)])? {
                unproven.push(k.clone());
            }
        }
        Ok(unproven)
    }

    /// Stock's own copy of ours' shifted block `k`: the same document asked of stock (B) for
    /// that one chain. Exactly one row, the same (chain, height, hash), or why not.
    async fn shift_stock_copy(
        &self,
        tb: Option<&crate::target::Target>,
        op: &GqlOp,
        vars: &Map<String, Value>,
        k: &(u8, u64, String),
    ) -> Result<Value, String> {
        let tb = tb.ok_or_else(|| {
            format!(
                "ours' shifted block on chain {} selects a field the node's header does not \
                 prove, and stock is not read here",
                k.0
            )
        })?;
        let (q, v) = one_chain_request(&op.query, vars, k.0)
            .ok_or("the document cannot be asked for one chain")?;
        if !self.take_shift_copy_read() {
            return Err("the page shift's run cap on stock copies is reached".into());
        }
        let data = self
            .gql_read_why(tb, &q, Value::Object(v))
            .await
            .map_err(|e| format!("stock's copy of chain {}: {}", k.0, e.text))?;
        let edges = data
            .pointer("/blocksFromHeight/edges")
            .and_then(Value::as_array)
            .ok_or("stock's copy has no blocksFromHeight edges")?;
        match edges.as_slice() {
            [e] if block_key(e).as_ref() == Some(k) => Ok(e.clone()),
            _ => Err(format!(
                "stock's copy of chain {} is not exactly the block {} ({} rows)",
                k.0,
                k.2,
                edges.len()
            )),
        }
    }

    /// The block-hash class on `/txs/recent` rows (module docs): returns its visible hit when
    /// at least one row of `vb` was settled (rewritten, or a duplicate orphan copy removed).
    pub(crate) async fn recent_orphan_blocks(
        &self,
        va: &Value,
        vb: &mut Value,
    ) -> Option<DiffEntry> {
        let (Value::Array(xa), Value::Array(xb)) = (va, &mut *vb) else {
            return None;
        };
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let count = |xs: &[Value], rk: &str| {
            xs.iter()
                .filter(|r| s(r, "requestKey").as_deref() == Some(rk))
                .count()
        };
        let mut st = Reads::default();
        let (mut tried, mut done) = (0usize, Vec::new());
        // Stock's duplicate orphan copies to remove (indexes into `xb`).
        let mut drop: Vec<usize> = Vec::new();
        for i in 0..xb.len() {
            let Some(rk) = s(&xb[i], "requestKey") else {
                continue;
            };
            // Ours lists the tx exactly once; stock once, or twice with one copy in ours'
            // block (the canonical-equal copy, which stays and compares on every field).
            let n_b = count(xb, &rk);
            if count(xa, &rk) != 1 || !(1..=2).contains(&n_b) {
                continue;
            }
            let ra = xa
                .iter()
                .find(|r| s(r, "requestKey").as_deref() == Some(rk.as_str()))
                .expect("once");
            let (Some(abh), Some(bbh)) = (s(ra, "blockHash"), s(&xb[i], "blockHash")) else {
                continue;
            };
            if abh == bbh {
                continue;
            }
            let dup = n_b == 2;
            if dup {
                let other = xb
                    .iter()
                    .enumerate()
                    .find(|(j, r)| *j != i && s(r, "requestKey").as_deref() == Some(rk.as_str()));
                if other.and_then(|(_, r)| s(r, "blockHash")).as_deref() != Some(abh.as_str()) {
                    continue;
                }
            }
            if tried >= RECENT_MAX_ROWS {
                break;
            }
            tried += 1;
            match self.recent_row_proof(&rk, ra, &xb[i], &mut st).await {
                Ok(time) => {
                    let rb = &mut xb[i];
                    let stock_time = rb.get("blockTime").cloned();
                    let stock_height = rb.get("height").cloned();
                    done.push(json!({"requestKey": rk, "chain": row_chain(ra),
                        "height": row_height(ra), "ours": abh, "stock": bbh,
                        "stockHeight": stock_height, "duplicate": dup,
                        "stockBlockTime": if time || dup { stock_time } else { None }}));
                    if dup {
                        drop.push(i);
                        continue;
                    }
                    rb["blockHash"] = Value::String(abh.clone());
                    if let Some(h) = ra.get("height") {
                        rb["height"] = h.clone();
                    }
                    if time {
                        rb["blockTime"] = ra.get("blockTime").cloned().unwrap_or_default();
                    }
                }
                Err(why) => {
                    super::orphan_rows::log_refusal("cwd-recent-orphan-block", "recent", &rk, &why)
                }
            }
        }
        for i in drop.into_iter().rev() {
            xb.remove(i);
        }
        (!done.is_empty()).then(|| DiffEntry {
            path: RECENT_ORPHAN_BLOCK_PATH.into(),
            kind: DiffKind::Changed,
            a: Some(json!({"rows": done.len(), "first": done})),
            b: None,
        })
    }

    /// One `/txs/recent` row's proof: `Ok(true)` when the `blockTime`s differ (ours' is the
    /// canonical header's whenever ours has one).
    async fn recent_row_proof(
        &self,
        rk: &str,
        ra: &Value,
        rb: &Value,
        st: &mut Reads,
    ) -> Result<bool, String> {
        let (Some(c), Some(h)) = (row_chain(ra), row_height(ra)) else {
            return Err("ours' row has no chain or height".into());
        };
        if row_chain(rb) != Some(c) {
            return Err("stock's row is on another chain".into());
        }
        // Both canonical reads on one cut: a re-read cut partway refuses.
        let cut0 = st.cut_rereads();
        let Some(hb) = row_height(rb) else {
            return Err("stock's row has no height".into());
        };
        let ours = ra.get("blockHash").and_then(Value::as_str).unwrap_or("");
        if !self.take_orph_read() {
            return Err("the orphan classes' run cap is reached".into());
        }
        let p = self
            .h7_poll(c, rk, st)
            .await
            .map_err(|e| {
                format!(
                    "{}/poll of {rk} at chain {c} height {h}: {e}",
                    super::orphan_rows::NODE_READ
                )
            })?
            .ok_or_else(|| format!("the node's /poll does not know {rk} on chain {c}"))?;
        if p.pointer("/metaData/blockHash").and_then(Value::as_str) != Some(ours) {
            return Err(format!(
                "the node's /poll puts {rk} in another block than ours'"
            ));
        }
        if let Some(ph) = p.pointer("/metaData/blockHeight") {
            if ph.as_u64() != Some(h) {
                return Err(format!(
                    "the node's /poll puts {rk} at height {ph}, not {h}"
                ));
            }
        }
        // The execution: stock's copy is the orphan's, so ours' outcome is proven on the
        // node's /poll (the canonical block's execution), never against stock's.
        if let Some(r) = ra.get("result") {
            let want = match p.pointer("/result/status").and_then(Value::as_str) {
                Some("success") => "TxSucceeded",
                Some("failure") => "TxFailed",
                _ => return Err(format!("the node's /poll gives no result status for {rk}")),
            };
            if r.as_str() != Some(want) {
                return Err(format!(
                    "ours' result {r} is not the node's /poll outcome {want}"
                ));
            }
        }
        if let Some(x) = ra.get("continuation") {
            let node = p.get("continuation").unwrap_or(&Value::Null);
            if !crate::diff::json_exact_eq(x, node) {
                return Err("ours' continuation is not the node's /poll continuation".into());
            }
        }
        let hd = self.orph_canonical(c, h, st).await?;
        if hd.get("hash").and_then(Value::as_str) != Some(ours) {
            return Err(format!(
                "ours' block {ours} is not canonical at chain {c} height {h}"
            ));
        }
        // Stock's block at another height: not the canonical header at its own height (at
        // ours' height it differs from ours', the canonical one).
        if hb != h {
            let theirs = rb.get("blockHash").and_then(Value::as_str).unwrap_or("");
            let hdb = self.orph_canonical(c, hb, st).await?;
            if hdb.get("hash").and_then(Value::as_str) == Some(theirs) {
                return Err(format!(
                    "stock's block {theirs} is canonical at chain {c} height {hb}"
                ));
            }
        }
        if st.cut_rereads() != cut0 {
            return Err("the node's cut moved during the proof".into());
        }
        // Ours' blockTime is always the canonical header's, also when stock's (the orphan's)
        // equals it: equal to stock's proves nothing.
        let (ta, tb) = (ra.get("blockTime"), rb.get("blockTime"));
        let Some(ta) = ta else {
            return Ok(false);
        };
        let us = hd.get("creationTime").and_then(Value::as_u64);
        if !offset_shift::block_time_is(ta.as_str(), us) {
            return Err("ours' blockTime is not the canonical header's creationTime".into());
        }
        Ok(Some(ta) != tb)
    }
}

/// The stock-gap proof of one row of ours on `/txs/tx` or `/txs/txs` (a `TxDetail`), on the
/// node's reads: `hd` the canonical header at the row's chain and height (on the cut's
/// branch), `p` the node's `/poll` entry, `tx` the request key's tx in that block's payload
/// (its outputs recomputed up to the header's payloadHash). Ours' blockHash must be the
/// canonical one, and then every field of ours' row is proven on the node exactly as a
/// `/v1/txs` row only ours lists is ([`super::orphan_rows::txdetail_row_proof`]): events
/// (order and contents), gas, logs, continuation, txid, metadata, result and success from the
/// payload output and `/poll`; code, data, nonce, sender, gasLimit, gasPrice, ttl,
/// creationTime, signers and sigs from the signed command; blockHash, height, chain and
/// blockTime from the canonical header. A field outside that set refuses; the continuation
/// fields (`pactId`, `step`, `rollback`, `proof`, `initialCode`, `previousSteps`) are not
/// derivable from the block's own payload, so a continuation refuses (stays a diff).
pub(crate) fn tx_gap_row_proof(
    r: &Value,
    p: &Value,
    hd: &Value,
    tx: &kdx_decode::DecodedTx,
) -> Result<(), String> {
    let rk = r.get("requestKey").and_then(Value::as_str).unwrap_or("");
    let ours = r.get("blockHash").and_then(Value::as_str);
    if ours.is_none() || hd.get("hash").and_then(Value::as_str) != ours {
        return Err(format!(
            "ours' block of {rk} is not the canonical one at its height"
        ));
    }
    super::orphan_rows::txdetail_row_proof(r, p, hd, tx).map(|_| ())
}

impl Ctx {
    /// chainweb-data `/txs/recent` shorter than ours (seen live 2026-12-05: 8 rows against
    /// 10): its `limit` slots went to orphan copies of txs already on its page, which it then
    /// lists once. Accepted (ours' proven surplus rows put in stock's list, the visible hit
    /// returned) only
    /// when every one of these holds, else `None` with the answers untouched:
    /// - stock's rows are, by request key, ours' first rows (ours lists each key once);
    /// - stock's `/txs/txs` for each of its keys lists one row, or two; the keys with two
    ///   number exactly ours' surplus; of the two, one is in ours' block and the other is in a
    ///   block that is not the canonical one at its height on the cut's branch (a block the
    ///   node does not know is not canonical either), at or above ours' surplus rows' heights;
    /// - ours' row of every such key, and every surplus row of ours, is proven whole on the
    ///   node ([`Ctx::recent_row_whole`]).
    pub(crate) async fn recent_orphan_short(
        &self,
        tb: &crate::target::Target,
        va: &Value,
        vb: &mut Value,
    ) -> Option<DiffEntry> {
        let (Value::Array(xa), Value::Array(xb)) = (va, &*vb) else {
            return None;
        };
        let s = |r: &Value, k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
        let short = xa.len().checked_sub(xb.len()).filter(|n| *n > 0)?;
        if xa.len() > RECENT_MAX_ROWS {
            return None;
        }
        let ka: Vec<String> = xa
            .iter()
            .map(|r| s(r, "requestKey"))
            .collect::<Option<_>>()?;
        let kb: Vec<String> = xb
            .iter()
            .map(|r| s(r, "requestKey"))
            .collect::<Option<_>>()?;
        let distinct =
            |k: &[String]| k.iter().collect::<std::collections::HashSet<_>>().len() == k.len();
        if !distinct(&ka) || !distinct(&kb) {
            return None;
        }
        let mut head: Vec<&String> = ka[..xb.len()].iter().collect();
        let mut kb_sorted: Vec<&String> = kb.iter().collect();
        head.sort();
        kb_sorted.sort();
        if head != kb_sorted {
            return None;
        }
        let tail = &xa[xb.len()..];
        let tail_top = tail.iter().filter_map(row_height).max()?;
        let refuse = |rk: &str, why: String| {
            super::orphan_rows::log_refusal("cwd-recent-orphan-short", "recent", rk, &why);
            None
        };
        // Stock's own listing of each key: the duplicates.
        let mut dups: Vec<(usize, Value)> = Vec::new();
        for (i, rk) in ka[..xb.len()].iter().enumerate() {
            self.count_request("recent", &tb.name, 1);
            let page = tb.get(&format!("/txs/txs?requestkey={rk}")).await.ok()?;
            let Some(Value::Array(rows)) = page.json() else {
                return refuse(rk, "stock's /txs/txs does not read".into());
            };
            if page.status != 200 {
                return refuse(rk, format!("stock's /txs/txs answered {}", page.status));
            }
            match rows.len() {
                1 => {}
                2 => {
                    let ours = s(&xa[i], "blockHash")?;
                    let (mine, other): (Vec<Value>, Vec<Value>) = rows
                        .into_iter()
                        .partition(|r| s(r, "blockHash").as_deref() == Some(ours.as_str()));
                    if mine.len() != 1 || other.len() != 1 {
                        return refuse(
                            rk,
                            "stock's two copies are not ours' block plus one".into(),
                        );
                    }
                    dups.push((i, other.into_iter().next().expect("one")));
                }
                n => return refuse(rk, format!("stock's /txs/txs lists {n} rows")),
            }
        }
        if dups.len() != short {
            return refuse(
                "-",
                format!(
                    "stock's {} duplicate keys do not explain its {short} missing rows",
                    dups.len()
                ),
            );
        }
        let mut st = Reads::default();
        let cut0 = st.cut_rereads();
        let mut done = Vec::new();
        for (i, copy) in &dups {
            let ra = &xa[*i];
            let rk = &ka[*i];
            let (Some(c), Some(h)) = (row_chain(copy), row_height(copy)) else {
                return refuse(rk, "stock's copy has no chain or height".into());
            };
            if row_chain(ra) != Some(c) || h < tail_top {
                return refuse(
                    rk,
                    "stock's copy is on another chain or below ours' surplus".into(),
                );
            }
            let theirs = s(copy, "blockHash").unwrap_or_default();
            match self.orph_canonical(c, h, &mut st).await {
                Ok(hd) if hd.get("hash").and_then(Value::as_str) != Some(theirs.as_str()) => {}
                Ok(_) => return refuse(rk, format!("stock's copy block {theirs} is canonical")),
                Err(why) => return refuse(rk, why),
            }
            if let Err(why) = self.recent_row_whole(rk, ra, &mut st).await {
                return refuse(rk, why);
            }
            done.push(
                json!({"requestKey": rk, "orphan": theirs, "orphanHeight": h,
                "ours": s(ra, "blockHash")}),
            );
        }
        for r in tail {
            let rk = s(r, "requestKey").unwrap_or_default();
            if let Err(why) = self.recent_row_whole(&rk, r, &mut st).await {
                return refuse(&rk, why);
            }
        }
        if st.cut_rereads() != cut0 {
            return refuse("-", "the node's cut moved during the proof".into());
        }
        let surplus: Vec<Value> = tail
            .iter()
            .filter_map(|r| r.get("requestKey").cloned())
            .collect();
        let tail = tail.to_vec();
        if let Value::Array(xb) = vb {
            xb.extend(tail);
        }
        Some(DiffEntry {
            path: RECENT_ORPHAN_SHORT_PATH.into(),
            kind: DiffKind::Changed,
            a: Some(json!({"short": short, "duplicates": done, "oursProven": surplus})),
            b: None,
        })
    }

    /// The node's `/poll` entry of `rk` (chain `c`, height `h`) through the orphan classes'
    /// run cap; `Err` when the cap is reached, the read fails or the node does not know it.
    async fn orph_poll(&self, c: u8, h: u64, rk: &str, st: &mut Reads) -> Result<Value, String> {
        if !self.take_orph_read() {
            return Err("the orphan classes' run cap is reached".into());
        }
        self.h7_poll(c, rk, st)
            .await
            .map_err(|e| {
                format!(
                    "{}/poll of {rk} at chain {c} height {h}: {e}",
                    super::orphan_rows::NODE_READ
                )
            })?
            .ok_or_else(|| format!("the node's /poll does not know {rk} on chain {c}"))
    }

    /// A `/txs/recent` row of ours (a `TxSummary`) proven whole on the node: the block, height
    /// and blockTime of [`Ctx::recent_row_proof`], then every field against the node's `/poll`
    /// entry, the canonical header and the signed command in that block's payload
    /// ([`super::orphan_rows::summary_row_proof`]: result, which must be present, code, sender,
    /// creationTime, continuation, blockTime; any field it does not cover refuses).
    async fn recent_row_whole(&self, rk: &str, ra: &Value, st: &mut Reads) -> Result<(), String> {
        self.recent_row_proof(rk, ra, ra, st).await?;
        let (Some(c), Some(h)) = (row_chain(ra), row_height(ra)) else {
            return Err("ours' row has no chain or height".into());
        };
        if ra.get("result").is_none() {
            return Err(format!("ours' row {rk} has no result"));
        }
        let p = self.orph_poll(c, h, rk, st).await?;
        let hd = self.orph_canonical(c, h, st).await?;
        let ours = ra.get("blockHash").and_then(Value::as_str);
        if ours.is_none() || hd.get("hash").and_then(Value::as_str) != ours {
            return Err(format!(
                "ours' block of {rk} is not canonical at chain {c} height {h}"
            ));
        }
        let tx = self.node_payload_tx(c, &hd, rk, st).await?;
        super::orphan_rows::summary_row_proof(ra, &p, Some(&hd), None, &tx)
    }

    /// chainweb-data answers `/txs/tx` 404 or `/txs/txs` an empty list where ours lists rows
    /// (seen live 2026-12-04/05: blocks it never ingested, per host). A stock gap only when
    /// every row of ours (at most [`TX_GAP_MAX_ROWS`]) is proven whole by
    /// [`tx_gap_row_proof`] on one cut: else `None`, and the 404 or empty answer stays a
    /// difference.
    pub(crate) async fn tx_stock_gap(&self, va: &Value) -> Option<DiffEntry> {
        let rows: Vec<&Value> = match va {
            Value::Array(x) => x.iter().collect(),
            Value::Object(_) => vec![va],
            _ => return None,
        };
        if rows.is_empty() || rows.len() > TX_GAP_MAX_ROWS {
            return None;
        }
        let mut st = Reads::default();
        let cut0 = st.cut_rereads();
        let mut done = Vec::new();
        for r in rows {
            let rk = r
                .get("requestKey")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let refuse = |why: String| {
                super::orphan_rows::log_refusal("cwd-tx-gap-node", "tx", &rk, &why);
            };
            let (Some(c), Some(h)) = (row_chain(r), row_height(r)) else {
                refuse("ours' row has no chain or height".into());
                return None;
            };
            let hd = match self.orph_canonical(c, h, &mut st).await {
                Ok(hd) => hd,
                Err(why) => {
                    refuse(why);
                    return None;
                }
            };
            if hd.get("hash").is_none() || hd.get("hash") != r.get("blockHash") {
                refuse(format!(
                    "ours' block of {rk} is not the canonical one at its height"
                ));
                return None;
            }
            let p = match self.orph_poll(c, h, &rk, &mut st).await {
                Ok(p) => p,
                Err(why) => {
                    refuse(why);
                    return None;
                }
            };
            let proof = match self.node_payload_tx(c, &hd, &rk, &mut st).await {
                Ok(tx) => tx_gap_row_proof(r, &p, &hd, &tx),
                Err(e) => Err(e),
            };
            if let Err(why) = proof {
                refuse(why);
                return None;
            }
            done.push(json!({"requestKey": rk, "chain": c, "height": h,
                "blockHash": r.get("blockHash")}));
        }
        if st.cut_rereads() != cut0 {
            return None;
        }
        Some(DiffEntry {
            path: TX_GAP_NODE_PATH.into(),
            kind: DiffKind::Extra,
            a: Some(Value::Array(done)),
            b: None,
        })
    }
}
