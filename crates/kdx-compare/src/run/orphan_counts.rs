//! Stock's `transfers(accountName)` `totalCount` above ours by rows of orphaned blocks, when
//! the count walk is capped (allowlist `graphql-orphan-transfer-count`).
//!
//! Stock keeps the transfer rows of blocks that lost a reorg and counts them; ours drops them.
//! The count walk ([`Ctx::gql_count_walk`]) settles such a difference only while both whole
//! lists fit its row cap. Past the cap this class splits the count per chain and walks only
//! the chains whose counts differ, when each of them is small. Run by the count walk only,
//! live only (the referee's bounded form is not split), on a record whose one raw difference
//! is the root `totalCount` with stock's above ours', on an operation whose only root is
//! `transfers` with a string `accountName` and no argument but `chainId`, `fungibleName`,
//! `first` and `after`. Accepted only when:
//! - per chain (the requested one, or every chain of the graph), both sides' counts are read
//!   with the account's own filters, and they sum to the record's two counts exactly;
//! - on every chain whose counts differ, stock's count is above ours' and at most
//!   [`CHAIN_WALK_ROWS`] (a larger chain is not walked: "too large");
//! - the rows those chains need fit what is left of the class's run budget
//!   ([`ORPHAN_COUNT_RUN_ROWS`], taken before any walk; "budget exhausted" otherwise);
//! - the class's stock read cap for the run ([`ORPHAN_COUNT_STOCK_READS`]) covers every stock
//!   read it makes, count reads and walk pages alike ("stock read cap" otherwise);
//! - on each such chain ours lists exactly its count, both counts stay the same on every page,
//!   no page of either side is empty with a next page, no cursor comes twice, and every stock
//!   row in a block ours lists is one of ours' rows there (by block and request key, as often
//!   as ours lists it);
//! - no side lists one row twice (a row is its block hash, request key and `orderIndex`), and
//!   stock's list leaves out none of ours' rows, so stock lists exactly its count: a list that
//!   does not cover its own count is not used to explain that count (seen 2026-12-05: a whole
//!   canonical block missing from stock's pages yet in its count);
//! - the stock rows in blocks ours does not list number exactly stock's count less ours' on
//!   that chain, so over all chains stock's count less ours' is exactly the number of such rows;
//! - every such block, at most [`MAX_ORPHAN_BLOCKS`] a compare, is known to the node by its
//!   hash on that chain at the height stock gives it ([`Ctx::h7_block_height`]), and is not the
//!   node's canonical header at that (chain, height) on the branch of the node's cut
//!   ([`Ctx::canonical_reread`]; one cut for the whole proof, started over once when the cut is
//!   read again, a second re-read refuses). Stock's word is used for neither the block's
//!   height nor its canonicity: a block the node does not know, or knows at another height,
//!   refuses.
//!
//! Every node read goes through the node client, the compare's node read cap and the run's
//! node budget, and each header-by-hash and canonical lookup takes one step of the orphan
//! classes' run cap ([`super::orphan_blocks::ORPHAN_CLASS_RUN_READS`]). Each page read of ours
//! or stock takes one read of the run's read budget, as the count walk's pages do. Anything
//! else keeps the difference, with why in the record's note.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Map;

use super::*;
use crate::graphql::GqlOp;
use crate::graphql_window::{text, Reads, OURS_PAGE_CAP};

/// Visible hit of a capped `transfers` count difference settled as stock's orphan rows.
pub(crate) const ORPHAN_TRANSFER_COUNT_PATH: &str = "/~graphql-orphan-transfer-count";
/// The largest count, per side, of a chain the class walks (the live count walk's own cap).
pub(crate) const CHAIN_WALK_ROWS: u64 = 5_000;
/// Rows the class may walk in one run, both sides together, each per-chain count read
/// counting as one row: 20,000, four chains at the per-chain cap. Taken for a whole record
/// before its walks start, and not given back. It bounds ours' reads; stock's are bounded by
/// [`ORPHAN_COUNT_STOCK_READS`].
pub(crate) const ORPHAN_COUNT_RUN_ROWS: usize = 20_000;
/// Stock reads the class may make in one run, its count reads (one a chain) and walk pages
/// together: 200, the class's worst case on stock in a run, about three and a half minutes of
/// the oracle at one read a second. Each is taken as the read is made, and not given back.
pub(crate) const ORPHAN_COUNT_STOCK_READS: usize = 200;
/// Distinct stock blocks one compare referees on the node.
pub(crate) const MAX_ORPHAN_BLOCKS: usize = 50;

/// The class's own list document: one chain of the account, with `fungibleName` when the
/// record's operation passes one.
fn split_doc(fungible: bool) -> String {
    let (fd, fa) = if fungible {
        (", $f: String!", ", fungibleName: $f")
    } else {
        ("", "")
    };
    format!(
        "query KdxOrphanTransferCount($a: String!, $c: String!{fd}, $first: Int, $after: \
         String) {{ transfers(accountName: $a, chainId: $c{fa}, first: $first, after: $after) \
         {{ totalCount pageInfo {{ hasNextPage endCursor }} edges {{ cursor node {{ requestKey \
         chainId height blockHash orderIndex }} }} }} }}"
    )
}

/// A walked row: (request key, block hash, height, `orderIndex`), its chain checked to be
/// `c`.
fn row_key(e: &Value, c: u8) -> Result<(String, String, u64, String), String> {
    let n = e.get("node").unwrap_or(e);
    let s = |f: &str| n.get(f).and_then(text);
    let (Some(rk), Some(bh), Some(h), Some(rc), Some(oi)) = (
        s("requestKey"),
        s("blockHash"),
        s("height").and_then(|h| h.parse::<u64>().ok()),
        s("chainId"),
        s("orderIndex"),
    ) else {
        return Err(format!(
            "a row without requestKey, blockHash, height, chainId or orderIndex: {e}"
        ));
    };
    if rc != c.to_string() {
        return Err(format!("chain {c}'s list holds a row of chain {rc}"));
    }
    Ok((rk, bh, h, oi))
}

impl Ctx {
    /// Takes `k` rows from the class's run budget at once; false (nothing taken) when fewer
    /// are left.
    fn take_orphan_count_rows(&self, k: usize) -> bool {
        self.orphan_count_rows
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |n| n.checked_sub(k),
            )
            .is_ok()
    }

    /// One page of the class's list on `t`: (totalCount, edges, the next cursor when there
    /// is a next page). One read of the run's read budget, and on stock (`stock`) one of the
    /// class's stock read cap.
    #[allow(clippy::too_many_arguments)]
    async fn split_page(
        &self,
        t: &Target,
        stock: bool,
        doc: &str,
        vars: &Map<String, Value>,
        first: u64,
        after: Option<&str>,
    ) -> Result<(u64, Vec<Value>, Option<String>), String> {
        if stock
            && self
                .orphan_count_stock_reads
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |n| n.checked_sub(1),
                )
                .is_err()
        {
            return Err(format!(
                "the class's stock read cap ({ORPHAN_COUNT_STOCK_READS} a run) is reached"
            ));
        }
        if !self.gql.take_node_read() {
            return Err("the run's read cap is reached".into());
        }
        let mut v = vars.clone();
        v.insert("first".into(), json!(first));
        if let Some(a) = after {
            v.insert("after".into(), json!(a));
        }
        let data = self
            .gql_read_why(t, doc, Value::Object(v))
            .await
            .map_err(|e| format!("{} answered no data: {}", t.name, e.text))?;
        let c = data
            .get("transfers")
            .ok_or_else(|| format!("{} answered without transfers", t.name))?;
        let count = c
            .get("totalCount")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("{} answered without a totalCount", t.name))?;
        let edges = c
            .get("edges")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| format!("{} answered without edges", t.name))?;
        let more = c
            .pointer("/pageInfo/hasNextPage")
            .and_then(Value::as_bool)
            .ok_or_else(|| format!("{} answered without hasNextPage", t.name))?;
        let next = if more {
            let cur = c
                .pointer("/pageInfo/endCursor")
                .and_then(Value::as_str)
                .or_else(|| edges.last()?.get("cursor")?.as_str())
                .ok_or_else(|| format!("{} says a next page and gives no cursor", t.name))?;
            Some(cur.to_string())
        } else {
            None
        };
        Ok((count, edges, next))
    }

    /// The whole list of one chain on `t`, whose count is `n`: every page must count `n`, a
    /// page with a next page must hold rows and give a cursor not given before, and the walk
    /// stops past [`CHAIN_WALK_ROWS`] and a page.
    #[allow(clippy::too_many_arguments)]
    async fn split_walk(
        &self,
        t: &Target,
        stock: bool,
        doc: &str,
        vars: &Map<String, Value>,
        c: u8,
        n: u64,
    ) -> Result<Vec<Value>, String> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        let mut seen: HashSet<String> = HashSet::new();
        loop {
            let (count, edges, next) = self
                .split_page(t, stock, doc, vars, OURS_PAGE_CAP, after.as_deref())
                .await?;
            if count != n {
                return Err(format!(
                    "{}'s count on chain {c} moved from {n} to {count} during the walk",
                    t.name
                ));
            }
            if edges.is_empty() && next.is_some() {
                return Err(format!(
                    "{} answered an empty page with a next page on chain {c}",
                    t.name
                ));
            }
            if let Some(x) = &next {
                if !seen.insert(x.clone()) {
                    return Err(format!("{} gave cursor {x:?} twice on chain {c}", t.name));
                }
            }
            out.extend(edges);
            if out.len() as u64 > CHAIN_WALK_ROWS + OURS_PAGE_CAP {
                return Err(format!(
                    "{} lists more than {} rows on chain {c}",
                    t.name,
                    CHAIN_WALK_ROWS + OURS_PAGE_CAP
                ));
            }
            match next {
                Some(x) => after = Some(x),
                None => return Ok(out),
            }
        }
    }

    /// The class (module docs) on a capped count walk of a `transfers` record whose counts
    /// are ours' `na` and stock's `nb`, `max` stock's height. `Ok`: the visible hit; `Err`:
    /// why not.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn orphan_transfer_count(
        &self,
        ta: &Target,
        tb: &Target,
        op: &GqlOp,
        vars: &Map<String, Value>,
        (na, nb): (u64, u64),
        max: u64,
        st: &mut Reads,
    ) -> Result<DiffEntry, String> {
        if nb <= na {
            return Err(format!("stock's count {nb} is not above ours' {na}"));
        }
        let (account, chain, fungible) = crate::graphql::transfer_filter_args(op, vars)?;
        let chains: Vec<u8> = match &chain {
            Some(c) => vec![c
                .parse::<u8>()
                .map_err(|_| format!("the requested chain {c:?} is not a chain id"))?],
            None => self.graph.chains_at(max).to_vec(),
        };
        let doc = split_doc(fungible.is_some());
        let base = |c: u8| {
            let mut m = Map::new();
            m.insert("a".into(), json!(account));
            m.insert("c".into(), json!(c.to_string()));
            if let Some(f) = &fungible {
                m.insert("f".into(), json!(f));
            }
            m
        };
        // 1. The counts per chain, both sides.
        if !self.take_orphan_count_rows(2 * chains.len()) {
            return Err(format!(
                "budget exhausted: the class's run budget ({ORPHAN_COUNT_RUN_ROWS} rows) has \
                 not {} rows left for the per-chain counts",
                2 * chains.len()
            ));
        }
        let (mut sa, mut sb) = (0u64, 0u64);
        let mut differ: Vec<(u8, u64, u64)> = Vec::new();
        for &c in &chains {
            let (ca, _, _) = self.split_page(ta, false, &doc, &base(c), 1, None).await?;
            let (cb, _, _) = self.split_page(tb, true, &doc, &base(c), 1, None).await?;
            sa += ca;
            sb += cb;
            if ca != cb {
                differ.push((c, ca, cb));
            }
        }
        if (sa, sb) != (na, nb) {
            return Err(format!(
                "the per-chain counts sum to ours' {sa} and stock's {sb}, not the record's {na} \
                 and {nb}"
            ));
        }
        if let Some((c, ca, cb)) = differ.iter().find(|(_, ca, cb)| ca > cb) {
            return Err(format!("ours counts {ca} on chain {c}, above stock's {cb}"));
        }
        if let Some((c, _, cb)) = differ.iter().find(|(_, _, cb)| *cb > CHAIN_WALK_ROWS) {
            return Err(format!(
                "chain {c} too large to walk: stock counts {cb} there, above {CHAIN_WALK_ROWS}"
            ));
        }
        let need: u64 = differ.iter().map(|(_, ca, cb)| ca + cb).sum();
        if !self.take_orphan_count_rows(need as usize) {
            return Err(format!(
                "budget exhausted: the class's run budget ({ORPHAN_COUNT_RUN_ROWS} rows) has \
                 not {need} rows left to walk chains {:?}",
                differ.iter().map(|d| d.0).collect::<Vec<_>>()
            ));
        }
        // 2. The differing chains walked on both sides.
        let mut orphans: BTreeMap<(u8, u64, String), u64> = BTreeMap::new();
        let mut per_chain = Vec::new();
        for &(c, ca, cb) in &differ {
            let wa = self.split_walk(ta, false, &doc, &base(c), c, ca).await?;
            if wa.len() as u64 != ca {
                return Err(format!(
                    "ours counts {ca} on chain {c} and lists {} rows",
                    wa.len()
                ));
            }
            let wb = self.split_walk(tb, true, &doc, &base(c), c, cb).await?;
            let mut ours: HashMap<(String, String), u64> = HashMap::new();
            let mut blocks: HashSet<String> = HashSet::new();
            let mut ids: HashSet<(String, String, String)> = HashSet::new();
            for e in &wa {
                let (rk, bh, _, oi) = row_key(e, c).map_err(|w| format!("ours: {w}"))?;
                if !ids.insert((bh.clone(), rk.clone(), oi.clone())) {
                    return Err(format!(
                        "ours lists row ({bh}, {rk}, {oi}) on chain {c} twice"
                    ));
                }
                blocks.insert(bh.clone());
                *ours.entry((bh, rk)).or_insert(0) += 1;
            }
            let mut extra = 0u64;
            ids.clear();
            for e in &wb {
                let (rk, bh, h, oi) = row_key(e, c).map_err(|w| format!("stock: {w}"))?;
                if !ids.insert((bh.clone(), rk.clone(), oi.clone())) {
                    return Err(format!(
                        "stock lists row ({bh}, {rk}, {oi}) on chain {c} twice"
                    ));
                }
                if blocks.contains(&bh) {
                    match ours.get_mut(&(bh.clone(), rk.clone())) {
                        Some(k) if *k > 0 => *k -= 1,
                        _ => {
                            return Err(format!(
                                "stock lists request key {rk} in block {bh} on chain {c}, a \
                                 block ours lists without that row"
                            ))
                        }
                    }
                } else {
                    *orphans.entry((c, h, bh)).or_insert(0) += 1;
                    extra += 1;
                }
            }
            if extra != cb - ca {
                return Err(format!(
                    "stock counts {} more than ours on chain {c} but lists {extra} rows outside \
                     ours' blocks",
                    cb - ca
                ));
            }
            let left: u64 = ours.values().sum();
            if left > 0 {
                return Err(format!(
                    "stock counts {cb} on chain {c} and its list leaves out {left} of ours' rows"
                ));
            }
            per_chain.push(json!({"chain": c, "ours": ca, "stock": cb,
                "stockListed": wb.len(), "orphanRows": extra}));
        }
        if orphans.len() > MAX_ORPHAN_BLOCKS {
            return Err(format!(
                "{} stock blocks to referee, above {MAX_ORPHAN_BLOCKS}",
                orphans.len()
            ));
        }
        // 3. Each stock-only block on the node: known at its (chain, height) by its hash, and not
        // canonical there, on one cut.
        let mut proven = false;
        for _ in 0..2 {
            let before = st.cut_rereads();
            let r = self.orphan_count_node(&orphans, st).await;
            if st.cut_rereads() == before {
                r?;
                proven = true;
                break;
            }
            st.clear_canonical();
        }
        if !proven {
            return Err("the node's cut moved during the proof, twice".into());
        }
        let rows: u64 = orphans.values().sum();
        let blocks: Vec<Value> = orphans
            .iter()
            .map(|((c, h, bh), n)| json!([c, h, bh, n]))
            .collect();
        Ok(DiffEntry {
            path: ORPHAN_TRANSFER_COUNT_PATH.into(),
            kind: DiffKind::Changed,
            a: Some(json!({"count": na, "chains": per_chain})),
            b: Some(
                json!({"count": nb, "orphanRows": rows, "orphanBlocks": blocks,
                "nodeReads": st.node}),
            ),
        })
    }

    /// The node part of [`Self::orphan_transfer_count`]: every block of `orphans` is the
    /// node's block of that hash on its chain at that height, and not the canonical header at
    /// that (chain, height).
    async fn orphan_count_node(
        &self,
        orphans: &BTreeMap<(u8, u64, String), u64>,
        st: &mut Reads,
    ) -> Result<(), String> {
        for (c, h, bh) in orphans.keys() {
            if !self.take_orph_read() {
                return Err("the orphan classes' run cap is reached".into());
            }
            match self.h7_block_height(*c, bh, st).await {
                Ok(Some(nh)) if nh == *h => {}
                Ok(Some(nh)) => {
                    return Err(format!(
                        "stock's block {bh} on chain {c} is at height {nh} on the node, not {h}"
                    ))
                }
                Ok(None) => {
                    return Err(format!(
                        "stock's block {bh} on chain {c} is unknown to the node"
                    ))
                }
                Err(w) => return Err(format!("stock's block {bh} on chain {c}: {w}")),
            }
            let hd = self.orph_canonical(*c, *h, st).await?;
            match hd.get("hash").and_then(Value::as_str) {
                Some(x) if x == bh => {
                    return Err(format!(
                        "stock's block {bh} on chain {c} at {h} is canonical on the node"
                    ))
                }
                Some(_) => {}
                None => {
                    return Err(format!(
                        "the node's canonical header at chain {c} height {h} has no hash"
                    ))
                }
            }
        }
        Ok(())
    }
}
