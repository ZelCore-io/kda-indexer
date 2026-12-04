//! Harness configuration (spec section 7.4). TOML, unknown keys rejected.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context};
use serde::{Deserialize, Serialize};
use url::Url;

pub use kdx_node::NodeConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompareConfig {
    pub network: String,
    /// Requests per second across all targets (spec section 7.4).
    #[serde(default = "d_rate_rps")]
    pub rate_rps: f64,
    #[serde(default = "d_timeout_ms")]
    pub timeout_ms: u64,
    /// Pages followed via `next` on paginated routes.
    #[serde(default = "d_follow_depth")]
    pub follow_depth: u32,
    /// Sample heights at `min(tip) - min_depth`.
    #[serde(default = "d_min_depth")]
    pub min_depth: u64,
    /// Separate limit for node (oracle and generator) requests; 0 = unlimited. The node can
    /// take more than chainweb-data, so it does not share the targets' bucket.
    #[serde(default = "d_node_max_rps")]
    pub node_max_rps: u32,
    pub node: NodeConfig,
    #[serde(default)]
    pub targets: BTreeMap<String, TargetConfig>,
    /// `(a, b)`: target names, or `"node"` for the node oracle as B.
    #[serde(default)]
    pub pairs: Vec<(String, String)>,
    #[serde(default = "d_allowlist")]
    pub allowlist: PathBuf,
    #[serde(default)]
    pub seeds: Option<PathBuf>,
    #[serde(default)]
    pub replay: Option<PathBuf>,
    #[serde(default = "d_out_dir")]
    pub out_dir: PathBuf,
    #[serde(default)]
    pub metrics_bind: Option<String>,
    #[serde(default)]
    pub mix: Mix,
    /// Largest accepted (decompressed) target response body; a bigger one fails that request.
    #[serde(default = "d_max_body_bytes")]
    pub max_body_bytes: usize,
    /// Node reads the node rows check of REST lists (`run/node_rows.rs`) may make per hour,
    /// its own budget: the GraphQL window referee never draws on it (its reads stay bounded
    /// by its per-compare cap only). `run` refills it at each hour; `replay-batch` (one
    /// hourly check) has it once. Once spent, a row check is not compared (`node-unprovable`),
    /// never equal. 0: no such reads.
    #[serde(default = "d_node_rows_reads_per_hour")]
    pub node_rows_reads_per_hour: usize,
    /// Node reads one item's node rows check (`run/node_rows.rs`) makes at most; fewer rows are
    /// sampled so their proofs fit.
    #[serde(default = "d_node_rows_item_reads")]
    pub node_rows_item_reads: usize,
    /// GraphQL harness settings (spec section 7).
    #[serde(default)]
    pub graphql: GraphqlConfig,
    /// `/coins` cadence: one `/coins` compare per REST pair every this many
    /// seconds, on top of the random draws (a 2% share of them). Unset = random draws only.
    #[serde(default)]
    pub coins_every_secs: Option<u64>,
    /// The golden corpus this host replays, pinned: the sha256 (64 lowercase hex) of its
    /// `manifest.json` (`kda-compare golden classify` and `golden update` print it).
    /// `golden replay` treats a corpus whose manifest hashes otherwise, or an unset pin, as a
    /// corpus error (`golden-config`, a config FAIL). docs/comparison.md "Golden corpus".
    #[serde(default)]
    pub golden_manifest_sha256: Option<String>,
}

/// `[graphql]`: where the operation documents come from.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct GraphqlConfig {
    /// A directory of captured client operation documents (`*.graphql`, with an optional
    /// `*.txt` next to each whose `## example variables` block seeds the variables). Loaded at
    /// start and never committed: unset by default.
    pub ops_dir: Option<PathBuf>,
    /// Our own operations, written from the vendored schema.
    pub own_ops_dir: PathBuf,
    /// Operation names (file stems before the `-<sha8>` suffix) to leave out.
    pub skip_ops: Vec<String>,
    /// Heights per sampled block window and attempts per sample (generator bounds).
    pub window: u64,
    /// `totalCount` values above this compare as this. No cap by default: ours is exact, as
    /// stock's (decided 2026-11-26); a lower value only replays old captures.
    pub total_count_cap: u64,
    /// Node and native pairs (`NodeTx`, `NodeBlock`, `NodeBalance`) run in their own loop,
    /// one step every this many milliseconds, so the oracle limiter does not pace them
    /// (cadence).
    pub node_step_ms: u64,
    /// Fresh samples drawn for the same operation when a draw gives no usable variables or an
    /// account newer than the oracle's ceiling, before the turn passes on. Redraws cost node
    /// and kda-indexer requests only, never oracle requests.
    pub redraws: u32,
    /// Per-field normalisers on the oracle pairs, set per field after the node
    /// referee.
    pub field_rules: Vec<FieldRule>,
    /// The harness-limit rule: pages the harness reads per side and compare to finish cut lists of
    /// one block or one tx (each page one request at that target's rate, so the oracle's share
    /// stays inside its budget). A list it cannot finish within it stays a diff, marked as a
    /// harness limit.
    pub list_page_budget: usize,
    /// Field rule `oracle_missing_blocks`: the expected excess of ours' all-history
    /// `transactions` `totalCount` (all chains) over stock's. Measured 2026-12-04 (3,795):
    /// stock lacks whole canonical blocks. Accepted only in the band
    /// `pin - MISSING_BLOCKS_LOW_SLACK ..= pin + stock_missing_blocks_margin`. Must be
    /// re-measured if stock is ever reindexed.
    pub stock_missing_blocks_pin: u64,
    /// The band's high side over `stock_missing_blocks_pin` (all chains), for tip skew.
    pub stock_missing_blocks_margin: u64,
    /// Field rule `oracle_missing_blocks` on a count of one chain (`chainId` alone): the
    /// chain's expected excess, keyed by chain id ("0".."19"). Measured 2026-12-04 on all 20
    /// chains. A chain pinned at 0, or with no pin, is never explained.
    pub stock_missing_blocks_pin_by_chain: BTreeMap<String, u64>,
    /// The band's high side over a chain's pin.
    pub stock_missing_blocks_chain_margin: u64,
}

/// One per-field normaliser: at `field`, a difference that `rule` explains is
/// not a diff; it shows as the visible allowlist hit `/~graphql-r57-field`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldRule {
    /// Dotted field names, matched against the end of the diff path with list indexes and
    /// connection wrappers (`edges/<n>/node`) left out: `cmd.nonce` matches
    /// `/data/transaction/cmd/nonce` and `transfers.amount` matches
    /// `/data/transfers/edges/3/node/amount`.
    pub field: String,
    pub rule: FieldRuleKind,
    /// Optional exact value of our side (`oracle_null`, `oracle_empty`): a string's text, or
    /// a number's decimal value. The rule then explains only that value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ours: Option<String>,
    /// Optional exact value of the oracle's side (`ours_null`), as for `ours`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oracle: Option<String>,
}

impl FieldRule {
    pub fn new(field: &str, rule: FieldRuleKind) -> FieldRule {
        FieldRule {
            field: field.into(),
            rule,
            ours: None,
            oracle: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldRuleKind {
    /// Ours is the oracle's string JSON-encoded once more, never the other way
    /// (`cmd.nonce`).
    JsonUnquote,
    /// `null` and `""` are the same (signer `scheme`).
    NullOrEmpty,
    /// Decimal texts or numbers with the same decimal value (trailing zeros, exponent form,
    /// number against string: `Transfer.amount`).
    DecimalValue,
    /// JSON texts equal once their numbers compare by decimal value (event `parameters`).
    JsonNumbersByValue,
    /// The oracle's `null` against any value of ours: only where the node confirmed ours
    /// (rule (a)).
    OracleNull,
    /// Our `null` against any value of the oracle's: only where the node confirmed that the
    /// field has no value (rule (a)).
    OursNull,
    /// The oracle's `""` against a non-null value of ours (`signers.scheme` present: the
    /// node's scheme is ours). Visible hit `/~graphql-r58-oracle-empty`.
    OracleEmpty,
    /// A count our response flags as a lower bound (`extensions.totalCountLowerBound`)
    /// below the oracle's. Visible hit `/~graphql-r58-count-lower-bound`.
    CountLowerBound,
    /// Row rule; `field` names a root connection of transactions (`transactions`,
    /// `transactionsByPublicKey`) or of blocks (`blocksFromHeight`, `blocksFromDepth`,
    /// `completedBlockHeights`); any other root is refused by validation. A request key the
    /// oracle lists twice loses each copy outside our block once the node shows our block is
    /// canonical (`oracle_orphans`); on a block root, a block the oracle repeats at one (chain,
    /// height) where ours lists one is settled on the node's canonical header there. The
    /// oracle's `totalCount` drops by the copies dropped.
    /// Visible hit `/~graphql-r58-oracle-orphan-dupes`.
    OracleOrphanDupes,
    /// Row rule; `field` names a root by-key account list. A row only ours lists leaves when
    /// the node's `/local` `(coin.details "<account>")` guard, on the chain ours lists for the
    /// key, holds the key. Visible hit `/~graphql-r58-by-key-extra-row`.
    ByKeyExtraRow,
    /// `cmd.nonce` inner quotes: ours decodes (one JSON string layer) to a string
    /// that contains `"`, and the oracle's is that string with every `"` removed. Any other
    /// pair stays a diff. Visible hit `/~graphql-r60-oracle-strips-quotes`.
    OracleStripsQuotes,
    /// Count self-consistency; `field` is `<root>.totalCount` of a root connection.
    /// Explains the count only when neither side's page is cut, the two edge sets match,
    /// ours' count equals its own edge count and the oracle's count is below its own edge count
    /// (an oracle count above its edges stays a diff).
    /// Visible hit `/~graphql-r60-count-self-consistent`.
    CountSelfConsistent,
    /// Amendment (`transfers.amount`): the oracle sends some amounts as
    /// f64-rounded strings, ours is the exact Pact decimal. Explains only when the two
    /// strings differ as exact decimals (`1.0` against `1` is a format diff and stays), both
    /// parse as decimals, they parse to the same f64, and ours has at least as many
    /// significant digits as the oracle's.
    OracleF64Rounded,
    /// The creationTime-fraction rule (`creationTime` fraction, the tx's Pact `ParsedInteger`): the
    /// oracle's time has a non-zero fraction of a second, ours has none (or zeros only), and ours
    /// is the oracle's rounded half to even to whole seconds. Whole-second differences, and a
    /// fraction on our side, stay diffs. Visible hit `/~graphql-h9-creation-time-fraction`.
    CreationTimeHalfEven,
    /// (Transactions-9e58b95d); `field` is `<root>.totalCount` of a root
    /// connection. The oracle counts heights, not transactions (seen live: the node equals
    /// ours 4/4): its root count takes ours only when it is below ours. An oracle count at
    /// or above ours stays a diff. Visible hit `/~graphql-r75-oracle-counts-heights`, whose
    /// allowlist entry is scoped to Transactions-9e58b95d (on another operation the hit stays
    /// unexplained).
    OracleCountsHeights,
    /// Row order only; `field` is `transfers` (a root connection's edges) or
    /// `<root>.nonFungibleTokenBalances` (a plain list). The two lists hold the same rows as a
    /// multiset (every selected field, after normalisation) in another order, and ours is in
    /// its documented order: `transfers` by block height, newest first (rows of one height are
    /// not ordered by this check); NFT holdings in key order (ledger, then blake2b-128 of the
    /// token id, then chain; one ascending run without `version`). The oracle's list then
    /// takes ours' order. A row missing, extra or changed (a `last: N` window over other rows
    /// among them) stays a diff. Visible hit `/~graphql-oracle-row-order`.
    OracleRowOrder,
    /// Node-checked; `field` is `transactions.totalCount` (no alias, no other root). A
    /// request pinned to one chain and one height (`chainId`, `minHeight` = `maxHeight`) with
    /// `isCoinbase: true` and no other filter: the oracle counts 1, ours counts the block's
    /// transactions plus its coinbase. Explained only when the oracle's count is 1 and ours'
    /// count equals the node's canonical block at that (chain, height) (cut branch, then its
    /// payload): its transactions + 1. A failed read, a spent read budget, ours off by any
    /// amount, a height range or an oracle count other than 1 stays a diff; the rows still
    /// compare as usual. Visible hit `/~graphql-oracle-coinbase-count-one`.
    OracleCoinbaseCountOne,
    /// Pinned stock gap; `field` is `transactions.totalCount` (no alias, no other root). An
    /// all-history count (no argument with a value but paging, or `chainId` alone) where
    /// stock lacks whole canonical blocks (three windows of 2025-10-01, 2025-10-13 and
    /// 2026-02-05; node-checked by hand on 2026-12-04). Explained only when ours is above
    /// stock by an excess inside the band around the measured pin
    /// (`stock_missing_blocks_pin` with `stock_missing_blocks_margin`, or the chain's pin in
    /// `stock_missing_blocks_pin_by_chain` with `stock_missing_blocks_chain_margin`): at
    /// least the pin less 5 (`MISSING_BLOCKS_LOW_SLACK`), at most the pin plus the margin. A
    /// chain pinned at 0 or with no pin is never explained, nor is a stock count below the
    /// highest one this run has seen for the same scope. Ours at or below stock, an excess
    /// outside the band, any other filter or an alias stays a diff. Visible hit
    /// `/~graphql-oracle-missing-blocks`.
    OracleMissingBlocks,
}

impl FieldRuleKind {
    /// Rules on the rows of a root field, applied before the diff (with node reads).
    pub fn is_row(self) -> bool {
        matches!(
            self,
            FieldRuleKind::OracleOrphanDupes | FieldRuleKind::ByKeyExtraRow
        )
    }

    /// Rules on a whole root connection (its count against its edges), applied on the
    /// normalised answers before the diff.
    pub fn is_connection(self) -> bool {
        matches!(
            self,
            FieldRuleKind::CountSelfConsistent
                | FieldRuleKind::OracleCountsHeights
                | FieldRuleKind::OracleCoinbaseCountOne
                | FieldRuleKind::OracleMissingBlocks
        )
    }

    /// The exact-value matchers the rule takes: (ours, oracle).
    pub fn matchers(self) -> (bool, bool) {
        match self {
            FieldRuleKind::OursNull => (false, true),
            FieldRuleKind::OracleNull | FieldRuleKind::OracleEmpty => (true, false),
            _ => (false, false),
        }
    }
}

impl Default for GraphqlConfig {
    fn default() -> Self {
        Self {
            ops_dir: None,
            own_ops_dir: PathBuf::from("compare/graphql"),
            skip_ops: Vec::new(),
            window: 50,
            total_count_cap: u64::MAX,
            node_step_ms: 10_000,
            redraws: 4,
            field_rules: Vec::new(),
            list_page_budget: 40,
            stock_missing_blocks_pin: 3_795,
            stock_missing_blocks_margin: 50,
            // Measured 2026-12-04, ours minus stock per chain (sum 3,795).
            stock_missing_blocks_pin_by_chain: [
                2_894, 105, 140, 6, 12, 5, 2, 1, 1, 1, 1, 3, 1, 2, 3, 1, 2, 3, 2, 610,
            ]
            .into_iter()
            .enumerate()
            .map(|(c, n)| (c.to_string(), n))
            .collect(),
            stock_missing_blocks_chain_margin: 10,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    pub url: Url,
    pub kind: TargetKind,
    /// Accept a self-signed TLS certificate (only for an internal `graphql_oracle`).
    #[serde(default)]
    pub insecure_tls: bool,
    /// Own request rate of this target in requests per second (`graphql_oracle`: capped at
    /// 1.0 whatever is set); unset = the shared `rate_rps` bucket.
    #[serde(default)]
    pub rate_rps: Option<f64>,
    /// `graphql_oracle`: compare only heights up to this (the oracle's stall height minus a
    /// margin). Required for that kind.
    #[serde(default)]
    pub max_height: Option<u64>,
    /// Local address this target's client binds for its connections, so a
    /// run can give the harness its own loopback source without forwarders. Unset = the OS
    /// picks it.
    #[serde(default)]
    pub source_addr: Option<std::net::IpAddr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    ChainwebData,
    KdaIndexerCompat,
    KdaTxs,
    /// Answers `/v1/txs` by composing chainweb-data calls (the `url` is a chainweb-data
    /// instance); used when no live kda-txs is reachable.
    KdaTxsViaCwd,
    /// kda-indexer native API: answers `/api/v1/accounts/{a}/balances` (the balances pair, A).
    KdaIndexerNative,
    /// The node's `/local` (`details` reads only): the balances pair's B. The `url` is
    /// ignored; the harness uses `[node]`.
    NodeLocal,
    /// kda-indexer GraphQL adapter (A of the GraphQL pairs): the `url` is the full endpoint.
    KdaIndexerGraphql,
    /// The GraphQL reference server (B of the GraphQL pairs): HTTP POST only, its own
    /// limiter (at most 1 r/s, one in flight), heights capped at `max_height`.
    GraphqlOracle,
}

impl TargetKind {
    /// Whether a target of this kind answers `route`: chainweb-data every compat route but
    /// `/v1/txs`, the kda-txs kinds only `/v1/txs`, kda-indexer compat all of them.
    pub fn is_graphql(self) -> bool {
        matches!(
            self,
            TargetKind::KdaIndexerGraphql | TargetKind::GraphqlOracle
        )
    }

    /// The systems a capture must not load: chainweb-data, the stock GraphQL indexer and the
    /// kda-txs wrapper over chainweb-data.
    pub fn is_stock(self) -> bool {
        matches!(
            self,
            TargetKind::ChainwebData | TargetKind::GraphqlOracle | TargetKind::KdaTxsViaCwd
        )
    }

    pub fn serves(self, route: crate::normalize::RouteKind) -> bool {
        use crate::normalize::RouteKind;
        match self {
            // GraphQL targets answer no REST route; their pairs run in `graphql.rs`.
            TargetKind::KdaIndexerGraphql | TargetKind::GraphqlOracle => false,
            TargetKind::ChainwebData => !matches!(route, RouteKind::V1Txs | RouteKind::Balances),
            TargetKind::KdaTxs | TargetKind::KdaTxsViaCwd => route == RouteKind::V1Txs,
            TargetKind::KdaIndexerCompat => route != RouteKind::Balances,
            TargetKind::KdaIndexerNative | TargetKind::NodeLocal => route == RouteKind::Balances,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Mix {
    pub replay: f64,
    pub random: f64,
    pub seeds: f64,
}

impl Default for Mix {
    fn default() -> Self {
        Self {
            replay: 0.5,
            random: 0.4,
            seeds: 0.1,
        }
    }
}

fn d_rate_rps() -> f64 {
    5.0
}
fn d_timeout_ms() -> u64 {
    30_000
}
fn d_follow_depth() -> u32 {
    3
}
fn d_min_depth() -> u64 {
    10
}
fn d_node_max_rps() -> u32 {
    50
}
fn d_allowlist() -> PathBuf {
    PathBuf::from("compare/allowlist.toml")
}
fn d_node_rows_reads_per_hour() -> usize {
    NODE_ROWS_READS_PER_HOUR
}
fn d_node_rows_item_reads() -> usize {
    NODE_ROWS_ITEM_READS
}
/// The default of `node_rows_item_reads`.
pub const NODE_ROWS_ITEM_READS: usize = 60;
/// The default of `node_rows_reads_per_hour`.
pub const NODE_ROWS_READS_PER_HOUR: usize = 3_000;
fn d_max_body_bytes() -> usize {
    8 << 20
}

fn d_out_dir() -> PathBuf {
    PathBuf::from("test-runs/compare")
}

/// The window referee's header-by-hash reads a second (one in flight), outside the node client's
/// limiter.
pub const HEADER_RPS: u32 = 1;

/// Whether two target URLs name the same host (the port is not looked at): the same
/// domain (case and a trailing dot ignored) or address, with every loopback and unspecified
/// address and `localhost` counted as one host.
pub fn same_host(x: &Url, y: &Url) -> bool {
    use std::net::IpAddr;
    use url::Host;
    let ip = |a: IpAddr| -> String {
        let a = match a {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(a, IpAddr::V4),
            v4 => v4,
        };
        if a.is_loopback() || a.is_unspecified() {
            "loopback".into()
        } else {
            a.to_string()
        }
    };
    let norm = |u: &Url| -> Option<String> {
        Some(match u.host()? {
            Host::Domain(d) => {
                let d = d.trim_end_matches('.').to_ascii_lowercase();
                if d == "localhost" || d.ends_with(".localhost") {
                    "loopback".into()
                } else {
                    d
                }
            }
            Host::Ipv4(a) => ip(IpAddr::V4(a)),
            Host::Ipv6(a) => ip(IpAddr::V6(a)),
        })
    };
    matches!((norm(x), norm(y)), (Some(a), Some(b)) if a == b)
}

impl CompareConfig {
    pub fn load(path: &Path) -> anyhow::Result<CompareConfig> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let cfg: CompareConfig =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if !self.rate_rps.is_finite() || self.rate_rps <= 0.0 {
            bail!("rate_rps must be > 0");
        }
        if let Some(p) = &self.golden_manifest_sha256 {
            if p.len() != 64 || !p.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
                bail!("golden_manifest_sha256 must be 64 lowercase hex characters");
            }
        }
        for (a, b) in &self.pairs {
            if !self.targets.contains_key(a) {
                bail!("pair side A {a:?} is not a configured target");
            }
            if b != "node" && !self.targets.contains_key(b) {
                bail!("pair side B {b:?} is neither \"node\" nor a configured target");
            }
        }
        for (a, b) in &self.pairs {
            let ta = &self.targets[a];
            let tb = self.targets.get(b);
            // A GraphQL pair's B: the oracle, the node, the native API, or a peer.
            if ta.kind == TargetKind::KdaIndexerGraphql
                && !tb.is_none_or(|t| {
                    matches!(
                        t.kind,
                        TargetKind::GraphqlOracle
                            | TargetKind::KdaIndexerGraphql
                            | TargetKind::KdaIndexerNative
                    )
                })
            {
                bail!(
                    "pair ({a}, {b}): a kda_indexer_graphql A takes graphql_oracle, a \
                     kda_indexer_graphql peer, kda_indexer_native or \"node\" as B"
                );
            }
            let Some(tb) = tb.filter(|t| t.kind == TargetKind::KdaIndexerGraphql) else {
                continue;
            };
            // A peer is our own build on another host: compared exactly, no allowlist.
            if ta.kind != TargetKind::KdaIndexerGraphql {
                bail!("pair ({a}, {b}): a kda_indexer_graphql peer as B needs a kda_indexer_graphql A");
            }
            if tb.max_height.is_some() {
                bail!(
                    "target {b}: a kda_indexer_graphql peer is our own build; max_height is only \
                     for graphql_oracle"
                );
            }
            if same_host(&ta.url, &tb.url) {
                bail!(
                    "pair ({a}, {b}): the peer {} is on A's own host {}; a peer must be another \
                     host",
                    tb.url,
                    ta.url
                );
            }
        }
        for (n, t) in &self.targets {
            if t.kind == TargetKind::GraphqlOracle && t.max_height.is_none() {
                bail!("target {n}: graphql_oracle needs max_height");
            }
            if t.rate_rps.is_some_and(|r| !r.is_finite() || r <= 0.0) {
                bail!("target {n}: rate_rps must be > 0");
            }
            if t.insecure_tls && t.kind != TargetKind::GraphqlOracle {
                bail!("target {n}: insecure_tls is only for graphql_oracle");
            }
        }
        if self.coins_every_secs == Some(0) {
            bail!("coins_every_secs must be > 0");
        }
        if self.graphql.node_step_ms == 0 {
            bail!("graphql.node_step_ms must be > 0");
        }
        for c in self.graphql.stock_missing_blocks_pin_by_chain.keys() {
            if c.parse::<u8>()
                .map_or(true, |n| n > 19 || n.to_string() != *c)
            {
                bail!("graphql.stock_missing_blocks_pin_by_chain: bad chain id {c:?}");
            }
        }
        for r in &self.graphql.field_rules {
            if r.field.is_empty() || r.field.split('.').any(str::is_empty) {
                bail!("graphql.field_rules: bad field {:?}", r.field);
            }
            let (ours, oracle) = r.rule.matchers();
            if (r.ours.is_some() && !ours) || (r.oracle.is_some() && !oracle) {
                bail!(
                    "graphql.field_rules: {:?} on {:?} takes no matcher on that side",
                    r.rule,
                    r.field
                );
            }
            if r.rule.is_connection()
                && !matches!(r.field.split_once('.'), Some((root, "totalCount")) if !root.contains('.'))
            {
                bail!(
                    "graphql.field_rules: {:?} needs `<root>.totalCount`, not {:?}",
                    r.rule,
                    r.field
                );
            }
            if matches!(
                r.rule,
                FieldRuleKind::OracleCoinbaseCountOne | FieldRuleKind::OracleMissingBlocks
            ) && r.field != "transactions.totalCount"
            {
                bail!(
                    "graphql.field_rules: {:?} takes `transactions.totalCount`, not {:?}",
                    r.rule,
                    r.field
                );
            }
            if r.rule == FieldRuleKind::OracleRowOrder
                && !(r.field == "transfers"
                    || matches!(r.field.split_once('.'), Some((root, "nonFungibleTokenBalances")) if !root.contains('.')))
            {
                bail!(
                    "graphql.field_rules: {:?} takes `transfers` or `<root>.nonFungibleTokenBalances`, not {:?}",
                    r.rule,
                    r.field
                );
            }
            if r.rule == FieldRuleKind::OracleOrphanDupes
                && !crate::graphql_norm::ORPHAN_DUPES_ROOTS.contains(&r.field.as_str())
            {
                bail!(
                    "graphql.field_rules: {:?} takes one of {:?}, not {:?}",
                    r.rule,
                    crate::graphql_norm::ORPHAN_DUPES_ROOTS,
                    r.field
                );
            }
            if r.rule.is_row() && r.field.contains('.') {
                bail!(
                    "graphql.field_rules: {:?} needs a root field name, not {:?}",
                    r.rule,
                    r.field
                );
            }
        }
        for (w, n) in [
            (self.mix.replay, "replay"),
            (self.mix.random, "random"),
            (self.mix.seeds, "seeds"),
        ] {
            if w < 0.0 {
                bail!("mix.{n} must be >= 0");
            }
        }
        Ok(())
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }

    /// The first configured target that is side A of some pair (or the first target).
    pub fn primary_target(&self) -> Option<&str> {
        let rest = |n: &&str| self.targets.get(*n).is_some_and(|t| !t.kind.is_graphql());
        self.pairs
            .iter()
            .map(|(a, _)| a.as_str())
            .find(rest)
            .or_else(|| self.targets.keys().map(String::as_str).find(rest))
    }

    /// Whether any pair has a GraphQL target as side A.
    pub fn has_graphql_pairs(&self) -> bool {
        self.pairs.iter().any(|(a, _)| {
            self.targets
                .get(a)
                .is_some_and(|t| t.kind == TargetKind::KdaIndexerGraphql)
        })
    }

    /// The node client's rate: `node_max_rps` less the one read a second of
    /// the window referee's header-by-hash reads ([`HEADER_RPS`]), which the node client does not
    /// offer, so the two together stay within `node_max_rps`. 0 (no limit) stays 0; at 1 the node
    /// client keeps 1.
    pub fn node_client_rps(&self) -> u32 {
        match self.node_max_rps {
            0 => 0,
            n => n.saturating_sub(HEADER_RPS).max(1),
        }
    }

    pub fn node_client(&self) -> anyhow::Result<kdx_node::NodeClient> {
        let p2p_cert_sha256 = self
            .node
            .p2p_cert_sha256
            .as_deref()
            .map(kdx_node::parse_sha256_hex)
            .transpose()
            .context("node.p2p_cert_sha256")?;
        let ncfg = kdx_node::NodeClientConfig {
            base: self.node.url.clone(),
            network: self.network.clone(),
            timeout: Duration::from_millis(self.node.timeout_ms),
            max_rps: self.node_client_rps(),
            concurrency: 8,
            p2p_url: self.node.p2p_url.clone(),
            p2p_cert_sha256,
            max_body_bytes: self.node.max_body_bytes,
            max_sse_event_bytes: self.node.max_sse_event_bytes,
        };
        Ok(kdx_node::NodeClient::new(&ncfg)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
network = "mainnet01"
pairs = [["gql", "oracle"], ["gql", "node"]]
[node]
url = "http://127.0.0.1:31351"
[targets.gql]
url = "http://127.0.0.1:31363/graphql"
kind = "kda_indexer_graphql"
[targets.oracle]
url = "https://oracle.invalid/graphql"
kind = "graphql_oracle"
insecure_tls = true
rate_rps = 5.0
max_height = 6000000
"#;

    #[test]
    fn graphql_targets_parse_and_the_oracle_needs_a_ceiling() {
        let c: CompareConfig = toml::from_str(BASE).unwrap();
        c.validate().unwrap();
        assert!(c.has_graphql_pairs());
        // GraphQL targets are never the REST primary.
        assert_eq!(c.primary_target(), None);
        let no_ceiling = BASE.replace("max_height = 6000000\n", "");
        let c: CompareConfig = toml::from_str(&no_ceiling).unwrap();
        assert!(c.validate().unwrap_err().to_string().contains("max_height"));
        let wrong_kind = BASE.replace(
            "kind = \"kda_indexer_graphql\"",
            "kind = \"chainweb_data\"\ninsecure_tls = true",
        );
        let c: CompareConfig = toml::from_str(&wrong_kind).unwrap();
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("insecure_tls"));
    }

    #[test]
    fn cadence_and_field_rule_keys_parse_and_validate() {
        let c: CompareConfig = toml::from_str(BASE).unwrap();
        // Defaults: node pairs every 10 s, 4 redraws, no field rules, no /coins cadence.
        assert_eq!(
            (
                c.graphql.node_step_ms,
                c.graphql.redraws,
                c.coins_every_secs
            ),
            (10_000, 4, None)
        );
        assert!(c.graphql.field_rules.is_empty());
        let text = BASE.replace(
            "[node]",
            "coins_every_secs = 480\n[graphql]\nnode_step_ms = 5000\nredraws = 2\nfield_rules = [{ field = \"cmd.nonce\", rule = \"json_unquote\" }, { field = \"signers.scheme\", rule = \"null_or_empty\" }]\n[node]",
        );
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        assert_eq!(c.coins_every_secs, Some(480));
        assert_eq!(c.graphql.node_step_ms, 5000);
        assert_eq!(
            c.graphql.field_rules[1],
            FieldRule::new("signers.scheme", FieldRuleKind::NullOrEmpty)
        );
        let bad = text.replace("signers.scheme", "signers..scheme");
        let c: CompareConfig = toml::from_str(&bad).unwrap();
        assert!(c.validate().is_err());
        let zero = text.replace("coins_every_secs = 480", "coins_every_secs = 0");
        let c: CompareConfig = toml::from_str(&zero).unwrap();
        assert!(c.validate().is_err());
        let unknown = text.replace("json_unquote", "ignore");
        assert!(toml::from_str::<CompareConfig>(&unknown).is_err());
    }

    /// The `field_rules` of an early live run, as recorded in its report: they parse and
    /// validate, the matchers land on the right side, and a matcher a kind does not take, or
    /// a row rule on a dotted field, is refused at load.
    #[test]
    fn cg2_field_rules_parse_with_matchers_and_row_kinds() {
        let rules = r#"[graphql]
field_rules = [
  { field = "cmd.nonce",                   rule = "json_unquote" },
  { field = "payload.pactId",              rule = "oracle_null" },
  { field = "result.transactionId",        rule = "ours_null", oracle = "0" },
  { field = "result.goodResult",           rule = "oracle_null", ours = "\"\"" },
  { field = "signers.scheme",              rule = "oracle_empty" },
  # events.parameters: keep ours (live evidence, 23:10Z)
  { field = "events.parameters",           rule = "json_numbers_by_value" },
  { field = "transfers.totalCount",        rule = "count_lower_bound" },
  { field = "transactions.totalCount",     rule = "count_lower_bound" },
  { field = "transactionsByPublicKey",     rule = "oracle_orphan_dupes" },
  { field = "fungibleAccountsByPublicKey", rule = "by_key_extra_row" },
]
[node]"#;
        let text = BASE.replace("[node]", rules);
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let r = &c.graphql.field_rules;
        assert_eq!(r.len(), 10);
        assert_eq!(
            (r[2].ours.as_deref(), r[2].oracle.as_deref()),
            (None, Some("0"))
        );
        assert_eq!(r[3].ours.as_deref(), Some("\"\""));
        assert_eq!(r[4].rule, FieldRuleKind::OracleEmpty);
        assert!(r[8].rule.is_row() && r[9].rule.is_row());
        for bad in [
            text.replace("rule = \"ours_null\", oracle", "rule = \"ours_null\", ours"),
            text.replace(
                "rule = \"oracle_null\", ours",
                "rule = \"oracle_null\", oracle",
            ),
            text.replace("\"json_unquote\" }", "\"json_unquote\", ours = \"x\" }"),
            text.replace(
                "\"transactionsByPublicKey\"",
                "\"x.transactionsByPublicKey\"",
            ),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            assert!(c.validate().is_err(), "{bad}");
        }
    }

    /// A later live run's block: the earlier run's rules plus the three ruled normalisers, two
    /// rules on one field where the ruling keeps both, and `source_addr` on a target.
    #[test]
    fn cg3_field_rules_and_source_addr_parse_and_validate() {
        let rules = r#"[graphql]
field_rules = [
  { field = "cmd.nonce",                   rule = "json_unquote" },
  { field = "cmd.nonce",                   rule = "oracle_strips_quotes" },
  { field = "payload.pactId",              rule = "oracle_null" },
  { field = "result.transactionId",        rule = "ours_null", oracle = "0" },
  { field = "result.goodResult",           rule = "oracle_null", ours = "\"\"" },
  { field = "result.goodResult",           rule = "json_numbers_by_value" },
  { field = "result.continuation",         rule = "json_numbers_by_value" },
  { field = "signers.scheme",              rule = "oracle_empty" },
  { field = "events.parameters",           rule = "json_numbers_by_value" },
  { field = "transfers.totalCount",        rule = "count_lower_bound" },
  { field = "transactions.totalCount",     rule = "count_lower_bound" },
  { field = "transactions.totalCount",     rule = "count_self_consistent" },
  { field = "transactionsByPublicKey",     rule = "oracle_orphan_dupes" },
  { field = "fungibleAccountsByPublicKey", rule = "by_key_extra_row" },
  { field = "signers.clist.args",          rule = "json_numbers_by_value" },
  { field = "transfers.amount",            rule = "oracle_f64_rounded" },
]
[node]"#;
        let text = BASE.replace("[node]", rules).replace(
            "rate_rps = 5.0\n",
            "rate_rps = 5.0\nsource_addr = \"127.0.0.1\"\n",
        );
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let r = &c.graphql.field_rules;
        assert_eq!(r.len(), 16);
        assert_eq!(r[1].rule, FieldRuleKind::OracleStripsQuotes);
        assert_eq!(r[15].rule, FieldRuleKind::OracleF64Rounded);
        assert!(r[11].rule.is_connection() && !r[11].rule.is_row());
        assert_eq!(
            c.targets["oracle"].source_addr,
            Some("127.0.0.1".parse().unwrap())
        );
        assert_eq!(c.targets["gql"].source_addr, None);
        for bad in [
            // The count rule names a root's own totalCount, nothing deeper or shallower.
            text.replace(
                "\"transactions.totalCount\",     rule = \"count_self_consistent\"",
                "\"transactions\", rule = \"count_self_consistent\"",
            ),
            text.replace(
                "\"transactions.totalCount\",     rule = \"count_self_consistent\"",
                "\"block.transactions.totalCount\", rule = \"count_self_consistent\"",
            ),
            text.replace(
                "\"transactions.totalCount\",     rule = \"count_self_consistent\"",
                "\"transactions.edges\", rule = \"count_self_consistent\"",
            ),
            // The new kinds take no matcher.
            text.replace(
                "\"oracle_strips_quotes\" }",
                "\"oracle_strips_quotes\", ours = \"x\" }",
            ),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            assert!(c.validate().is_err(), "{bad}");
        }
        assert!(toml::from_str::<CompareConfig>(&text.replace("127.0.0.1\"", "lo0\"")).is_err());
    }

    /// The 2026-12-01 known classes' config lines parse and validate; `oracle_row_order`
    /// takes only the two lists whose order is documented.
    #[test]
    fn known_class_field_rules_parse_and_validate() {
        let rules = r#"[graphql]
field_rules = [
  { field = "blocksFromHeight",                            rule = "oracle_orphan_dupes" },
  { field = "transfers",                                   rule = "oracle_row_order" },
  { field = "nonFungibleAccount.nonFungibleTokenBalances", rule = "oracle_row_order" },
]
[node]"#;
        let text = BASE.replace("[node]", rules);
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        for root in crate::graphql_norm::ORPHAN_DUPES_ROOTS {
            let t = text.replace("\"blocksFromHeight\"", &format!("\"{root}\""));
            toml::from_str::<CompareConfig>(&t)
                .unwrap()
                .validate()
                .unwrap();
        }
        let r = &c.graphql.field_rules;
        assert!(r[0].rule.is_row());
        assert_eq!(r[1].rule, FieldRuleKind::OracleRowOrder);
        for bad in [
            text.replace("\"transfers\", ", "\"events\", "),
            text.replace("\"transfers\", ", "\"transfers.edges\", "),
            text.replace(
                "\"nonFungibleAccount.nonFungibleTokenBalances\"",
                "\"a.b.nonFungibleTokenBalances\"",
            ),
            // `oracle_orphan_dupes` only on block and transaction roots (review finding 1):
            // an event or transfer root would read equal rows as copies of one block.
            text.replace("\"blocksFromHeight\", ", "\"events\", "),
            text.replace("\"blocksFromHeight\", ", "\"transfers\", "),
            text.replace("\"blocksFromHeight\", ", "\"blocksFromHeight.edges\", "),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            assert!(c.validate().is_err(), "{bad}");
        }
    }

    /// The deploy line of `oracle_coinbase_count_one` parses and validates; the kind names a
    /// root's own `totalCount` only and takes no matcher.
    #[test]
    fn oracle_coinbase_count_one_rule_parses_and_validates() {
        let line = r#"{ field = "transactions.totalCount", rule = "oracle_coinbase_count_one" }"#;
        let text = BASE.replace(
            "[node]",
            &format!("[graphql]\nfield_rules = [\n  {line},\n]\n[node]"),
        );
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        let r = &c.graphql.field_rules[0];
        assert_eq!(r.rule, FieldRuleKind::OracleCoinbaseCountOne);
        assert!(r.rule.is_connection() && !r.rule.is_row());
        for bad in [
            text.replace("\"transactions.totalCount\"", "\"transactions\""),
            text.replace(
                "\"transactions.totalCount\"",
                "\"block.transactions.totalCount\"",
            ),
            text.replace("\" }", "\", ours = \"1\" }"),
            // A root that is not `transactions` could never apply: refused at load.
            text.replace("\"transactions.totalCount\"", "\"transfers.totalCount\""),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            assert!(c.validate().is_err(), "{bad}");
        }
    }

    /// The deploy line of `oracle_missing_blocks` parses and validates with the measured
    /// pins (3,795 over all chains, margin 50; all 20 chains pinned as keys "0".."19",
    /// margin 10); another field or a bad chain key is refused.
    #[test]
    fn oracle_missing_blocks_rule_parses_and_validates() {
        let line = r#"{ field = "transactions.totalCount", rule = "oracle_missing_blocks" }"#;
        let text = BASE.replace(
            "[node]",
            &format!("[graphql]\nfield_rules = [\n  {line},\n]\n[node]"),
        );
        let c: CompareConfig = toml::from_str(&text).unwrap();
        c.validate().unwrap();
        assert_eq!(
            c.graphql.field_rules[0].rule,
            FieldRuleKind::OracleMissingBlocks
        );
        let g = &c.graphql;
        assert_eq!(
            (g.stock_missing_blocks_pin, g.stock_missing_blocks_margin),
            (3_795, 50)
        );
        assert_eq!(g.stock_missing_blocks_chain_margin, 10);
        assert_eq!(g.stock_missing_blocks_pin_by_chain.len(), 20);
        assert_eq!(g.stock_missing_blocks_pin_by_chain["0"], 2_894);
        assert_eq!(g.stock_missing_blocks_pin_by_chain["2"], 140);
        assert_eq!(g.stock_missing_blocks_pin_by_chain["19"], 610);
        // The chain pins add up to the all-chain pin.
        assert_eq!(
            g.stock_missing_blocks_pin_by_chain.values().sum::<u64>(),
            g.stock_missing_blocks_pin
        );
        let pins = text.replace(
            "field_rules = [",
            "stock_missing_blocks_pin_by_chain = { \"3\" = 20 }\nfield_rules = [",
        );
        let c: CompareConfig = toml::from_str(&pins).unwrap();
        c.validate().unwrap();
        for bad in [
            text.replace("\"transactions.totalCount\"", "\"transfers.totalCount\""),
            text.replace("\"transactions.totalCount\"", "\"networkInfo.totalCount\""),
            pins.replace("\"3\" = 20", "\"20\" = 20"),
            pins.replace("\"3\" = 20", "\"03\" = 20"),
            pins.replace("\"3\" = 20", "\"c3\" = 20"),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            assert!(c.validate().is_err(), "{bad}");
        }
    }

    /// A GraphQL peer (`kda_indexer_graphql` as B) is our build on another host: refused on
    /// A's own host (any loopback spelling, any port), with a stock-only key, or behind a
    /// non-GraphQL A; and a GraphQL A takes no B that is not a GraphQL server, the node or the
    /// native API.
    #[test]
    fn graphql_peer_targets_must_be_another_host_of_our_build() {
        let peer = |url: &str, extra: &str| {
            BASE.replace(
                "[[\"gql\", \"oracle\"]",
                "[[\"gql\", \"peer\"], [\"gql\", \"oracle\"]",
            ) + &format!("[targets.peer]\nurl = \"{url}\"\nkind = \"kda_indexer_graphql\"\n{extra}")
        };
        let ok: CompareConfig =
            toml::from_str(&peer("http://192.0.2.2:31363/graphql", "")).unwrap();
        ok.validate().unwrap();
        for (bad, why) in [
            (peer("http://127.0.0.1:31364/graphql", ""), "own host"),
            (peer("http://localhost:31363/graphql", ""), "own host"),
            (peer("http://127.0.0.2:31363/graphql", ""), "own host"),
            (peer("http://[::1]:31363/graphql", ""), "own host"),
            (peer("http://0.0.0.0:31363/graphql", ""), "own host"),
            (
                peer("http://192.0.2.2:31363/graphql", "max_height = 5\n"),
                "max_height",
            ),
        ] {
            let c: CompareConfig = toml::from_str(&bad).unwrap();
            let e = c.validate().unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        }
        // The peer as B of a REST A.
        let rest_a = peer("http://192.0.2.2:31363/graphql", "").replace(
            "[\"gql\", \"node\"]",
            "[\"gql\", \"node\"], [\"compat\", \"peer\"]",
        )
            + "[targets.compat]\nurl = \"http://127.0.0.1:31362\"\nkind = \"kda_indexer_compat\"\n";
        let c: CompareConfig = toml::from_str(&rest_a).unwrap();
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("needs a kda_indexer_graphql A"));
        // A GraphQL A against a REST target.
        let gql_rest = BASE.replace("[\"gql\", \"node\"]", "[\"gql\", \"cwd\"]")
            + "[targets.cwd]\nurl = \"http://192.0.2.3:31352\"\nkind = \"chainweb_data\"\n";
        let c: CompareConfig = toml::from_str(&gql_rest).unwrap();
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("takes graphql_oracle"));
        // Hosts: case and a trailing dot do not make another host; the port is not looked at.
        let u = |s: &str| Url::parse(s).unwrap();
        assert!(same_host(
            &u("http://Peer.example./g"),
            &u("http://peer.example:9/g")
        ));
        assert!(same_host(
            &u("http://[::ffff:127.0.0.1]:1/"),
            &u("http://localhost:2/")
        ));
        assert!(!same_host(&u("http://192.0.2.1/"), &u("http://192.0.2.2/")));
    }
}
