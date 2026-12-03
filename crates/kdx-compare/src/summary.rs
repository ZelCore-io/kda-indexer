//! `kda-compare summary --since <iso> [--routes must|should|graphql|all|rest]
//! --gate small|full`: the exit gate (and its small and full forms). Reads the
//! ten-minute buckets the `run` loop writes into `summary-<date>.json` (flushed every minute
//! and on shutdown), merges the buckets that start at or after `--since`, and prints one row
//! per route and pair. Exit status 0 iff every must route is green.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use anyhow::Context;

use crate::normalize::parse_iso;
use crate::report::{date_of, lat_upper_ms, DailySummary, Window};

/// Must routes and the number of compared requests each needs at the full gate (the final
/// validation: 500/200/50).
pub const MUST: &[(&str, u64)] = &[
    ("account", 500),
    ("events", 500),
    ("tx", 500),
    ("txs", 500),
    ("v1txs", 200),
    ("recent", 50),
    ("stats", 50),
];

/// Must routes at the small gate: what a phase gate asks for.
pub const MUST_SMALL: &[(&str, u64)] = &[
    ("account", 100),
    ("events", 100),
    ("tx", 100),
    ("txs", 100),
    ("v1txs", 50),
    ("recent", 20),
    ("stats", 20),
];

/// Should routes and their minimums (registered before their routes exist). Same for both
/// gate sizes.
pub const SHOULD: &[(&str, u64)] = &[("search", 50), ("coins", 20), ("balances", 200)];

/// Gate size: `small` (every phase) or `full` (the final validation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateSize {
    Small,
    Full,
}

impl GateSize {
    pub fn parse(s: &str) -> anyhow::Result<GateSize> {
        match s {
            "small" => Ok(GateSize::Small),
            "full" => Ok(GateSize::Full),
            _ => anyhow::bail!("--gate must be `small` or `full`"),
        }
    }
}

/// Which routes the verdict covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteSet {
    Must,
    Should,
    /// The GraphQL routes (`graphql:<operation>`).
    Graphql,
    /// Must and should routes, plus the graphql gate, which always runs: a
    /// window with no GraphQL record fails it.
    All,
    /// Must and should routes without the graphql gate: a REST-only run.
    Rest,
}

impl RouteSet {
    pub fn parse(s: &str) -> anyhow::Result<RouteSet> {
        match s {
            "must" => Ok(RouteSet::Must),
            "should" => Ok(RouteSet::Should),
            "graphql" => Ok(RouteSet::Graphql),
            "all" => Ok(RouteSet::All),
            "rest" => Ok(RouteSet::Rest),
            _ => anyhow::bail!("--routes must be `must`, `should`, `graphql`, `all` or `rest`"),
        }
    }

    /// The (route, minimum compared) list the verdict requires.
    pub fn required(self, size: GateSize) -> Vec<(&'static str, u64)> {
        let must = match size {
            GateSize::Small => MUST_SMALL,
            GateSize::Full => MUST,
        };
        match self {
            RouteSet::Must => must.to_vec(),
            RouteSet::Should => SHOULD.to_vec(),
            RouteSet::Graphql => Vec::new(),
            RouteSet::All | RouteSet::Rest => must.iter().chain(SHOULD).copied().collect(),
        }
    }
}

/// Classes that count as a request compared (the two sides answered and were diffed).
/// A `known-gap` record is not one: a P record is a fetch that stopped
/// at ours' fault, so it counts toward no route minimum and no GraphQL total.
const COMPARED: &[&str] = &[
    "match",
    "diff",
    "allowlisted",
    "legacy-cmd",
    "skew",
    crate::run::replica_referee::HOST_DIVERGENCE_A,
    crate::run::replica_referee::HOST_DIVERGENCE_PEER,
    crate::run::replica_referee::NODE_UNDECIDED,
];

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
    pub route: String,
    pub a: String,
    pub b: String,
    pub compared: u64,
    pub unexplained: u64,
    pub allowlisted: u64,
    pub skew: u64,
    /// Records a KNOWN-GAP entry matched (never explained; gated per entry).
    pub known_gap: u64,
    pub errors_a: u64,
    pub errors_b: u64,
    /// Oracle server faults (HTTP 5xx, `INTERNAL_SERVER_ERROR`): a subset of `errors_b`.
    pub oracle_faults: u64,
    pub p50_a: Option<f64>,
    pub p99_a: Option<f64>,
    pub p50_b: Option<f64>,
    pub p99_b: Option<f64>,
}

/// `YYYY-MM-DDTHH:MM:SSZ` or `YYYY-MM-DD` as seconds since the epoch.
pub fn parse_since(s: &str) -> anyhow::Result<u64> {
    let full = if s.len() == 10 {
        format!("{s}T00:00:00Z")
    } else {
        s.to_string()
    };
    let t = parse_iso(&full)
        .with_context(|| format!("--since {s:?}: expected YYYY-MM-DDTHH:MM:SSZ"))?;
    u64::try_from(t.secs).context("--since before 1970")
}

/// Merges every bucket starting at or after `since_secs` from the summary files in `out_dir`.
pub fn load(out_dir: &Path, since_secs: u64) -> anyhow::Result<Window> {
    let first_date = date_of(since_secs);
    let mut files: Vec<_> = std::fs::read_dir(out_dir)
        .with_context(|| format!("reading {}", out_dir.display()))?
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let date = name.strip_prefix("summary-")?.strip_suffix(".json")?;
            (date >= first_date.as_str()).then(|| (date.to_string(), e.path()))
        })
        .collect();
    files.sort();
    let mut merged = Window::default();
    for (_, path) in files {
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        let day: DailySummary =
            serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        for (start, w) in day.windows {
            let secs = parse_iso(&start).map(|t| t.secs).unwrap_or(-1);
            if secs < 0 || (secs as u64) < since_secs {
                continue;
            }
            for (k, classes) in w.pairs {
                let dst = merged.pairs.entry(k).or_default();
                for (c, n) in classes {
                    *dst.entry(c).or_default() += n;
                }
            }
            for (k, h) in w.lat {
                let dst = merged.lat.entry(k).or_default();
                for (b, n) in h {
                    *dst.entry(b).or_default() += n;
                }
            }
            for (k, n) in w.known_gaps {
                *merged.known_gaps.entry(k).or_default() += n;
            }
        }
    }
    Ok(merged)
}

/// Percentile of a histogram: the upper edge of the bucket that holds the `q`-th request.
pub fn percentile(h: &BTreeMap<u16, u64>, q: f64) -> Option<f64> {
    let total: u64 = h.values().sum();
    if total == 0 {
        return None;
    }
    let rank = ((total as f64) * q).ceil().max(1.0) as u64;
    let mut seen = 0;
    for (b, n) in h {
        seen += n;
        if seen >= rank {
            return Some(lat_upper_ms(*b));
        }
    }
    h.keys().next_back().map(|b| lat_upper_ms(*b))
}

/// One row per `route|a|b`, route order as in the file (alphabetical).
pub fn rows(w: &Window) -> Vec<Row> {
    let mut out = Vec::new();
    for (key, classes) in &w.pairs {
        let mut it = key.splitn(3, '|');
        let (Some(route), Some(a), Some(b)) = (it.next(), it.next(), it.next()) else {
            continue;
        };
        let n = |c: &str| classes.get(c).copied().unwrap_or(0);
        let lat = |target: &str| w.lat.get(&format!("{route}|{target}"));
        let mut row = Row {
            route: route.into(),
            a: a.into(),
            b: b.into(),
            compared: COMPARED.iter().map(|c| n(c)).sum(),
            unexplained: n("diff")
                + crate::run::replica_referee::REFEREE_CLASSES
                    .iter()
                    .map(|c| n(c))
                    .sum::<u64>(),
            allowlisted: n("allowlisted") + n("legacy-cmd"),
            skew: n("skew"),
            known_gap: n("known-gap"),
            errors_a: n("a-error"),
            errors_b: n("b-error") + n("oracle-fault"),
            oracle_faults: n("oracle-fault"),
            ..Default::default()
        };
        if let Some(h) = lat(a) {
            row.p50_a = percentile(h, 0.5);
            row.p99_a = percentile(h, 0.99);
        }
        if b != "node" {
            if let Some(h) = lat(b) {
                row.p50_b = percentile(h, 0.5);
                row.p99_b = percentile(h, 0.99);
            }
        }
        out.push(row);
    }
    out
}

/// The gate: every required route has at least its minimum compared (best pair) and no
/// unexplained diff in any pair. Returns the verdict and one line per failing route.
pub fn gate(rows: &[Row], required: &[(&str, u64)]) -> (bool, Vec<String>) {
    let mut why = Vec::new();
    for (route, min) in required {
        let of_route = rows.iter().filter(|r| r.route == *route);
        let compared = of_route.clone().map(|r| r.compared).max().unwrap_or(0);
        let diffs: u64 = of_route.map(|r| r.unexplained).sum();
        if compared < *min {
            why.push(format!("{route}: {compared} compared, needs {min}"));
        }
        if diffs > 0 {
            why.push(format!("{route}: {diffs} unexplained diffs"));
        }
    }
    (why.is_empty(), why)
}

fn ms(v: Option<f64>) -> String {
    v.map_or_else(|| "-".into(), |x| format!("{x:.0}"))
}

/// The table (the required routes only, or every route with `all_rows`) and the verdict;
/// `label` names the gate size and route set on the verdict line.
pub fn render(
    rows: &[Row],
    required: &[(&str, u64)],
    all_rows: bool,
    label: &str,
) -> (String, bool) {
    let is_must = |r: &str| required.iter().any(|(m, _)| *m == r);
    let mut s = String::new();
    let _ = writeln!(
        s,
        "{:<8} {:<22} {:>9} {:>6} {:>6} {:>5} {:>6} {:>6} {:>17} {:>17}",
        "route",
        "pair",
        "compared",
        "diffs",
        "allow",
        "skew",
        "errA",
        "errB",
        "A p50/p99 ms",
        "B p50/p99 ms"
    );
    for r in rows.iter().filter(|r| all_rows || is_must(&r.route)) {
        let _ = writeln!(
            s,
            "{:<8} {:<22} {:>9} {:>6} {:>6} {:>5} {:>6} {:>6} {:>17} {:>17}",
            r.route,
            format!("{}|{}", r.a, r.b),
            r.compared,
            r.unexplained,
            r.allowlisted,
            r.skew,
            r.errors_a,
            r.errors_b,
            format!("{}/{}", ms(r.p50_a), ms(r.p99_a)),
            format!("{}/{}", ms(r.p50_b), ms(r.p99_b)),
        );
    }
    // A part of the verdict, never worded as one ("met", not GREEN); the
    // one verdict line is `run_text`'s last.
    let (green, why) = gate(rows, required);
    if green {
        let _ = writeln!(
            s,
            "routes ({label}): met: every required route is at its minimum with 0 unexplained \
             diffs"
        );
    } else {
        let _ = writeln!(s, "routes ({label}): NOT met:");
        for w in why {
            let _ = writeln!(s, "  {w}");
        }
    }
    let _ = writeln!(
        s,
        "not covered by this verdict: reorg-probe failures and lag (separate gate steps)"
    );
    s.push_str(&render_a_errors(rows));
    (s, green)
}

/// The `a-error` count of every route and pair with one, required or not
/// (read each day, not gated; a follow-page fault of ours is a diff, not an error).
pub fn render_a_errors(rows: &[Row]) -> String {
    let with: Vec<&Row> = rows.iter().filter(|r| r.errors_a > 0).collect();
    if with.is_empty() {
        return "a-error per route: none\n".into();
    }
    let mut s = String::from("a-error per route (read, not gated):\n");
    for r in with {
        let _ = writeln!(s, "  {} {}|{}: {}", r.route, r.a, r.b, r.errors_a);
    }
    s
}

/// Node-pair routes of the GraphQL gate and their minimums (small, full).
pub const GRAPHQL_NODE_ROUTES: &[(&str, u64, u64)] = &[
    ("graphql:NodeTx", 50, 500),
    ("graphql:NodeBlock", 50, 500),
    ("graphql:NodeBalance", 50, 2_000),
];
/// Per operation against the reference server (or the internal pair), and in total.
pub const GRAPHQL_PER_OP: (u64, u64) = (20, 100);
pub const GRAPHQL_TOTAL: (u64, u64) = (200, 2_000);

/// The node-pair route that covers an operation, by what its stem names: transactions,
/// transfers and events by `NodeTx`; accounts and balances by `NodeBalance`; blocks and
/// heights by `NodeBlock` (the transaction words win, so `QTransactionsByBlock` is `NodeTx`).
/// `None` for the node routes themselves and for operations nothing covers.
pub fn node_cover(route: &str) -> Option<&'static str> {
    let stem = route.strip_prefix("graphql:")?.to_ascii_lowercase();
    if stem.starts_with("node") {
        return None;
    }
    let has = |ws: &[&str]| ws.iter().any(|w| stem.contains(w));
    if has(&["transaction", "transfer", "event"]) {
        Some("graphql:NodeTx")
    } else if has(&["account", "balance"]) {
        Some("graphql:NodeBalance")
    } else if has(&["block", "height"]) {
        Some("graphql:NodeBlock")
    } else {
        None
    }
}

/// Rows with the oracle's own faults counted as "node-checked": where the oracle answered an
/// operation with a server fault (`oracle-fault`: it fails on `networkInfo`,
/// `completedBlockHeights`, some `blocksFromHeight` selections) and the node pair that covers
/// it reached its minimum without an unexplained diff, each fault counts as a compare. An
/// oracle that is merely unreachable or slow (`b-error`) does not.
fn node_checked(rows: &[Row], size: GateSize) -> Vec<Row> {
    let node_green = |n: &str| {
        let of = || rows.iter().filter(|r| r.route == n);
        let min = GRAPHQL_NODE_ROUTES
            .iter()
            .find(|x| x.0 == n)
            .map(|x| if size == GateSize::Small { x.1 } else { x.2 })
            .unwrap_or(u64::MAX);
        of().map(|r| r.compared).max().unwrap_or(0) >= min && of().all(|r| r.unexplained == 0)
    };
    rows.iter()
        .map(|r| {
            let mut r = r.clone();
            if r.b != "node" && r.oracle_faults > 0 && node_cover(&r.route).is_some_and(node_green)
            {
                r.compared += r.oracle_faults;
            }
            r
        })
        .collect()
}

/// The GraphQL gate: every operation seen in the window has at least its minimum
/// compared, the node pairs reach theirs, the total is reached, and nothing is unexplained.
pub fn graphql_gate(rows: &[Row], size: GateSize) -> (bool, Vec<String>) {
    let rows = &node_checked(rows, size)[..];
    let pick = |s: (u64, u64)| if size == GateSize::Small { s.0 } else { s.1 };
    let mut routes: Vec<&str> = rows
        .iter()
        .filter(|r| r.route.starts_with("graphql:"))
        .map(|r| r.route.as_str())
        .collect();
    routes.sort_unstable();
    routes.dedup();
    let is_node = |r: &str| GRAPHQL_NODE_ROUTES.iter().any(|(n, _, _)| *n == r);
    let mut required: Vec<(&str, u64)> = Vec::new();
    for r in &routes {
        if !is_node(r) {
            required.push((r, pick(GRAPHQL_PER_OP)));
        }
    }
    for (n, s, f) in GRAPHQL_NODE_ROUTES {
        required.push((n, if size == GateSize::Small { *s } else { *f }));
    }
    let (_, mut why) = gate(rows, &required);
    let total: u64 = routes
        .iter()
        .filter(|r| !is_node(r))
        .map(|r| {
            rows.iter()
                .filter(|x| x.route == **r)
                .map(|x| x.compared)
                .max()
                .unwrap_or(0)
        })
        .sum();
    if total < pick(GRAPHQL_TOTAL) {
        why.push(format!(
            "graphql total: {total} compared, needs {}",
            pick(GRAPHQL_TOTAL)
        ));
    }
    (why.is_empty(), why)
}

/// `summary` command: prints the table; returns whether the gate is green.
pub fn run(out_dir: &Path, since: &str, routes: &str, gate: &str) -> anyhow::Result<bool> {
    let (text, green) = run_text(out_dir, since, routes, gate)?;
    print!("{text}");
    Ok(green)
}

/// [`run`]'s text and verdict.
pub fn run_text(
    out_dir: &Path,
    since: &str,
    routes: &str,
    gate: &str,
) -> anyhow::Result<(String, bool)> {
    let set = RouteSet::parse(routes)?;
    let size = GateSize::parse(gate)?;
    let since_secs = parse_since(since)?;
    let w = load(out_dir, since_secs)?;
    let unpaired = load_unpaired(out_dir, since_secs)?;
    let assets = load_assets(out_dir, since_secs)?;
    let log_bytes = load_log_bytes(out_dir, since_secs)?;
    let label = format!("gate {gate}, routes {routes}");
    let all_rows = rows(&w);
    // Under `all` the graphql gate runs whatever the window holds, so a
    // GraphQL compare that stopped producing records reads "NOT met", never a silent skip.
    let with_graphql = matches!(set, RouteSet::Graphql | RouteSet::All);
    let required = set.required(size);
    let met = |ok: bool| if ok { "met" } else { "NOT met" };
    let (mut text, routes_ok) = if set == RouteSet::Graphql {
        // No line from an empty required list; the graphql gate
        // below (node pairs and oracle pairs) is that part of the verdict.
        let (table, _) = render(&all_rows, &[], true, &label);
        let table: String = table
            .lines()
            .filter(|l| !l.starts_with("routes ("))
            .map(|l| format!("{l}\n"))
            .collect();
        (table, true)
    } else {
        render(&all_rows, &required, routes == "all", &label)
    };
    let mut parts = Vec::new();
    if set != RouteSet::Graphql {
        parts.push(format!("routes {}", met(routes_ok)));
    }
    let mut graphql_ok = true;
    if with_graphql {
        let (ok, why) = graphql_gate(&all_rows, size);
        graphql_ok = ok;
        text.push_str(&format!("graphql gate {gate}: {}\n", met(ok)));
        for w in why {
            text.push_str(&format!("  {w}\n"));
        }
        text.push_str(&render_unpaired(&unpaired));
        parts.push(format!("graphql gate {}", met(ok)));
    }
    let kg = load_known_gaps(out_dir, since_secs)?;
    let (kg_text, kg_ok) = render_known_gaps(&kg);
    text.push_str(&kg_text);
    parts.push(format!(
        "known gaps {}",
        if kg_ok { "within limits" } else { "OVER" }
    ));
    // One verdict line, printed last, folding in the unexplained diffs of
    // the routes it covers, the graphql gate and the known gaps.
    let unexplained: u64 = all_rows
        .iter()
        .filter(|r| {
            required.iter().any(|(m, _)| *m == r.route)
                || (with_graphql && r.route.starts_with("graphql:"))
        })
        .map(|r| r.unexplained)
        .sum();
    let green = routes_ok && graphql_ok && kg_ok && unexplained == 0;
    let scope = if set == RouteSet::Graphql {
        "routes graphql: node pairs and oracle pairs".to_string()
    } else {
        format!("routes {routes}")
    };
    text.push_str(&render_assets(&assets));
    text.push_str(&render_log_bytes(&log_bytes));
    let _ = writeln!(
        text,
        "verdict (gate {gate}, {scope}): {} (unexplained diffs {unexplained}; {})",
        if green { "GREEN" } else { "RED" },
        parts.join("; ")
    );
    Ok((text, green))
}

/// The KNOWN-GAP counts of a window: per entry and UTC day, the entries'
/// baselines, and the window's length in ten-minute buckets with any compare.
/// Also each day's compared buckets and baselines, so each UTC day is
/// gated as well as the window.
#[derive(Debug, Clone, Default)]
pub struct KnownGaps {
    pub per_day: BTreeMap<String, BTreeMap<String, u64>>,
    /// The days' baselines merged in date order: the latest day's value wins
    /// ([`merge_baselines`]).
    pub baselines: BTreeMap<String, f64>,
    pub buckets: u64,
    /// Ten-minute buckets with any compare, per UTC day.
    pub buckets_per_day: BTreeMap<String, u64>,
    /// Each day's own baselines (its summary file's).
    pub baselines_per_day: BTreeMap<String, BTreeMap<String, f64>>,
}

/// Hours of `buckets` ten-minute buckets.
fn bucket_hours(buckets: u64) -> f64 {
    buckets as f64 * crate::report::WINDOW_SECS as f64 / 3600.0
}

/// The days' known-gap baselines, as (date, baselines), merged in date order
/// whatever order they come in: an entry takes the value of the latest day that has one.
pub fn merge_baselines(mut days: Vec<(String, BTreeMap<String, f64>)>) -> BTreeMap<String, f64> {
    days.sort_by(|x, y| x.0.cmp(&y.0));
    let mut out = BTreeMap::new();
    for (_, b) in days {
        out.extend(b);
    }
    out
}

/// Reads [`KnownGaps`] from the summary files since `since_secs`, in date order
/// (`read_dir` is unsorted, and a later day's baseline must win). A bucket counts
/// toward the hours only when it holds a compared record.
pub fn load_known_gaps(out_dir: &Path, since_secs: u64) -> anyhow::Result<KnownGaps> {
    let first_date = date_of(since_secs);
    let mut kg = KnownGaps::default();
    let mut files: Vec<(String, std::path::PathBuf)> = std::fs::read_dir(out_dir)
        .with_context(|| format!("reading {}", out_dir.display()))?
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let date = name.strip_prefix("summary-")?.strip_suffix(".json")?;
            (date >= first_date.as_str()).then(|| (date.to_string(), e.path()))
        })
        .collect();
    files.sort();
    for (date, path) in files {
        let text = std::fs::read_to_string(&path)?;
        let day: DailySummary =
            serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        kg.baselines_per_day
            .insert(date.clone(), day.known_gap_baselines);
        for (start, w) in day.windows {
            let secs = parse_iso(&start).map(|t| t.secs).unwrap_or(-1);
            if secs < 0 || (secs as u64) < since_secs {
                continue;
            }
            let compared = w
                .pairs
                .values()
                .any(|m| COMPARED.iter().any(|c| m.get(*c).is_some_and(|n| *n > 0)));
            if compared {
                kg.buckets += 1;
                *kg.buckets_per_day.entry(date.clone()).or_default() += 1;
            }
            let d = kg.per_day.entry(date.clone()).or_default();
            for (id, n) in w.known_gaps {
                *d.entry(id).or_default() += n;
            }
        }
    }
    // The merge sorts by date itself, whatever order the files came in.
    kg.baselines = merge_baselines(
        kg.baselines_per_day
            .iter()
            .map(|(d, b)| (d.clone(), b.clone()))
            .collect(),
    );
    kg.per_day.retain(|_, m| !m.is_empty());
    Ok(kg)
}

/// The KNOWN-GAP lines of `summary` and the FV daily read: each entry's records per day and
/// in the window, never counted as explained, against its limit (the live-run per-hour baseline
/// × 1.5 × the compared hours), over the window and over each UTC day,
/// that day with its own baseline. An entry over a limit, or with no baseline, fails.
pub fn render_known_gaps(kg: &KnownGaps) -> (String, bool) {
    let hours = bucket_hours(kg.buckets);
    let mut total: BTreeMap<&str, u64> = BTreeMap::new();
    for m in kg.per_day.values() {
        for (id, n) in m {
            *total.entry(id.as_str()).or_default() += n;
        }
    }
    if total.is_empty() {
        return ("known gaps (never explained): none\n".into(), true);
    }
    let mut ok = true;
    let mut s = format!(
        "known gaps (never explained; gate: at most the live-run baseline per hour x 1.5 over \
         {hours:.1} h, and over each UTC day's compared hours):\n"
    );
    let judge = |n: u64, b: Option<f64>, h: f64| -> (String, bool) {
        match b {
            Some(b) => {
                let limit = b * 1.5 * h;
                let over = n as f64 > limit;
                let tail = if over { " OVER" } else { "" };
                (
                    format!("{n} (limit {limit:.1}: baseline {b}/h x 1.5 x {h:.1} h){tail}"),
                    !over,
                )
            }
            None => (format!("{n} (no baseline: OVER)"), false),
        }
    };
    for (id, n) in &total {
        let (line, within) = judge(*n, kg.baselines.get(*id).copied(), hours);
        ok &= within;
        let _ = writeln!(s, "  {id}: {line}");
        for (date, m) in &kg.per_day {
            if let Some(d) = m.get(*id) {
                let b = kg
                    .baselines_per_day
                    .get(date)
                    .and_then(|x| x.get(*id))
                    .or_else(|| kg.baselines.get(*id))
                    .copied();
                let h = bucket_hours(kg.buckets_per_day.get(date).copied().unwrap_or(0));
                let (line, within) = judge(*d, b, h);
                ok &= within;
                let _ = writeln!(s, "    {date}: {line}");
            }
        }
    }
    let _ = writeln!(
        s,
        "known gaps: {}",
        if ok { "within limits" } else { "OVER" }
    );
    (s, ok)
}

/// The `assets <hash> build <sha>` lines of the summaries since
/// `since_secs` (by day), each with the days it shows in.
fn load_assets(out_dir: &Path, since_secs: u64) -> anyhow::Result<BTreeMap<String, Vec<String>>> {
    let first_date = date_of(since_secs);
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for e in std::fs::read_dir(out_dir)
        .with_context(|| format!("reading {}", out_dir.display()))?
        .filter_map(Result::ok)
    {
        let name = e.file_name().to_string_lossy().into_owned();
        let Some(date) = name
            .strip_prefix("summary-")
            .and_then(|n| n.strip_suffix(".json"))
        else {
            continue;
        };
        if date < first_date.as_str() {
            continue;
        }
        let text = std::fs::read_to_string(e.path())?;
        if let Ok(day) = serde_json::from_str::<DailySummary>(&text) {
            for a in day.assets {
                out.entry(a).or_default().push(date.to_string());
            }
        }
    }
    for days in out.values_mut() {
        days.sort();
    }
    Ok(out)
}

/// Per day: the diff log's (raw, zst) bytes, each when known.
pub type LogBytes = BTreeMap<String, (Option<u64>, Option<u64>)>;

/// (diff log volume): per day since `since_secs`, the diff log's raw bytes (the
/// rotation's record in the day's summary, else the unrotated `diffs-<date>.jsonl`) and the
/// rotated `diffs-<date>.jsonl.zst` file's bytes.
fn load_log_bytes(out_dir: &Path, since_secs: u64) -> anyhow::Result<LogBytes> {
    let first_date = date_of(since_secs);
    let mut out = LogBytes::new();
    for e in std::fs::read_dir(out_dir)
        .with_context(|| format!("reading {}", out_dir.display()))?
        .filter_map(Result::ok)
    {
        let name = e.file_name().to_string_lossy().into_owned();
        let len = || e.metadata().map(|m| m.len()).ok();
        let (date, raw, zst) = if let Some(d) = name
            .strip_prefix("diffs-")
            .and_then(|n| n.strip_suffix(".jsonl.zst"))
        {
            (d.to_string(), None, len())
        } else if let Some(d) = name
            .strip_prefix("diffs-")
            .and_then(|n| n.strip_suffix(".jsonl"))
        {
            (d.to_string(), len(), None)
        } else if let Some(d) = name
            .strip_prefix("summary-")
            .and_then(|n| n.strip_suffix(".json"))
        {
            let day = std::fs::read(e.path())
                .ok()
                .and_then(|b| serde_json::from_slice::<DailySummary>(&b).ok());
            let raw = day.and_then(|d| d.diff_log_bytes.get("raw").copied());
            if raw.is_none() {
                continue;
            }
            (d.to_string(), raw, None)
        } else {
            continue;
        };
        if date.len() != 10 || date < first_date {
            continue;
        }
        let x = out.entry(date).or_default();
        x.0 = x.0.or(raw);
        x.1 = x.1.or(zst);
    }
    Ok(out)
}

/// The diff log bytes per day.
pub fn render_log_bytes(days: &LogBytes) -> String {
    let mb = |b: Option<u64>| {
        b.map_or("unknown".to_string(), |b| {
            format!("{:.1} MB", b as f64 / 1e6)
        })
    };
    let mut text = format!("diff logs: {} days\n", days.len());
    for (date, (raw, zst)) in days {
        let zst = match zst {
            Some(_) => format!("zst {}", mb(*zst)),
            None => "not rotated".to_string(),
        };
        text.push_str(&format!("  {date}: raw {}, {zst}\n", mb(*raw)));
    }
    text
}

/// The harness's assets and build lines, for the FV setup to check against F.
pub fn render_assets(assets: &BTreeMap<String, Vec<String>>) -> String {
    if assets.is_empty() {
        return "harness assets: none recorded\n".into();
    }
    let mut text = format!("harness assets: {} distinct\n", assets.len());
    for (line, days) in assets {
        text.push_str(&format!("  {line} ({})\n", days.join(", ")));
    }
    text
}

/// The union of the summaries' unpaired captured documents since `since_secs` (by day).
fn load_unpaired(out_dir: &Path, since_secs: u64) -> anyhow::Result<BTreeMap<String, String>> {
    let first_date = date_of(since_secs);
    let mut out = BTreeMap::new();
    for e in std::fs::read_dir(out_dir)
        .with_context(|| format!("reading {}", out_dir.display()))?
        .filter_map(Result::ok)
    {
        let name = e.file_name().to_string_lossy().into_owned();
        let Some(date) = name
            .strip_prefix("summary-")
            .and_then(|n| n.strip_suffix(".json"))
        else {
            continue;
        };
        if date < first_date.as_str() {
            continue;
        }
        let text = std::fs::read_to_string(e.path())?;
        if let Ok(day) = serde_json::from_str::<DailySummary>(&text) {
            out.extend(day.graphql_unpaired);
        }
    }
    Ok(out)
}

/// Coverage: the captured documents the harness never pairs, by kind (tip and
/// subscription kinds are covered by the soak and the node pairs; unsupported ones go on
/// the gap list).
pub fn render_unpaired(unpaired: &BTreeMap<String, String>) -> String {
    let mut by_kind: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (stem, kind) in unpaired {
        by_kind
            .entry(kind.as_str())
            .or_default()
            .push(stem.as_str());
    }
    let mut text = format!(
        "graphql captured documents never paired: {}\n",
        unpaired.len()
    );
    for kind in ["tip", "subscription", "unsupported"] {
        let stems = by_kind.remove(kind).unwrap_or_default();
        text.push_str(&format!(
            "  {kind} ({}): {}\n",
            stems.len(),
            stems.join(" ")
        ));
    }
    for (kind, stems) in by_kind {
        text.push_str(&format!(
            "  {kind} ({}): {}\n",
            stems.len(),
            stems.join(" ")
        ));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::lat_bucket;

    fn window(pairs: &[(&str, &[(&str, u64)])]) -> Window {
        let mut w = Window::default();
        for (k, cs) in pairs {
            let m = w.pairs.entry((*k).into()).or_default();
            for (c, n) in *cs {
                m.insert((*c).into(), *n);
            }
        }
        w
    }

    /// The node referee's classes (`host-divergence:a`, `host-divergence:peer`,
    /// `node-undecided`) are compared and unexplained in the run summary, like `diff`.
    #[test]
    fn referee_classes_are_compared_and_unexplained() {
        let w = window(&[(
            "graphql|a|peer",
            &[
                ("host-divergence:a", 1),
                ("host-divergence:peer", 1),
                ("node-undecided", 1),
            ],
        )]);
        let r = &rows(&w)[0];
        assert_eq!((r.compared, r.unexplained), (3, 3));
        let w = window(&[("graphql|a|peer", &[("node-undecided", 2), ("match", 5)])]);
        let r = &rows(&w)[0];
        assert_eq!((r.compared, r.unexplained), (7, 2));
    }

    #[test]
    fn gate_needs_minimums_and_no_diffs() {
        let mut pairs: Vec<(String, Vec<(&str, u64)>)> = MUST
            .iter()
            .map(|(r, min)| (format!("{r}|compat|cwd"), vec![("match", *min)]))
            .collect();
        let w = |p: &[(String, Vec<(&str, u64)>)]| {
            let refs: Vec<(&str, &[(&str, u64)])> =
                p.iter().map(|(k, v)| (k.as_str(), v.as_slice())).collect();
            window(&refs)
        };
        let (g, why) = gate(&rows(&w(&pairs)), MUST);
        assert!(g, "{why:?}");
        // one under its minimum
        pairs[4].1 = vec![("match", 199)];
        let (g, why) = gate(&rows(&w(&pairs)), MUST);
        assert!(!g);
        assert_eq!(why, vec!["v1txs: 199 compared, needs 200".to_string()]);
        // an unexplained diff, even with plenty compared
        pairs[4].1 = vec![("match", 300), ("diff", 1)];
        let (g, why) = gate(&rows(&w(&pairs)), MUST);
        assert!(!g);
        assert_eq!(why, vec!["v1txs: 1 unexplained diffs".to_string()]);
        // a missing route
        pairs.remove(0);
        let (g, _) = gate(&rows(&w(&pairs)), MUST);
        assert!(!g);
        // an empty window is never green
        assert!(!gate(&[], MUST).0);
    }

    #[test]
    fn errors_and_latency_columns() {
        let mut w = window(&[(
            "tx|compat|cwd",
            &[
                ("match", 8),
                ("diff", 1),
                ("allowlisted", 2),
                ("a-error", 3),
                ("b-error", 4),
            ],
        )]);
        let h = w.lat.entry("tx|compat".into()).or_default();
        for ms in [10, 10, 10, 10, 1000] {
            *h.entry(lat_bucket(ms)).or_default() += 1;
        }
        let r = rows(&w);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].compared, 11);
        assert_eq!(r[0].unexplained, 1);
        assert_eq!(r[0].errors_a, 3);
        assert_eq!(r[0].errors_b, 4);
        let p50 = r[0].p50_a.unwrap();
        assert!((10.0..=13.0).contains(&p50), "{p50}");
        let p99 = r[0].p99_a.unwrap();
        assert!((1000.0..=1250.0).contains(&p99), "{p99}");
        assert!(r[0].p50_b.is_none());
    }

    #[test]
    fn since_parses() {
        assert_eq!(parse_since("1970-01-02").unwrap(), 86_400);
        assert_eq!(parse_since("1970-01-01T01:00:00Z").unwrap(), 3600);
        assert!(parse_since("yesterday").is_err());
    }

    #[test]
    fn small_full_and_should_sets() {
        let mk = |req: &[(&str, u64)], delta: i64| -> Vec<Row> {
            req.iter()
                .map(|(r, min)| Row {
                    route: (*r).into(),
                    a: "compat".into(),
                    b: "cwd".into(),
                    compared: (*min as i64 + delta) as u64,
                    ..Default::default()
                })
                .collect()
        };
        let small = RouteSet::Must.required(GateSize::Small);
        let full = RouteSet::Must.required(GateSize::Full);
        assert_eq!(small[0], ("account", 100));
        assert_eq!(full[0], ("account", 500));
        // A window that meets the small minimums is green at small, not at full.
        let w = mk(&small, 0);
        assert!(gate(&w, &small).0);
        let (g, why) = gate(&w, &full);
        assert!(!g);
        assert!(
            why.contains(&"account: 100 compared, needs 500".to_string()),
            "{why:?}"
        );
        // Should routes are a separate set: must rows say nothing about them.
        let should = RouteSet::Should.required(GateSize::Small);
        assert_eq!(
            should,
            vec![("search", 50), ("coins", 20), ("balances", 200)]
        );
        assert!(gate(&w, &should).1.len() == 3);
        assert!(gate(&mk(&should, 0), &should).0);
        let all = RouteSet::All.required(GateSize::Small);
        assert_eq!(all.len(), small.len() + should.len());
        // A diff on a should route fails the should set but not the must set.
        let mut rows = mk(&small, 0);
        rows.extend(mk(&should, 0));
        rows.last_mut().unwrap().unexplained = 1;
        assert!(gate(&rows, &small).0);
        assert!(!gate(&rows, &should).0);
        assert!(!gate(&rows, &all).0);
        assert!(RouteSet::parse("x").is_err() && GateSize::parse("x").is_err());
    }

    fn grow(route: &str, b: &str, compared: u64, unexplained: u64) -> Row {
        Row {
            route: route.into(),
            a: "gql".into(),
            b: b.into(),
            compared,
            unexplained,
            ..Default::default()
        }
    }

    #[test]
    fn graphql_gate_small_and_full() {
        let mut rows = vec![
            grow("graphql:QBlock", "oracle", 20, 0),
            grow("graphql:QEvents", "oracle", 25, 0),
        ];
        for _ in 0..8 {
            rows.push(grow("graphql:QX", "oracle", 20, 0));
        }
        rows.extend([
            grow("graphql:NodeTx", "node", 50, 0),
            grow("graphql:NodeBlock", "node", 50, 0),
            grow("graphql:NodeBalance", "node", 50, 0),
        ]);
        // 20 + 25 + 20 = 65 per-operation compares: below the 200 total.
        let (ok, why) = graphql_gate(&rows, GateSize::Small);
        assert!(
            !ok && why.iter().any(|w| w.starts_with("graphql total")),
            "{why:?}"
        );
        for i in 0..8 {
            rows.push(grow(&format!("graphql:Op{i}"), "oracle", 25, 0));
        }
        let (ok, why) = graphql_gate(&rows, GateSize::Small);
        assert!(ok, "{why:?}");
        // The full gate asks 100 per operation and 500/500/2,000 on the node pairs.
        let (ok, why) = graphql_gate(&rows, GateSize::Full);
        assert!(!ok && why.len() > 5, "{why:?}");
        // An unexplained diff fails the small gate, and so does a missing node route.
        rows.push(grow("graphql:QBlock", "oracle", 0, 1));
        assert!(!graphql_gate(&rows, GateSize::Small).0);
        rows.pop();
        rows.retain(|r| r.route != "graphql:NodeBalance");
        let (ok, why) = graphql_gate(&rows, GateSize::Small);
        assert!(
            !ok && why.iter().any(|w| w.starts_with("graphql:NodeBalance")),
            "{why:?}"
        );
    }

    #[test]
    fn oracle_faults_are_node_checked_when_a_node_pair_covers_the_operation() {
        let fault = |route: &str, compared: u64, faults: u64| Row {
            oracle_faults: faults,
            errors_b: faults,
            ..grow(route, "oracle", compared, 0)
        };
        let nodes = |n: u64| {
            vec![
                grow("graphql:NodeTx", "node", n, 0),
                grow("graphql:NodeBlock", "node", n, 0),
                grow("graphql:NodeBalance", "node", n, 0),
            ]
        };
        let mut rows = vec![
            // The oracle fails every blocksFromHeight call: 0 compared, 25 faults.
            fault("graphql:QBlocksFromHeight", 0, 25),
            // An oracle that was merely unreachable: still 0 compared.
            Row {
                errors_b: 25,
                ..grow("graphql:QBlock", "oracle", 0, 0)
            },
        ];
        for i in 0..10 {
            rows.push(grow(&format!("graphql:Op{i}"), "oracle", 25, 0));
        }
        rows.extend(nodes(50));
        let (ok, why) = graphql_gate(&rows, GateSize::Small);
        assert!(!ok, "{why:?}");
        // Faults count for the covered operation, not for the merely unreachable one.
        assert!(
            !why.iter()
                .any(|w| w.starts_with("graphql:QBlocksFromHeight")),
            "{why:?}"
        );
        assert!(
            why.iter().any(|w| w.starts_with("graphql:QBlock:")),
            "{why:?}"
        );
        // No cover without the node pair reaching its minimum.
        let mut rows2 = rows.clone();
        rows2.retain(|r| r.route != "graphql:NodeBlock");
        rows2.push(grow("graphql:NodeBlock", "node", 10, 0));
        let (_, why) = graphql_gate(&rows2, GateSize::Small);
        assert!(
            why.iter()
                .any(|w| w.starts_with("graphql:QBlocksFromHeight")),
            "{why:?}"
        );
        // Nor when the covering node pair has an unexplained diff.
        let mut rows3 = rows.clone();
        rows3.push(grow("graphql:NodeBlock", "node", 0, 1));
        let (_, why) = graphql_gate(&rows3, GateSize::Small);
        assert!(
            why.iter()
                .any(|w| w.starts_with("graphql:QBlocksFromHeight")),
            "{why:?}"
        );
        // Mapping by stem.
        assert_eq!(
            node_cover("graphql:QTransactionsByBlock"),
            Some("graphql:NodeTx")
        );
        assert_eq!(
            node_cover("graphql:QFungibleAccount"),
            Some("graphql:NodeBalance")
        );
        assert_eq!(
            node_cover("graphql:QBlocksFromHeight"),
            Some("graphql:NodeBlock")
        );
        assert_eq!(node_cover("graphql:QNetworkInfo"), None);
        assert_eq!(node_cover("graphql:NodeBlock"), None);
    }

    #[test]
    fn route_set_graphql_parses() {
        assert_eq!(RouteSet::parse("graphql").unwrap(), RouteSet::Graphql);
        assert!(RouteSet::Graphql.required(GateSize::Small).is_empty());
    }

    /// Every render lists the `a-error` counts per route and pair, the
    /// routes outside the required set included (read daily, not passed silently).
    #[test]
    fn a_errors_are_listed_per_route_on_every_render() {
        let row = |route: &str, errors_a: u64| Row {
            route: route.into(),
            a: "a".into(),
            b: "b".into(),
            errors_a,
            ..Default::default()
        };
        let rows = vec![row("graphql:QX", 3), row("account", 0)];
        let (text, _) = render(&rows, MUST, false, "gate full");
        assert!(
            text.contains("a-error per route") && text.contains("graphql:QX a|b: 3"),
            "{text}"
        );
        assert!(!text.contains("account a|b: 0"), "{text}");
        let (text, _) = render(&[row("account", 0)], MUST, false, "gate full");
        assert!(text.contains("a-error per route: none"), "{text}");
    }

    /// Writes one summary file with one bucket at 2026-11-15T01:00:00Z.
    fn write_day(
        dir: &Path,
        pairs: &[(&str, &[(&str, u64)])],
        kg: &[(&str, u64)],
        base: &[(&str, f64)],
    ) {
        let mut w = window(pairs);
        w.known_gaps = kg.iter().map(|(k, n)| (k.to_string(), *n)).collect();
        let day = DailySummary {
            date: "2026-11-15".into(),
            windows: [("2026-11-15T01:00:00Z".to_string(), w)]
                .into_iter()
                .collect(),
            known_gap_baselines: base.iter().map(|(k, b)| (k.to_string(), *b)).collect(),
            ..Default::default()
        };
        std::fs::write(
            dir.join("summary-2026-11-15.json"),
            serde_json::to_vec(&day).unwrap(),
        )
        .unwrap();
    }

    /// The summary prints each start's assets hash and build sha with the
    /// days it shows in, and says so when none is recorded.
    #[test]
    fn the_summary_prints_the_harness_assets() {
        let dir = tempfile::tempdir().unwrap();
        let (text, _) = run_text(dir.path(), "2026-11-15T00:00:00Z", "must", "small").unwrap();
        assert!(text.contains("harness assets: none recorded"), "{text}");
        for (date, line) in [
            ("2026-11-15", "assets 0a1b build 56b34b9aaaaa"),
            ("2026-11-16", "assets 0a1b build 56b34b9aaaaa"),
            ("2026-11-16", "assets 9f9f build 0123456789ab"),
        ] {
            let path = dir.path().join(format!("summary-{date}.json"));
            let mut day: DailySummary = std::fs::read(&path)
                .ok()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            day.date = date.into();
            day.assets.insert(line.into());
            std::fs::write(&path, serde_json::to_vec(&day).unwrap()).unwrap();
        }
        let (text, _) = run_text(dir.path(), "2026-11-15T00:00:00Z", "must", "small").unwrap();
        assert!(text.contains("harness assets: 2 distinct"), "{text}");
        assert!(
            text.contains("  assets 0a1b build 56b34b9aaaaa (2026-11-15, 2026-11-16)"),
            "{text}"
        );
        assert!(
            text.contains("  assets 9f9f build 0123456789ab (2026-11-16)"),
            "{text}"
        );
    }

    /// Writes one summary file per day: (date, buckets, its pair's class, known-gap-p records
    /// in the first bucket, known-gap-p baseline per hour).
    fn write_days(dir: &Path, days: &[(&str, u64, &str, u64, f64)]) {
        for (date, buckets, class, kg, base) in days {
            let windows = (0..*buckets)
                .map(|i| {
                    let mut w = window(&[("account|compat|cwd", &[(*class, 1)])]);
                    if i == 0 && *kg > 0 {
                        w.known_gaps.insert("known-gap-p".into(), *kg);
                    }
                    (format!("{date}T{:02}:{:02}:00Z", i / 6, (i % 6) * 10), w)
                })
                .collect();
            let day = DailySummary {
                date: date.to_string(),
                windows,
                known_gap_baselines: [("known-gap-p".to_string(), *base)].into_iter().collect(),
                ..Default::default()
            };
            std::fs::write(
                dir.join(format!("summary-{date}.json")),
                serde_json::to_vec(&day).unwrap(),
            )
            .unwrap();
        }
    }

    /// Each UTC day is gated against its own baseline and compared hours,
    /// so a one-day burst fails though the window's total is within; the baselines merge in
    /// date order (the latest day's wins); a bucket with no compare adds no hour.
    #[test]
    fn known_gaps_are_gated_per_day() {
        let kg = |days: &[(&str, u64, &str, u64, f64)]| {
            let dir = tempfile::tempdir().unwrap();
            write_days(dir.path(), days);
            load_known_gaps(dir.path(), 0).unwrap()
        };
        // Baseline 6/h. 11-14: 1 h, 12 records (day limit 9). 11-15: 5 h, none. The window's
        // limit is 6 x 1.5 x 6 h = 54.
        let burst = kg(&[
            ("2026-11-14", 6, "match", 12, 6.0),
            ("2026-11-15", 30, "match", 0, 6.0),
        ]);
        let (text, ok) = render_known_gaps(&burst);
        assert!(!ok, "{text}");
        assert!(text.contains("known-gap-p: 12 (limit 54.0"), "{text}");
        assert!(!text.contains("limit 54.0: baseline 6/h x 1.5 x 6.0 h) OVER"));
        assert!(text.contains("2026-11-14: 12 (limit 9.0") && text.contains("OVER"));
        // The same day with 9 records is within.
        let quiet = kg(&[
            ("2026-11-14", 6, "match", 9, 6.0),
            ("2026-11-15", 30, "match", 0, 6.0),
        ]);
        let (text, ok) = render_known_gaps(&quiet);
        assert!(ok, "{text}");
        // Seven days, each with its own baseline: the latest day's wins the window.
        let days: Vec<(String, f64)> = (9..=15)
            .map(|d| (format!("2026-11-{d:02}"), d as f64))
            .collect();
        let rows: Vec<(&str, u64, &str, u64, f64)> = days
            .iter()
            .map(|(d, b)| (d.as_str(), 1, "match", 0, *b))
            .collect();
        let merged = kg(&rows);
        assert_eq!(merged.baselines.get("known-gap-p"), Some(&15.0));
        assert_eq!(merged.buckets, 7);
        // A bucket with only an error of ours is no compared hour.
        assert_eq!(kg(&[("2026-11-15", 6, "a-error", 0, 6.0)]).buckets, 0);
    }

    /// One verdict line, printed last, folds in the
    /// unexplained diffs, the graphql gate and the known gaps; no earlier line reads GREEN.
    /// A known gap over its limit makes the last line RED on `must` and on `graphql`.
    #[test]
    fn the_last_line_is_the_one_verdict_and_folds_in_the_known_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let must: Vec<(String, Vec<(&str, u64)>)> = MUST_SMALL
            .iter()
            .map(|(r, min)| (format!("{r}|compat|cwd"), vec![("match", *min)]))
            .collect();
        let node: &[(&str, u64)] = &[("match", 60)];
        let oracle: &[(&str, u64)] = &[("match", 250), ("known-gap", 2)];
        let mut pairs: Vec<(&str, &[(&str, u64)])> = must
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        pairs.extend([
            ("graphql:NodeTx|compat|node", node),
            ("graphql:NodeBlock|compat|node", node),
            ("graphql:NodeBalance|compat|node", node),
            ("graphql:QFungibleAccount|compat|oracle", oracle),
        ]);
        // Baseline 6/h x 1.5 x 1/6 h = 1.5: two records are over.
        write_day(
            dir.path(),
            &pairs,
            &[("known-gap-q", 2)],
            &[("known-gap-q", 6.0)],
        );
        for (routes, verdict) in [
            (
                "must",
                "verdict (gate small, routes must): RED (unexplained diffs 0; routes met; \
                 known gaps OVER)",
            ),
            (
                "graphql",
                "verdict (gate small, routes graphql: node pairs and oracle pairs): RED \
                 (unexplained diffs 0; graphql gate met; known gaps OVER)",
            ),
            (
                "all",
                "verdict (gate small, routes all): RED (unexplained diffs 0; routes NOT met; \
                 graphql gate met; known gaps OVER)",
            ),
        ] {
            let (text, green) = run_text(dir.path(), "2026-11-15", routes, "small").unwrap();
            assert!(!green, "{text}");
            assert_eq!(text.lines().last(), Some(verdict), "{text}");
            assert!(!text.contains("GREEN"), "{text}");
        }
        // The neighbour: the same window within the limit (one record) is GREEN, last.
        write_day(
            dir.path(),
            &pairs,
            &[("known-gap-q", 1)],
            &[("known-gap-q", 6.0)],
        );
        let (text, green) = run_text(dir.path(), "2026-11-15", "must", "small").unwrap();
        assert!(green, "{text}");
        assert_eq!(
            text.lines().last(),
            Some(
                "verdict (gate small, routes must): GREEN (unexplained diffs 0; routes met; \
                 known gaps within limits)"
            ),
            "{text}"
        );
        assert_eq!(text.matches("GREEN").count(), 1, "{text}");
    }

    /// Under `--routes all` the graphql gate always runs, whatever the gate
    /// size. A window with only REST rows at their minimums has no GraphQL record, so the
    /// graphql gate is NOT met and the last line is RED. The neighbour: the same window read
    /// with `--routes rest` (must and should, no graphql gate) is GREEN.
    #[test]
    fn routes_all_always_runs_the_graphql_gate() {
        let dir = tempfile::tempdir().unwrap();
        let rest: Vec<(String, Vec<(&str, u64)>)> = MUST
            .iter()
            .chain(SHOULD)
            .map(|(r, min)| (format!("{r}|compat|cwd"), vec![("match", *min)]))
            .collect();
        let pairs: Vec<(&str, &[(&str, u64)])> = rest
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        write_day(dir.path(), &pairs, &[], &[]);
        for gate in ["full", "small"] {
            let (text, green) = run_text(dir.path(), "2026-11-15", "all", gate).unwrap();
            assert!(!green, "{text}");
            assert!(
                text.contains(&format!("graphql gate {gate}: NOT met\n")),
                "{text}"
            );
            assert!(text.contains("graphql total: 0 compared"), "{text}");
            assert_eq!(
                text.lines().last(),
                Some(
                    format!(
                        "verdict (gate {gate}, routes all): RED (unexplained diffs 0; routes met; \
                         graphql gate NOT met; known gaps within limits)"
                    )
                    .as_str()
                ),
                "{text}"
            );
            assert!(!text.contains("GREEN"), "{text}");
        }
        let (text, green) = run_text(dir.path(), "2026-11-15", "rest", "full").unwrap();
        assert!(green, "{text}");
        assert!(!text.contains("graphql gate"), "{text}");
        assert_eq!(
            text.lines().last(),
            Some(
                "verdict (gate full, routes rest): GREEN (unexplained diffs 0; routes met; \
                 known gaps within limits)"
            ),
            "{text}"
        );
    }

    /// The baseline merge is pure and sorts by date inside: days given in
    /// reverse order still let the latest day's value win, and keep an entry only an earlier
    /// day has.
    #[test]
    fn baselines_merge_in_date_order_whatever_the_input_order() {
        let day = |date: &str, b: &[(&str, f64)]| {
            (
                date.to_string(),
                b.iter()
                    .map(|(k, v)| (k.to_string(), *v))
                    .collect::<BTreeMap<String, f64>>(),
            )
        };
        let days = vec![
            day("2026-11-17", &[("known-gap-p", 3.0)]),
            day("2026-11-16", &[("known-gap-p", 2.0)]),
            day("2026-11-15", &[("known-gap-p", 1.0), ("known-gap-q", 5.0)]),
        ];
        let want: BTreeMap<String, f64> = [
            ("known-gap-p".to_string(), 3.0),
            ("known-gap-q".to_string(), 5.0),
        ]
        .into_iter()
        .collect();
        assert_eq!(merge_baselines(days.clone()), want);
        let mut forward = days;
        forward.reverse();
        assert_eq!(merge_baselines(forward), want);
    }

    /// The shipped P baseline counts only the records P matches; with
    /// That is 2 over 4.05 h = 0.49/h (#322's key is not listed), limit 0.74/h:
    /// 2 records in 2 h are over (limit 1.5), 1 is within.
    #[test]
    fn the_shipped_p_baseline_counts_only_matched_records() {
        let al = crate::allowlist::Allowlist::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml"),
        )
        .unwrap();
        let p = "known-gap-p-heavy-account-deadline";
        let b = al.baseline(p).unwrap();
        assert_eq!(b, 0.49);
        let gate = |n: u64| {
            let dir = tempfile::tempdir().unwrap();
            write_days(dir.path(), &[("2026-11-15", 12, "match", 0, b)]);
            let mut kg = load_known_gaps(dir.path(), 0).unwrap();
            kg.baselines = [(p.to_string(), b)].into_iter().collect();
            kg.baselines_per_day.clear();
            kg.per_day = [(
                "2026-11-15".to_string(),
                [(p.to_string(), n)].into_iter().collect(),
            )]
            .into_iter()
            .collect();
            render_known_gaps(&kg)
        };
        let (text, ok) = gate(2);
        assert!(!ok && text.contains("limit 1.5"), "{text}");
        let (text, ok) = gate(1);
        assert!(ok, "{text}");
    }

    /// Known-gap records do not reach a route minimum; the same count
    /// of matches does.
    #[test]
    fn known_gap_records_do_not_reach_a_minimum() {
        let pairs = |last: &'static [(&'static str, u64)]| -> Vec<Row> {
            let mut p: Vec<(String, Vec<(&str, u64)>)> = MUST_SMALL
                .iter()
                .map(|(r, min)| (format!("{r}|compat|cwd"), vec![("match", *min)]))
                .collect();
            p[0].1 = last.to_vec();
            let refs: Vec<(&str, &[(&str, u64)])> =
                p.iter().map(|(k, v)| (k.as_str(), v.as_slice())).collect();
            rows(&window(&refs))
        };
        let (g, why) = gate(&pairs(&[("match", 99), ("known-gap", 1)]), MUST_SMALL);
        assert!(!g);
        assert_eq!(why, vec!["account: 99 compared, needs 100".to_string()]);
        let (g, why) = gate(&pairs(&[("match", 100), ("known-gap", 1)]), MUST_SMALL);
        assert!(g, "{why:?}");
    }

    /// `--routes graphql` prints no GREEN line from an empty
    /// required list; its verdict counts the oracle pairs as well as the node pairs.
    #[test]
    fn routes_graphql_verdict_counts_the_oracle_pairs() {
        let dir = tempfile::tempdir().unwrap();
        let node: &[(&str, u64)] = &[("match", 60)];
        let oracle_diff: &[(&str, u64)] = &[("match", 250), ("diff", 3)];
        write_day(
            dir.path(),
            &[
                ("graphql:NodeTx|compat|node", node),
                ("graphql:NodeBlock|compat|node", node),
                ("graphql:NodeBalance|compat|node", node),
                ("graphql:QBlock|compat|oracle", oracle_diff),
            ],
            &[],
            &[],
        );
        let (text, green) = run_text(dir.path(), "2026-11-15", "graphql", "small").unwrap();
        assert!(!green, "{text}");
        assert!(!text.contains("GREEN ("), "{text}");
        assert!(
            text.contains("routes graphql: node pairs and oracle pairs): RED"),
            "{text}"
        );
        assert!(
            text.contains("graphql:QBlock: 3 unexplained diffs"),
            "{text}"
        );
        // The oracle pair clean: GREEN.
        let clean: &[(&str, u64)] = &[("match", 250)];
        write_day(
            dir.path(),
            &[
                ("graphql:NodeTx|compat|node", node),
                ("graphql:NodeBlock|compat|node", node),
                ("graphql:NodeBalance|compat|node", node),
                ("graphql:QBlock|compat|oracle", clean),
            ],
            &[],
            &[],
        );
        let (text, green) = run_text(dir.path(), "2026-11-15", "graphql", "small").unwrap();
        assert!(green, "{text}");
        assert!(text.contains("oracle pairs): GREEN"), "{text}");
    }

    /// Known-gap records count neither as explained nor as unexplained, and
    /// not as compared either; the summary lists them per entry and day
    /// and gates each against its live-run baseline per hour x 1.5 over the window (one bucket:
    /// 1/6 h). Over it, or without a baseline: RED.
    #[test]
    fn known_gaps_are_reported_apart_and_gated_by_their_baseline() {
        let dir = tempfile::tempdir().unwrap();
        let must: Vec<(String, Vec<(&str, u64)>)> = MUST_SMALL
            .iter()
            .map(|(r, min)| (format!("{r}|compat|cwd"), vec![("match", *min)]))
            .collect();
        let mut pairs: Vec<(&str, &[(&str, u64)])> = must
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        let kg_pair: &[(&str, u64)] = &[("match", 10), ("known-gap", 1)];
        pairs.push(("graphql:QFungibleAccount|compat|oracle", kg_pair));
        // Baseline 6/h x 1.5 x 1/6 h = 1.5: one record is within.
        write_day(
            dir.path(),
            &pairs,
            &[("known-gap-q", 1)],
            &[("known-gap-q", 6.0)],
        );
        let (text, green) = run_text(dir.path(), "2026-11-15", "must", "small").unwrap();
        assert!(green, "{text}");
        assert!(text.contains("known-gap-q: 1 (limit 1.5"), "{text}");
        assert!(text.contains("2026-11-15: 1"), "{text}");
        let r = rows(&load(dir.path(), 0).unwrap());
        let q = r
            .iter()
            .find(|x| x.route == "graphql:QFungibleAccount")
            .unwrap();
        assert_eq!(
            (q.compared, q.unexplained, q.allowlisted, q.known_gap),
            (10, 0, 0, 1)
        );
        // Two records: over.
        write_day(
            dir.path(),
            &pairs,
            &[("known-gap-q", 2)],
            &[("known-gap-q", 6.0)],
        );
        let (text, green) = run_text(dir.path(), "2026-11-15", "must", "small").unwrap();
        assert!(!green && text.contains("OVER"), "{text}");
        // No baseline: over.
        write_day(dir.path(), &pairs, &[("known-gap-q", 1)], &[]);
        let (text, green) = run_text(dir.path(), "2026-11-15", "must", "small").unwrap();
        assert!(!green && text.contains("no baseline"), "{text}");
    }
}
