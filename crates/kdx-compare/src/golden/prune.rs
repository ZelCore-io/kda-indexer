//! `kda-compare golden prune`: drops the planned items that are not on the stock allowlist, and
//! the items whose stock side already timed out (or answered 502/504) on an earlier run, from
//! the plan and the retry list of an existing output directory, so a capture started with an
//! older build can be resumed safely. Every retry line that records such a stock timeout goes
//! too. Records already captured (`families/`, `immature.jsonl`) are never touched,
//! and neither are the plan lines of the items they belong to. The dropped plan lines go to
//! `pruned.jsonl` with the reason. Nothing is sent anywhere.
//!
//! Do not run it while a capture runs in the same directory.

use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use anyhow::Context;
use serde_json::{json, Value};

use super::capture::{
    file_summary, ids_in, now_ms, open_private, stock_gave_up, stock_timeout_ids, write_private,
    FORMAT,
};
use super::select::{self, Bound, Item};

#[derive(Debug, Clone)]
pub struct PruneOpts {
    pub out: PathBuf,
    pub max_window: u64,
    pub edge_window: u64,
    /// Report what would be dropped, write nothing.
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PruneReport {
    pub plan_before: usize,
    pub plan_after: usize,
    /// Dropped plan items by reason.
    pub dropped: BTreeMap<String, u64>,
    /// Planned items already captured (kept even when the rules would exclude them).
    pub captured_kept: usize,
    pub retry_before: usize,
    pub retry_after: usize,
}

impl PruneReport {
    pub fn dropped_total(&self) -> u64 {
        self.dropped.values().sum()
    }
}

/// Prunes the plan and retry list in `o.out`.
pub fn prune(o: &PruneOpts) -> anyhow::Result<PruneReport> {
    Bound::check_windows(o.max_window, o.edge_window)?;
    let manifest_path = o.out.join("manifest.json");
    let plan_path = o.out.join("plan.jsonl");
    let retry_path = o.out.join("retry.jsonl");
    let text = std::fs::read_to_string(&manifest_path)
        .with_context(|| format!("{}: no manifest", manifest_path.display()))?;
    let mut manifest: Value = serde_json::from_str(&text)?;
    anyhow::ensure!(
        manifest["format"] == FORMAT,
        "{}: not a {FORMAT} manifest",
        manifest_path.display()
    );
    let bound = Bound {
        height: manifest["bound_height"]
            .as_u64()
            .context("manifest: bound_height")?,
        confirmations: manifest["confirmations"]
            .as_u64()
            .context("manifest: confirmations")?,
        window: o.max_window,
        edge_window: o.edge_window,
    };

    // Items with a record already: kept as they are.
    let mut done = HashSet::new();
    let fam_dir = o.out.join("families");
    if fam_dir.is_dir() {
        for e in std::fs::read_dir(&fam_dir)? {
            ids_in(&e?.path(), &mut done)?;
        }
    }
    ids_in(&o.out.join("immature.jsonl"), &mut done)?;
    // Items stock already timed out on: never asked again.
    let timed_out = stock_timeout_ids(&retry_path)?;

    let mut rep = PruneReport::default();
    let mut kept_lines: Vec<String> = Vec::new();
    let mut pruned_lines: Vec<String> = Vec::new();
    let mut dropped_ids: HashSet<String> = HashSet::new();
    let f = std::fs::File::open(&plan_path)
        .with_context(|| format!("{}: no plan", plan_path.display()))?;
    for (i, line) in BufReader::new(f).lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let it: Item =
            serde_json::from_str(&line).with_context(|| format!("plan.jsonl:{}", i + 1))?;
        rep.plan_before += 1;
        if done.contains(&it.id) {
            rep.captured_kept += 1;
            kept_lines.push(line);
            continue;
        }
        let why = select::unsafe_for_stock(&it, bound).or_else(|| {
            timed_out
                .contains(&it.id)
                .then(|| format!("{}: stock timed out on an earlier run", it.family))
        });
        match why {
            None => kept_lines.push(line),
            Some(why) => {
                *rep.dropped.entry(why.clone()).or_default() += 1;
                dropped_ids.insert(it.id.clone());
                pruned_lines.push(json!({"id": it.id, "reason": why, "item": it}).to_string());
            }
        }
    }
    rep.plan_after = kept_lines.len();

    // Retry lines of dropped items go, and so does every line that records a stock timeout; the
    // others stay as they are (their attempt counts too).
    let mut kept_retry: Vec<String> = Vec::new();
    if let Ok(f) = std::fs::File::open(&retry_path) {
        for line in BufReader::new(f).lines() {
            let line = line?;
            let Ok(v) = serde_json::from_str::<Value>(&line) else {
                continue; // a cut line
            };
            rep.retry_before += 1;
            if v["id"].as_str().is_some_and(|id| dropped_ids.contains(id))
                || v.get("stock").is_some_and(stock_gave_up)
            {
                continue;
            }
            kept_retry.push(line);
        }
    }
    rep.retry_after = kept_retry.len();

    if o.dry_run || (rep.dropped_total() == 0 && rep.retry_after == rep.retry_before) {
        return Ok(rep);
    }
    let join = |v: &[String]| {
        let mut t = v.join("\n");
        if !t.is_empty() {
            t.push('\n');
        }
        t
    };
    // Dropped plan lines first (append: a second prune adds to the first), then the new files.
    {
        use std::io::Write;
        let mut pf = open_private(&o.out.join("pruned.jsonl"), true)?;
        pf.write_all(join(&pruned_lines).as_bytes())?;
        pf.sync_all()?;
    }
    write_private(&plan_path, &join(&kept_lines))?;
    if retry_path.exists() {
        write_private(&retry_path, &join(&kept_retry))?;
    }
    let mut prunes = manifest["prunes"].as_array().cloned().unwrap_or_default();
    prunes.push(json!({
        "ms": now_ms(),
        "max_window": o.max_window,
        "edge_window": o.edge_window,
        "plan_before": rep.plan_before,
        "plan_after": rep.plan_after,
        "dropped": rep.dropped,
        "retry_before": rep.retry_before,
        "retry_after": rep.retry_after,
    }));
    manifest["prunes"] = Value::Array(prunes);
    // The plan changed under the last run's totals: the next capture run settles the status.
    manifest["status"] = json!("partial");
    if let Some(files) = manifest["files"].as_object_mut() {
        for name in ["plan.jsonl", "retry.jsonl", "pruned.jsonl"] {
            let p = o.out.join(name);
            if p.exists() {
                files.insert(name.into(), file_summary(&p)?);
            }
        }
    }
    write_private(&manifest_path, &serde_json::to_string_pretty(&manifest)?)?;
    Ok(rep)
}

#[cfg(test)]
mod tests;
