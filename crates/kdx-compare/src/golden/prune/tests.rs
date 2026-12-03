use serde_json::{json, Value};

use super::*;
use crate::golden::select::{Item, Req};

const TIP_BOUND: u64 = 4000;

fn item(id: &str, source: &str, req: Req) -> Item {
    Item {
        id: id.into(),
        family: "f".into(),
        shape: "s".into(),
        source: source.into(),
        count: 1,
        last_seen_ms: None,
        request: req,
        original: None,
        pins: Vec::new(),
        caveats: Vec::new(),
    }
}

fn write_lines(p: &std::path::Path, lines: &[Value]) {
    let mut t = String::new();
    for l in lines {
        t += &l.to_string();
        t.push('\n');
    }
    std::fs::write(p, t).unwrap();
}

fn read_lines(p: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(p)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn opts(out: &std::path::Path) -> PruneOpts {
    PruneOpts {
        out: out.to_path_buf(),
        max_window: 20,
        edge_window: 1,
        dry_run: false,
    }
}

const RK: &str = "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I";

/// A directory shaped like an old run: a plan of eight items, one of them captured, retry lines
/// (one recording a stock timeout, one a 504), and a manifest.
fn old_run() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    let out = d.path();
    std::fs::create_dir(out.join("families")).unwrap();
    let items = [
        // On the allowlist: one request key.
        item("keep-key", "log", Req::rest(&format!("/txs/tx?requestkey={RK}"))),
        // Planned by the older build as safe (both bounds, narrow); not on the allowlist.
        item(
            "drop-window",
            "log",
            Req::rest("/txs/account/a?minheight=3500&maxheight=3600"),
        ),
        // The old rewrite: an upper bound only.
        item(
            "drop-open",
            "log",
            Req::rest("/txs/account/a?limit=10&token=coin&maxheight=4000"),
        ),
        // A cursor with one bound.
        item(
            "drop-cursor",
            "log",
            Req::rest("/txs/events?search=x&limit=100&next=abc&maxheight=3900"),
        ),
        // The scan shape from the incident (GraphQL, unknown module, bare upper bound).
        item(
            "drop-gql",
            "edge",
            Req::gql(
                "{ events(maxHeight: 4000, moduleName: \"no.such.mod0\", first: 1) { edges { node { id } } } }",
                json!({}),
            ),
        ),
        // On the allowlist, but stock already timed out on it: never asked again.
        item("drop-timeout", "log", Req::rest(&format!("/txs/txs?requestkey={RK}"))),
        // Not on the allowlist but already captured: stays.
        item(
            "captured-open",
            "log",
            Req::rest("/txs/account/b?maxheight=4000"),
        ),
        // An edge within the edge window (one height).
        item(
            "keep-edge",
            "edge",
            Req::gql(
                "{ blocksFromHeight(startHeight: 4000, endHeight: 4000, chainIds: [\"0\"]) { edges { node { hash } } } }",
                json!({}),
            ),
        ),
    ];
    let lines: Vec<Value> = items
        .iter()
        .map(|i| serde_json::to_value(i).unwrap())
        .collect();
    write_lines(&out.join("plan.jsonl"), &lines);
    write_lines(
        &out.join("families/f.jsonl"),
        &[json!({"id": "captured-open", "family": "f"})],
    );
    write_lines(
        &out.join("retry.jsonl"),
        &[
            json!({"id": "drop-open", "attempt": 1}),
            json!({"id": "drop-open", "attempt": 2}),
            json!({"id": "keep-key", "attempt": 1, "stock": {"status": 500}}),
            json!({"id": "drop-timeout", "attempt": 1, "stock": {"error": "timed out", "timeout": true}}),
            json!({"id": "captured-open", "attempt": 1, "stock": {"status": 504}}),
        ],
    );
    write_lines(&out.join("manifest.json").with_extension("tmp"), &[]);
    std::fs::remove_file(out.join("manifest.json.tmp")).ok();
    std::fs::write(
        out.join("manifest.json"),
        json!({"format": FORMAT, "bound_height": TIP_BOUND, "confirmations": 1000,
               "status": "complete", "files": {}})
        .to_string(),
    )
    .unwrap();
    d
}

fn ids(p: &std::path::Path) -> Vec<String> {
    read_lines(p)
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn prune_drops_items_off_the_allowlist_or_timed_out_and_keeps_captured_ones() {
    let d = old_run();
    let out = d.path();
    let rep = prune(&opts(out)).unwrap();
    assert_eq!(rep.plan_before, 8);
    assert_eq!(rep.plan_after, 3);
    assert_eq!(rep.dropped_total(), 5);
    assert_eq!(rep.captured_kept, 1);
    assert_eq!(rep.dropped["f: stock timed out on an earlier run"], 1);
    assert_eq!(
        rep.dropped
            .keys()
            .filter(|k| k.contains(select::NOT_ALLOWED))
            .map(|k| rep.dropped[k])
            .sum::<u64>(),
        4
    );
    assert_eq!(
        ids(&out.join("plan.jsonl")),
        ["keep-key", "captured-open", "keep-edge"]
    );
    // The captured record is untouched.
    assert_eq!(ids(&out.join("families/f.jsonl")), ["captured-open"]);
    // Retry: the dropped items' lines and every stock timeout (504 too) are gone.
    assert_eq!(ids(&out.join("retry.jsonl")), ["keep-key"]);
    assert_eq!((rep.retry_before, rep.retry_after), (5, 1));
    // The dropped plan lines are kept with their reason.
    let pruned = read_lines(&out.join("pruned.jsonl"));
    assert_eq!(pruned.len(), 5);
    assert!(pruned.iter().all(|p| p["reason"].as_str().is_some()));
    // The manifest says what happened and is no longer `complete`.
    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(m["status"], "partial");
    assert_eq!(m["prunes"][0]["plan_before"], 8);
    assert_eq!(m["prunes"][0]["plan_after"], 3);
    assert_eq!(m["files"]["plan.jsonl"]["lines"], 3);
}

#[test]
fn prune_drops_a_stock_timeout_retry_line_even_when_nothing_else_changes() {
    let d = old_run();
    let out = d.path();
    prune(&opts(out)).unwrap();
    // A new timeout line for a captured item: only the retry list changes.
    let mut lines = read_lines(&out.join("retry.jsonl"));
    lines.push(json!({"id": "captured-open", "attempt": 2, "stock": {"timeout": true}}));
    write_lines(&out.join("retry.jsonl"), &lines);
    let rep = prune(&opts(out)).unwrap();
    assert_eq!(rep.dropped_total(), 0);
    assert_eq!((rep.retry_before, rep.retry_after), (2, 1));
    assert_eq!(ids(&out.join("retry.jsonl")), ["keep-key"]);
}

#[test]
fn prune_is_idempotent_and_dry_run_writes_nothing() {
    let d = old_run();
    let out = d.path();
    let before = std::fs::read(out.join("plan.jsonl")).unwrap();
    let dry = prune(&PruneOpts {
        dry_run: true,
        ..opts(out)
    })
    .unwrap();
    assert_eq!(dry.dropped_total(), 5);
    assert_eq!(std::fs::read(out.join("plan.jsonl")).unwrap(), before);
    assert!(!out.join("pruned.jsonl").exists());
    prune(&opts(out)).unwrap();
    let after = std::fs::read(out.join("plan.jsonl")).unwrap();
    let again = prune(&opts(out)).unwrap();
    assert_eq!(again.dropped_total(), 0);
    assert_eq!(std::fs::read(out.join("plan.jsonl")).unwrap(), after);
}

#[test]
fn prune_judges_edges_by_the_edge_window() {
    let d = old_run();
    let out = d.path();
    // An edge of two heights passes an edge window of 2 and not the default of 1.
    let mut lines = read_lines(&out.join("plan.jsonl"));
    lines.push(
        serde_json::to_value(item(
            "edge-2",
            "edge",
            Req::gql(
                "{ blocksFromHeight(startHeight: 3999, endHeight: 4000, chainIds: [\"0\"]) { edges { node { hash } } } }",
                json!({}),
            ),
        ))
        .unwrap(),
    );
    write_lines(&out.join("plan.jsonl"), &lines);
    let narrow = prune(&PruneOpts {
        dry_run: true,
        ..opts(out)
    })
    .unwrap();
    let wide = prune(&PruneOpts {
        edge_window: 2,
        dry_run: true,
        ..opts(out)
    })
    .unwrap();
    assert_eq!(narrow.dropped_total(), wide.dropped_total() + 1);
    // A window above the cap is refused.
    assert!(prune(&PruneOpts {
        max_window: 1000,
        ..opts(out)
    })
    .is_err());
}

#[test]
fn prune_refuses_a_directory_that_is_not_a_capture() {
    let d = tempfile::tempdir().unwrap();
    assert!(prune(&opts(d.path())).is_err());
    std::fs::write(d.path().join("manifest.json"), "{\"format\":\"other\"}").unwrap();
    assert!(prune(&opts(d.path())).is_err());
}
