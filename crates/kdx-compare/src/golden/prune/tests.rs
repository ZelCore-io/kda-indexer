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
        max_window: 1000,
        edge_window: 100,
        dry_run: false,
    }
}

/// A directory shaped like an old run: a plan of seven items, one of them captured, retry lines
/// for two, and a manifest.
fn old_run() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    let out = d.path();
    std::fs::create_dir(out.join("families")).unwrap();
    let items = [
        // Safe: pinned by key.
        item(
            "keep-key",
            "log",
            Req::rest("/txs/tx?requestkey=lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I"),
        ),
        // Safe: both bounds, narrow.
        item(
            "keep-window",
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
        // Unsafe by the new rules but already captured: stays.
        item(
            "captured-open",
            "log",
            Req::rest("/txs/account/b?maxheight=4000"),
        ),
        // An edge within the edge window.
        item(
            "keep-edge",
            "edge",
            Req::rest("/txs/events?modulename=x&minheight=4000&maxheight=4000"),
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
            json!({"id": "keep-key", "attempt": 1}),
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
fn prune_drops_unbounded_items_and_keeps_captured_and_safe_ones() {
    let d = old_run();
    let out = d.path();
    let rep = prune(&opts(out)).unwrap();
    assert_eq!(rep.plan_before, 7);
    assert_eq!(rep.plan_after, 4);
    assert_eq!(rep.dropped_total(), 3);
    assert_eq!(rep.captured_kept, 1);
    assert!(rep
        .dropped
        .keys()
        .all(|k| k.contains("unbounded-for-stock")));
    assert_eq!(
        ids(&out.join("plan.jsonl")),
        ["keep-key", "keep-window", "captured-open", "keep-edge"]
    );
    // The captured record is untouched.
    assert_eq!(ids(&out.join("families/f.jsonl")), ["captured-open"]);
    // Retry: the dropped item's lines are gone, the kept one's stays.
    assert_eq!(ids(&out.join("retry.jsonl")), ["keep-key"]);
    assert_eq!((rep.retry_before, rep.retry_after), (3, 1));
    // The dropped plan lines are kept with their reason.
    let pruned = read_lines(&out.join("pruned.jsonl"));
    assert_eq!(pruned.len(), 3);
    assert!(pruned.iter().all(|p| p["reason"]
        .as_str()
        .unwrap()
        .contains("unbounded-for-stock")));
    // The manifest says what happened and is no longer `complete`.
    let m: Value =
        serde_json::from_str(&std::fs::read_to_string(out.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(m["status"], "partial");
    assert_eq!(m["prunes"][0]["plan_before"], 7);
    assert_eq!(m["prunes"][0]["plan_after"], 4);
    assert_eq!(m["files"]["plan.jsonl"]["lines"], 4);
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
    assert_eq!(dry.dropped_total(), 3);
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
    // A kept edge of 100 blocks passes the default edge window and not a narrower one.
    let mut lines = read_lines(&out.join("plan.jsonl"));
    lines.push(
        serde_json::to_value(item(
            "edge-100",
            "edge",
            Req::rest("/txs/events?modulename=x&minheight=3900&maxheight=4000"),
        ))
        .unwrap(),
    );
    write_lines(&out.join("plan.jsonl"), &lines);
    let wide = prune(&PruneOpts {
        dry_run: true,
        ..opts(out)
    })
    .unwrap();
    let narrow = prune(&PruneOpts {
        edge_window: 50,
        dry_run: true,
        ..opts(out)
    })
    .unwrap();
    assert_eq!(narrow.dropped_total(), wide.dropped_total() + 1);
}

#[test]
fn prune_refuses_a_directory_that_is_not_a_capture() {
    let d = tempfile::tempdir().unwrap();
    assert!(prune(&opts(d.path())).is_err());
    std::fs::write(d.path().join("manifest.json"), "{\"format\":\"other\"}").unwrap();
    assert!(prune(&opts(d.path())).is_err());
}
