//! Accepted differences (`compare/allowlist.toml`, spec section 7.3).

use std::path::Path;

use anyhow::Context;
use serde::Deserialize;

use crate::normalize::RouteKind;
use crate::report::{DiffEntry, DiffKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Condition {
    /// Only in A (`DiffKind::Extra`).
    AExtra,
    /// Only in B (`DiffKind::Missing`).
    BExtra,
    /// Value or type changed.
    Changed,
    Any,
}

impl Condition {
    fn matches(self, k: DiffKind) -> bool {
        match self {
            Condition::AExtra => k == DiffKind::Extra,
            Condition::BExtra => k == DiffKind::Missing,
            Condition::Changed => matches!(k, DiffKind::Changed | DiffKind::Type),
            Condition::Any => true,
        }
    }
}

/// An entry's standing. Both match the same way; the FV preconditions
/// need every entry ACCEPTED, and a review flips a PROPOSED entry once a sampled run
/// shows its hits are explained by its rule and nothing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Status {
    Proposed,
    Accepted,
    /// A gap accepted after review for the production cutover. Matched like the others, but a
    /// hit is **never** explained: `classify_request` leaves it unexplained, and
    /// `classify_known` returns it apart, as a `known-gap` record that the summary counts per
    /// entry and day and gates against `baseline_per_hour` × 1.5.
    #[serde(rename = "KNOWN-GAP")]
    KnownGap,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub id: String,
    /// `RouteKind::as_str()` name, or `"*"`.
    pub route: String,
    /// `*` matches inside one path segment, `**` across segments.
    pub json_path_glob: String,
    pub condition: Condition,
    /// Optional: the request (path and query) must contain this text.
    #[serde(default)]
    pub request_contains: Option<String>,
    /// Optional: kda-indexer's answer (A, any page) must carry this response header
    /// (name, any case), e.g. `x-search-truncated` for a cut search.
    #[serde(default)]
    pub a_header: Option<String>,
    /// Optional: the request must contain one of these texts. A GraphQL
    /// request reads `graphql:<operation> <variables as JSON>`.
    #[serde(default)]
    pub request_any: Vec<String>,
    /// Optional: the diff entry's A value, as JSON text, must contain this text.
    #[serde(default)]
    pub a_value_contains: Option<String>,
    /// KNOWN-GAP only, and required there: the live-run per-hour baseline of its records. The gate
    /// allows at most 1.5 × this per hour of the window.
    #[serde(default)]
    pub baseline_per_hour: Option<f64>,
    /// Optional, default false: the entry does not apply where B is the node's Merkle-bound
    /// payload output (ours on `/txs/tx` and `/txs/txs` against the node), because its reason
    /// is the node's re-rendering and that side is the stored output itself.
    #[serde(default)]
    pub not_on_bound_node: bool,
    /// Required: PROPOSED, ACCEPTED or KNOWN-GAP.
    pub status: Status,
    pub reason: String,
    /// Required: the ruling (or, for an owner-accepted entry, the owner note) that admits it.
    pub ruling: String,
    pub owner_note: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default, rename = "entry")]
    entries: Vec<Entry>,
}

#[derive(Debug, Clone, Default)]
pub struct Allowlist {
    pub entries: Vec<Entry>,
}

impl Allowlist {
    pub fn load(path: &Path) -> anyhow::Result<Allowlist> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let f: File =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let mut ids = std::collections::HashSet::new();
        for e in &f.entries {
            anyhow::ensure!(ids.insert(e.id.clone()), "duplicate allowlist id {}", e.id);
            anyhow::ensure!(
                !e.reason.trim().is_empty() && !e.ruling.trim().is_empty(),
                "allowlist entry {} needs a reason and a ruling",
                e.id
            );
            anyhow::ensure!(
                (e.status == Status::KnownGap) == e.baseline_per_hour.is_some()
                    && e.baseline_per_hour
                        .is_none_or(|b| b.is_finite() && b >= 0.0),
                "allowlist entry {}: a KNOWN-GAP entry needs baseline_per_hour (>= 0), and only \
                 a KNOWN-GAP entry takes one",
                e.id
            );
        }
        Ok(Allowlist { entries: f.entries })
    }

    /// Splits `diffs` into unexplained entries and the ids of the entries that matched.
    pub fn classify(
        &self,
        route: &RouteKind,
        diffs: &[DiffEntry],
    ) -> (Vec<DiffEntry>, Vec<String>) {
        self.classify_request(route, "", &[], diffs)
    }

    /// `a_headers`: the response headers of A's pages. A KNOWN-GAP hit is never explained:
    /// it stays in the unexplained list here (use [`Allowlist::classify_known`] to see it).
    pub fn classify_request(
        &self,
        route: &RouteKind,
        request: &str,
        a_headers: &[(String, String)],
        diffs: &[DiffEntry],
    ) -> (Vec<DiffEntry>, Vec<String>) {
        let mut unexplained = Vec::new();
        let mut ids: Vec<String> = Vec::new();
        for d in diffs {
            match self.hit(route, request, a_headers, d, false) {
                Some(e) if e.status != Status::KnownGap => push_id(&mut ids, &e.id),
                _ => unexplained.push(d.clone()),
            }
        }
        (unexplained, ids)
    }

    /// [`Allowlist::classify_request`] with the KNOWN-GAP hits apart: they are neither
    /// explained nor unexplained, and their record is a `known-gap` one.
    pub fn classify_known(
        &self,
        route: &RouteKind,
        request: &str,
        a_headers: &[(String, String)],
        diffs: &[DiffEntry],
    ) -> Classified {
        self.classify_known_on(route, request, a_headers, diffs, false)
    }

    /// [`Allowlist::classify_known`]; with `bound_node` (B is the node's Merkle-bound payload
    /// output, A is ours) the entries marked `not_on_bound_node` are skipped.
    pub fn classify_known_on(
        &self,
        route: &RouteKind,
        request: &str,
        a_headers: &[(String, String)],
        diffs: &[DiffEntry],
        bound_node: bool,
    ) -> Classified {
        let mut c = Classified::default();
        for d in diffs {
            match self.hit(route, request, a_headers, d, bound_node) {
                Some(e) if e.status == Status::KnownGap => {
                    push_id(&mut c.known_ids, &e.id);
                    c.known.push(d.clone());
                }
                Some(e) => push_id(&mut c.ids, &e.id),
                None => c.unexplained.push(d.clone()),
            }
        }
        c
    }

    /// The live-run per-hour baseline of a KNOWN-GAP entry.
    pub fn baseline(&self, id: &str) -> Option<f64> {
        self.entries
            .iter()
            .find(|e| e.id == id)
            .and_then(|e| e.baseline_per_hour)
    }

    /// The entry that matches `d`: an explaining entry first, else a KNOWN-GAP one.
    fn hit(
        &self,
        route: &RouteKind,
        request: &str,
        a_headers: &[(String, String)],
        d: &DiffEntry,
        bound_node: bool,
    ) -> Option<&Entry> {
        // A streamed `/v1/txs` hash or row difference is a diff whatever the allowlist
        // says: a request-scoped `/**` entry must not explain it.
        let never = [crate::streamed::HASH_PATH, crate::streamed::ROW_PATH]
            .iter()
            .any(|p| d.path.starts_with(p));
        if never {
            return None;
        }
        let fits = |e: &&Entry| {
            !(bound_node && e.not_on_bound_node)
                && (e.route == "*" || e.route == route.as_str())
                && e.condition.matches(d.kind)
                && e.request_contains
                    .as_deref()
                    .is_none_or(|s| request.contains(s))
                && (e.request_any.is_empty() || e.request_any.iter().any(|s| request.contains(s)))
                && e.a_value_contains
                    .as_deref()
                    .is_none_or(|t| d.a.as_ref().is_some_and(|v| v.to_string().contains(t)))
                && e.a_header
                    .as_deref()
                    .is_none_or(|h| a_headers.iter().any(|(k, _)| k.eq_ignore_ascii_case(h)))
                && glob(&e.json_path_glob, &d.path)
        };
        let known = |e: &&Entry| e.status == Status::KnownGap;
        self.entries
            .iter()
            .filter(|e| !known(e))
            .find(fits)
            .or_else(|| self.entries.iter().filter(known).find(fits))
    }
}

fn push_id(ids: &mut Vec<String>, id: &str) {
    if !ids.iter().any(|i| i == id) {
        ids.push(id.to_string());
    }
}

/// [`Allowlist::classify_known`]'s split of one record's diff entries.
#[derive(Debug, Clone, Default)]
pub struct Classified {
    pub unexplained: Vec<DiffEntry>,
    /// The explaining entries that matched.
    pub ids: Vec<String>,
    /// Entries a KNOWN-GAP entry matched: never explained.
    pub known: Vec<DiffEntry>,
    pub known_ids: Vec<String>,
}

impl Classified {
    /// The record's class and the entries it shows: `diff` (the unexplained, then the known
    /// gaps), `known-gap` (every entry) or `allowlisted` (every entry).
    pub fn class(&self, all: &[DiffEntry]) -> (&'static str, Vec<DiffEntry>) {
        if !self.unexplained.is_empty() {
            let mut d = self.unexplained.clone();
            d.extend(self.known.iter().cloned());
            ("diff", d)
        } else if !self.known.is_empty() {
            ("known-gap", all.to_vec())
        } else {
            ("allowlisted", all.to_vec())
        }
    }
}

/// Glob over a JSON pointer: `**` matches anything, `*` anything but `/`.
pub fn glob(pat: &str, s: &str) -> bool {
    fn m(p: &[u8], s: &[u8]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some(b'*') if p.get(1) == Some(&b'*') => (0..=s.len()).any(|i| m(&p[2..], &s[i..])),
            Some(b'*') => {
                let lim = s.iter().position(|&c| c == b'/').unwrap_or(s.len());
                (0..=lim).any(|i| m(&p[1..], &s[i..]))
            }
            Some(&c) => s.first() == Some(&c) && m(&p[1..], &s[1..]),
        }
    }
    m(pat.as_bytes(), s.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::Allowlist;
    use crate::diff::diff_route;
    use crate::normalize::RouteKind;

    fn shipped() -> Allowlist {
        let p =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
        Allowlist::load(&p).unwrap()
    }

    /// Every shipped entry carries `status` (PROPOSED or ACCEPTED),
    /// `reason` and `ruling`, read from the file itself so a missing key is seen even if the
    /// loader defaulted it.
    #[test]
    fn every_shipped_entry_carries_status_reason_and_ruling() {
        let p =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
        let raw: toml::Value = toml::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
        let entries = raw["entry"].as_array().expect("entries");
        assert!(entries.len() > 40, "{} entries", entries.len());
        let mut lacking = Vec::new();
        for e in entries {
            let id = e["id"].as_str().unwrap_or("?");
            for k in ["status", "reason", "ruling"] {
                let v = e.get(k).and_then(toml::Value::as_str).unwrap_or("");
                if v.trim().is_empty() {
                    lacking.push(format!("{id}: {k}"));
                }
            }
            let st = e.get("status").and_then(toml::Value::as_str).unwrap_or("");
            if !["PROPOSED", "ACCEPTED", "KNOWN-GAP"].contains(&st) && !st.is_empty() {
                lacking.push(format!("{id}: status {st}"));
            }
        }
        assert!(lacking.is_empty(), "entries lacking a field: {lacking:?}");
        // The loader agrees: the shipped file loads with a status on every entry.
        let al = shipped();
        assert_eq!(al.entries.len(), entries.len());
        // Only entries the owner accepted, or a review flipped on a run's evidence (a sampled
        // review, with its example records or its zero hits, or the count-walk diagnosis),
        // are ACCEPTED.
        for e in &al.entries {
            if e.status == super::Status::Accepted {
                assert!(
                    e.owner_note.contains("by the owner")
                        || (e.ruling.contains("after a sampled review")
                            && e.owner_note.starts_with("ACCEPTED after a sampled review")
                            && (e.owner_note.contains('#') || e.owner_note.contains("zero hits")))
                        // The count-walk fix, accepted after the count-walk diagnosis.
                        || (e.ruling.contains("after the count-walk diagnosis")
                            && e.owner_note.starts_with("ACCEPTED after the count-walk diagnosis")
                            && e.reason.contains("Evidence: the count-walk diagnosis")),
                    "{} is ACCEPTED without an owner acceptance or a flip ruling with evidence",
                    e.id
                );
            }
        }
    }

    /// An entry without `status` or `ruling`, with an empty one, or with a status other than
    /// (allowlist): the nine entries checked against the node on a sampled run are
    /// ACCEPTED and cite the sampled review and its node evidence; the `graphql-h7-window-referee`
    /// text names every unindexed one-sided row except E's and M's, not only D's and F's.
    #[test]
    fn e3_the_r86_flips_are_accepted_and_cite_the_ruling() {
        let al = shipped();
        for id in [
            "graphql-r75-exec-payload-data",
            "graphql-r75-payload-rollback",
            "graphql-r75-oracle-counts-heights",
            "graphql-r75-signer-address",
            "graphql-r75-nested-order-index",
            "kdatxs-missing-node",
            "kdatxs-events-node",
            "oracle-orphan",
        ] {
            let e = al.entries.iter().find(|e| e.id == id).expect(id);
            assert_eq!(e.status, super::Status::Accepted, "{id}");
            assert!(
                e.ruling.contains("after a sampled review")
                    && e.owner_note
                        .starts_with("ACCEPTED after a sampled review (node"),
                "{id}: {} / {}",
                e.ruling,
                e.owner_note
            );
            assert!(e.owner_note.contains('#'), "{id}: {}", e.owner_note);
        }
        // Flipped back to PROPOSED when their meaning changed (ours' rows proven field by
        // field on the node), each note saying so.
        for id in ["oracle-gap", "oracle-orphan-rows"] {
            let e = al.entries.iter().find(|e| e.id == id).expect(id);
            assert_eq!(e.status, super::Status::Proposed, "{id}");
            assert!(
                e.owner_note.starts_with("PROPOSED again") && e.ruling.contains("Back to PROPOSED"),
                "{id}: {} / {}",
                e.ruling,
                e.owner_note
            );
        }
        let w = al
            .entries
            .iter()
            .find(|e| e.id == "graphql-h7-window-referee")
            .unwrap();
        assert!(w.reason.contains("except E's and M's rows"), "{}", w.reason);
        assert!(w.reason.contains("not only D's"), "{}", w.reason);
    }

    /// PROPOSED or ACCEPTED does not load.
    #[test]
    fn an_entry_without_a_status_or_ruling_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let load = |extra: &str| {
            let p = dir.path().join("a.toml");
            std::fs::write(
                &p,
                format!(
                    "[[entry]]\nid = \"x\"\nroute = \"*\"\njson_path_glob = \"/x\"\n\
                     condition = \"any\"\nreason = \"r\"\nowner_note = \"n\"\n{extra}"
                ),
            )
            .unwrap();
            Allowlist::load(&p)
        };
        assert!(load("status = \"PROPOSED\"\nruling = \"R-1\"\n").is_ok());
        assert!(load("status = \"ACCEPTED\"\nruling = \"R-1\"\n").is_ok());
        assert!(load("ruling = \"R-1\"\n").is_err(), "no status");
        assert!(load("status = \"PROPOSED\"\n").is_err(), "no ruling");
        assert!(
            load("status = \"PROPOSED\"\nruling = \" \"\n").is_err(),
            "empty ruling"
        );
        assert!(
            load("status = \"MAYBE\"\nruling = \"R-1\"\n").is_err(),
            "unknown status"
        );
    }

    /// A `search=` diff is excused only when kda-indexer said it cut the answer.
    #[test]
    fn search_page_cut_needs_a_truncated_answer() {
        let al = shipped();
        let a = serde_json::json!([{"requestKey": "x", "height": 10}]);
        let b = serde_json::json!([{"requestKey": "y", "height": 10}]);
        let d = diff_route(&RouteKind::Search, &a, &b);
        assert!(!d.is_empty());
        let req = "/txs/search?search=coin.transfer&minheight=1&maxheight=99&limit=50";
        let (left, ids) = al.classify_request(&RouteKind::Search, req, &[], &d);
        assert_eq!(left.len(), d.len(), "a plain search diff is unexplained");
        assert!(ids.is_empty());
        // A cut answer is a prefix of stock's list (no hole inside its range): only the
        // harness's visible cut hit is explained, never a row diff inside the range.
        let cut = [("x-search-truncated".to_string(), "true".to_string())];
        let (left, ids) = al.classify_request(&RouteKind::Search, req, &cut, &d);
        assert_eq!(
            left.len(),
            d.len(),
            "a row diff of a cut answer stays a diff"
        );
        assert!(ids.is_empty());
        let hit = [crate::report::DiffEntry {
            path: "/~search-page-cut".into(),
            kind: crate::report::DiffKind::Changed,
            a: None,
            b: None,
        }];
        let (left, ids) = al.classify_request(&RouteKind::Search, req, &cut, &hit);
        assert!(left.is_empty());
        assert_eq!(ids, vec!["search-page-cut".to_string()]);
        // Without the header, the hit is not explained.
        let (left, _) = al.classify_request(&RouteKind::Search, req, &[], &hit);
        assert_eq!(left.len(), 1);
    }

    /// `event-search-window` explains only whole rows stock lists and kda-indexer lacks, and
    /// only when kda-indexer declared its scan cut (`X-Search-Truncated`). A changed field on
    /// a row both sides list, and a row only kda-indexer lists, are reported with or without
    /// the header. The entry once had `/**` and `any` and hid every `search=` events diff.
    #[test]
    fn event_search_window_explains_only_stock_rows_below_a_declared_cut() {
        let al = shipped();
        let req = "/txs/events?search=DISPATCH&limit=3";
        let none: [(String, String); 0] = [];
        let cut = [("X-Search-Truncated".to_string(), "true".to_string())];
        let row = |h: u64, p: &str| {
            serde_json::json!({
                "chain": 0, "height": h, "requestKey": format!("rk{h}"), "idx": 0,
                "name": "DISPATCH-ID", "params": [p], "moduleName": "m"
            })
        };
        let classify = |a: &serde_json::Value, b: &serde_json::Value, hdr: &[(String, String)]| {
            let d = diff_route(&RouteKind::Events, a, b);
            let (left, ids) = al.classify_request(&RouteKind::Events, req, hdr, &d);
            (d.len(), left.len(), ids)
        };
        let both = serde_json::json!([row(30, "a"), row(20, "b")]);
        // A changed param on a row both sides list.
        let changed = serde_json::json!([row(30, "a"), row(20, "X")]);
        for hdr in [&none[..], &cut[..]] {
            let (n, left, ids) = classify(&both, &changed, hdr);
            assert!(
                n > 0 && left == n && ids.is_empty(),
                "changed: {n} {left} {ids:?}"
            );
        }
        // A row only A lists (the stock side lacks it).
        let a_extra = serde_json::json!([row(30, "a"), row(20, "b"), row(10, "c")]);
        for hdr in [&none[..], &cut[..]] {
            let (n, left, ids) = classify(&a_extra, &both, hdr);
            assert!(
                n > 0 && left == n && ids.is_empty(),
                "A extra: {n} {left} {ids:?}"
            );
        }
        // Trailing rows only stock lists: explained only with the header.
        let stock_more = serde_json::json!([row(30, "a"), row(20, "b"), row(10, "c"), row(5, "d")]);
        let (n, left, ids) = classify(&both, &stock_more, &none);
        assert!(
            n > 0 && left == n && ids.is_empty(),
            "no header: {n} {left} {ids:?}"
        );
        let other = [("content-type".to_string(), "application/json".to_string())];
        let (n, left, _) = classify(&both, &stock_more, &other);
        assert_eq!(left, n, "an unrelated header does not count");
        let (n, left, ids) = classify(&both, &stock_more, &cut);
        assert!(n > 0 && left == 0, "cut: {n} {left}");
        assert_eq!(ids, vec!["event-search-window".to_string()]);
        // The cut covers the trailing rows only: a changed row beside them is still reported.
        let (n, left, _) = classify(&changed, &stock_more, &cut);
        assert!(left > 0 && left < n, "mixed: {n} {left}");
        // Not an events `search=` request: no explanation at all.
        let d = diff_route(&RouteKind::Events, &both, &stock_more);
        let (left, _) = al.classify_request(
            &RouteKind::Events,
            "/txs/events?name=DISPATCH-ID&limit=3",
            &cut,
            &d,
        );
        assert_eq!(left.len(), d.len());
    }

    /// `pactid-cap` matches only an answer carrying X-Search-Truncated (the
    /// 1,000-tx cap cut the walk); an uncapped pactid answer is compared in full.
    #[test]
    fn pactid_cap_needs_the_header() {
        let al = shipped();
        let a = serde_json::json!([{"requestKey": "x", "height": 10}]);
        let b = serde_json::json!([{"requestKey": "y", "height": 10}]);
        let d = diff_route(&RouteKind::Search, &a, &b);
        let req = "/txs/search?pactid=wfSVxyz";
        let (left, ids) = al.classify_request(&RouteKind::Search, req, &[], &d);
        assert_eq!(
            left.len(),
            d.len(),
            "an uncapped pactid diff is unexplained"
        );
        assert!(ids.is_empty());
        let other = [("content-type".to_string(), "application/json".to_string())];
        let (left, _) = al.classify_request(&RouteKind::Search, req, &other, &d);
        assert_eq!(left.len(), d.len());
        let cut = [("x-search-truncated".to_string(), "true".to_string())];
        let (left, ids) = al.classify_request(&RouteKind::Search, req, &cut, &d);
        assert!(left.is_empty());
        assert_eq!(ids, vec!["pactid-cap".to_string()]);
    }

    /// /coins within 1e-6 relative is a visible allowlist hit; beyond it, a diff.
    #[test]
    fn coins_tolerance_is_numeric() {
        let al = shipped();
        let a: serde_json::Value = serde_json::from_str("379699987.13176").unwrap();
        let near: serde_json::Value = serde_json::from_str("379699932.889").unwrap();
        let far: serde_json::Value = serde_json::from_str("379690000.0").unwrap();
        let d = diff_route(&RouteKind::Coins, &a, &near);
        let (left, ids) = al.classify_request(&RouteKind::Coins, "/coins", &[], &d);
        assert!(left.is_empty() && ids == vec!["coins-supply-tolerance".to_string()]);
        let d = diff_route(&RouteKind::Coins, &a, &far);
        let (left, ids) = al.classify_request(&RouteKind::Coins, "/coins", &[], &d);
        assert_eq!(left.len(), 1);
        assert!(ids.is_empty());
        assert!(diff_route(&RouteKind::Coins, &a, &a).is_empty());
    }
    /// The live-run chainweb-data hole and kda-txs gap entries are tied to their
    /// requests; a genesis search (a live-run defect) and other requests stay unexplained.
    #[test]
    fn run_6e3_entries_are_scoped() {
        let al = shipped();
        let a = serde_json::json!([{"requestKey": "x", "height": 10}]);
        let b = serde_json::json!([{"requestKey": "y", "height": 10}]);
        let class = |route: RouteKind, req: &str| {
            let d = diff_route(&route, &a, &b);
            assert!(!d.is_empty());
            let (left, ids) = al.classify_request(&route, req, &[], &d);
            (left.len(), ids)
        };
        let miss = |route: RouteKind, req: &str| {
            let (left, ids) = class(route, req);
            assert!(left > 0 && ids.is_empty(), "{req} must stay unexplained");
        };
        // The four one-offs are back (PROPOSED), each on its own request.
        let hit = |route: RouteKind, req: &str, id: &str| {
            let (left, ids) = class(route, req);
            assert_eq!(
                (left, ids),
                (0, vec![id.to_string()]),
                "{req} should be {id}"
            );
        };
        hit(
            RouteKind::Tx,
            "/txs/tx?requestkey=Au4cjML8abc",
            "cwd-hole-tx-au4cjml8",
        );
        hit(
            RouteKind::Txs,
            "/txs/txs?requestkey=Au4cjML8abc",
            "cwd-hole-txs-au4cjml8",
        );
        miss(RouteKind::Tx, "/txs/tx?requestkey=Other");
        hit(
            RouteKind::Events,
            "/txs/events?modulename=coin&name=TRANSFER_XCHAIN&minheight=7392263&maxheight=7392463",
            "cwd-hole-events-7392263",
        );
        miss(RouteKind::Events, "/txs/events?minheight=7392264");
        hit(
            RouteKind::V1Txs,
            "/v1/txs/k:d7bf62aa/coin/250",
            "kdatxs-gap-cont-d7bf62",
        );
        // The one-off balances and search entries are gone; the coinbase skew rule
        // and the oracle-orphan, -lag and -gap classes cover them, so a diff on those
        // requests stays unexplained here. A pactid diff is unexplained unless the answer
        // says the cap cut it (pactid_cap_needs_the_header).
        miss(
            RouteKind::Balances,
            "/api/v1/accounts/k:e7f7130fab/balances?token=coin&chain=12",
        );
        miss(RouteKind::Balances, "/api/v1/accounts/k:other/balances");
        miss(RouteKind::Search, "/txs/search?pactid=Au4cjML8x");
        miss(RouteKind::Search, "/txs/search?pactid=5unnQ");
        miss(
            RouteKind::Search,
            "/txs/search?pactid=X4ltrWEU0sBD6h9w1hoo0Rq0IZAkYYpMQryxE9gNycI",
        );
        miss(RouteKind::Search, "/txs/search?pactid=wfSVxyz");
        // The genesis defect must stay visible: a plain keyset search is not allowlisted.
        miss(
            RouteKind::Search,
            "/txs/search?search=keyset+%22kad-ops-20%22%29&minheight=852004&maxheight=852104",
        );
    }

    /// A sampled run did not log allowlisted REST records, so a REST entry's zero
    /// hits are no evidence. Every REST entry an earlier cleanup removed for zero hits (its
    /// zero-hit table and the four one-offs) is back, PROPOSED, with the note that the next
    /// sampled run decides.
    #[test]
    fn rest_zero_hit_removals_are_restored_as_proposed() {
        let al = shipped();
        for id in [
            "stats-estimate",
            "cwd-page-boundary-dup",
            "oracle-unstable",
            "kdatxs-gap",
            "kdatxs-gap-cont-d7bf62",
            "cwd-hole-tx-au4cjml8",
            "cwd-hole-txs-au4cjml8",
            "cwd-hole-events-7392263",
        ] {
            let e = al
                .entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} is not restored"));
            assert_eq!(e.status, super::Status::Proposed, "{id}");
            assert!(
                e.owner_note
                    .contains("could not log REST hits; the next sampled run decides")
                    && e.ruling.contains("Restored after review"),
                "{id}: {} / {}",
                e.owner_note,
                e.ruling
            );
        }
        // stats-estimate's rule is relative (1% of the count), with no per-block bound, so
        // x-count-age does not widen it; a count within 1% is its visible hit again.
        let a = serde_json::json!({"transactionCount": 1000});
        let near = serde_json::json!({"transactionCount": 1010});
        let d = diff_route(&RouteKind::Stats, &a, &near);
        let (left, ids) = al.classify_request(&RouteKind::Stats, "/stats", &[], &d);
        assert!(left.is_empty(), "{d:?}");
        assert_eq!(ids, vec!["stats-estimate".to_string()]);
    }

    /// A KNOWN-GAP entry loads only with `baseline_per_hour`, and only it
    /// takes one. Its hit is never explained: `classify_request` leaves it unexplained, and
    /// `classify_known` returns it apart with a `known-gap` class.
    #[test]
    fn known_gap_is_never_explained() {
        use super::Status;
        use crate::report::{DiffEntry, DiffKind};
        let dir = tempfile::tempdir().unwrap();
        let load = |extra: &str| {
            let p = dir.path().join("k.toml");
            std::fs::write(
                &p,
                format!(
                    "[[entry]]\nid = \"k\"\nroute = \"*\"\njson_path_glob = \"/x\"\n\
                     condition = \"any\"\nreason = \"r\"\nruling = \"R-1\"\nowner_note = \"n\"\n\
                     {extra}"
                ),
            )
            .unwrap();
            Allowlist::load(&p)
        };
        let k = load("status = \"KNOWN-GAP\"\nbaseline_per_hour = 2.0\n").unwrap();
        assert_eq!(k.entries[0].status, Status::KnownGap);
        assert!(load("status = \"KNOWN-GAP\"\n").is_err(), "no baseline");
        assert!(load("status = \"ACCEPTED\"\nbaseline_per_hour = 1.0\n").is_err());
        assert!(load("status = \"KNOWN-GAP\"\nbaseline_per_hour = -1.0\n").is_err());
        let d = [DiffEntry {
            path: "/x".into(),
            kind: DiffKind::Changed,
            a: None,
            b: None,
        }];
        let (un, ids) = k.classify_request(&RouteKind::Other, "graphql:Q {}", &[], &d);
        assert_eq!((un.len(), ids.len()), (1, 0), "never explained");
        let c = k.classify_known(&RouteKind::Other, "graphql:Q {}", &[], &d);
        assert!(c.unexplained.is_empty() && c.ids.is_empty());
        assert_eq!(c.known_ids, vec!["k".to_string()]);
        assert_eq!(c.class(&d).0, "known-gap");
        assert_eq!(k.baseline("k"), Some(2.0));
    }

    /// The shipped entries: P only on the measured heavy accounts and a
    /// "request deadline exceeded" page fault; Q only on the four account operations.
    #[test]
    fn shipped_known_gaps_are_scoped() {
        use crate::report::{DiffEntry, DiffKind};
        let al = shipped();
        let fault = |path: &str, why: &str| {
            vec![DiffEntry {
                path: path.into(),
                kind: DiffKind::Changed,
                a: Some(serde_json::json!({"page": 3, "status": 200, "why": why})),
                b: None,
            }]
        };
        let deadline = r#"errors: [{"message":"request deadline exceeded"}]"#;
        let req = |stem: &str, acct: &str| format!("graphql:{stem} {{\"accountName\":\"{acct}\"}}");
        let known = |r: &str, d: &[DiffEntry]| {
            let c = al.classify_known(&RouteKind::Other, r, &[], d);
            (c.class(d).0, c.known_ids)
        };
        let p = "known-gap-p-heavy-account-deadline".to_string();
        let d = fault("/~graphql-follow-page-fault", deadline);
        let full = format!("k:465174a5{}", "0".repeat(56));
        assert_eq!(
            known(&req("QTransactionsByAccount", &full), &d),
            ("known-gap", vec![p.clone()])
        );
        let d1 = fault("/~graphql-first-page-fault", deadline);
        assert_eq!(
            known(&req("Transactions", "b581bc62ff"), &d1).0,
            "known-gap"
        );
        // Another account (live record #293's), another fault text: diffs.
        assert_eq!(known(&req("Transactions", "k:58ddb72d00"), &d1).0, "diff");
        let other = fault("/~graphql-follow-page-fault", "HTTP 500");
        assert_eq!(
            known(&req("QTransactionsByAccount", &full), &other).0,
            "diff"
        );
        // The key must start the value: a key inside another value is not the account.
        assert_eq!(
            known(&req("QTransactionsByAccount", "k:00465174a5"), &d).0,
            "diff"
        );
        // Q: the marker on the two fungible operations is a known gap, elsewhere a diff.
        let q = vec![DiffEntry {
            path: crate::graphql_norm::MISSING_CHAIN_ROWS_PATH.into(),
            kind: DiffKind::Missing,
            a: None,
            b: Some(serde_json::json!({"list": "/data/x", "missing": [["1", null]]})),
        }];
        // The two fungible operations' names come from the entry (no capture stem in the
        // sources).
        let qe = al
            .entries
            .iter()
            .find(|e| e.id == "known-gap-q-missing-chain-rows")
            .unwrap();
        assert_eq!(qe.request_any.len(), 2);
        for r in &qe.request_any {
            let stem = r.trim_start_matches("graphql:").trim_end();
            assert!(!stem.contains("NonFungible"), "{stem}");
            assert_eq!(known(&req(stem, "k:a"), &q).0, "known-gap", "{stem}");
        }
        // The non-fungible operations are no longer covered: the marker is a plain diff.
        assert_eq!(known(&req("QNonFungibleAccount", "k:a"), &q).0, "diff");
        // A stock-only NFT row after a reorder: the allowlisted hit plus the chain-rows marker
        // (as `align_nft_balances` leaves them) ends as `diff`, the marker being unexplained.
        let both = vec![
            DiffEntry {
                path: crate::graphql_norm::NFT_BALANCE_ORDER_PATH.into(),
                kind: DiffKind::Changed,
                a: None,
                b: None,
            },
            q[0].clone(),
        ];
        let c = al.classify_known(
            &RouteKind::Other,
            "graphql:QNonFungibleAccount ",
            &[],
            &both,
        );
        assert_eq!(c.class(&both).0, "diff");
        assert_eq!(c.unexplained.len(), 1);
        assert!(c.known_ids.is_empty());
        assert!(
            !al.entries
                .iter()
                .any(|e| e.id == qe.id && e.request_any.iter().any(|r| r.contains("NonFungible"))),
            "no non-fungible operation in the entry"
        );
        assert_eq!(
            known(&req("QFungibleAccountsByPublicKey", "k:a"), &q).0,
            "diff"
        );
        assert_eq!(known(&req("QFungibleChainAccounts", "k:a"), &q).0, "diff");
        // A known gap with another unexplained entry in the record: a diff.
        let mut both = q.clone();
        both.push(DiffEntry {
            path: "/data/fungibleAccount/totalBalance".into(),
            kind: DiffKind::Changed,
            a: Some(serde_json::json!("#1e0")),
            b: Some(serde_json::json!("#2e0")),
        });
        assert_eq!(known(&req("QFungibleAccount", "k:a"), &both).0, "diff");
    }

    /// The two heavy accounts a later live run measured (#520, #977) are P's, by their full
    /// key; a key that only starts like one of them, or another fault, stays a diff.
    #[test]
    fn e2_p_the_heavy_accounts_are_known_gaps() {
        use crate::report::{DiffEntry, DiffKind};
        let al = shipped();
        let fault = |path: &str, why: &str| {
            vec![DiffEntry {
                path: path.into(),
                kind: DiffKind::Changed,
                a: Some(serde_json::json!({"page": 2, "status": 200, "why": why})),
                b: None,
            }]
        };
        let deadline = r#"errors: [{"message":"request deadline exceeded"}]"#;
        let req = |stem: &str, acct: &str| format!("graphql:{stem} {{\"accountName\":\"{acct}\"}}");
        let known = |r: &str, d: &[DiffEntry]| {
            let c = al.classify_known(&RouteKind::Other, r, &[], d);
            (c.class(d).0, c.known_ids)
        };
        let p = vec!["known-gap-p-heavy-account-deadline".to_string()];
        let k520 = "af7943004d0b08fe5402c23ec317f7a8d1bdd6ce4cc52414efcf8dbfa68ca256";
        let k977 = "k:22fbc926b497bf3ecc7199b923039e74cdeda12726e1dc4f443953007cf8cc43";
        let follow = fault("/~graphql-follow-page-fault", deadline);
        let first = fault("/~graphql-first-page-fault", deadline);
        assert_eq!(
            known(&req("QTransactionsByAccount", k520), &follow),
            ("known-gap", p.clone())
        );
        assert_eq!(
            known(&req("Transactions", k977), &first),
            ("known-gap", p.clone())
        );
        // The full key only: a longer value that starts with it is another account.
        let longer = format!("{k977}00");
        assert_eq!(known(&req("Transactions", &longer), &first).0, "diff");
        // Another fault on the same account stays a diff.
        let other = fault("/~graphql-follow-page-fault", "HTTP 500");
        assert_eq!(
            known(&req("QTransactionsByAccount", k520), &other).0,
            "diff"
        );
    }
}
