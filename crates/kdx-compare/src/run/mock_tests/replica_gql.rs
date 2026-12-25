//! The GraphQL replica pair in replay (`graphql_replica.rs`): ours and a peer of our build,
//! both mocked. Each side answers the tip reading from its own list of tips (the k-th reading
//! the k-th tip, the last one repeating) and every other request from its body at the tip it
//! last showed. Each side names itself with its own `x-kdx-instance` unless a test says
//! otherwise.

use super::*;
use crate::graphql_replica::{
    A_NODE_INCOMPLETE, BALANCE_RECHECKS, INSTANCE_HEADER, PEER_ERROR, PEER_NOT_OUR_BUILD, RECHECKS,
    REPLICA_BOTH_FAULT, REPLICA_IDENTITY_UNREAD, REPLICA_IDENTITY_UNREAD_OURS,
    REPLICA_IDENTITY_UNREAD_PEER, REPLICA_SAME_INSTANCE, REPLICA_SETTLED, REPLICA_TIP_SKEW,
    REPLICA_TIP_UNSETTLED, TIP_QUERY,
};
use crate::run::replica_referee::NODE_UNDECIDED;

/// One mocked side: its tips in turn, its version, and its answer at a tip (`None`: HTTP 503).
#[derive(Clone)]
pub(super) struct Side {
    tips: Vec<u64>,
    version: &'static str,
    /// The `x-kdx-instance` it answers (`None`: no header).
    instance: Option<String>,
    /// Answers the tip reading 200 with no `lastBlockHeight` (its own read cut by the
    /// request deadline), still with its `x-kdx-instance`.
    no_tip: bool,
    /// Never answers a request (tip readings aside) once it has answered this many.
    hang_after: Option<usize>,
    body: Arc<dyn Fn(u64) -> Option<Value> + Send + Sync>,
    /// (tip readings, other requests) so far.
    seen: Arc<Mutex<(usize, usize)>>,
}

impl Side {
    pub(super) fn new(
        tips: &[u64],
        body: impl Fn(u64) -> Option<Value> + Send + Sync + 'static,
    ) -> Side {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Side {
            tips: tips.to_vec(),
            version: "0.1.0",
            instance: Some(format!("{n:032x}")),
            no_tip: false,
            hang_after: None,
            body: Arc::new(body),
            seen: Arc::default(),
        }
    }

    pub(super) fn requests(&self) -> usize {
        self.seen.lock().unwrap().1
    }

    fn tip_reads(&self) -> usize {
        self.seen.lock().unwrap().0
    }
}

pub(super) async fn side_gql(s: Side) -> String {
    let app = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let s = s.clone();
            async move {
                if s.hang_after
                    .is_some_and(|n| req["query"].as_str() != Some(TIP_QUERY) && s.requests() >= n)
                {
                    std::future::pending::<()>().await;
                }
                let mut seen = s.seen.lock().unwrap();
                let tip_at = |k: usize| s.tips[k.min(s.tips.len() - 1)];
                if req["query"].as_str() == Some(TIP_QUERY) {
                    let h = tip_at(seen.0);
                    seen.0 += 1;
                    let v = if s.no_tip {
                        json!({"data": null, "errors": [{"message": "request deadline exceeded",
                            "extensions": {"code": "TIMEOUT"}}]})
                    } else {
                        json!({"data": {"lastBlockHeight": h,
                        "networkInfo": {"totalDifficulty": h * 7},
                        "graphConfiguration": {"version": s.version}}})
                    };
                    let mut r = Json(v).into_response();
                    if let Some(id) = &s.instance {
                        r.headers_mut().insert(INSTANCE_HEADER, id.parse().unwrap());
                    }
                    return r;
                }
                seen.1 += 1;
                let h = tip_at(seen.0.saturating_sub(1));
                match (s.body)(h) {
                    // A body's `__status` (taken out of it) is the answer's HTTP status.
                    Some(mut v) => {
                        let status = v
                            .as_object_mut()
                            .and_then(|o| o.remove("__status"))
                            .and_then(|c| c.as_u64())
                            .and_then(|c| axum::http::StatusCode::from_u16(c as u16).ok());
                        let mut r = Json(v).into_response();
                        if let Some(c) = status {
                            *r.status_mut() = c;
                        }
                        r
                    }
                    None => axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response(),
                }
            }
        }),
    );
    format!("{}graphql", serve(app).await)
}

/// A replay config with ours (`a`) and the peer, both on this host's loopback (the mocks):
/// `validate` refuses it, `Ctx::new` does not check it.
async fn replica_ctx(a: Side, b: Side, dir: &std::path::Path) -> Ctx {
    let nu = node_server(NodeMock::default()).await;
    let (au, bu) = (side_gql(a).await, side_gql(b).await);
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = [["a", "peer"]]
follow_depth = 0
allowlist = {allow:?}
out_dir = {dir:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.peer]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    let e = cfg.validate().unwrap_err().to_string();
    assert!(e.contains("own host"), "{e}");
    Ctx::new(cfg).await.unwrap()
}

const DOC: &str = "query Q($accountName: String!) { fungibleAccount(accountName: $accountName) \
    { totalBalance transactions { totalCount } } }";

/// An account whose count grows with the tip (one tx per height), at `balance`.
fn account(balance: &str) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    let balance = balance.to_string();
    move |h| {
        Some(
            json!({"data": {"fungibleAccount": {"totalBalance": balance.clone(),
            "transactions": {"totalCount": h}}}}),
        )
    }
}

async fn replay(ctx: &Ctx) -> (Option<&'static str>, Vec<crate::run::Outcome>) {
    let mut vars = serde_json::Map::new();
    vars.insert("accountName".into(), json!("k:abc"));
    crate::graphql::replay_one(ctx, DOC, None, vars).await
}

/// Equal answers at one tip: `match`, one request on each side, no record.
#[tokio::test]
async fn t2_equal_answers_match() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (
        Side::new(&[100], account("1.5")),
        Side::new(&[100], account("1.5")),
    );
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].class, "match");
    assert!(out[0].record.is_none());
    assert_eq!((a.requests(), b.requests()), (1, 1));
}

/// A balance difference with both sides on one stable tip that no re-check clears:
/// unexplained, no allowlist id, asked again [`BALANCE_RECHECKS`] times. The node referee cannot prove a balance (not a connection row):
/// `node-undecided`.
#[tokio::test]
async fn t2_a_real_difference_stays_unexplained() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], account("1.50"));
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    let o = &out[0];
    assert_eq!(o.class, NODE_UNDECIDED);
    assert!(o.allowlist_ids.is_empty());
    assert!(
        o.record
            .as_ref()
            .unwrap()
            .note
            .as_deref()
            .unwrap_or_default()
            .contains("referee: "),
        "{:?}",
        o.record
    );
    let r = o.record.as_ref().expect("record");
    assert_eq!(r.allowlisted, None);
    assert_eq!(r.b_target, "peer");
    assert_eq!(
        r.diff.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
        ["/data/fungibleAccount/totalBalance"]
    );
    assert_eq!(r.a_tip_height, Some(100));
    assert_eq!(
        (a.requests(), b.requests()),
        (BALANCE_RECHECKS + 1, BALANCE_RECHECKS + 1),
        "a balance is given time, then the difference stands"
    );
}

/// An account as [`account`], its balance `before` on the first `n` requests, then `after`.
fn counted_later(
    n: usize,
    before: &'static str,
    after: &'static str,
) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    let seen = std::sync::atomic::AtomicUsize::new(0);
    move |h| {
        let k = seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        account(if k < n { before } else { after })(h)
    }
}

/// One host has counted a miner's reward and the other not yet, both on one tip: the
/// balances are compared again after a pause, and equal then is `replica-settled` with the
/// first difference on the record, whichever side was behind and up to the last re-check.
#[tokio::test]
async fn t2_a_balance_counted_later_on_one_host_settles() {
    for (a_late, b_late) in [(0, 1), (1, 0), (0, BALANCE_RECHECKS)] {
        let dir = tempfile::tempdir().unwrap();
        let a = Side::new(&[100], counted_later(a_late, "1.5", "2.5"));
        let b = Side::new(&[100], counted_later(b_late, "1.5", "2.5"));
        let ctx = replica_ctx(a.clone(), b, dir.path()).await;
        let (_, out) = replay(&ctx).await;
        let o = &out[0];
        assert_eq!(
            o.class, REPLICA_SETTLED,
            "{a_late} {b_late}: {:?}",
            o.record
        );
        let r = o.record.as_ref().expect("record");
        assert_eq!(r.diff[0].path, "/data/fungibleAccount/totalBalance");
        assert_eq!(a.requests(), a_late.max(b_late) + 1);
    }
    // One re-check too late: the difference stands.
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("2.5"));
    let b = Side::new(&[100], counted_later(BALANCE_RECHECKS + 1, "1.5", "2.5"));
    let ctx = replica_ctx(a, b, dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, NODE_UNDECIDED);
}

/// [`account`] at `balance` on the first request, then `after`.
fn then(
    balance: &'static str,
    after: impl Fn(u64) -> Option<Value> + Send + Sync + 'static,
) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    let seen = std::sync::atomic::AtomicUsize::new(0);
    move |h| match seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
        0 => account(balance)(h),
        _ => after(h),
    }
}

/// HTTP `status` with an empty JSON object.
fn status(status: u16) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    move |_| Some(json!({ "__status": status }))
}

/// The pair's outcome is the first balance difference (ours 1.5, the peer 2.5), refereed and
/// unexplained, its note naming the re-check's own ending.
async fn assert_first_difference_stands(ending: &str, a: Side, b: Side) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = replica_ctx(a, b, dir.path()).await;
    for t in ["a", "peer"] {
        let t = ctx.targets.get_mut(t).unwrap();
        *t = crate::target::Target::new(
            &t.name,
            t.url.clone(),
            t.kind,
            std::time::Duration::from_millis(500),
            crate::target::Limiter::new(1000.0),
            t.max_body_bytes(),
        )
        .unwrap();
    }
    let (_, out) = replay(&ctx).await;
    let o = &out[0];
    assert_eq!(o.class, NODE_UNDECIDED, "{ending}: {:?}", o.record);
    assert!(o.allowlist_ids.is_empty(), "{ending}");
    let r = o.record.as_ref().expect("record");
    let d: Vec<_> = r
        .diff
        .iter()
        .map(|e| (e.path.as_str(), e.a.clone(), e.b.clone()))
        .collect();
    assert_eq!(
        d,
        [(
            "/data/fungibleAccount/totalBalance",
            Some(json!("1.5")),
            Some(json!("2.5"))
        )],
        "{ending}"
    );
    let note = r.note.as_deref().unwrap_or_default();
    assert!(
        note.contains("referee: ") && note.contains(&format!("re-check not completed: {ending}")),
        "{ending}: {note}"
    );
}

/// A balance difference at one stable tip stands when its re-check ends without a completed
/// comparison: a side fails, refuses, times out or throttles.
#[tokio::test]
async fn t2_a_balance_difference_survives_a_failed_recheck() {
    let ours = || Side::new(&[100], account("1.5"));
    let peer = || Side::new(&[100], account("2.5"));
    for code in [500, 503] {
        let b = Side::new(&[100], then("2.5", status(code)));
        assert_first_difference_stands(PEER_ERROR, ours(), b).await;
        let a = Side::new(&[100], then("1.5", status(code)));
        assert_first_difference_stands("a-error", a, peer()).await;
    }
    let mut b = peer();
    b.hang_after = Some(1);
    assert_first_difference_stands(PEER_ERROR, ours(), b).await;
    let mut a = ours();
    a.hang_after = Some(1);
    assert_first_difference_stands("a-error", a, peer()).await;

    let b = Side::new(&[100], then("2.5", throttled_answer));
    assert_first_difference_stands(PEER_ERROR, ours(), b).await;
    let a = Side::new(&[100], then("1.5", throttled_answer));
    assert_first_difference_stands(crate::graphql::A_THROTTLED, a, peer()).await;

    // Both at once: a shared server fault, and a page fault of one side.
    let a = Side::new(&[100], then("1.5", fault("INTERNAL_SERVER_ERROR")));
    let b = Side::new(&[100], then("2.5", fault("INTERNAL_SERVER_ERROR")));
    assert_first_difference_stands(REPLICA_BOTH_FAULT, a, b).await;
    let b = Side::new(&[100], then("2.5", refusal(400, "BAD_USER_INPUT")));
    assert_first_difference_stands("replica-diff", ours(), b).await;
}

/// The same when the tips never stand still again: never the same on both sides, or the same
/// but moving during every fetch.
#[tokio::test]
async fn t2_a_balance_difference_survives_moving_tips() {
    // The first round reads 100 twice.
    let moving: Vec<u64> = [100, 100].into_iter().chain(101..400).collect();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&moving, account("2.5"));
    assert_first_difference_stands(REPLICA_TIP_UNSETTLED, a, b).await;
    let a = Side::new(&moving, account("1.5"));
    let b = Side::new(&moving, account("2.5"));
    assert_first_difference_stands(REPLICA_TIP_UNSETTLED, a, b).await;
}

/// The same when the re-checks' answers are equal but a side flags its node read incomplete
/// on every one: equal data of a degraded read settles nothing.
#[tokio::test]
async fn t2_a_balance_difference_survives_incomplete_node_reads() {
    let flagged = |h| {
        let mut v = account("2.5")(h)?;
        v["extensions"] = json!({"nodeReadIncomplete": true});
        Some(v)
    };
    let a = Side::new(&[100], then("1.5", account("2.5")));
    let b = Side::new(&[100], then("2.5", flagged));
    assert_first_difference_stands(PEER_ERROR, a, b).await;
    let a = Side::new(&[100], then("1.5", flagged));
    let b = Side::new(&[100], account("2.5"));
    assert_first_difference_stands(A_NODE_INCOMPLETE, a, b).await;
}

/// Only a difference seen at one stable tip is kept: one seen while the tips moved proves
/// nothing, and a peer that then fails is `peer-error`.
#[tokio::test]
async fn t2_an_unproven_difference_does_not_outlive_a_peer_error() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[101], account("1.5"));
    let b = Side::new(&[100, 101], then("1.5", status(503)));
    let ctx = replica_ctx(a, b, dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, PEER_ERROR);
}

/// Only balances are given time: a difference at one stable tip that also holds another
/// field goes to the referee at once.
#[tokio::test]
async fn t2_a_difference_beside_the_balance_is_not_rechecked() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], |h| {
        let mut v = account("2.5")(h)?;
        v["data"]["fungibleAccount"]["transactions"]["totalCount"] = json!(h + 1);
        Some(v)
    });
    let ctx = replica_ctx(a.clone(), b, dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, NODE_UNDECIDED);
    assert_eq!(a.requests(), 1);
}

/// A side refusing the document at HTTP `status` with one error coded `code`, no data.
fn refusal(status: u16, code: &'static str) -> impl Fn(u64) -> Option<Value> + Send + Sync {
    move |_| {
        Some(
            json!({"__status": status, "errors": [{"message": "Unknown field",
            "extensions": {"code": code}, "code": code}]}),
        )
    }
}

/// The documents clients sent that the stock schema refuses too (hourly replay 2026-12-25).
const STOCK_INVALID: [&str; 3] = [
    r#"{fungibleAccount(accountName:"k:59c7ec5b"){totalBalance transfers(first:100){edges{node{amount senderAccount receiverAccount chainId requestKey blockHeight creationTime}}}}}"#,
    r#"{transfers(requestKey:"_SVh0baI6wcfxSSZ4tGdzI_XrgMgEIwv1v6w660fzrE",first:20){edges{node{amount blockHeight}}}}"#,
    r#"{transaction(requestKey:"_SVh0baI6wcfxSSZ4tGdzI_XrgMgEIwv1v6w660fzrE"){hash chainId transfers(first:20){edges{node{amount}}}}}"#,
];

/// The replica pair's outcome of `query`.
async fn replay_doc(a: Side, b: Side, query: &str) -> crate::run::Outcome {
    let dir = tempfile::tempdir().unwrap();
    let ctx = replica_ctx(a, b, dir.path()).await;
    let op = crate::graphql::parse_op("client", query, true).unwrap();
    ctx.gql_vs_replica(
        &ctx.targets["a"],
        &ctx.targets["peer"],
        &op,
        &serde_json::Map::new(),
    )
    .await
}

/// Both hosts refuse a document at validation that the stock schema refuses too: the
/// allowlisted `graphql-stock-invalid-query`, on the replica pair as on the others.
#[tokio::test]
async fn t2_a_document_stock_refuses_too_is_allowlisted() {
    for q in STOCK_INVALID {
        let side = || Side::new(&[100], refusal(400, "GRAPHQL_VALIDATION_FAILED"));
        let o = replay_doc(side(), side(), q).await;
        assert_eq!(o.class, "allowlisted", "{q}: {:?}", o.record);
        assert_eq!(o.allowlist_ids, ["graphql-stock-invalid-query"], "{q}");
    }
}

/// Documents of our extensions: stock's schema refuses them, ours does not.
const EXTENSION: [&str; 3] = [
    r#"{transfers(accountName:"k:abc",isNFT:true,first:5){edges{node{amount}}}}"#,
    r#"{transactions(isCoinbase:true,first:5){edges{node{hash}}}}"#,
    "{networkInfo{numberOfChains}}",
];

/// Both hosts refusing a document that our own schema accepts is a broken build, not stock's
/// refusal: unexplained, though stock refuses the document too.
#[tokio::test]
async fn t2_a_refused_extension_document_stays_unexplained() {
    for q in EXTENSION {
        let side = || Side::new(&[100], refusal(400, "GRAPHQL_VALIDATION_FAILED"));
        let o = replay_doc(side(), side(), q).await;
        assert_eq!(o.class, "diff", "{q}: {:?}", o.record);
        assert!(o.allowlist_ids.is_empty(), "{q}");
    }
}

/// The refusal stays an unexplained difference when the document is valid on stock, when a
/// side's code is another, or when the peer answers the document or not at all.
#[tokio::test]
async fn t2_other_validation_refusals_stay_unexplained() {
    let refused = |code| Side::new(&[100], refusal(400, code));
    let invalid = || refused("GRAPHQL_VALIDATION_FAILED");
    let valid = r#"{transfers(requestKey:"x",first:20){edges{node{amount height}}}}"#;
    for (a, b, q) in [
        (invalid(), invalid(), valid),
        (refused("BAD_USER_INPUT"), invalid(), STOCK_INVALID[0]),
        (invalid(), refused("BAD_USER_INPUT"), STOCK_INVALID[0]),
        (
            invalid(),
            Side::new(&[100], account("1.5")),
            STOCK_INVALID[0],
        ),
        (invalid(), Side::new(&[100], |_| None), STOCK_INVALID[0]),
    ] {
        let o = replay_doc(a, b, q).await;
        assert_eq!(o.class, "diff", "{q}: {:?}", o.record);
        assert!(o.allowlist_ids.is_empty(), "{q}");
    }
}

/// The peer one block behind when the request reached it, caught up right after: the count
/// differs, the tips moved, the re-check at the common tip finds the answers equal:
/// `replica-settled`, with the first difference on the record (in the verdict line).
#[tokio::test]
async fn t2_a_tip_moving_difference_rechecks_and_settles() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[101], account("1.5"));
    let b = Side::new(&[100, 101], account("1.5"));
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    // Settled, not `match`: the record keeps the first round's difference.
    let o = &out[0];
    assert_eq!(o.class, REPLICA_SETTLED);
    let r = o.record.as_ref().expect("record");
    assert_eq!(
        r.diff.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
        ["/data/fungibleAccount/transactions/totalCount"]
    );
    let note = r.note.as_deref().unwrap_or_default();
    assert!(
        note.starts_with("settled: round 1") && note.contains("first: round 0"),
        "{note}"
    );
    let tagged: Vec<(String, crate::run::Outcome)> = out
        .iter()
        .map(|o| ("gql/peer".to_string(), o.clone()))
        .collect();
    let line = crate::run::batch_line("i", None, &tagged);
    assert_eq!(line["outcomes"][0]["class"], REPLICA_SETTLED);
    assert!(
        line["outcomes"][0]["record"]["diff"][0].is_object(),
        "{line}"
    );
    assert_eq!((a.requests(), b.requests()), (2, 2), "one re-check");
}

/// A side whose tip never stands still: the difference is not shown to be the tip's, so it
/// stays visible as `replica-tip-unsettled` with the last difference.
#[tokio::test]
async fn t2_tips_that_never_settle_keep_the_difference() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let moving: Vec<u64> = (101..400).collect();
    let b = Side::new(&moving, account("1.5"));
    let ctx = replica_ctx(a, b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    let o = &out[0];
    assert_eq!(o.class, REPLICA_TIP_UNSETTLED);
    let r = o.record.as_ref().expect("record");
    assert!(r
        .diff
        .iter()
        .any(|e| e.path == "/data/fungibleAccount/transactions/totalCount"));
    assert!(r
        .note
        .as_deref()
        .unwrap_or_default()
        .contains("never the same"));
}

/// The peer refusing (503): `peer-error`, not a match and not a compare.
#[tokio::test]
async fn t2_a_peer_that_does_not_answer_is_peer_error() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], |_| None);
    let ctx = replica_ctx(a, b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, PEER_ERROR);
}

/// A throttle answer of our build (docs/graphql.md "Errors"): 2xx, every error naming
/// `extensions.limit` = `pact_rate`.
fn throttled_answer(_: u64) -> Option<Value> {
    Some(json!({"data": {"fungibleAccount": null}, "errors": [{
        "message": "[ERROR][RAW_QUERY][RATE_LIMIT] Too many Pact queries from this client",
        "extensions": {"code": "INTERNAL_SERVER_ERROR", "limit": "pact_rate"}}]}))
}

/// Ours still throttled after the retries: `a-throttled` (not compared), never a match, and
/// ours was asked once plus once per retry.
#[tokio::test]
async fn t2_ours_throttled_is_a_throttled() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], throttled_answer);
    let b = Side::new(&[100], account("1.5"));
    let ctx = replica_ctx(a.clone(), b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].class, crate::graphql::A_THROTTLED);
    assert_eq!(a.requests(), 4, "one try and three retries");
}

/// The peer (our build) still throttling the checker's client: `peer-error`, not compared.
#[tokio::test]
async fn t2_peer_throttled_is_peer_error() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], throttled_answer);
    let ctx = replica_ctx(a, b.clone(), dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].class, PEER_ERROR);
    assert_eq!(b.requests(), 4, "one try and three retries");
}

/// Ours' search gate refusing the client on GraphQL (`transactionsByPactCode`: code and
/// exact message of `kdx-graphql` `search_permit`), or an error that only looks like it.
fn gate_answer(
    code: &'static str,
    msg: &'static str,
) -> impl Fn(u64) -> Option<Value> + Send + Sync {
    move |_| {
        Some(
            json!({"data": null, "errors": [{"message": msg, "path": ["transactionsByPactCode"],
            "extensions": {"code": code}}]}),
        )
    }
}

/// Ours' search gate still refusing after the retries: `a-search-busy` (not compared, not
/// `a-error`), asked once plus once per retry; the peer's: `peer-error`. The same code with
/// another message is not the gate: `a-error` (ours) as before.
#[tokio::test]
async fn t2_search_gate_refusal_is_search_busy() {
    let dir = tempfile::tempdir().unwrap();
    for (code, msg) in [
        ("LIMIT", "too many searches in flight: try again shortly"),
        (
            "LIMIT",
            "this client already runs searches and has others waiting: retry when they are done",
        ),
        (
            "TIMEOUT",
            "request deadline exceeded while waiting for this client's earlier searches",
        ),
    ] {
        let a = Side::new(&[100], gate_answer(code, msg));
        let ctx = replica_ctx(a.clone(), Side::new(&[100], account("1.5")), dir.path()).await;
        let (_, out) = replay(&ctx).await;
        assert_eq!(out[0].class, crate::graphql::A_SEARCH_BUSY, "{msg}");
        let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
        assert!(note.contains("search gate"), "{note}");
        assert_eq!(a.requests(), 4, "one try and three retries");
        let b = Side::new(&[100], gate_answer(code, msg));
        let ctx = replica_ctx(Side::new(&[100], account("1.5")), b, dir.path()).await;
        assert_eq!(replay(&ctx).await.1[0].class, PEER_ERROR, "{msg}");
    }
    let a = Side::new(&[100], gate_answer("LIMIT", "too many searches"));
    let ctx = replica_ctx(a, Side::new(&[100], account("1.5")), dir.path()).await;
    let class = replay(&ctx).await.1[0].class.clone();
    assert_ne!(class, crate::graphql::A_SEARCH_BUSY);
    assert_ne!(class, crate::graphql::A_THROTTLED);
}

/// A missing account (`null`), flagged `extensions.nodeReadIncomplete` on its first `flagged`
/// requests (one per round here) and clean after: `usize::MAX` flags every one.
fn missing_account(flagged: usize) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    let n = std::sync::atomic::AtomicUsize::new(0);
    move |_| {
        let mut v = json!({"data": {"fungibleAccount": null}});
        if n.fetch_add(1, std::sync::atomic::Ordering::Relaxed) < flagged {
            v["extensions"] = json!({"nodeReadIncomplete": true});
        }
        Some(v)
    }
}

async fn flagged_class(a_flagged: usize, b_flagged: usize) -> (String, usize) {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], missing_account(a_flagged));
    let b = Side::new(&[100], missing_account(b_flagged));
    let ctx = replica_ctx(a.clone(), b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out.len(), 1);
    (out[0].class.clone(), a.requests())
}

/// A flag set in round 0 and clear in round 1, the data equal: the flagged answer is never
/// accepted as equal, the re-fetch runs, and the clean round settles it (`replica-settled`),
/// whichever side (or both) flagged. This is most of the production rows.
#[tokio::test]
async fn t2_node_read_incomplete_cleared_by_the_next_round_is_settled() {
    for (a, b) in [(0, 1), (1, 0), (1, 1)] {
        let (class, requests) = flagged_class(a, b).await;
        assert_eq!(class, REPLICA_SETTLED, "ours flagged {a}, peer {b}");
        assert_eq!(requests, 2, "round 0 flagged, round 1 clean");
    }
}

/// The peer's flag persists on every round with the data equal ours': the peer's read error,
/// `peer-error` (not compared, counted by the peer-unavailable gate), never an unexplained
/// `/extensions` diff, and only after the whole round loop.
#[tokio::test]
async fn t2_peer_node_read_incomplete_persisting_is_peer_error() {
    let (class, requests) = flagged_class(0, usize::MAX).await;
    assert_eq!(class, PEER_ERROR);
    assert_eq!(requests, RECHECKS + 1, "every round fetched again");
}

/// Ours' flag persists (alone or with the peer's): not a pass and not a final `a-error`, its
/// own class that the hourly check asks again (as for `a-throttled`).
#[tokio::test]
async fn t2_ours_node_read_incomplete_persisting_is_a_node_incomplete() {
    for b in [0, usize::MAX] {
        let (class, requests) = flagged_class(usize::MAX, b).await;
        assert_eq!(class, A_NODE_INCOMPLETE, "peer flagged {b}");
        assert_eq!(requests, RECHECKS + 1);
    }
}

/// Ours' flag clears only on the last round: still settled. One round later: not.
#[tokio::test]
async fn t2_node_read_incomplete_clearing_on_the_last_round_is_settled() {
    let (class, _) = flagged_class(RECHECKS, 0).await;
    assert_eq!(class, REPLICA_SETTLED);
    let (class, _) = flagged_class(RECHECKS + 1, 0).await;
    assert_eq!(class, A_NODE_INCOMPLETE);
}

/// A flag never hides a real difference: the peer flagged and its data differ from ours', so
/// the item is still a difference (not `peer-error`, not `match`).
#[tokio::test]
async fn t2_node_read_incomplete_with_a_data_difference_is_still_caught() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], |_| {
        Some(json!({"data": {"fungibleAccount": null},
            "extensions": {"nodeReadIncomplete": true}}))
    });
    let ctx = replica_ctx(a, b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out.len(), 1);
    let class = out[0].class.as_str();
    assert!(
        class != PEER_ERROR && class != "match" && class != A_NODE_INCOMPLETE,
        "{class}: {:?}",
        out[0].record
    );
    assert!(out[0].record.is_some());
}

/// Ours flagged in round 0 with data equal to the peer's, then clean in round 1 but with data
/// that differs: the clean round is a real difference at a stable tip, not a settle and not
/// `a-node-incomplete`. It is the normal difference outcome (here the referee's
/// `node-undecided`, as for any difference on this root), with the diff on the record.
#[tokio::test]
async fn t2_node_read_incomplete_cleared_by_a_round_with_a_data_difference_is_a_diff() {
    let dir = tempfile::tempdir().unwrap();
    let n = std::sync::atomic::AtomicUsize::new(0);
    let a = Side::new(&[100], move |h| {
        let first = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0;
        let mut v = json!({"data": {"fungibleAccount": {
            "totalBalance": if first { "1.5" } else { "2.5" },
            "transactions": {"totalCount": h}}}});
        if first {
            v["extensions"] = json!({"nodeReadIncomplete": true});
        }
        Some(v)
    });
    let b = Side::new(&[100], account("1.5"));
    let ctx = replica_ctx(a.clone(), b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out.len(), 1);
    let class = out[0].class.as_str();
    assert!(
        class != REPLICA_SETTLED
            && class != A_NODE_INCOMPLETE
            && class != PEER_ERROR
            && class != "match",
        "{class}: {:?}",
        out[0].record
    );
    assert_eq!(class, NODE_UNDECIDED, "{:?}", out[0].record);
    let rec = out[0]
        .record
        .as_ref()
        .expect("the difference is on the record");
    assert_eq!(rec.diff[0].path, "/data/fungibleAccount/totalBalance");
    assert_eq!(
        a.requests(),
        2 + BALANCE_RECHECKS,
        "round 0 flagged, round 1 clean and different, then the balance re-checks"
    );
}

/// Root list rows above the clamp (the lower tip less the margin) are not compared: ours
/// shows a row the peer has not indexed yet, both at stable tips, and the pages match below.
#[tokio::test]
async fn t2_rows_near_the_tip_are_clamped() {
    let dir = tempfile::tempdir().unwrap();
    let rows = |top: u64| {
        move |_h: u64| {
            let edges: Vec<Value> = (0..4)
                .map(|i| json!({"cursor": format!("c{}", top - i), "node": {"height": top - i}}))
                .collect();
            Some(json!({"data": {"blocks": {"edges": edges,
                "pageInfo": {"hasNextPage": true, "endCursor": format!("c{}", top - 3)}}}}))
        }
    };
    // Both read tip 100 (clamp 95); ours lists from 98, the peer from 97.
    let a = Side::new(&[100], rows(98));
    let b = Side::new(&[100], rows(97));
    let ctx = replica_ctx(a, b, dir.path()).await;
    let doc = "query Q($accountName: String!) { blocks: transactions(accountName: $accountName) \
        { edges { cursor node { height } } pageInfo { hasNextPage endCursor } } }";
    let mut vars = serde_json::Map::new();
    vars.insert("accountName".into(), json!("k:abc"));
    let (_, out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    assert_eq!(out[0].class, "match", "{:?}", out[0].record);
}

/// A replay config of ours (`a`), its peer and `extra` targets, with these `pairs`.
async fn pairs_ctx(a: Side, b: Side, pairs: &str, extra: &str, dir: &std::path::Path) -> Ctx {
    let nu = node_server(NodeMock::default()).await;
    let (au, bu) = (side_gql(a).await, side_gql(b).await);
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let extra = extra.replace("{bu}", &bu);
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = {pairs}
follow_depth = 0
allowlist = {allow:?}
out_dir = {dir:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.peer]
url = "{bu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
{extra}
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

fn fault(code: &'static str) -> impl Fn(u64) -> Option<Value> + Send + Sync + 'static {
    move |_| {
        Some(
            json!({"data": null, "errors": [{"message": "internal error",
            "extensions": {"code": code}, "code": code}]}),
        )
    }
}

/// Both hosts answer a server fault (HTTP 200, `INTERNAL_SERVER_ERROR`, null data) with the
/// same body: `replica-both-fault`, never `match`, not re-checked.
#[tokio::test]
async fn t2_a_fault_on_both_sides_is_never_a_match() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (
        Side::new(&[100], fault("INTERNAL_SERVER_ERROR")),
        Side::new(&[100], fault("INTERNAL_SERVER_ERROR")),
    );
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    let o = &out[0];
    assert_eq!(o.class, REPLICA_BOTH_FAULT);
    let r = o.record.as_ref().expect("record");
    assert!(r.diff.is_empty(), "the same body on both sides");
    assert!(r
        .note
        .as_deref()
        .unwrap_or_default()
        .contains("server fault"));
    assert_eq!((a.requests(), b.requests()), (1, 1));
    // A fault on one side only is a difference; refused input on both sides stays a match.
    let a = Side::new(&[100], fault("INTERNAL_SERVER_ERROR"));
    let ctx = replica_ctx(a, Side::new(&[100], account("1.5")), dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, NODE_UNDECIDED);
    let (a, b) = (
        Side::new(&[100], fault("BAD_USER_INPUT")),
        Side::new(&[100], fault("BAD_USER_INPUT")),
    );
    let ctx = replica_ctx(a, b, dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, "match");
}

/// A peer that answers with ours' own instance id is ours by another address: refused, no
/// data request, and refused again for the rest of the run without a single request.
#[tokio::test]
async fn t2_a_peer_that_is_ours_is_refused_for_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Side::new(&[100], account("1.5"));
    let mut b = Side::new(&[100], account("1.5"));
    a.instance = Some("0123456789abcdef0123456789abcdef".into());
    b.instance = a.instance.clone();
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    assert_eq!(out[0].class, REPLICA_SAME_INSTANCE);
    let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
    assert!(note.contains("own instance"), "{note}");
    assert_eq!((a.requests(), b.requests()), (0, 0));
    let reads = (a.tip_reads(), b.tip_reads());
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, REPLICA_SAME_INSTANCE);
    assert_eq!(
        (a.tip_reads(), b.tip_reads()),
        reads,
        "no request once refused"
    );
    assert_eq!((a.requests(), b.requests()), (0, 0));
}

/// An instance id that cannot be read (a peer of an older build, or not ours at all): the
/// item is refused, never compared, even when the answers would be equal.
#[tokio::test]
async fn t2_an_unread_instance_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let mut b = Side::new(&[100], account("1.5"));
    b.instance = None;
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, REPLICA_IDENTITY_UNREAD);
    assert_eq!((a.requests(), b.requests()), (0, 0));
}

/// Ours answered its tip but no tip could be read from it (its own read cut by the request
/// deadline during a storage stall): `replica-identity-unread-ours` (not compared in the hourly
/// check), not the setup fault `replica-identity-unread`; nothing compared.
#[tokio::test]
async fn t2_ours_tip_unread_is_its_own_class() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Side::new(&[100], account("1.5"));
    let b = Side::new(&[100], account("1.5"));
    a.no_tip = true;
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, REPLICA_IDENTITY_UNREAD_OURS);
    let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
    assert!(note.contains("ours' tip unread"), "{note}");
    assert!(note.contains("no lastBlockHeight"), "{note}");
    assert_eq!((a.requests(), b.requests()), (0, 0));
}

/// The peer answered its tip but no tip could be read from it: `replica-identity-unread-peer`
/// (peer-error in the hourly check), nothing compared.
#[tokio::test]
async fn t2_peer_tip_unread_is_its_own_class() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let mut b = Side::new(&[100], account("1.5"));
    b.no_tip = true;
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, REPLICA_IDENTITY_UNREAD_PEER);
    let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
    assert!(note.contains("the peer's tip unread"), "{note}");
    assert_eq!((a.requests(), b.requests()), (0, 0));
}

/// A difference while the peer reports another build: `peer-not-our-build`, not
/// `replica-diff`; equal answers across builds stay a match.
#[tokio::test]
async fn t2_a_peer_of_another_build_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let mut b = Side::new(&[100], account("1.50"));
    b.version = "0.2.0";
    let ctx = replica_ctx(a, b, dir.path()).await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, PEER_NOT_OUR_BUILD);
    let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
    assert!(note.contains("builds differ: A 0.1.0, B 0.2.0"), "{note}");
    let mut b = Side::new(&[100], account("1.5"));
    b.version = "0.2.0";
    let ctx = replica_ctx(Side::new(&[100], account("1.5")), b, dir.path()).await;
    assert_eq!(replay(&ctx).await.1[0].class, "match");
}

/// The peer far behind ours: the clamp drops every row of a recent-rows page on both sides,
/// so the pages compare equal; with the tips more than the skew limit apart that is
/// `replica-tip-skew`, not `match`.
#[tokio::test]
async fn t2_a_wide_tip_gap_is_not_a_match() {
    let dir = tempfile::tempdir().unwrap();
    let rows = |top: u64| {
        move |_h: u64| {
            let edges: Vec<Value> = (0..4)
                .map(|i| json!({"cursor": format!("c{}", top - i), "node": {"height": top - i}}))
                .collect();
            Some(json!({"data": {"blocks": {"edges": edges,
                "pageInfo": {"hasNextPage": true, "endCursor": format!("c{}", top - 3)}}}}))
        }
    };
    let ctx = replica_ctx(
        Side::new(&[200], rows(199)),
        Side::new(&[100], rows(99)),
        dir.path(),
    )
    .await;
    let doc = "query Q($accountName: String!) { blocks: transactions(accountName: $accountName) \
        { edges { cursor node { height } } pageInfo { hasNextPage endCursor } } }";
    let mut vars = serde_json::Map::new();
    vars.insert("accountName".into(), json!("k:abc"));
    let (_, out) = crate::graphql::replay_one(&ctx, doc, None, vars).await;
    assert_eq!(out[0].class, REPLICA_TIP_SKEW, "{:?}", out[0].record);
    let note = out[0].record.as_ref().unwrap().note.clone().unwrap();
    assert!(note.contains("100 blocks apart"), "{note}");
}

/// An account above the oracle's ceiling skips only the oracle pair: the peer pair still
/// compares the item, and the item is not marked skipped.
#[tokio::test]
async fn t2_the_oracle_ceiling_skips_only_the_oracle_pair() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = pairs_ctx(
        Side::new(&[100], account("1.5")),
        Side::new(&[100], account("1.50")),
        r#"[["a", "oracle"], ["a", "peer"]]"#,
        "[targets.oracle]\nurl = \"{bu}\"\nkind = \"graphql_oracle\"\nmax_height = 50\nrate_rps = 1000.0",
        dir.path(),
    )
    .await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None, "{out:?}");
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].class, NODE_UNDECIDED);
    assert_eq!(out[0].record.as_ref().unwrap().b_target, "peer");
}

/// A GraphQL A paired with the native API is not replayed: no GraphQL document goes to a B
/// that is not a GraphQL server, whatever the operation's kind.
#[tokio::test]
async fn t2_a_native_b_gets_no_graphql_replay() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = pairs_ctx(
        Side::new(&[100], account("1.5")),
        Side::new(&[100], account("1.5")),
        r#"[["a", "native"]]"#,
        "[targets.native]\nurl = \"{bu}\"\nkind = \"kda_indexer_native\"\nrate_rps = 1000.0",
        dir.path(),
    )
    .await;
    for doc in [
        "query Q($height: Int) { block(height: $height) { hash } }",
        "query { pactQuery(pactQuery: [{code: \"(+ 1 2)\", chainId: \"0\"}]) { status result } }",
    ] {
        let (skip, out) = crate::graphql::replay_one(&ctx, doc, None, serde_json::Map::new()).await;
        assert_eq!((skip, out.len()), (Some("no-pair"), 0), "{doc}: {out:?}");
    }
}

/// The day's diff log lines in `dir` (`diffs-*.jsonl`).
fn diff_log_lines(dir: &std::path::Path) -> Vec<Value> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if name.starts_with("diffs-") && name.ends_with(".jsonl") {
            let text = std::fs::read_to_string(e.path()).unwrap();
            for l in text.lines() {
                assert!(
                    l.len() <= crate::report::MAX_RECORD_BYTES,
                    "a line past the cap"
                );
                out.push(serde_json::from_str(l).unwrap());
            }
        }
    }
    out
}

/// A GraphQL replay's records go to the diff log in full, as the REST replay's do: the
/// referee's reason (the record's note, which the hourly report trims to 600 chars) is
/// checkable afterwards. A match writes no line. RED (no line) with the append removed.
#[tokio::test]
async fn graphql_replay_records_are_kept_in_the_diff_log() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = replica_ctx(
        Side::new(&[100], account("1.5")),
        Side::new(&[100], account("1.50")),
        dir.path(),
    )
    .await;
    let (_, out) = replay(&ctx).await;
    let rec = out[0].record.as_ref().unwrap();
    let lines = diff_log_lines(dir.path());
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["class"], json!(out[0].class));
    assert_eq!(lines[0]["note"], json!(rec.note), "the whole note");
    assert_eq!(lines[0]["diff"], serde_json::to_value(&rec.diff).unwrap());

    let dir = tempfile::tempdir().unwrap();
    let ctx = replica_ctx(
        Side::new(&[100], account("1.5")),
        Side::new(&[100], account("1.5")),
        dir.path(),
    )
    .await;
    let (_, out) = replay(&ctx).await;
    assert_eq!(out[0].class, "match");
    assert!(diff_log_lines(dir.path()).is_empty());
}

/// A client document with inline arguments under aliases (`a0:`, `a1:`, ... of
/// `fungibleAccountsByPublicKey`, no variables) is a bounded question: the peer pair compares
/// it as sent (equal: `match`; different: a record at the alias's path), where it was
/// skipped as `tip-only` before.
#[tokio::test]
async fn t2_an_aliased_literal_document_is_compared_on_the_peer_pair() {
    const ALIASED: &str = r#"{ a0: fungibleAccountsByPublicKey(publicKey:"00aa", fungibleName:"coin"){ accountName } a1: fungibleAccountsByPublicKey(publicKey:"cc01", fungibleName:"coin"){ accountName } }"#;
    let rows = |second: &'static str| {
        move |_h: u64| {
            Some(
                json!({"data": {"a0": [], "a1": [{"accountName": "k:cc01"}, {"accountName": second}]}}),
            )
        }
    };
    for (b_second, class) in [("named", "match"), ("other", NODE_UNDECIDED)] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (
            Side::new(&[100], rows("named")),
            Side::new(&[100], rows(b_second)),
        );
        let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
        let (skip, out) =
            crate::graphql::replay_one(&ctx, ALIASED, None, serde_json::Map::new()).await;
        assert_eq!(skip, None, "{out:?}");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].class, class, "{:?}", out[0].record);
        assert_eq!((a.requests(), b.requests()), (1, 1));
        if class != "match" {
            let r = out[0].record.as_ref().unwrap();
            assert!(
                r.diff.iter().all(|e| e.path.starts_with("/data/a1/")),
                "{:?}",
                r.diff
            );
        }
    }
}

/// A replay config with ours (`a`), a peer and a stock oracle (`stock`), all mocks, compared on
/// the `pairs` given.
pub(super) async fn stock_ctx(
    a: Side,
    peer: Side,
    stock: Side,
    pairs: &str,
    dir: &std::path::Path,
) -> Ctx {
    let nu = node_server(NodeMock::default()).await;
    let (au, pu, su) = (
        side_gql(a).await,
        side_gql(peer).await,
        side_gql(stock).await,
    );
    let allow =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compare/allowlist.toml");
    let cfg: CompareConfig = toml::from_str(&format!(
        r#"
network = "mainnet01"
pairs = {pairs}
follow_depth = 0
allowlist = {allow:?}
out_dir = {dir:?}
[node]
url = "{nu}"
timeout_ms = 5000
[graphql]
own_ops_dir = "no-such-dir"
[targets.a]
url = "{au}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.peer]
url = "{pu}"
kind = "kda_indexer_graphql"
rate_rps = 1000.0
[targets.stock]
url = "{su}"
kind = "graphql_oracle"
rate_rps = 1000.0
"#
    ))
    .unwrap();
    Ctx::new(cfg).await.unwrap()
}

/// A document bounded only by inline literals never goes to the stock oracle: the oracle's
/// account guard and settle rules read only the variables, and stock may sit at another tip.
/// With a peer and a stock pair it is compared on the peer pair alone; with only the stock pair
/// it is not compared (`literal-peer-only`). The same question asked with a variable still
/// reaches stock.
#[tokio::test]
async fn t2_a_literal_document_skips_the_stock_pair_and_is_compared_on_the_peer() {
    const LITERAL: &str = r#"{ a0: fungibleAccountsByPublicKey(publicKey:"00aa", fungibleName:"coin"){ accountName } }"#;
    let body = |_h: u64| Some(json!({"data": {"a0": [{"accountName": "k:00aa"}]}}));
    let seen = |s: &Side| s.requests() + s.tip_reads();

    // Peer and stock pairs: only the peer pair compares it.
    let dir = tempfile::tempdir().unwrap();
    let (a, peer, stock) = (
        Side::new(&[100], body),
        Side::new(&[100], body),
        Side::new(&[100], body),
    );
    let both = r#"[["a", "peer"], ["a", "stock"]]"#;
    let ctx = stock_ctx(a.clone(), peer.clone(), stock.clone(), both, dir.path()).await;
    let (skip, out) =
        crate::graphql::replay_one_tagged(&ctx, LITERAL, None, serde_json::Map::new()).await;
    assert_eq!(skip, None, "{out:?}");
    let pairs: Vec<&str> = out.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(pairs, ["a/peer"]);
    assert_eq!(out[0].1.class, "match");
    assert_eq!(peer.requests(), 1);
    assert_eq!(seen(&stock), 0, "stock was asked a literal document");

    // Only the stock pair: not compared, and stock is not asked.
    let dir = tempfile::tempdir().unwrap();
    let (a, peer, stock) = (
        Side::new(&[100], body),
        Side::new(&[100], body),
        Side::new(&[100], body),
    );
    let only = r#"[["a", "stock"]]"#;
    let ctx = stock_ctx(a.clone(), peer.clone(), stock.clone(), only, dir.path()).await;
    let (skip, out) = crate::graphql::replay_one(&ctx, LITERAL, None, serde_json::Map::new()).await;
    assert_eq!(skip, Some("literal-peer-only"), "{out:?}");
    assert!(out.is_empty());
    assert_eq!(seen(&stock), 0, "stock was asked a literal document");
    assert_eq!(seen(&a), 0);

    // The variable form of a bounded question still reaches stock on the same pair.
    let dir = tempfile::tempdir().unwrap();
    let block = |_h: u64| Some(json!({"data": {"block": {"hash": "h5"}}}));
    let (a, peer, stock) = (
        Side::new(&[100], block),
        Side::new(&[100], block),
        Side::new(&[100], block),
    );
    let ctx = stock_ctx(a.clone(), peer.clone(), stock.clone(), only, dir.path()).await;
    let mut vars = serde_json::Map::new();
    vars.insert("height".into(), json!(5));
    let (skip, out) = crate::graphql::replay_one(
        &ctx,
        "query Q($height: Int!) { block(height: $height) { hash } }",
        None,
        vars,
    )
    .await;
    assert_eq!(skip, None, "{out:?}");
    assert_eq!(out.len(), 1);
    assert!(seen(&stock) > 0, "stock was not asked the variable form");
}
