//! The GraphQL replica pair in replay (`graphql_replica.rs`): ours and a peer of our build,
//! both mocked. Each side answers the tip reading from its own list of tips (the k-th reading
//! the k-th tip, the last one repeating) and every other request from its body at the tip it
//! last showed.

use super::*;
use crate::graphql_replica::{PEER_ERROR, REPLICA_DIFF, REPLICA_TIP_UNSETTLED, TIP_QUERY};

/// One mocked side: its tips in turn, its version, and its answer at a tip (`None`: HTTP 503).
#[derive(Clone)]
struct Side {
    tips: Vec<u64>,
    version: &'static str,
    body: Arc<dyn Fn(u64) -> Option<Value> + Send + Sync>,
    /// (tip readings, other requests) so far.
    seen: Arc<Mutex<(usize, usize)>>,
}

impl Side {
    fn new(tips: &[u64], body: impl Fn(u64) -> Option<Value> + Send + Sync + 'static) -> Side {
        Side {
            tips: tips.to_vec(),
            version: "0.1.0",
            body: Arc::new(body),
            seen: Arc::default(),
        }
    }

    fn requests(&self) -> usize {
        self.seen.lock().unwrap().1
    }
}

async fn side_gql(s: Side) -> String {
    let app = Router::new().route(
        "/graphql",
        post(move |Json(req): Json<Value>| {
            let s = s.clone();
            async move {
                let mut seen = s.seen.lock().unwrap();
                let tip_at = |k: usize| s.tips[k.min(s.tips.len() - 1)];
                if req["query"].as_str() == Some(TIP_QUERY) {
                    let h = tip_at(seen.0);
                    seen.0 += 1;
                    let v = json!({"data": {"lastBlockHeight": h,
                        "networkInfo": {"totalDifficulty": h * 7},
                        "graphConfiguration": {"version": s.version}}});
                    return Json(v).into_response();
                }
                seen.1 += 1;
                let h = tip_at(seen.0.saturating_sub(1));
                match (s.body)(h) {
                    Some(v) => Json(v).into_response(),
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

/// A difference with both sides on one stable tip: `replica-diff`, unexplained, no
/// allowlist id, not re-checked; a build difference is named in the note.
#[tokio::test]
async fn t2_a_real_difference_stays_unexplained() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[100], account("1.5"));
    let mut b = Side::new(&[100], account("1.50"));
    b.version = "0.2.0";
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    let o = &out[0];
    assert_eq!(o.class, REPLICA_DIFF);
    assert!(o.allowlist_ids.is_empty());
    let r = o.record.as_ref().expect("record");
    assert_eq!(r.allowlisted, None);
    assert_eq!(r.b_target, "peer");
    assert_eq!(
        r.diff.iter().map(|e| e.path.as_str()).collect::<Vec<_>>(),
        ["/data/fungibleAccount/totalBalance"]
    );
    let note = r.note.as_deref().unwrap_or_default();
    assert!(note.contains("builds differ: A 0.1.0, B 0.2.0"), "{note}");
    assert_eq!(r.a_tip_height, Some(100));
    assert_eq!(
        (a.requests(), b.requests()),
        (1, 1),
        "a stable diff is not re-checked"
    );
}

/// The peer one block behind when the request reached it, caught up right after: the count
/// differs, the tips moved, the re-check at the common tip finds the answers equal.
#[tokio::test]
async fn t2_a_tip_moving_difference_rechecks_and_settles() {
    let dir = tempfile::tempdir().unwrap();
    let a = Side::new(&[101], account("1.5"));
    let b = Side::new(&[100, 101], account("1.5"));
    let ctx = replica_ctx(a.clone(), b.clone(), dir.path()).await;
    let (skip, out) = replay(&ctx).await;
    assert_eq!(skip, None);
    assert_eq!(out[0].class, "match", "{:?}", out[0].record);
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
