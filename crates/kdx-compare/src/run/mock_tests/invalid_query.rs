//! Ours' first-page 4xx `GRAPHQL_VALIDATION_FAILED` on a client document: explained
//! (`graphql-stock-invalid-query`) only when the document is invalid against the vendored
//! stock schema too and every error carries that code.

use super::*;
use crate::graphql::{FIRST_PAGE_FAULT_PATH, STOCK_INVALID_QUERY_PATH};

/// Ours answering every GraphQL request HTTP 400 with `errors` coded `codes`, no data.
async fn ours_400(codes: &[&str]) -> String {
    use axum::http::StatusCode;
    let errors: Vec<Value> = codes
        .iter()
        .map(|c| json!({"message": format!("refused ({c})"), "extensions": {"code": c}}))
        .collect();
    let app =
        Router::new().route(
            "/graphql",
            post(move || {
                let errors = errors.clone();
                async move {
                    (StatusCode::BAD_REQUEST, Json(json!({ "errors": errors }))).into_response()
                }
            }),
        );
    format!("{}graphql", serve(app).await)
}

/// The gql/node replay of `query` against ours answering 400 with `codes`: the class and the
/// diff paths.
async fn replay(query: &str, codes: &[&str]) -> (String, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let au = ours_400(codes).await;
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &au).await;
    let op = crate::graphql::parse_op("client", query, true).unwrap();
    let o = ctx
        .gql_node_replay(&ctx.targets["a"], &op, &serde_json::Map::new())
        .await
        .expect("networkInfo gets a node check");
    let paths = o
        .record
        .as_ref()
        .map(|r| r.diff.iter().map(|e| e.path.clone()).collect())
        .unwrap_or_default();
    (o.class, paths)
}

/// `{ networkInfo { version } }` (stock has `apiVersion`, no `version`), refused 400
/// `GRAPHQL_VALIDATION_FAILED`: the allowlisted stock-invalid-query hit, not a first-page fault.
#[tokio::test]
async fn an_invalid_field_refused_at_validation_is_allowlisted() {
    let (class, paths) = replay(
        "{ networkInfo { version } }",
        &["GRAPHQL_VALIDATION_FAILED"],
    )
    .await;
    assert_eq!(class, "allowlisted", "{paths:?}");
    assert_eq!(paths, [STOCK_INVALID_QUERY_PATH]);
}

/// A document valid against the stock schema that ours refuses 400 at validation is ours'
/// fault: the unexplained first-page fault.
#[tokio::test]
async fn a_valid_query_refused_400_stays_unexplained() {
    let (class, paths) = replay(
        "{ networkInfo { apiVersion } }",
        &["GRAPHQL_VALIDATION_FAILED"],
    )
    .await;
    assert_eq!(class, "diff", "{paths:?}");
    assert_eq!(paths, [FIRST_PAGE_FAULT_PATH]);
}

/// A document of one of our extensions (stock's `NetworkInfo` has no `numberOfChains`) that
/// ours refuses is a broken build: the unexplained first-page fault, on the node pair and on
/// the stock pair.
#[tokio::test]
async fn a_refused_extension_query_stays_unexplained() {
    let q = "{ networkInfo { numberOfChains } }";
    let (class, paths) = replay(q, &["GRAPHQL_VALIDATION_FAILED"]).await;
    assert_eq!(class, "diff", "{paths:?}");
    assert_eq!(paths, [FIRST_PAGE_FAULT_PATH]);

    let dir = tempfile::tempdir().unwrap();
    let au = ours_400(&["GRAPHQL_VALIDATION_FAILED"]).await;
    let ctx = gql_ctx_at(NodeMock::default(), dir.path(), &au).await;
    let op = crate::graphql::parse_op("client", q, true).unwrap();
    let (a, b) = (&ctx.targets["a"], &ctx.targets["b"]);
    let o = ctx
        .gql_vs_oracle(a, b, &op, &serde_json::Map::new(), u64::MAX)
        .await;
    assert_eq!(o.class, "diff", "{:?}", o.record);
}

/// An invalid document whose refusal mixes codes (or carries none) stays the unexplained
/// first-page fault.
#[tokio::test]
async fn mixed_or_missing_codes_stay_unexplained() {
    for codes in [
        &["GRAPHQL_VALIDATION_FAILED", "BAD_USER_INPUT"][..],
        &["BAD_USER_INPUT"][..],
        &[][..],
    ] {
        let (class, paths) = replay("{ networkInfo { version } }", codes).await;
        assert_eq!(class, "diff", "{codes:?}: {paths:?}");
        assert_eq!(paths, [FIRST_PAGE_FAULT_PATH], "{codes:?}");
    }
}
