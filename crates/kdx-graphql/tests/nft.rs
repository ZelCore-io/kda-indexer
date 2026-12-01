//! `NonFungibleTokenBalance.guard` and `.info` answer from `NftDetails`; a holding with
//! no usable details gets an error on that field only, never a `null` account.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use kdx_api::{Api, ApiSettings, Store, TipWatch};
use kdx_graphql::{build_schema, router, GraphqlSettings};
use kdx_hot::nft::{self, HolderDetails, TokenDetails};
use kdx_hot::HotDict;
use kdx_types::{DictKind, DictMut};
use serde_json::{json, Value};
use tower::ServiceExt;

const V2: &str = "marmalade-v2.ledger";
const V1: &str = "marmalade.ledger";

/// One holder with four holdings at height 10:
/// - `t:1` (v2): guard and info read at 20;
/// - `t:2` (v2): nothing read yet;
/// - `t:3` (v1): guard read at 5, before the row moved (stale), and info stored undefined by
///   a binary that read v1 info with `get-token-info` (served `null` until the fill re-reads it);
/// - `t:4` (v2): the node had no ledger row, and its info call failed.
async fn answer(q: &str) -> Value {
    answer_with(q, GraphqlSettings::default()).await
}

async fn answer_with(q: &str, gql: GraphqlSettings) -> Value {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    {
        let mut txn = hot.rw().unwrap();
        let mut dict = HotDict::load(&txn).unwrap();
        let a = dict.intern(DictKind::Account, "k:holder");
        let v2 = dict.intern(DictKind::Module, V2);
        let v1 = dict.intern(DictKind::Module, V1);
        dict.persist(&mut txn).unwrap();
        let guard = r#"{"keys":["k1"],"pred":"keys-all"}"#;
        for (ledger, t) in [(v2, "t:1"), (v2, "t:2"), (v1, "t:3"), (v2, "t:4")] {
            nft::upsert_event(&mut txn, a, t, 0, ledger, 10, "1.0").unwrap();
        }
        let key = |ledger, t: &str| nft::nft_key(a, ledger, &nft::token_hash(t), 0);
        let holder = |status, as_of, guard: &str| HolderDetails {
            status,
            as_of,
            guard: guard.into(),
        };
        let k = key(v2, "t:1");
        nft::put_holder_details(&mut txn, &k, &holder(nft::DETAIL_FOUND, 20, guard)).unwrap();
        let info = TokenDetails {
            status: nft::DETAIL_FOUND,
            as_of: 20,
            precision: 0,
            supply: "1.0".into(),
            uri: "ipfs://x".into(),
        };
        nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &info).unwrap();
        let k = key(v1, "t:3");
        nft::put_holder_details(&mut txn, &k, &holder(nft::DETAIL_FOUND, 5, guard)).unwrap();
        let undefined = TokenDetails::empty(nft::DETAIL_UNDEFINED, 10);
        nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &undefined).unwrap();
        let k = key(v2, "t:4");
        nft::put_holder_details(&mut txn, &k, &holder(nft::DETAIL_ABSENT, 10, "")).unwrap();
        let failed = TokenDetails::empty(nft::DETAIL_FAILED, 10);
        nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &failed).unwrap();
        txn.commit().unwrap();
    }
    serve(&d, hot, q, gql).await
}

async fn serve(
    d: &tempfile::TempDir,
    hot: Arc<kdx_hot::HotStore>,
    q: &str,
    gql: GraphqlSettings,
) -> Value {
    let store = Arc::new(Store::open(hot, d.path()).unwrap());
    let settings = ApiSettings {
        network: "mainnet01".into(),
        deadline: Duration::from_secs(5),
        max_in_flight: 16,
        max_body_bytes: 8 << 20,
        v1txs_max_body_bytes: 8 << 20,
        v1txs_deadline: std::time::Duration::from_secs(30),
        rate_per_ip: 20,
        rate_burst: 40,
        trusted_proxies: Vec::new(),
        read_threads: 2,
        ready_max_lag: 10,
        max_event_lists: 64,
        heavy_waiting_per_client: 32,
    };
    let st = Api::new(store, settings, TipWatch::default()).state();
    let app = router(build_schema(st.clone(), gql, None)).with_state(st);
    let req = Request::post("/graphql")
        .header("content-type", "application/json")
        .body(Body::from(json!({ "query": q }).to_string()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn nft_guard_and_info_resolve_and_missing_details_error_per_field() {
    let v = answer(
        "{ nonFungibleAccount(accountName: \"k:holder\") { accountName \
           nonFungibleTokenBalances { tokenId version balance \
             guard { raw ... on KeysetGuard { keys predicate } } \
             info { precision supply uri } } } }",
    )
    .await;
    let acct = &v["data"]["nonFungibleAccount"];
    assert_eq!(acct["accountName"], "k:holder", "{v}");
    let items = acct["nonFungibleTokenBalances"].as_array().unwrap();
    assert_eq!(items.len(), 4, "{v}");
    let at = |t: &str| {
        items
            .iter()
            .position(|i| i["tokenId"] == t)
            .unwrap_or_else(|| panic!("{t} missing: {v}"))
    };
    // Read details answer.
    let i1 = &items[at("t:1")];
    assert_eq!(i1["guard"]["keys"], json!(["k1"]), "{v}");
    assert_eq!(i1["guard"]["predicate"], "keys-all");
    assert_eq!(i1["guard"]["raw"], r#"{"keys":["k1"],"pred":"keys-all"}"#);
    assert_eq!(
        i1["info"],
        json!({"precision": 0, "supply": 1, "uri": "ipfs://x"})
    );
    // Stale details are served; a v1 token's undefined info is `null` with no error.
    let i3 = &items[at("t:3")];
    assert_eq!(
        (i3["version"].as_str(), &i3["guard"]["keys"]),
        (Some("v1"), &json!(["k1"]))
    );
    assert_eq!(i3["info"], Value::Null);
    // Missing and unusable details: an empty guard and a null info beside a per-field error.
    for t in ["t:2", "t:4"] {
        let i = &items[at(t)];
        assert_eq!(i["guard"]["raw"], "", "{v}");
        assert!(i["guard"].get("keys").is_none(), "not a KeysetGuard: {v}");
        assert_eq!(i["info"], Value::Null);
        assert_eq!(i["balance"], 1);
    }
    let errors = v["errors"].as_array().unwrap();
    let paths: Vec<(Value, String)> = errors
        .iter()
        .map(|e| {
            assert_eq!(e["extensions"]["code"], "NOT_AVAILABLE", "{e}");
            (e["path"].clone(), e["message"].as_str().unwrap().to_owned())
        })
        .collect();
    assert_eq!(paths.len(), 4, "{v}");
    let msg = |t: &str, f: &str| {
        let p = json!(["nonFungibleAccount", "nonFungibleTokenBalances", at(t), f]);
        paths
            .iter()
            .find(|(x, _)| *x == p)
            .map(|(_, m)| m.clone())
            .unwrap_or_else(|| panic!("no error at {p}: {v}"))
    };
    assert!(msg("t:2", "guard").ends_with("not read from the node yet"));
    assert!(msg("t:2", "info").ends_with("not read from the node yet"));
    assert!(msg("t:4", "guard").ends_with("the ledger has no such row"));
    assert!(msg("t:4", "info").ends_with("could not be used"));

    // The chain view answers the same way.
    let v = answer(
        "{ nonFungibleChainAccount(accountName: \"k:holder\", chainId: \"0\") { chainId \
           nonFungibleTokenBalances { tokenId guard { raw } } } }",
    )
    .await;
    let items = v["data"]["nonFungibleChainAccount"]["nonFungibleTokenBalances"]
        .as_array()
        .unwrap_or_else(|| panic!("{v}"));
    assert_eq!(items.len(), 4);
    assert_eq!(v["errors"].as_array().map(Vec::len), Some(2), "{v}");
}

/// An account's holdings are all returned, as stock returns them (up to
/// the 1,000-row safety cap), not cut at `max_page`.
#[tokio::test]
async fn holdings_are_not_cut_at_max_page() {
    let gql = GraphqlSettings {
        max_page: 2,
        ..GraphqlSettings::default()
    };
    let v = answer_with(
        "{ nonFungibleAccount(accountName: \"k:holder\") { nonFungibleTokenBalances { tokenId } } }",
        gql,
    )
    .await;
    let items = v["data"]["nonFungibleAccount"]["nonFungibleTokenBalances"]
        .as_array()
        .map(Vec::len);
    assert_eq!(items, Some(4), "{v}");
}

/// `n` holdings of `k:big` on chain 0 (no details read: select `tokenId` only).
async fn big_holder(n: usize, q: &str) -> Value {
    big_holder_with_zeros(n, 0, q).await
}

/// `n` holdings of `k:big` on chain 0 (`t:0`..) and `zeros` zero balances (`z:0`..) whose
/// guards and token info the fill has read.
async fn big_holder_with_zeros(n: usize, zeros: usize, q: &str) -> Value {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    {
        let mut txn = hot.rw().unwrap();
        let mut dict = HotDict::load(&txn).unwrap();
        let a = dict.intern(DictKind::Account, "k:big");
        let v2 = dict.intern(DictKind::Module, V2);
        dict.persist(&mut txn).unwrap();
        for i in 0..n {
            nft::upsert_event(&mut txn, a, &format!("t:{i}"), 0, v2, 10, "1.0").unwrap();
        }
        for i in 0..zeros {
            let t = format!("z:{i}");
            nft::upsert_event(&mut txn, a, &t, 0, v2, 10, "0.0").unwrap();
            let k = nft::nft_key(a, v2, &nft::token_hash(&t), 0);
            let h = HolderDetails {
                status: nft::DETAIL_FOUND,
                as_of: 20,
                guard: r#"{"keys":["k1"],"pred":"keys-all"}"#.into(),
            };
            nft::put_holder_details(&mut txn, &k, &h).unwrap();
            let info = TokenDetails {
                status: nft::DETAIL_FOUND,
                as_of: 20,
                precision: 0,
                supply: "1.0".into(),
                uri: "ipfs://z".into(),
            };
            nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &info).unwrap();
        }
        txn.commit().unwrap();
    }
    serve(&d, hot, q, GraphqlSettings::default()).await
}

/// Holdings are served up to 10,000; above it the first 10,000 come with
/// a partial-data `LIMIT` error named `nft_holdings` at the field, never cut silently.
#[tokio::test]
async fn holdings_over_the_cap_are_served_with_a_limit_error() {
    let max = kdx_graphql::MAX_NFT_HOLDINGS;
    assert_eq!(max, 10_000);
    let q = "{ nonFungibleAccount(accountName: \"k:big\") { accountName \
             nonFungibleTokenBalances { tokenId } \
             chainAccounts { nonFungibleTokenBalances { tokenId } } } }";
    let v = big_holder(max, q).await;
    let acct = &v["data"]["nonFungibleAccount"];
    assert_eq!(
        acct["nonFungibleTokenBalances"].as_array().map(Vec::len),
        Some(max)
    );
    assert!(v.get("errors").is_none(), "{}", v["errors"]);
    let v = big_holder(max + 1, q).await;
    let acct = &v["data"]["nonFungibleAccount"];
    assert_eq!(acct["accountName"], "k:big");
    assert_eq!(
        acct["nonFungibleTokenBalances"].as_array().map(Vec::len),
        Some(max)
    );
    let errs = v["errors"].as_array().expect("a limit error");
    assert_eq!(errs.len(), 2, "{errs:?}");
    for e in errs {
        assert_eq!(e["extensions"]["code"], "LIMIT", "{e}");
        assert_eq!(e["extensions"]["limit"], "nft_holdings", "{e}");
    }
    assert_eq!(
        errs[0]["path"],
        json!(["nonFungibleAccount", "nonFungibleTokenBalances"])
    );
    assert_eq!(
        errs[1]["path"],
        json!([
            "nonFungibleAccount",
            "chainAccounts",
            0,
            "nonFungibleTokenBalances"
        ])
    );
}

/// Zero balances are listed as stock lists them: a row stays once a ledger event named the
/// account, at any balance, with its guard and info (marmalade v1's from `get-policy-info`).
/// An account whose rows are all zero answers its rows, not `null`; an account with no row
/// at all is `null`.
#[tokio::test]
async fn zero_balances_are_listed_and_v1_info_answers() {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    {
        let mut txn = hot.rw().unwrap();
        let mut dict = HotDict::load(&txn).unwrap();
        let a = dict.intern(DictKind::Account, "k:seller");
        let z = dict.intern(DictKind::Account, "k:sold-out");
        dict.intern(DictKind::Account, "k:none");
        let v2 = dict.intern(DictKind::Module, V2);
        let v1 = dict.intern(DictKind::Module, V1);
        dict.persist(&mut txn).unwrap();
        let guard = r#"{"keys":["k1"],"pred":"keys-all"}"#;
        let rows = [
            (a, v1, "t:held", "1.0", 1),
            (a, v1, "t:sold", "0.0", 1),
            (a, v2, "t:gone", "0.0", 2),
            (z, v1, "t:sold", "0.0", 1),
        ];
        for (acct, ledger, t, b, chain) in rows {
            nft::upsert_event(&mut txn, acct, t, chain, ledger, 10, b).unwrap();
            let k = nft::nft_key(acct, ledger, &nft::token_hash(t), chain);
            let h = HolderDetails {
                status: nft::DETAIL_FOUND,
                as_of: 20,
                guard: guard.into(),
            };
            nft::put_holder_details(&mut txn, &k, &h).unwrap();
            let info = TokenDetails {
                status: nft::DETAIL_FOUND,
                as_of: 20,
                precision: 0,
                supply: if t == "t:held" { "1" } else { "0" }.into(),
                uri: format!("data:https://a.example/,{t}"),
            };
            nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &info).unwrap();
        }
        txn.commit().unwrap();
    }
    let q = "{ a: nonFungibleAccount(accountName: \"k:seller\") { \
                 chainAccounts { chainId nonFungibleTokenBalances { tokenId } } \
                 nonFungibleTokenBalances { tokenId chainId balance version \
                   guard { ... on KeysetGuard { keys } } info { precision supply uri } } } \
             z: nonFungibleAccount(accountName: \"k:sold-out\") { \
                 nonFungibleTokenBalances { tokenId balance } } \
             c: nonFungibleChainAccount(accountName: \"k:seller\", chainId: \"2\") { \
                 nonFungibleTokenBalances { tokenId balance } } \
             n: nonFungibleAccount(accountName: \"k:none\") { accountName } }";
    let v = serve(&d, hot, q, GraphqlSettings::default()).await;
    assert!(v.get("errors").is_none(), "{v}");
    let items = v["data"]["a"]["nonFungibleTokenBalances"]
        .as_array()
        .unwrap();
    let mut got: Vec<(String, String, i64, String)> = items
        .iter()
        .map(|i| {
            assert_eq!(i["guard"]["keys"], json!(["k1"]), "{v}");
            (
                i["tokenId"].as_str().unwrap().to_owned(),
                i["chainId"].as_str().unwrap().to_owned(),
                i["balance"].as_i64().unwrap(),
                i["version"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("t:gone".into(), "2".into(), 0, "v2".into()),
            ("t:held".into(), "1".into(), 1, "v1".into()),
            ("t:sold".into(), "1".into(), 0, "v1".into()),
        ],
        "{v}"
    );
    let held = items.iter().find(|i| i["tokenId"] == "t:held").unwrap();
    assert_eq!(
        held["info"],
        json!({"precision": 0, "supply": 1, "uri": "data:https://a.example/,t:held"})
    );
    let chains: Vec<&str> = v["data"]["a"]["chainAccounts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["chainId"].as_str().unwrap())
        .collect();
    assert_eq!(
        chains,
        ["1", "2"],
        "a chain with only zero rows is listed: {v}"
    );
    assert_eq!(
        v["data"]["z"]["nonFungibleTokenBalances"],
        json!([{"tokenId": "t:sold", "balance": 0}]),
        "{v}"
    );
    assert_eq!(
        v["data"]["c"]["nonFungibleTokenBalances"],
        json!([{"tokenId": "t:gone", "balance": 0}]),
        "{v}"
    );
    assert_eq!(v["data"]["n"], Value::Null, "{v}");
}

/// Zero balances never put an account over the holdings cap: they are listed after the
/// positive holdings while the list stays within it, and the rest are left out with no
/// `LIMIT` error (an account whose positive holdings fit answers cleanly, as before). Positive
/// holdings over the cap answer as before: the first 10,000 and a `LIMIT` error.
#[tokio::test]
async fn zero_balances_fill_the_cap_but_never_cut_it() {
    let max = kdx_graphql::MAX_NFT_HOLDINGS;
    let q = "{ nonFungibleAccount(accountName: \"k:big\") { \
             nonFungibleTokenBalances { tokenId balance } } }";
    let v = big_holder_with_zeros(max - 3, 10, q).await;
    assert!(v.get("errors").is_none(), "{}", v["errors"]);
    let items = v["data"]["nonFungibleAccount"]["nonFungibleTokenBalances"]
        .as_array()
        .unwrap();
    assert_eq!(items.len(), max);
    let positive = items.iter().filter(|i| i["balance"] == 1).count();
    assert_eq!(positive, max - 3, "every positive holding is listed");
    assert!(
        items[..max - 3].iter().all(|i| i["balance"] == 1),
        "positive holdings come first"
    );
    assert!(items[max - 3..]
        .iter()
        .all(|i| i["balance"] == 0 && i["tokenId"].as_str().unwrap().starts_with("z:")));

    let v = big_holder_with_zeros(max + 1, 10, q).await;
    let items = v["data"]["nonFungibleAccount"]["nonFungibleTokenBalances"]
        .as_array()
        .unwrap();
    assert_eq!(items.len(), max);
    assert!(items.iter().all(|i| i["balance"] == 1), "no zero row");
    let errs = v["errors"].as_array().expect("a limit error");
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert_eq!(errs[0]["extensions"]["limit"], "nft_holdings");
}

/// The store right after the binary upgrade: zero balances have no guard row yet. Such a row
/// is not listed and adds no error; once the fill has read its guard and its token info answers
/// cleanly it is. A zero row whose v2 info has no usable row stays unlisted (even for a query
/// that asks no `info`: the rule is per row, not per query).
/// Marmalade v1 info: stored undefined (not read again yet) is `null`; a policy read that
/// failed or found no row answers stock's `{uri: "unknown", supply: 0, precision: 0}`; none
/// of them adds an error. A v2 info failure still answers `null` with `NOT_AVAILABLE`.
#[tokio::test]
async fn unread_zero_rows_are_hidden_and_v1_failures_answer_unknown() {
    let build = |read_zero: bool| {
        let d = tempfile::tempdir().unwrap();
        let g = kdx_hot::Geometry {
            max_gb: 1,
            growth_mb: 16,
        };
        let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
        let mut txn = hot.rw().unwrap();
        let mut dict = HotDict::load(&txn).unwrap();
        let a = dict.intern(DictKind::Account, "k:seller");
        let z = dict.intern(DictKind::Account, "k:sold-out");
        let v2 = dict.intern(DictKind::Module, V2);
        let v1 = dict.intern(DictKind::Module, V1);
        dict.persist(&mut txn).unwrap();
        let guard = r#"{"keys":["k1"],"pred":"keys-all"}"#;
        let found = |as_of| HolderDetails {
            status: nft::DETAIL_FOUND,
            as_of,
            guard: guard.into(),
        };
        // (account, ledger, token, balance, info status)
        let rows = [
            (a, v1, "t:held", "1.0", nft::DETAIL_UNDEFINED),
            (a, v1, "t:failed", "1.0", nft::DETAIL_FAILED),
            (a, v1, "t:absent", "1.0", nft::DETAIL_ABSENT),
            (a, v2, "t:v2failed", "1.0", nft::DETAIL_FAILED),
            (a, v1, "t:sold", "0.0", nft::DETAIL_FAILED),
            (z, v2, "t:gone", "0.0", nft::DETAIL_ABSENT),
        ];
        for (acct, ledger, t, b, info) in rows {
            nft::upsert_event(&mut txn, acct, t, 0, ledger, 10, b).unwrap();
            let k = nft::nft_key(acct, ledger, &nft::token_hash(t), 0);
            if b != "0.0" || read_zero {
                nft::put_holder_details(&mut txn, &k, &found(20)).unwrap();
            }
            let i = TokenDetails::empty(info, 10);
            nft::put_token_details(&mut txn, &nft::token_details_key_of(&k), &i).unwrap();
        }
        txn.commit().unwrap();
        (d, hot)
    };
    let q = "{ a: nonFungibleAccount(accountName: \"k:seller\") { \
                 nonFungibleTokenBalances { tokenId balance guard { raw } \
                   info { precision supply uri } } } \
             z: nonFungibleAccount(accountName: \"k:sold-out\") { \
                 nonFungibleTokenBalances { tokenId } } }";
    let unknown = json!({"precision": 0, "supply": 0, "uri": "unknown"});
    for read_zero in [false, true] {
        let (d, hot) = build(read_zero);
        let v = serve(&d, hot, q, GraphqlSettings::default()).await;
        let items = v["data"]["a"]["nonFungibleTokenBalances"]
            .as_array()
            .unwrap_or_else(|| panic!("{v}"));
        let info = |t: &str| {
            items
                .iter()
                .find(|i| i["tokenId"] == t)
                .map(|i| i["info"].clone())
        };
        assert_eq!(info("t:held"), Some(Value::Null), "{v}");
        assert_eq!(info("t:failed"), Some(unknown.clone()), "{v}");
        assert_eq!(info("t:absent"), Some(unknown.clone()), "{v}");
        assert_eq!(info("t:v2failed"), Some(Value::Null), "{v}");
        // Only the v2 info failure is an error, before and after the zero rows are read.
        let errors = v["errors"].as_array().unwrap();
        assert_eq!(errors.len(), 1, "{v}");
        assert_eq!(errors[0]["extensions"]["code"], "NOT_AVAILABLE");
        assert_eq!(errors[0]["path"][3], "info", "{v}");
        if read_zero {
            assert_eq!(items.len(), 5, "{v}");
            assert_eq!(info("t:sold"), Some(unknown.clone()), "{v}");
            assert_eq!(v["data"]["z"], Value::Null, "v2 info absent: {v}");
        } else {
            assert_eq!(items.len(), 4, "the unread zero row is not listed: {v}");
            assert_eq!(info("t:sold"), None, "{v}");
            assert_eq!(v["data"]["z"], Value::Null, "nothing listed yet: {v}");
        }
    }
}

/// Fix round 2 (owner rule: no `errors` entry on an answer that is clean today). A zero row is
/// listed only when every field it can be asked for answers with no error:
/// - guard read, info not stored (the info call hit a node timeout): not listed;
/// - guard failed, absent, or unparseable: not listed;
/// - v2 info failed, v1 info stored undefined (not settled): not listed;
/// - guard found and info found: listed; v1 info failed: listed with stock's `{unknown, 0, 0}`.
/// An account with positive rows and only unlistable zero rows answers exactly today's rows
/// with no error; one with only unlistable zero rows answers `null`, as today.
#[tokio::test]
async fn zero_rows_are_listed_only_when_every_field_answers_cleanly() {
    let d = tempfile::tempdir().unwrap();
    let g = kdx_hot::Geometry {
        max_gb: 1,
        growth_mb: 16,
    };
    let hot = Arc::new(kdx_hot::HotStore::open(&d.path().join("hot"), g).unwrap());
    {
        let mut txn = hot.rw().unwrap();
        let mut dict = HotDict::load(&txn).unwrap();
        let mixed = dict.intern(DictKind::Account, "k:mixed");
        let today = dict.intern(DictKind::Account, "k:today");
        let only = dict.intern(DictKind::Account, "k:only-unread");
        let v2 = dict.intern(DictKind::Module, V2);
        let v1 = dict.intern(DictKind::Module, V1);
        dict.persist(&mut txn).unwrap();
        let guard = r#"{"keys":["k1"],"pred":"keys-all"}"#;
        const NONE: u8 = 0;
        // (account, ledger, token, balance, holder status (NONE: no row), guard text,
        //  info status (NONE: no row))
        let rows = [
            (
                mixed,
                v2,
                "t:p",
                "1.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_FOUND,
            ),
            (
                mixed,
                v2,
                "t:ok",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_FOUND,
            ),
            (
                mixed,
                v1,
                "t:v1fb",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_FAILED,
            ),
            (
                mixed,
                v1,
                "t:v1ab",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_ABSENT,
            ),
            (mixed, v2, "t:noinfo", "0.0", nft::DETAIL_FOUND, guard, NONE),
            (
                mixed,
                v2,
                "t:gfail",
                "0.0",
                nft::DETAIL_FAILED,
                "",
                nft::DETAIL_FOUND,
            ),
            (
                mixed,
                v2,
                "t:gabs",
                "0.0",
                nft::DETAIL_ABSENT,
                "",
                nft::DETAIL_FOUND,
            ),
            (
                mixed,
                v2,
                "t:gbad",
                "0.0",
                nft::DETAIL_FOUND,
                "{",
                nft::DETAIL_FOUND,
            ),
            (
                mixed,
                v2,
                "t:v2fail",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_FAILED,
            ),
            (
                mixed,
                v1,
                "t:v1undef",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_UNDEFINED,
            ),
            (
                today,
                v2,
                "t:p",
                "1.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_FOUND,
            ),
            (today, v2, "t:noinfo", "0.0", nft::DETAIL_FOUND, guard, NONE),
            (
                today,
                v2,
                "t:gfail",
                "0.0",
                nft::DETAIL_FAILED,
                "",
                nft::DETAIL_FOUND,
            ),
            (
                today,
                v1,
                "t:v1undef",
                "0.0",
                nft::DETAIL_FOUND,
                guard,
                nft::DETAIL_UNDEFINED,
            ),
            (only, v2, "t:noinfo", "0.0", nft::DETAIL_FOUND, guard, NONE),
            (
                only,
                v2,
                "t:gabs",
                "0.0",
                nft::DETAIL_ABSENT,
                "",
                nft::DETAIL_FOUND,
            ),
        ];
        for (acct, ledger, t, b, hs, gt, is) in rows {
            nft::upsert_event(&mut txn, acct, t, 0, ledger, 10, b).unwrap();
            let k = nft::nft_key(acct, ledger, &nft::token_hash(t), 0);
            if hs != NONE {
                let h = HolderDetails {
                    status: hs,
                    as_of: 20,
                    guard: gt.into(),
                };
                nft::put_holder_details(&mut txn, &k, &h).unwrap();
            }
            let tk = nft::token_details_key_of(&k);
            if is == nft::DETAIL_FOUND {
                let info = TokenDetails {
                    status: is,
                    as_of: 20,
                    precision: 0,
                    supply: "1.0".into(),
                    uri: "ipfs://x".into(),
                };
                nft::put_token_details(&mut txn, &tk, &info).unwrap();
            } else if is != NONE {
                nft::put_token_details(&mut txn, &tk, &TokenDetails::empty(is, 20)).unwrap();
            }
        }
        txn.commit().unwrap();
    }
    let fields = "nonFungibleTokenBalances { tokenId balance chainId version \
                  guard { raw } info { precision supply uri } }";
    let q = format!(
        "{{ m: nonFungibleAccount(accountName: \"k:mixed\") {{ {fields} }} \
           t: nonFungibleAccount(accountName: \"k:today\") {{ {fields} }} \
           o: nonFungibleAccount(accountName: \"k:only-unread\") {{ {fields} }} \
           c: nonFungibleChainAccount(accountName: \"k:today\", chainId: \"0\") {{ {fields} }} }}"
    );
    let v = serve(&d, hot, &q, GraphqlSettings::default()).await;
    assert!(v.get("errors").is_none(), "no error anywhere: {v}");
    let tokens = |acct: &str| {
        let mut t: Vec<String> = v["data"][acct]["nonFungibleTokenBalances"]
            .as_array()
            .unwrap_or_else(|| panic!("{acct}: {v}"))
            .iter()
            .map(|i| i["tokenId"].as_str().unwrap().to_owned())
            .collect();
        // Positive rows first (one here), zero rows after in key (hash) order.
        assert_eq!(t[0], "t:p", "{v}");
        t[1..].sort();
        t
    };
    assert_eq!(tokens("m"), ["t:p", "t:ok", "t:v1ab", "t:v1fb"], "{v}");
    let row = |acct: &str, t: &str| {
        v["data"][acct]["nonFungibleTokenBalances"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["tokenId"] == t)
            .cloned()
            .unwrap()
    };
    let unknown = json!({"precision": 0, "supply": 0, "uri": "unknown"});
    assert_eq!(row("m", "t:v1fb")["info"], unknown, "{v}");
    assert_eq!(row("m", "t:v1ab")["info"], unknown, "{v}");
    assert_eq!(row("m", "t:v1fb")["version"], "v1", "{v}");
    assert_eq!(
        row("m", "t:ok")["info"],
        json!({"precision": 0, "supply": 1, "uri": "ipfs://x"}),
        "{v}"
    );
    assert_eq!(row("m", "t:ok")["balance"], 0, "{v}");
    // Exactly today's answer: the positive row only.
    for acct in ["t", "c"] {
        assert_eq!(tokens(acct), ["t:p"], "{acct}: {v}");
    }
    assert_eq!(v["data"]["o"], Value::Null, "{v}");
}
