//! The stock allowlist: every shape the PR #100 review found reaching stock as a scan is left
//! out, and only the allowlisted lookups are planned.

use super::*;

const RK: &str = "lTjYomhACHE1zjaDYonuzTbftEuLzvHLMMA9w24HV9I";
const RK2: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

/// The review's setting: bound 5,000,000, ten confirmations.
fn bound() -> Bound {
    Bound::new(5_000_000, 10)
}

fn r(p: &str) -> Req {
    Req::rest(p)
}

fn g(q: &str, v: Value) -> Req {
    Req::gql(q, v)
}

/// Fails with every request of `reqs` that would still be planned (and sent to stock).
fn all_excluded(reqs: &[Req]) {
    let sent: Vec<String> = reqs
        .iter()
        .filter_map(|q| classify(q, bound()).ok().map(|p| format!("{:?}", p.req)))
        .collect();
    assert!(sent.is_empty(), "planned for stock: {sent:#?}");
}

#[test]
fn b1_empty_request_keys_and_hashes_are_excluded() {
    let ev = "edges { node { requestKey } }";
    all_excluded(&[
        g(
            &format!("{{ events(qualifiedEventName: \"no.such.mod0\", requestKey: \"\", first: 1) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            &format!("query Q($h: String) {{ events(moduleName: \"no.such.mod0\", blockHash: $h, first: 1) {{ {ev} }} }}"),
            json!({"h": ""}),
        ),
        g(
            "{ transfers(requestKey: \"\", accountName: \"k:abc\") { edges { node { amount } } } }",
            json!({}),
        ),
        g(
            "{ transactions(requestKey: \"\") { edges { node { hash } } } }",
            json!({}),
        ),
        g(
            &format!("{{ events(qualifiedEventName: \"coin.TRANSFER\", requestKey: \"{RK}\", minimumDepth: 1) {{ {ev} }} }}"),
            json!({}),
        ),
        g("{ transaction(requestKey: \"\") { hash } }", json!({})),
        g(
            "query Q($k: String!) { transaction(requestKey: $k) { hash } }",
            json!({"k": ""}),
        ),
        g(
            "query Q($k: String = \"\") { transaction(requestKey: $k) { hash } }",
            json!({}),
        ),
        g("{ block(hash: \"\") { hash } }", json!({})),
        g(
            "query Q($h: String!) { block(hash: $h) { hash } }",
            json!({"h": ""}),
        ),
        r("/txs/tx?requestkey="),
        r("/txs/txs?requestkey="),
        r("/txs/tx"),
    ]);
}

#[test]
fn b2_zero_and_inverted_heights_are_excluded() {
    let ev = "edges { node { requestKey } }";
    all_excluded(&[
        g(
            &format!("{{ events(moduleName: \"no.such.mod0\", minHeight: 1, maxHeight: 0, first: 1) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ events(moduleName: \"no.such.mod0\", minHeight: 0, maxHeight: 0, first: 1) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ events(moduleName: \"no.such.mod0\", maxHeight: 0, first: 1) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ events(qualifiedEventName: \"coin.TRANSFER\", maxHeight: 500) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            "{ transactions(accountName: \"k:abc\", minHeight: 1, maxHeight: 0) { totalCount edges { node { hash } } } }",
            json!({}),
        ),
        // blocksFromHeight with a zero or inverted range, or no end (stock reads 0 as unset).
        g(
            "{ blocksFromHeight(startHeight: 0, endHeight: 0, chainIds: [\"0\"]) { edges { node { hash } } } }",
            json!({}),
        ),
        g(
            "{ blocksFromHeight(startHeight: 100, endHeight: 0, chainIds: [\"0\"]) { edges { node { hash } } } }",
            json!({}),
        ),
        g(
            "{ blocksFromHeight(startHeight: 10, endHeight: 5, chainIds: [\"0\"]) { edges { node { hash } } } }",
            json!({}),
        ),
        g(
            "{ blocksFromHeight(startHeight: 4999990, chainIds: [\"0\"]) { edges { node { hash } } } }",
            json!({}),
        ),
        g(
            "query Q($s: Int!, $e: Int) { blocksFromHeight(startHeight: $s, endHeight: $e, chainIds: [\"0\"]) { edges { node { hash } } } }",
            json!({"s": 4_999_990, "e": null}),
        ),
    ]);
}

#[test]
fn b3_negative_and_duplicated_rest_parameters_are_excluded() {
    all_excluded(&[
        r("/txs/account/k:abc?minheight=-1&maxheight=4999000"),
        r("/txs/events?search=chips&minheight=-1"),
        r("/txs/events?search=chips&minheight=&minheight=5"),
        r("/txs/account/k:abc?maxheight=&maxheight=4999999&minheight=&minheight=1"),
        r(&format!("/txs/tx?requestkey={RK}&requestkey={RK2}")),
        r(&format!("/txs/tx?requestkey=&requestkey={RK}")),
        r(&format!("/txs/tx?requestkey={RK}&requestkey=")),
        r(&format!("/txs/txs?requestkey={RK}&limit=5")),
        r(&format!("/txs/tx?requestkey={RK}x")),
        r("/txs/tx?requestkey=not-a-request-key"),
        r(&format!("/txs/tx?request%6Bey={RK}")),
    ]);
}

#[test]
fn b4_events_windows_are_excluded_at_any_depth() {
    let ev = "edges { node { requestKey } }";
    all_excluded(&[
        g(
            &format!("{{ events(qualifiedEventName: \"coin.TRANSFER\", minHeight: 100000, maxHeight: 101000) {{ {ev} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ events(qualifiedEventName: \"coin.TRANSFER\", minHeight: 100000) {{ {ev} }} }}"),
            json!({}),
        ),
        // Recent and narrow: still not an index lookup on stock.
        g(
            &format!("{{ events(qualifiedEventName: \"coin.TRANSFER\", minHeight: 4999990, maxHeight: 5000000) {{ totalCount {ev} }} }}"),
            json!({}),
        ),
        r("/txs/events?modulename=coin&name=TRANSFER&minheight=4999990&maxheight=5000000"),
        r("/txs/account/k:abc?minheight=4999990&maxheight=5000000"),
        r("/txs/search?search=coin.transfer&minheight=4999990&maxheight=5000000"),
        r(&format!("/txs/events?requestkey={RK}")),
        r(&format!("/txs/events?blockhash={RK}")),
    ]);
}

#[test]
fn nested_lists_under_a_pinned_root_are_excluded() {
    all_excluded(&[
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ events {{ edges {{ node {{ requestKey }} }} }} }} }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ transfers(first: 1000) {{ totalCount }} }} }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ block {{ transactions {{ totalCount }} }} }} }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ hash transactions {{ totalCount }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ events {{ totalCount }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ parent {{ events {{ totalCount }} }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ minerAccount {{ balance }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ minerAccount {{ accountName chainId fungibleName }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ powHash }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ parent {{ powHash }} }} }}"),
            json!({}),
        ),
        g(
            "{ blocksFromHeight(startHeight: 4999990, endHeight: 4999990, chainIds: [\"0\"]) { edges { node { hash transactions { totalCount } } } } }",
            json!({}),
        ),
    ]);
}

#[test]
fn multi_root_documents_are_excluded() {
    all_excluded(&[
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ hash }} events(qualifiedEventName: \"coin.TRANSFER\") {{ totalCount }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ a: transaction(requestKey: \"{RK}\") {{ hash }} b: transaction(requestKey: \"{RK2}\") {{ hash }} }}"),
            json!({}),
        ),
        g(
            &format!("query {{ ...R transaction(requestKey: \"{RK}\") {{ hash }} }} fragment R on Query {{ events(qualifiedEventName: \"no.such.mod0\") {{ totalCount }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ hash }} lastBlockHeight }}"),
            json!({}),
        ),
    ]);
}

#[test]
fn aliases_fragments_and_extra_arguments_do_not_hide_a_shape() {
    all_excluded(&[
        // An alias named like an allowlisted root.
        g(
            "{ transaction: events(qualifiedEventName: \"no.such.mod0\") { totalCount } }",
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ hash height: transactions {{ totalCount }} }} }}"),
            json!({}),
        ),
        // A connection behind a named fragment and behind an inline fragment.
        g(
            &format!("query {{ block(hash: \"{RK}\") {{ ...F }} }} fragment F on Block {{ hash transactions {{ totalCount }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ block(hash: \"{RK}\") {{ ... on Block {{ events {{ totalCount }} }} }} }}"),
            json!({}),
        ),
        // The root itself behind a fragment, with a list in it.
        g(
            "query { ...R } fragment R on Query { events(qualifiedEventName: \"no.such.mod0\") { totalCount } }",
            json!({}),
        ),
        // Extra or repeated arguments on an allowlisted root.
        g(
            &format!("{{ transaction(requestKey: \"{RK}\", minimumDepth: 5) {{ hash }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"{RK}\", blockHash: \"{RK2}\") {{ hash }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"\", requestKey: \"{RK}\") {{ hash }} }}"),
            json!({}),
        ),
        // A key that is not a string, or not 43 base64url characters.
        g(
            "query Q($k: String!) { transaction(requestKey: $k) { hash } }",
            json!({"k": [RK]}),
        ),
        g(
            "{ transaction(requestKey: \"not-a-request-key\") { hash } }",
            json!({}),
        ),
        g("{ block(hash: \"not-a-hash\") { hash } }", json!({})),
    ]);
}

/// `Command.signers` is read by the transaction's primary key (stock's `getSigners` joins
/// `Signers` to `Transactions` on `t.id = $1`), and no `Signer` field has a resolver of its own.
#[test]
fn signers_and_canonical_are_allowed_and_cannot_fan_out() {
    let tx = |sel: &str| format!("{{ transaction(requestKey: \"{RK}\") {{ {sel} }} }}");
    let planned = |q: &str| classify(&g(q, json!({})), bound()).is_ok();
    // Every Signer field, the capability list and its two fields.
    assert!(planned(&tx(
        "cmd { signers { address id orderIndex pubkey scheme __typename clist { args name } } }"
    )));
    assert!(planned(&tx(
        "cmd { signers { pubkey clist { name args } } } result { ... on TransactionResult { block { canonical } } }"
    )));
    assert!(planned(&format!(
        "{{ block(hash: \"{RK}\") {{ canonical parent {{ canonical }} }} }}"
    )));
    // The same field twice is one selection (as GraphQL merges it).
    assert!(planned(&tx(
        "cmd { signers { pubkey } signers { clist { name } } }"
    )));

    let why = |q: String| classify(&g(&q, json!({})), bound()).unwrap_err();
    // An alias of `signers` (or of a Signer field) is fan-out: stock runs the lookup per key.
    assert!(
        why(tx("cmd { signers { pubkey } s2: signers { pubkey } }")).contains("twice (aliases)")
    );
    let fan = (0..40)
        .map(|i| format!("s{i}: signers {{ pubkey }}"))
        .collect::<String>();
    assert!(why(tx(&format!("cmd {{ {fan} }}"))).contains("twice (aliases)"));
    assert!(why(tx("cmd { signers { pubkey p2: pubkey } }")).contains("twice (aliases)"));
    assert!(
        why(tx("cmd { signers { clist { name } c2: clist { name } } }"))
            .contains("twice (aliases)")
    );
    assert!(why(tx("cmd { signers { clist { name n2: name } } }")).contains("twice (aliases)"));
    // Arguments and sub-selections on a leaf, and fields the schema does not have.
    assert!(why(tx("cmd { signers(first: 1) { pubkey } }")).contains("with arguments"));
    assert!(why(tx("cmd { signers { pubkey { x } } }")).contains("with a selection"));
    assert_eq!(
        why(tx("cmd { signers { publicKey } }")),
        "gql-transaction: selects Signer.publicKey (not on the stock allowlist)"
    );
    assert_eq!(
        why(tx("cmd { signers { clist { value } } }")),
        "gql-transaction: selects Capability.value (not on the stock allowlist)"
    );
    // Signer is not a root, and `canonical` stays off types that are not a Block.
    assert!(why(tx("signers { pubkey }")).contains("Transaction.signers"));
    assert!(why(tx("canonical")).contains("Transaction.canonical"));
}
