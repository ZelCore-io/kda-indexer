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
            &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ transfers(first: 1000) {{ totalCount }} }} }} }} }}"),
            json!({}),
        ),
        g(
            &format!("{{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ events(last: 5) {{ totalCount }} }} }} }} }}"),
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

/// The explorer's transaction-page query, as the explorer sends it.
const EXPLORER: &str = "query Transaction($requestKey: String!, $first: Int, $transfersFirst2: Int) { transaction(requestKey: $requestKey) { hash cmd { meta { chainId creationTime gasLimit gasPrice sender ttl } networkId nonce payload { ... on ContinuationPayload { data pactId proof rollback step } ... on ExecutionPayload { code data } } signers { address clist { args name } id orderIndex pubkey scheme } } id orphanedTransactions { id hash } sigs { sig } result { ... on TransactionMempoolInfo { status } ... on TransactionResult { badResult block { chainId canonical height } continuation eventCount events(first: $first) { totalCount edges { node { moduleName name orderIndex parameterText qualifiedName requestKey } } } gas goodResult transactionId logs transfers(first: $transfersFirst2) { totalCount edges { node { amount crossChainTransfer { creationTime receiverAccount requestKey senderAccount block { canonical chainId } transaction { result { ... on TransactionResult { badResult goodResult } } } } moduleName receiverAccount requestKey senderAccount } } } } } } }";

fn explorer(vars: Value) -> Result<Pinned, String> {
    let mut v = json!({"requestKey": RK});
    v.as_object_mut()
        .unwrap()
        .extend(vars.as_object().unwrap().clone());
    classify(&g(EXPLORER, v), bound())
}

/// Stock reads a transaction's events and transfers by `events_transactionid_idx` and
/// `transfers_transactionid_idx` (all of that transaction's rows, sorted, then `first`),
/// `crossChainTransfer` by `transactiondetails_pactid_idx` (no `LIMIT`: the transactions that
/// share the pact id), and the counterpart's block and transaction by `Blocks` hash and
/// `Transfers_pkey`. The explorer page is allowed with `first` from 1 to 50 (or null); 50 is what it sends.
#[test]
fn explorer_transaction_query_is_allowed_with_a_bounded_first() {
    let p = explorer(json!({"first": 10, "transfersFirst2": 10})).unwrap();
    // The explorer's own values.
    assert!(explorer(json!({"first": 50, "transfersFirst2": 50})).is_ok());
    assert_eq!(p.family, "gql-transaction");
    assert_eq!(p.pins, ["requestKey"]);
    // 1 and 50 are the ends; null and absent are stock's default page of 20.
    assert!(explorer(json!({"first": 1, "transfersFirst2": 50})).is_ok());
    assert!(explorer(json!({})).is_ok());
    assert!(explorer(json!({"first": null, "transfersFirst2": null})).is_ok());
    // Each connection is checked on its own.
    for bad in [
        json!(0),
        json!(-1),
        json!(51),
        json!(1000),
        json!(1.5),
        json!("10"),
    ] {
        assert!(
            explorer(json!({"first": bad, "transfersFirst2": 10})).is_err(),
            "events first {bad}"
        );
        assert!(
            explorer(json!({"first": 10, "transfersFirst2": bad})).is_err(),
            "transfers first {bad}"
        );
    }
    let e = explorer(json!({"first": 51})).unwrap_err();
    assert_eq!(
        e,
        "gql-transaction: selects TxResult.events with first not 1 to 50"
    );
    assert!(explorer(json!({"first": 1000})).is_err());
}

#[test]
fn connection_arguments_are_first_only_and_resolved() {
    let tx = |sel: &str, vars: Value| {
        classify(
            &g(
                &format!("query Q($f: Int, $k: String = \"{RK}\") {{ transaction(requestKey: $k) {{ result {{ ... on TransactionResult {{ {sel} }} }} }} }}"),
                vars,
            ),
            bound(),
        )
    };
    // Inline and variable values, and the operation's default.
    assert!(tx("events(first: 5) { totalCount }", json!({})).is_ok());
    assert!(tx("events(first: $f) { totalCount }", json!({"f": 50})).is_ok());
    assert!(tx("events(first: 51) { totalCount }", json!({})).is_err());
    assert!(tx("events(first: $f) { totalCount }", json!({"f": 51})).is_err());
    assert!(tx("events(first: null) { totalCount }", json!({})).is_ok());
    let defaulted = |d: &str| {
        classify(
            &g(
                &format!("query Q($f: Int = {d}) {{ transaction(requestKey: \"{RK}\") {{ result {{ ... on TransactionResult {{ transfers(first: $f) {{ totalCount }} }} }} }} }}"),
                json!({}),
            ),
            bound(),
        )
    };
    assert!(defaulted("20").is_ok());
    assert!(defaulted("500").is_err());
    // A request value overrides the default, and the check follows it.
    assert!(tx("events(first: $f) { totalCount }", json!({"f": 500})).is_err());
    // last, after, before and anything else are refused, with or without first.
    for arg in [
        "last: 5",
        "after: \"x\"",
        "before: \"x\"",
        "first: 5, last: 5",
        "first: 5, after: \"x\"",
        "x: 1",
    ] {
        for field in ["events", "transfers"] {
            let e = tx(&format!("{field}({arg}) {{ totalCount }}"), json!({})).unwrap_err();
            assert!(
                e.contains("not on the stock allowlist"),
                "{field}({arg}): {e}"
            );
        }
    }
    // Arguments stay refused on every other field, including the connections' own fields.
    assert!(tx("events(first: 5) { totalCount(x: 1) }", json!({})).is_err());
    assert!(tx("events(first: 5) { edges(first: 1) { cursor } }", json!({})).is_err());
    assert!(tx("gas(first: 1)", json!({})).is_err());
    // The same connection twice is one selection when `first` agrees, refused when it does not.
    assert!(tx(
        "events(first: 5) { totalCount } events(first: 5) { edges { cursor } }",
        json!({})
    )
    .is_ok());
    let e = tx(
        "events(first: 5) { totalCount } events(first: 6) { totalCount }",
        json!({}),
    )
    .unwrap_err();
    assert!(e.contains("different first"), "{e}");
    assert!(tx(
        "events { totalCount } events(first: 6) { totalCount }",
        json!({})
    )
    .is_err());
    assert!(tx(
        "events(first: 5) { totalCount } events(first: $f) { totalCount }",
        json!({"f": 5})
    )
    .is_ok());
    // An alias is a second page: refused, however many.
    assert!(tx(
        "events(first: 5) { totalCount } e2: events(first: 5) { totalCount }",
        json!({})
    )
    .unwrap_err()
    .contains("twice (aliases)"));
    let fan: String = (0..30)
        .map(|i| format!("e{i}: events(first: 20) {{ totalCount }} "))
        .collect();
    assert!(tx(&fan, json!({})).unwrap_err().contains("twice (aliases)"));
    let fan: String = (0..30)
        .map(|i| format!("t{i}: transfers(first: 20) {{ totalCount }} "))
        .collect();
    assert!(tx(&fan, json!({})).unwrap_err().contains("twice (aliases)"));
    // Aliases further down (a node's `crossChainTransfer`, its block) are refused too.
    assert!(tx("transfers(first: 5) { edges { node { crossChainTransfer { requestKey } c2: crossChainTransfer { requestKey } } } }", json!({})).is_err());
    assert!(tx("transfers(first: 5) { edges { node { crossChainTransfer { block { chainId } b2: block { chainId } } } } }", json!({})).is_err());
    assert!(tx(
        "transfers(first: 5) { edges { n1: node { amount } n2: node { amount } } }",
        json!({})
    )
    .is_err());
}

/// Parent-aware: the connections hang only under the pinned transaction's own result. Nothing
/// of a block, a `blocksFromHeight` page, the root `events` and `transfers`, a block's
/// `transactions` and `events`, an orphan, or the counterpart transaction's result can reach them.
#[test]
fn connections_stay_out_of_every_other_parent() {
    let planned = |q: &str| classify(&g(q, json!({})), bound());
    let bf = |sel: &str| {
        format!("{{ blocksFromHeight(startHeight: 4000, endHeight: 4001, chainIds: [\"0\"]) {{ edges {{ node {{ {sel} }} }} }} }}")
    };
    let blk = |sel: &str| format!("{{ block(hash: \"{RK}\") {{ {sel} }} }}");
    let tx = |sel: &str| format!("{{ transaction(requestKey: \"{RK}\") {{ {sel} }} }}");
    for q in [
        blk("events(first: 5) { totalCount }"),
        blk("parent { events(first: 5) { totalCount } }"),
        blk("transactions(first: 5) { totalCount }"),
        blk("transfers(first: 5) { totalCount }"),
        bf("events(first: 5) { totalCount }"),
        bf("transfers(first: 5) { totalCount }"),
        bf("transactions(first: 5) { totalCount }"),
        bf("parent { transfers(first: 5) { totalCount } }"),
        bf("result { ... on TransactionResult { events(first: 5) { totalCount } } }"),
        tx("result { ... on TransactionResult { block { events(first: 5) { totalCount } } } }"),
        tx("result { ... on TransactionResult { block { transactions(first: 5) { totalCount } } } }"),
        tx("orphanedTransactions { result { ... on TransactionResult { events(first: 5) { totalCount } } } }"),
        tx("orphanedTransactions { cmd { nonce } }"),
        tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { crossChainTransfer { transaction { result { ... on TransactionResult { events(first: 5) { totalCount } } } } } } } } } }"),
        tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { crossChainTransfer { transaction { result { ... on TransactionResult { transfers(first: 5) { totalCount } } } } } } } } } }"),
        tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { crossChainTransfer { crossChainTransfer { requestKey } } } } } } }"),
        tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { crossChainTransfer { transaction { cmd { nonce } } } } } } } }"),
        tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { block { hash } transaction { hash } } } } } }"),
        tx("result { ... on TransactionResult { events(first: 5) { edges { node { block { hash } } } } } }"),
        tx("result { ... on TransactionResult { events(first: 5) { edges { node { transaction { hash } } } } } }"),
        "{ events(first: 5) { totalCount } }".to_string(),
        "{ transfers(first: 5) { totalCount } }".to_string(),
    ] {
        assert!(planned(&q).is_err(), "planned: {q}");
    }
    // The shapes above that are the allowed ones, for contrast.
    assert!(planned(&tx("orphanedTransactions { id hash __typename } sigs { sig } result { ... on TransactionResult { eventCount logs continuation events(first: 5) { totalCount pageInfo { hasNextPage } edges { cursor node { id parameters chainId height } } } } }")).is_ok());
    assert!(planned(&tx("result { ... on TransactionResult { transfers(first: 5) { edges { node { id tokenId crossChainTransfer { id amount block { hash } transaction { hash id result { ... on TransactionResult { goodResult gas logs eventCount } } } } } } } } }")).is_ok());
}

/// `Block.parent` has a resolver of its own. Under `crossChainTransfer.block` (up to 20 rows) it
/// would multiply per row, so there the block is leaves only; everywhere else `Block` is as it was.
#[test]
fn cross_chain_transfer_block_has_no_parent() {
    let planned = |q: &str| classify(&g(q, json!({"requestKey": RK})), bound());
    let blk = |sel: &str| format!("{{ block(hash: \"{RK}\") {{ {sel} }} }}");
    let tx = |sel: &str| {
        format!(
            "query Q($requestKey: String!) {{ transaction(requestKey: $requestKey) {{ {sel} }} }}"
        )
    };
    let cross = |block: &str| {
        tx(&format!("result {{ ... on TransactionResult {{ transfers(first: 20) {{ edges {{ node {{ crossChainTransfer {{ block {{ {block} }} }} }} }} }} }} }}"))
    };
    for q in [
        cross("parent { hash }"),
        cross("canonical parent { parent { parent { parent { hash } } } }"),
        cross("chainId ... on Block { parent { hash } }"),
    ] {
        let err = planned(&q).unwrap_err();
        assert!(err.contains("parent"), "{q}: {err}");
    }
    // The explorer's leaves stay allowed there, and `parent` stays allowed where it was.
    assert!(planned(&cross("canonical chainId hash height")).is_ok());
    assert!(planned(&tx(
        "result { ... on TransactionResult { block { parent { parent { hash } } } } }"
    ))
    .is_ok());
    assert!(planned(&blk("parent { hash }")).is_ok());
}

/// 77 distinct fields in one explorer page: over the old cap of 64, under 96. A page bigger
/// than the explorer's is still refused.
#[test]
fn field_cap_fits_the_explorer_page_and_still_binds() {
    assert!(explorer(json!({})).is_ok());
    // The explorer's fields plus a block's `parent` chain, each level 15 distinct fields.
    let mut parents = String::from("hash id height");
    for _ in 0..7 {
        parents = format!("hash id height chainId creationTime difficulty epoch flags nonce payloadHash weight target coinbase canonical parent {{ {parents} }}");
    }
    let wide = format!(
        "{{ transaction(requestKey: \"{RK}\") {{ hash id sigs {{ sig }} result {{ ... on TransactionResult {{ gas block {{ {parents} }} }} }} }} }}"
    );
    assert!(classify(&g(&wide, json!({})), bound())
        .unwrap_err()
        .contains("selects more than 96 fields"));
}
