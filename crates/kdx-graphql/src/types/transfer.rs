//! `Transfer`: a transfer of a loaded tx (chainweb-data's `mkTransfer` rule, as
//! compat). `crossChainTransfer` is preloaded with the page when the operation selects it,
//! else read on demand.

use std::sync::Arc;

use async_graphql::{Context, Object, Result, ID};
use serde_json::Value;

use super::{Block, Transaction};
use crate::error::from_api;
use crate::gql;
use crate::ids::{encode, NodeKey};
use crate::scalars::{BigInt, DateTime, Decimal};
use crate::txlist::{block_node, xchain_of, Blocks, TxData, XHalf};
use kdx_api::compat::shapes;

#[derive(Debug, Clone)]
pub struct Transfer {
    pub d: Arc<TxData>,
    /// Index in `d.trs`.
    pub i: usize,
    /// The preloaded other half (`Some(None)`: there is none).
    pub xchain: Option<XHalf>,
    /// An NFT transfer: `i` indexes `d.nfts` (ZelCore `transfers(isNFT: true)`).
    pub nft: bool,
}

impl Transfer {
    pub fn new(d: Arc<TxData>, i: usize, xchain: Option<XHalf>) -> Transfer {
        Transfer {
            d,
            i,
            xchain,
            nft: false,
        }
    }
    /// The NFT transfer at `nfts[i]` of `d`.
    pub fn nft(d: Arc<TxData>, i: usize) -> Transfer {
        Transfer {
            d,
            i,
            xchain: Some(None),
            nft: true,
        }
    }
    fn t(&self) -> &shapes::Transfer {
        if self.nft {
            &self.d.nfts[self.i].tr
        } else {
            &self.d.trs[self.i]
        }
    }
    pub(crate) fn ord_idx(&self) -> i64 {
        shapes::ev_idx(self.d.key(), self.t().pos)
    }
    pub(crate) fn mod_hash(&self) -> String {
        self.d
            .evs
            .get(self.t().pos)
            .map(|e| e.module_hash.clone())
            .unwrap_or_default()
    }
}

/// The amount text of a fungible transfer: from the event's third parameter (`amount_text`),
/// else chainweb-data's rendering.
fn amount(d: &TxData, t: &shapes::Transfer) -> Decimal {
    amount_text(d.evs.get(t.pos).and_then(|e| e.params.get(2)), &t.amount)
}

/// The amount text of an NFT transfer: from the event's fourth parameter (`amount_text`),
/// else the amount `nft_transfers` read from it.
fn nft_amount(d: &TxData, t: &shapes::Transfer) -> Decimal {
    amount_text(d.evs.get(t.pos).and_then(|e| e.params.get(3)), &t.amount)
}

/// `Transfer.amount` of a TRANSFER event's amount parameter `p` (`fallback`: chainweb-data's
/// rendering, for a missing or unreadable parameter).
/// - `{"decimal": "<text>"}` with a plain decimal text: the node's text verbatim, trailing
///   zeros included (`124.715670000000000000000000000000`), as stock sends it;
/// - a JSON number, `{"int": ..}` and anything else: plain notation without trailing
///   fraction zeros (`4.6e-06` is `0.0000046`).
fn amount_text(p: Option<&Value>, fallback: &str) -> Decimal {
    if let Some(s) = p
        .and_then(|p| p.get("decimal"))
        .and_then(Value::as_str)
        .filter(|s| !s.contains(['e', 'E']) && Decimal::new(s).is_some())
    {
        return Decimal::verbatim(s.to_owned());
    }
    let text = match p {
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::Object(o)) => o.get("decimal").or_else(|| o.get("int")).map(|v| match v {
            Value::String(s) => s.clone(),
            v => v.to_string(),
        }),
        _ => None,
    };
    text.as_deref()
        .and_then(Decimal::new)
        .or_else(|| Decimal::new(fallback))
        .unwrap_or_else(|| Decimal::new("0").expect("0 is a decimal"))
        .into_text()
}

#[Object]
impl Transfer {
    /// The amount as a string: a `{"decimal": "<text>"}` parameter keeps the node's text
    /// verbatim (trailing zeros included), as stock's streaming path does; any other form
    /// (a JSON number, `{"int": ..}`) is plain notation without trailing fraction zeros.
    async fn amount(&self) -> Decimal {
        if self.nft {
            return nft_amount(&self.d, self.t());
        }
        amount(&self.d, self.t())
    }
    /// ZelCore extension: the token id of an NFT transfer; `null` for a fungible one.
    async fn token_id(&self) -> Option<String> {
        self.nft.then(|| self.d.nfts[self.i].token_id.clone())
    }
    async fn block(&self) -> Block {
        block_node(&self.d.block)
    }
    #[graphql(deprecation = "Use `block.hash` field instead.")]
    async fn block_hash(&self) -> String {
        self.d.block_hash()
    }
    #[graphql(deprecation = "Use `block.chainId` field instead.")]
    async fn chain_id(&self) -> BigInt {
        BigInt::new(i128::from(self.d.key().chain()))
    }
    /// The tx's `meta.creationTime` (milliseconds, a fraction cut), as the oracle sends it;
    /// a coinbase transfer (no command) has its block's time cut to whole seconds, as the
    /// oracle sends it (.916 and .004 both give .000).
    async fn creation_time(&self) -> DateTime {
        self.d.meta_creation_time().unwrap_or_else(|| {
            let micros = self.d.block.creation_time as i64;
            DateTime(micros - micros.rem_euclid(1_000_000))
        })
    }
    async fn cross_chain_transfer(&self, ctx: &Context<'_>) -> Result<Option<Transfer>> {
        let half = match &self.xchain {
            Some(x) => x.clone(),
            None => {
                let (d, i) = (self.d.clone(), self.i);
                let budget = crate::txlist::xchain_budget(ctx);
                gql(ctx)
                    .state()?
                    .read(move |view| xchain_of(view, &d, i, &mut Blocks::default(), &budget))
                    .await
                    .map_err(from_api)?
            }
        };
        // The other half's other half is this transfer: a nested
        // `crossChainTransfer` answers from it, with no store read.
        let me = Some((self.d.clone(), self.i));
        Ok(half.map(|(d, i)| Transfer::new(d, i, Some(me))))
    }
    #[graphql(deprecation = "Use `block.height` field instead.")]
    async fn height(&self) -> BigInt {
        BigInt::new(i128::from(self.d.key().height()))
    }
    pub async fn id(&self) -> Result<ID> {
        Ok(ID(encode(&NodeKey::Transfer {
            block_hash: self.d.block_hash(),
            chain: i64::from(self.d.key().chain()),
            order_index: self.ord_idx(),
            module_hash: self.mod_hash(),
            request_key: self.d.rk(),
        })))
    }
    async fn module_hash(&self) -> String {
        self.mod_hash()
    }
    async fn module_name(&self) -> String {
        self.t().token.clone()
    }
    async fn order_index(&self) -> BigInt {
        BigInt::new(i128::from(self.ord_idx()))
    }
    async fn receiver_account(&self) -> String {
        self.t().to.clone()
    }
    async fn request_key(&self) -> String {
        self.d.rk()
    }
    async fn sender_account(&self) -> String {
        self.t().from.clone()
    }
    async fn transaction(&self) -> Option<Transaction> {
        Transaction::new(self.d.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::amount_text;
    use serde_json::json;

    fn text(p: serde_json::Value, fallback: &str) -> String {
        amount_text(Some(&p), fallback).as_str().to_owned()
    }

    #[test]
    fn a_decimal_object_amount_is_the_node_text() {
        // Node /poll TRANSFER param[2] of ghMZb8ED..., UpjUf6_b... (chain 0): stock sends
        // the text as the node wrote it, trailing zeros included.
        for t in [
            "124.715670000000000000000000000000",
            "29.792520000000000000000000000000",
            "540796.439262685228",
            "1.0",
            "5",
            "0.000000000001",
        ] {
            assert_eq!(text(json!({ "decimal": t }), "0"), t, "{t}");
        }
    }

    #[test]
    fn a_json_number_amount_keeps_its_rendering() {
        // A plain JSON number: plain notation, no trailing fraction zeros (as stock).
        let n = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        assert_eq!(text(n("4.6e-06"), "0"), "0.0000046");
        assert_eq!(text(n("2.36e-6"), "0"), "0.00000236");
        assert_eq!(text(n("26.57382000000000000000000000"), "0"), "26.57382");
        assert_eq!(text(n("1.0"), "0"), "1");
        assert_eq!(text(n("6000"), "0"), "6000");
    }

    #[test]
    fn other_forms_keep_their_rendering() {
        // `{"int": ..}`, an exponent or non-number text inside `{"decimal": ..}`, and a
        // missing parameter go through the existing rendering.
        assert_eq!(text(json!({"int": 5}), "0"), "5");
        assert_eq!(text(json!({"int": "7"}), "0"), "7");
        assert_eq!(text(json!({"decimal": "1.50e-3"}), "0"), "0.0015");
        assert_eq!(text(json!({"decimal": 2.50}), "0"), "2.5");
        assert_eq!(text(json!({"decimal": "x"}), "3.25"), "3.25");
        assert_eq!(text(json!({"decimal": "007.50"}), "7.5"), "7.5");
        assert_eq!(amount_text(None, "1.50").as_str(), "1.5");
        assert_eq!(amount_text(None, "nope").as_str(), "0");
    }
}
