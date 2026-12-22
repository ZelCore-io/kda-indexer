//! The cost of a GraphQL document under stock's complexity rules, computed by the checker to
//! judge ours' refusal of it (`Ctx::gql_refused_as_stock`).
//!
//! The arithmetic is the server's own port (`kdx_graphql::stock_limits`), so a bug in the port
//! is a bug here too. What keeps the check honest: the directive values are generated from
//! stock's schema, `scripts/stock-schema/oracle.js` runs the port's cases through stock's own
//! libraries, and the tests below pin costs calculated by hand. What the check does catch is a
//! server that refuses a document its own rules price at or below the limit.

use serde_json::{Map, Value};

use crate::graphql::GqlOp;

/// Stock refuses a document that costs more than this.
pub const MAX: f64 = kdx_graphql::stock_limits::MAX_COMPLEXITY;

/// What stock's gate computes for `op` sent with `vars`; `None` when that cannot be told: the
/// document does not parse, breaks the stock schema (stock refuses it before pricing it), has
/// no selected operation, or is one that ours prices differently from stock on purpose
/// ([`kdx_graphql::stock_limits::stock_complexity`]).
pub fn stock_cost(op: &GqlOp, vars: &Map<String, Value>) -> Option<f64> {
    if crate::stock_schema::stock_violation(&op.query).is_some() {
        return None;
    }
    let doc = async_graphql_parser::parse_query(&op.query).ok()?;
    let vars = kdx_graphql::http::variables(Value::Object(vars.clone()))?;
    kdx_graphql::stock_limits::stock_complexity(
        kdx_graphql::limits::type_registry(),
        &doc,
        op.operation_name.as_deref(),
        &vars,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graphql::parse_op;
    use serde_json::json;

    fn cost_as(q: &str, vars: Value, name: Option<&str>) -> Option<f64> {
        let mut op = parse_op("client", q, true).unwrap();
        op.operation_name = name.map(str::to_string);
        stock_cost(&op, vars.as_object().unwrap())
    }

    fn cost(q: &str, vars: Value) -> Option<f64> {
        cost_as(q, vars, None)
    }

    /// Priced by hand from stock's directives: `transfers` is `@complexity(value: 1,
    /// multipliers: ["first", "last"])`, `Transfer.transaction` and `Transaction.cmd` are 1
    /// each with no multiplier, scalars and connection wrappers are free. A field costs
    /// (value + children) x multipliers.
    #[test]
    fn the_estimator_gives_the_hand_calculated_costs() {
        let flat = "query T($n: Int) { transfers(accountName: \"k:made-up\", first: $n) \
            { edges { node { amount } } } }";
        // (1 + 0) x n: 4000 is at the gate and accepted, 4001 is the first refused.
        assert_eq!(cost(flat, json!({"n": 4000})), Some(4000.0));
        assert!(cost(flat, json!({"n": 4000})).unwrap() <= MAX);
        assert_eq!(cost(flat, json!({"n": 4001})), Some(4001.0));
        assert!(cost(flat, json!({"n": 4001})).unwrap() > MAX);
        // (1 + transaction (1 + cmd 1)) x n = 3n: 3999 and 4002.
        let deep = "query T($n: Int) { transfers(accountName: \"k:made-up\", first: $n) \
            { edges { node { transaction { cmd { nonce } } } } } }";
        assert_eq!(cost(deep, json!({"n": 1333})), Some(3999.0));
        assert_eq!(cost(deep, json!({"n": 1334})), Some(4002.0));
        // Aliased roots add up: 2000 + 2000 = 4000, one row more is 4001.
        let two = "query T($n: Int) { a: transfers(accountName: \"k:x\", first: 2000) \
            { edges { node { amount } } } b: transfers(accountName: \"k:y\", first: $n) \
            { edges { node { amount } } } }";
        assert_eq!(cost(two, json!({"n": 2000})), Some(4000.0));
        assert_eq!(cost(two, json!({"n": 2001})), Some(4001.0));
    }

    #[test]
    fn variables_decide_the_cost() {
        let q = "query T($n: Int = 5000) { transfers(first: $n) { edges { node { amount } } } }";
        assert_eq!(cost(q, json!({"n": 10})), Some(10.0));
        assert_eq!(cost(q, json!({"n": 5000})), Some(5000.0));
        // The operation's default when the request leaves it out.
        assert_eq!(cost(q, json!({})), Some(5000.0));
    }

    /// Where ours prices a document differently from stock on purpose, or stock would not price
    /// it at all, there is no stock cost: ours' refusal is not shown to be stock's.
    #[test]
    fn a_document_stock_prices_otherwise_has_no_stock_cost() {
        let page = "{ edges { node { amount } } }";
        for q in [
            // A negative page: stock multiplies it in, ours counts 0.
            format!("{{ a: transfers(first: -4000) {page} b: transfers(first: 4001) {page} }}"),
            // A zero beside a non-zero multiplier: stock gives 0, ours ignores the zero.
            format!("{{ transfers(first: 5000, last: 0) {page} }}"),
            // Not in the stock schema: stock refuses it at validation.
            "{ transfers(first: 5000) { edges { node { nope } } } }".to_string(),
        ] {
            assert_eq!(cost(&q, json!({})), None, "{q}");
        }
        // Stock does not price an operation of this name.
        let named = format!("query IntrospectionQuery {{ transfers(first: 5000) {page} }}");
        assert_eq!(cost_as(&named, json!({}), Some("IntrospectionQuery")), None);
        // Several operations: only the selected one is priced; none selected has no cost.
        let two = format!(
            "query Cheap {{ transfers(first: 1) {page} }} query Dear {{ transfers(first: 5000) {page} }}"
        );
        assert_eq!(cost_as(&two, json!({}), Some("Cheap")), Some(1.0));
        assert_eq!(cost_as(&two, json!({}), Some("Dear")), Some(5000.0));
        assert_eq!(cost_as(&two, json!({}), None), None);
        assert_eq!(cost_as(&two, json!({}), Some("Other")), None);
    }
}
