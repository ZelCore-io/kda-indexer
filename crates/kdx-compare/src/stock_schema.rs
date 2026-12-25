//! Whether a GraphQL document is invalid against the vendored stock schema
//! (`crates/kdx-graphql/schema/kadena-graph.graphql`), or against our own schema (stock's plus
//! our extensions, as this build's `kdx-graphql` prints it).
//!
//! The workspace has a GraphQL parser for documents and SDL (`async-graphql-parser`) but no
//! validator over an SDL schema, so this checks only rules whose failure is certain from the
//! schema's types alone (GraphQL spec, section 5): a field not defined on its parent type, an
//! argument not defined on its field, a selection set on a leaf or none on a composite type, a
//! fragment on an unknown or non-composite type, a spread of an undefined fragment, and an
//! operation type with no root. A document that breaks none of these is treated as valid
//! here even if a full validator would refuse it (variables, directives, value types), so the
//! answer never explains more than it proves.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use async_graphql_parser::types::{
    BaseType, DocumentOperations, ExecutableDocument, OperationType, Selection, SelectionSet, Type,
    TypeKind, TypeSystemDefinition,
};

/// The stock schema's SDL, as vendored.
const STOCK_SDL: &str = include_str!("../../kdx-graphql/schema/kadena-graph.graphql");

/// A field of an object or interface: its argument names and its named (unwrapped) type.
struct FieldDef {
    args: HashSet<String>,
    ty: String,
}

enum Def {
    /// Scalar or enum.
    Leaf,
    /// Object or interface.
    Fields(HashMap<String, FieldDef>),
    /// Union: only `__typename` is selectable on it directly.
    Union,
    Input,
}

struct Schema {
    types: HashMap<String, Def>,
    query: Option<String>,
    mutation: Option<String>,
    subscription: Option<String>,
}

static STOCK: LazyLock<Option<Schema>> = LazyLock::new(|| Schema::parse(STOCK_SDL));

/// Our own schema, from the server's code this checker is built with.
static OWN: LazyLock<Option<Schema>> =
    LazyLock::new(|| Schema::parse(&kdx_graphql::build_schema_detached(Default::default()).sdl()));

fn named(t: &Type) -> &str {
    match &t.base {
        BaseType::Named(n) => n.as_str(),
        BaseType::List(inner) => named(inner),
    }
}

impl Schema {
    fn parse(sdl: &str) -> Option<Schema> {
        let doc = async_graphql_parser::parse_schema(sdl).ok()?;
        let mut types: HashMap<String, Def> = ["String", "Int", "Float", "Boolean", "ID"]
            .into_iter()
            .map(|s| (s.to_string(), Def::Leaf))
            .collect();
        let mut roots = (None, None, None);
        for d in doc.definitions {
            match d {
                TypeSystemDefinition::Schema(s) => {
                    let s = s.node;
                    roots = (
                        s.query.map(|n| n.node.to_string()),
                        s.mutation.map(|n| n.node.to_string()),
                        s.subscription.map(|n| n.node.to_string()),
                    );
                }
                TypeSystemDefinition::Type(t) => {
                    let t = t.node;
                    let fields = |fs: Vec<
                        async_graphql_parser::Positioned<
                            async_graphql_parser::types::FieldDefinition,
                        >,
                    >| {
                        fs.into_iter()
                            .map(|f| {
                                let f = f.node;
                                let args = f.arguments.iter().map(|a| a.node.name.node.to_string());
                                let def = FieldDef {
                                    args: args.collect(),
                                    ty: named(&f.ty.node).to_string(),
                                };
                                (f.name.node.to_string(), def)
                            })
                            .collect::<HashMap<_, _>>()
                    };
                    let def = match t.kind {
                        TypeKind::Scalar | TypeKind::Enum(_) => Def::Leaf,
                        TypeKind::Object(o) => Def::Fields(fields(o.fields)),
                        TypeKind::Interface(i) => Def::Fields(fields(i.fields)),
                        TypeKind::Union(_) => Def::Union,
                        TypeKind::InputObject(_) => Def::Input,
                    };
                    // `extend type` adds fields to the type it extends.
                    let name = t.name.node.to_string();
                    match (types.get_mut(&name), def) {
                        (Some(Def::Fields(have)), Def::Fields(more)) if t.extend => {
                            have.extend(more);
                        }
                        (_, def) => {
                            types.insert(name, def);
                        }
                    }
                }
                TypeSystemDefinition::Directive(_) => {}
            }
        }
        let has = |n: &str| types.contains_key(n).then(|| n.to_string());
        let query = roots.0.or_else(|| has("Query"));
        let mutation = roots.1.or_else(|| has("Mutation"));
        let subscription = roots.2.or_else(|| has("Subscription"));
        Some(Schema {
            types,
            query,
            mutation,
            subscription,
        })
    }

    /// The first certain violation of `query` against this schema; `None` when the document
    /// does not parse (that is no validation failure) or breaks none of the checked rules.
    fn violation(&self, query: &str) -> Option<String> {
        let doc = async_graphql_parser::parse_query(query).ok()?;
        let ops: Vec<_> = match &doc.operations {
            DocumentOperations::Single(op) => vec![&op.node],
            DocumentOperations::Multiple(m) => m.values().map(|op| &op.node).collect(),
        };
        for op in ops {
            let (root, kind) = match op.ty {
                OperationType::Query => (&self.query, "query"),
                OperationType::Mutation => (&self.mutation, "mutation"),
                OperationType::Subscription => (&self.subscription, "subscription"),
            };
            let Some(root) = root else {
                return Some(format!("the schema has no {kind} root type"));
            };
            let mut seen = HashSet::new();
            if let Some(v) = self.walk(&doc, &op.selection_set.node, root, &mut seen) {
                return Some(v);
            }
        }
        None
    }

    /// Whether a fragment may be typed `on`: a known object, interface or union.
    fn fragment_on(&self, on: &str) -> Option<String> {
        match self.types.get(on) {
            None => Some(format!("Unknown type \"{on}\"")),
            Some(Def::Leaf | Def::Input) => Some(format!(
                "Fragment cannot condition on non composite type \"{on}\""
            )),
            Some(_) => None,
        }
    }

    fn walk<'d>(
        &self,
        doc: &'d ExecutableDocument,
        set: &'d SelectionSet,
        ty: &str,
        seen: &mut HashSet<&'d str>,
    ) -> Option<String> {
        for item in &set.items {
            match &item.node {
                Selection::Field(f) => {
                    let f = &f.node;
                    let name = f.name.node.as_str();
                    if name == "__typename" {
                        continue;
                    }
                    // Introspection on the query root is not followed.
                    if matches!(name, "__schema" | "__type") && self.query.as_deref() == Some(ty) {
                        continue;
                    }
                    let def = match self.types.get(ty) {
                        Some(Def::Fields(fs)) => fs.get(name),
                        _ => None,
                    };
                    let Some(def) = def else {
                        return Some(format!("Unknown field \"{name}\" on type \"{ty}\""));
                    };
                    for (arg, _) in &f.arguments {
                        let arg = arg.node.as_str();
                        if !def.args.contains(arg) {
                            return Some(format!(
                                "Unknown argument \"{arg}\" on field \"{ty}.{name}\""
                            ));
                        }
                    }
                    let sub = &f.selection_set.node;
                    match self.types.get(&def.ty) {
                        Some(Def::Leaf) if !sub.items.is_empty() => {
                            return Some(format!(
                                "Field \"{ty}.{name}\" of type \"{}\" must not have a selection",
                                def.ty
                            ));
                        }
                        Some(Def::Fields(_) | Def::Union) if sub.items.is_empty() => {
                            return Some(format!(
                                "Field \"{ty}.{name}\" of type \"{}\" must have a selection",
                                def.ty
                            ));
                        }
                        Some(Def::Fields(_) | Def::Union) => {
                            if let Some(v) = self.walk(doc, sub, &def.ty, seen) {
                                return Some(v);
                            }
                        }
                        _ => {}
                    }
                }
                Selection::FragmentSpread(s) => {
                    let name = s.node.fragment_name.node.as_str();
                    let Some(frag) = doc.fragments.get(name) else {
                        return Some(format!("Unknown fragment \"{name}\""));
                    };
                    if !seen.insert(name) {
                        continue;
                    }
                    let on = frag.node.type_condition.node.on.node.as_str();
                    if let Some(v) = self.fragment_on(on) {
                        return Some(v);
                    }
                    if let Some(v) = self.walk(doc, &frag.node.selection_set.node, on, seen) {
                        return Some(v);
                    }
                }
                Selection::InlineFragment(i) => {
                    let i = &i.node;
                    let on = match &i.type_condition {
                        Some(c) => {
                            let on = c.node.on.node.as_str();
                            if let Some(v) = self.fragment_on(on) {
                                return Some(v);
                            }
                            on
                        }
                        None => ty,
                    };
                    if let Some(v) = self.walk(doc, &i.selection_set.node, on, seen) {
                        return Some(v);
                    }
                }
            }
        }
        None
    }
}

/// The first certain violation of `query` against the vendored stock schema (see the module
/// doc for the rules checked); `None` when it parses and breaks none of them, or does not
/// parse.
pub fn stock_violation(query: &str) -> Option<String> {
    STOCK.as_ref()?.violation(query)
}

/// [`stock_violation`] against our own schema: `None` for a document of our extensions.
pub fn own_violation(query: &str) -> Option<String> {
    OWN.as_ref()?.violation(query)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_vendored_stock_schema_parses() {
        let s = STOCK.as_ref().expect("stock SDL parses");
        assert_eq!(s.query.as_deref(), Some("Query"));
        assert!(
            matches!(s.types.get("NetworkInfo"), Some(Def::Fields(f)) if f.contains_key("apiVersion"))
        );
    }

    /// A document of our extensions breaks stock's schema and not ours; one with a field that
    /// neither has breaks both, also beside an extension.
    #[test]
    fn our_own_schema_holds_the_extensions() {
        for q in [
            "{ transfers(accountName: \"k:abc\", isNFT: true, first: 5) { edges { node { amount } } } }",
            "{ transactions(isCoinbase: true) { edges { node { hash } } } }",
            "{ networkInfo { numberOfChains } }",
        ] {
            assert!(stock_violation(q).is_some(), "{q}");
            assert_eq!(own_violation(q), None, "{q}");
        }
        for q in [
            "{ networkInfo { version } }",
            "{ transactions(isCoinbase: true) { edges { node { nope } } } }",
        ] {
            assert!(stock_violation(q).is_some(), "{q}");
            assert!(own_violation(q).is_some(), "{q}");
        }
    }

    #[test]
    fn invalid_documents_are_named() {
        for (q, want) in [
            (
                "{ networkInfo { version } }",
                "Unknown field \"version\" on type \"NetworkInfo\"",
            ),
            ("{ nope }", "Unknown field \"nope\" on type \"Query\""),
            (
                "{ networkInfo(x: 1) { apiVersion } }",
                "Unknown argument \"x\" on field \"Query.networkInfo\"",
            ),
            (
                "{ networkInfo { apiVersion { x } } }",
                "must not have a selection",
            ),
            ("{ networkInfo }", "must have a selection"),
            ("{ ...F }", "Unknown fragment \"F\""),
            (
                "{ networkInfo { ... on Nope { apiVersion } } }",
                "Unknown type \"Nope\"",
            ),
            (
                "query { ...F } fragment F on Query { networkInfo { version } }",
                "Unknown field \"version\"",
            ),
            ("mutation { x }", "no mutation root type"),
        ] {
            let got = stock_violation(q).unwrap_or_default();
            assert!(got.contains(want), "{q}: {got:?}");
        }
    }

    #[test]
    fn valid_or_unparsed_documents_have_no_violation() {
        for q in [
            "{ networkInfo { apiVersion __typename } }",
            "query Q { __typename networkInfo { apiVersion } __schema { types { name } } }",
            "query { ...F } fragment F on Query { networkInfo { apiVersion } }",
            "{ networkInfo { ... { apiVersion } } }",
            "{ networkInfo { version ",
        ] {
            assert_eq!(stock_violation(q), None, "{q}");
        }
    }
}
