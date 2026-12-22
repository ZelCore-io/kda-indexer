//! kdx-compare: diffs a chainweb-data compatible API (target A) against another target or
//! the chainweb-node oracle (spec section 7).

pub mod allowlist;
pub mod assets;
pub mod config;
pub mod diff;
pub mod gen;
pub mod golden;
pub mod graphql;
pub mod graphql_balance;
pub mod graphql_node;
pub mod graphql_norm;
pub mod graphql_replica;
pub mod graphql_scope;
pub mod graphql_window;
pub mod graphql_ws;
pub mod leak;
pub mod metrics;
pub mod normalize;
pub mod oracle;
pub mod probe;
pub mod referee;
pub mod report;
pub mod rewards;
pub mod run;
pub mod stock_cost;
pub mod stock_schema;
pub mod streamed;
pub mod summary;
pub mod target;
pub mod via_cwd;

/// `build.rs`'s sha and watched files, tested with the crate.
#[cfg(test)]
#[path = "../build_git.rs"]
mod build_git;
