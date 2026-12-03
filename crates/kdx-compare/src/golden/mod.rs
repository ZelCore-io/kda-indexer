//! Golden corpus, capture side (`kda-compare golden capture`): replays requests whose answers
//! cannot change any more against ours and the stock services (chainweb-data, the stock
//! GraphQL indexer) and stores the raw answers, so they can be classified and replayed
//! against ours after the stock services are gone. See docs/operations.md "Golden capture".

pub mod capture;
pub mod prune;
pub mod select;
