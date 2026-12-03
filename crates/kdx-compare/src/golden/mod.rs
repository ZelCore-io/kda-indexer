//! Golden corpus, capture side (`kda-compare golden capture`): replays requests whose answers
//! cannot change any more against ours and the stock services (chainweb-data, the stock
//! GraphQL indexer) and stores the raw answers, so they can be classified and replayed
//! against ours after the stock services are gone. See docs/operations.md "Golden capture".
//! Replay side: [`corpus`] classifies the captures into the golden corpus and replays an
//! hourly slice of it against ours; [`shape`] is the E6 shape catalogue. See
//! docs/comparison.md "Golden corpus".

pub mod capture;
pub mod corpus;
pub mod prune;
pub mod select;
pub mod shape;
