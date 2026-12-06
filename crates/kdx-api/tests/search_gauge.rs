//! `kdx_search_built_through_height` is set when the index is opened and follows the
//! manifest without a search request. Its own test binary, since the gauge is process-global.

use kdx_api::search::SearchIndex;
use kdx_search::manifest::{SearchManifest, FORMAT};

fn manifest(built_through_height: u32, docs: u64) -> SearchManifest {
    SearchManifest {
        format: FORMAT,
        tantivy: "0".into(),
        mode: "full".into(),
        fallback_min_len: 0,
        built_through_height,
        rebuilt_through_height: Some(built_through_height),
        stale_from_height: None,
        docs,
        bytes: 0,
        built_at: 1,
    }
}

#[test]
fn the_built_through_gauge_follows_the_manifest_without_a_search() {
    let built = || kdx_metrics::get().search_built_through_height.get();
    let docs = || kdx_metrics::get().search_docs.get();
    let dir = tempfile::tempdir().unwrap();
    manifest(1_234, 7).commit(dir.path()).unwrap();

    // Opening over an existing index sets it: no request has read the manifest yet.
    let index = SearchIndex::new(Some(dir.path().to_path_buf()), 100);
    assert_eq!(built(), 1_234);
    assert_eq!(docs(), 7);
    assert_eq!(index.built_through(), Some(1_234));

    // The tail stage commits a later height; a refresh picks it up.
    manifest(1_240, 9).commit(dir.path()).unwrap();
    index.refresh_gauges();
    assert_eq!(built(), 1_240);
    assert_eq!(docs(), 9);
    assert_eq!(index.built_through(), Some(1_240));
}
