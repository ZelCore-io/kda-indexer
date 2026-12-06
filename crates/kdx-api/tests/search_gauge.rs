//! `kdx_search_built_through_height` is set when the index is opened and follows the
//! manifest without a search request. Its own test binary, since the gauge is process-global.

use std::time::{Duration, Instant};

use kdx_api::compat::SearchSettings;
use kdx_api::search::{SearchCtx, SearchIndex};
use kdx_search::manifest::{SearchManifest, FORMAT};

/// The gauges are process-global: the tests of this binary take turns.
static GAUGES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
    let _g = GAUGES.blocking_lock();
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
}

/// What `lagging`/`stale` read (`built_through()`, `stale_from()`) belongs to the searcher
/// `get()` holds: a refresh moves the gauges only, even over a swapped-in manifest.
#[test]
fn the_refresh_does_not_move_the_values_search_decides_on() {
    let _g = GAUGES.blocking_lock();
    let built = || kdx_metrics::get().search_built_through_height.get();
    let dir = tempfile::tempdir().unwrap();
    let mut stale = manifest(1_000, 5);
    stale.stale_from_height = Some(400);
    stale.commit(dir.path()).unwrap();
    let index = SearchIndex::new(Some(dir.path().to_path_buf()), 100);
    assert_eq!(index.built_through(), Some(1_000));
    assert_eq!(index.stale_from(), Some(400));

    // A rebuild swaps in a fresh manifest (new `built_at`, no stale mark).
    let mut swapped = manifest(1_500, 6);
    swapped.built_at = 2;
    swapped.commit(dir.path()).unwrap();
    index.refresh_gauges();
    assert_eq!(built(), 1_500);
    assert_eq!(index.built_through(), Some(1_000));
    assert_eq!(index.stale_from(), Some(400));

    // `get()` reads the manifest itself (the searcher over this bare manifest does not open).
    let _ = index.get();
    assert_eq!(index.built_through(), Some(1_500));
    assert_eq!(index.stale_from(), None);
}

#[test]
fn an_unreadable_manifest_leaves_the_gauges_and_does_not_panic() {
    let _g = GAUGES.blocking_lock();
    let built = || kdx_metrics::get().search_built_through_height.get();
    let dir = tempfile::tempdir().unwrap();
    manifest(2_000, 3).commit(dir.path()).unwrap();
    let index = SearchIndex::new(Some(dir.path().to_path_buf()), 100);
    assert_eq!(built(), 2_000);
    std::fs::write(dir.path().join("manifest.json"), b"{ not json").unwrap();
    for _ in 0..3 {
        index.refresh_gauges();
    }
    assert_eq!(built(), 2_000);
    assert_eq!(index.built_through(), Some(2_000));
}

/// The background task keeps the gauge current with no search request and no `get()`.
#[tokio::test]
async fn the_spawned_refresh_follows_the_manifest() {
    let _g = GAUGES.lock().await;
    let built = || kdx_metrics::get().search_built_through_height.get();
    let dir = tempfile::tempdir().unwrap();
    manifest(3_000, 1).commit(dir.path()).unwrap();
    let ctx = SearchCtx::new(SearchSettings::default(), Some(dir.path().to_path_buf()));
    assert_eq!(built(), 3_000);
    ctx.spawn_gauge_refresh_every(Duration::from_millis(20));
    manifest(3_100, 2).commit(dir.path()).unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    while built() != 3_100 {
        assert!(Instant::now() < until, "gauge stuck at {}", built());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ctx.index.built_through(), Some(3_000));
}
