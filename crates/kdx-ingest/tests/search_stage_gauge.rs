//! The tail stage sets `kdx_search_built_through_height` and `kdx_search_docs` when it opens
//! the index and on every commit, with no search request involved. Its own test binary, since
//! the gauges are process-global.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stage_sets_the_search_gauges_on_open_and_on_commit() {
    let built = || kdx_metrics::get().search_built_through_height.get();
    let docs = || kdx_metrics::get().search_docs.get();
    let pool = pool();
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let ctx = Arc::new(ctx(&data, 4, 1000, 2));
    let freeze = |ctx: &kdx_ingest::Ctx| while kdx_ingest::freezer::tick(ctx).unwrap().is_some() {};
    apply_linear(
        &ctx,
        &pool,
        &branch(&(0..8).collect::<Vec<_>>(), 0, 0, 0),
        4,
    );
    freeze(&ctx);
    let bo = kdx_search::BuildOpts {
        data_dir: data.clone(),
        mode: kdx_search::ModeSel::Full,
        threads: 1,
        heap_mb: 64,
        trial_docs: 0,
        stop: Default::default(),
    };
    let first = kdx_search::rebuild(&bo, &ctx.hot).unwrap();
    let sdir = kdx_search::search_dir(&data);
    // The build does not touch the gauges.
    assert_eq!(built(), 0);
    assert_eq!(docs(), 0);

    let stop = tokio_util::sync::CancellationToken::new();
    // A failed assertion stops the stage too (the runtime waits for its blocking thread).
    let _stop_on_panic = stop.clone().drop_guard();
    let so = kdx_ingest::search_stage::SearchStageOpts {
        data_dir: data.clone(),
        mode: kdx_search::ModeSel::Full,
        commit_secs: 3600,
        build_threads: 1,
        heap_mb: 64,
        rebuild_every_secs: 0,
        rebuild_window_heights: 0,
    };
    let stage = tokio::spawn(kdx_ingest::search_stage::run(ctx.clone(), so, stop.clone()));

    // Opening over the existing index sets both gauges from its manifest.
    let until = Instant::now() + Duration::from_secs(20);
    while built() != i64::from(first.manifest.built_through_height) {
        assert!(
            Instant::now() < until,
            "open did not set the gauge: {} vs {:?}, stage finished: {}",
            built(),
            first.manifest,
            stage.is_finished()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(docs(), first.manifest.docs as i64);

    // The index follows the tip; the commit on stop moves the gauges with the manifest.
    apply_linear(
        &ctx,
        &pool,
        &branch(&(8..16).collect::<Vec<_>>(), 8, 0, 0),
        4,
    );
    freeze(&ctx);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    stop.cancel();
    stage.await.unwrap().unwrap();
    let m = kdx_search::SearchManifest::load(&sdir).unwrap().unwrap();
    assert!(
        m.built_through_height > first.manifest.built_through_height,
        "the stage did not advance: {:?}",
        m
    );
    assert_eq!(built(), i64::from(m.built_through_height));
    assert_eq!(docs(), m.docs as i64);
}
